"""只读资本运营影子报告。 / Read-only capital-operation shadow report."""

from __future__ import annotations

import argparse
import json
import math
import sqlite3
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any, Mapping

from db.database import DB_PATH, Database
from engine.capital_ledger import CapitalLedger
from engine.capital_risk_center import (
    CapitalRiskLimits,
    CapitalRiskSnapshot,
    evaluate_capital_risk,
)
from engine.operation_ledger import COSTS, OperationLedger
from engine.securities_lending import SOURCES
from engine.securities_lending_evidence import read_json, verify_lending_receipt
from engine.strategy_registry import list_capital_operations


DEFAULT_OUTPUT_DIR = Path("data/shadow")
DEFAULT_AUDIT_DIR = Path("backtest/output/operation_audits")
DEFAULT_MAX_SOURCE_AGE_SECONDS = 86_400
_BLOCKING_STATUSES = frozenset({"FAIL_CLOSED", "UNAVAILABLE", "FAILED", "PARTIAL", "MISSING", "STALE"})
_LENDING = "securities_lending"
_PNL_FIELDS = ("economic_pnl", "settled_economic_pnl", "unrealized_pnl")
_LEDGER_AMOUNTS = (*_PNL_FIELDS, "gross_pnl", "realized_pnl", "settled_costs",
                   "settled_gross_pnl", *sorted(set(COSTS.values())))
_RESEARCH_FLAGS = {
    "trading_disabled": True, "readonly": True, "research_only": True,
    "live_execution_allowed": False, "live_leverage_approved": False,
}


class _ReadOnlySnapshot:
    """资本和损益共用同一只读事务，不建库或迁移。 / Read both ledgers in one snapshot without migrations."""

    def __init__(self, path: Path):
        self.db_path = path
        self.connection = None

    @contextmanager
    def _conn(self):
        if self.connection is None:
            uri = self.db_path.resolve().as_uri() + "?mode=ro"
            self.connection = sqlite3.connect(uri, uri=True)
            self.connection.row_factory = sqlite3.Row
            self.connection.execute("BEGIN")
        yield self.connection

    def close(self):
        if self.connection is not None:
            self.connection.close()


def utc_now() -> datetime:
    """读取当前UTC时间。 / Read the current UTC time."""
    return datetime.now(timezone.utc)


def _timestamp(value: datetime | str | None) -> str:
    if value is None:
        value = utc_now()
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _data_age_status(
    capital_lots: list[dict[str, Any]],
    *,
    timestamp: str,
    max_source_age_seconds: int,
) -> tuple[str, list[str], dict[str, Any]]:
    """检查资本lot记录时效。 / Check source-lot record freshness."""
    warnings: list[str] = []
    if type(max_source_age_seconds) is not int or max_source_age_seconds < 0:
        return "FAIL_CLOSED", ["max_source_age_seconds must be non-negative"], {}
    if not capital_lots:
        return "UNAVAILABLE", ["capital ledger contains no capital lots"], {}

    current = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
    ages: list[tuple[str, float]] = []
    for lot in capital_lots:
        lot_id = str(lot.get("lot_id") or "")
        if not lot_id:
            warnings.append("capital lot is missing lot_id")
            continue
        for field in ("as_of", "source_lot_as_of"):
            try:
                age = (current - _aware(lot.get(field))).total_seconds()
            except (TypeError, ValueError, OverflowError):
                warnings.append(f"capital lot has invalid {field}: {lot_id}")
                continue
            if age < 0:
                warnings.append(f"capital lot {field} is in the future: {lot_id}")
                continue
            ages.append((lot_id, age))

    if warnings:
        return "UNAVAILABLE", warnings, {}
    max_age = max(age for _, age in ages)
    oldest_lot_id = max(ages, key=lambda item: item[1])[0]
    age_summary = {
        "oldest_age_seconds": round(max_age, 3),
        "oldest_lot_id": oldest_lot_id,
        "max_source_age_seconds": max_source_age_seconds,
    }
    if max_age > max_source_age_seconds:
        return "STALE", ["one or more capital lot records are stale"], age_summary
    return "OK", [], age_summary


def _lending_block(code: str, message: str, status: str = "FAIL_CLOSED") -> dict[str, Any]:
    return {
        "strategy_id": _LENDING, "status": status, **_RESEARCH_FLAGS,
        "admission_status": "NOT_APPROVED", **dict.fromkeys(_PNL_FIELDS),
        "source": [], "as_of": None, "data_as_of": None, "warnings": [],
        "blockers": [{"code": code, "message": message}],
    }


def _aware(value: Any) -> datetime:
    if not isinstance(value, str):
        raise ValueError("invalid timestamp")
    parsed = datetime.fromisoformat(value.removesuffix("Z") + ("+00:00" if value.endswith("Z") else ""))
    if parsed.utcoffset() is None:
        raise ValueError("missing timezone")
    return parsed.astimezone(timezone.utc)


def _verify_lending_sources(audit: dict[str, Any], timestamp: str, max_source_age_seconds: int) -> bool:
    observed = _aware(timestamp)
    generated = _aware(audit["as_of"])
    oldest = _aware(audit["data_as_of"])
    metadata = audit["source_metadata"]
    if not isinstance(metadata, dict) or not set(SOURCES).issubset(metadata):
        raise ValueError("missing lending sources")
    sources, times = set(), []
    for item in metadata.values():
        source = item["source"]
        if not isinstance(source, str) or not source.strip():
            raise ValueError("missing source")
        sources.add(source)
        times.append(_aware(item["as_of"]))
    if sorted(sources) != audit["source"] or oldest != min(times) or max(times) > generated:
        raise ValueError("inconsistent source metadata")
    limit = min(DEFAULT_MAX_SOURCE_AGE_SECONDS, max_source_age_seconds)
    return generated <= observed and (observed - oldest).total_seconds() <= limit


def _lending_entry(
    *,
    audits: Mapping[str, Mapping[str, Any]],
    audit_dir: Path,
    ledger: CapitalLedger,
    portfolio_id: str,
    capital_lots: list[dict[str, Any]],
    ledger_status: str,
    timestamp: str,
    max_source_age_seconds: int,
) -> dict[str, Any]:
    """仅展示能与同一资本预留和流水核对的出借收益。 / Show lending income only after reservation and journal checks."""
    if _LENDING in audits:
        audit = audits[_LENDING]
    else:
        try:
            audit = read_json(audit_dir / "latest_securities_lending_audit.json")
        except FileNotFoundError:
            return _lending_block("missing_operation_audit", "Lending audit unavailable", "UNAVAILABLE")
        except (OSError, ValueError, OverflowError, RecursionError):
            return _lending_block("invalid_lending_file", "Cannot read lending audit")
    try:
        json.dumps(audit, allow_nan=False)
        if (not isinstance(audit, dict) or audit.get("strategy_id") != _LENDING
                or audit.get("portfolio_id") != portfolio_id or audit.get("admission_status") != "NOT_APPROVED"
                or any(audit.get(name) is not value for name, value in _RESEARCH_FLAGS.items())):
            return _lending_block("invalid_lending_scope", "Lending identity or research flags mismatch")
        if audit["status"] in ("UNAVAILABLE", "FAIL_CLOSED"):
            code = audit["blockers"][0]["code"]
            if not isinstance(code, str) or not code.isidentifier():
                raise ValueError("invalid blocker")
            return _lending_block(code, "Source lending audit blocked", audit["status"])
        if audit["status"] != "PASS" or audit["blockers"] != [] or audit["currency"] != "USD":
            raise ValueError("invalid lending audit status or currency")
        if not _verify_lending_sources(audit, timestamp, max_source_age_seconds):
            return _lending_block("invalid_lending_age", "Lending audit is stale or future-dated", "UNAVAILABLE")
        if ledger_status != "OK":
            return _lending_block("capital_unavailable", "Fresh capital snapshot required", "UNAVAILABLE")
        lot_id = audit["lot_id"]
        reserved = math.fsum(
            lot["amount"] for lot in capital_lots
            if lot["source_lot_id"] == lot_id and lot["asset_id"] == audit["security_id"]
            and lot["status"] == "ALLOCATED" and lot["source_lot_status"] == "ACTIVE"
            and lot["allocation_eligible"] is True and lot["owner_strategy_id"] == _LENDING
            and lot["currency"] == "USD" and not lot["collateralized_by"]
        )
        if not 0 < audit["capital_used"] <= reserved + 1e-8:
            return _lending_block("invalid_lending_reservation", "Insufficient active lending reservation")
        verify_lending_receipt(ledger.db, audit)
        mark = audit["ledger_summary"]
        journal = OperationLedger(ledger.db)
        summary = journal.summarize(
            portfolio_id, _LENDING, lot_id=lot_id, currency="USD",
            period_start=mark["period_start"], period_end=mark["period_end"],
        )
        if summary != mark or any(
            type(audit[k]) not in (int, float) or not math.isclose(audit[k], summary[k], rel_tol=0, abs_tol=1e-8)
            for k in _LEDGER_AMOUNTS
        ):
            return _lending_block("lending_ledger_mismatch", "Lending audit differs from the event ledger")
        # 期间之后新登记的浮亏或结算也会使旧报告失效。 / Later marks and settlements invalidate this audit.
        end = _aware(summary["period_end"])
        period_events = journal.list_events(
            portfolio_id, _LENDING, currency="USD",
            period_start=audit["accrual_start"], period_end=timestamp,
        )
        if end != _aware(audit["as_of"]) or any(_aware(row["as_of"]) > end for row in period_events):
            return _lending_block("outdated_lending_ledger", "Lending audit does not cover the latest events")
        if len(period_events) != summary["event_count"]:
            return _lending_block("incomplete_lending_scope", "Additional lending events require reconciliation")
        public = (
            "strategy_id", "portfolio_id", "lot_id", "security_id", "currency", "status", "admission_status",
            "source", "source_metadata", "as_of", "data_as_of", "warnings", "blockers", "capital_used",
            "borrower_fee_rate_bps", "borrower_fee_rate_unit", "lent_quantity", "lender_share_pct", "agent_fee_pct",
            "accrual_start", "accrual_end", "accrual_days", "day_count_basis", "collateral", "recall",
            "stress", "income_settled", "costs_settled", "security_price", "tax_rate_pct", "owned_quantity",
            "gross_borrower_fee", "agent_fee_share", "lender_gross_income", "collateral_reinvestment_income",
            *_LEDGER_AMOUNTS,
        )
        return {**{k: audit[k] for k in public}, **_RESEARCH_FLAGS, "ledger_summary": summary}
    except (ValueError, KeyError, TypeError, IndexError, OverflowError, RecursionError, sqlite3.Error):
        return _lending_block("invalid_lending_audit", "Lending audit, receipt or event ledger is invalid")


def _operation_entry(
    strategy_id: str,
    audit: Mapping[str, Any] | None,
    *,
    timestamp: str,
    max_source_age_seconds: int,
) -> dict[str, Any]:
    """规范化单个策略证据，不从缺失收益推导盈利。 / Normalize one strategy's evidence without inferring missing P&L."""
    if not isinstance(audit, Mapping):
        return {
            "strategy_id": strategy_id,
            "status": "UNAVAILABLE",
            "admission_status": "NOT_APPROVED",
            "economic_pnl": None,
            "settled_economic_pnl": None,
            "unrealized_pnl": None,
            "source": [],
            "as_of": None,
            "blockers": [{"code": "missing_operation_audit", "message": "capital-operation audit evidence is unavailable"}],
            "warnings": [],
        }

    status = str(audit.get("status") or "UNAVAILABLE").upper()
    blockers = audit.get("blockers") if isinstance(audit.get("blockers"), list) else []
    sources = audit.get("source")
    if isinstance(sources, str):
        sources = [sources] if sources.strip() else []
    if not isinstance(sources, list) or not sources or any(not str(source).strip() for source in sources):
        status = "UNAVAILABLE"
        blockers = [*blockers, {"code": "missing_audit_source", "message": "audit evidence has no valid source metadata"}]
    audit_as_of = audit.get("data_as_of") or audit.get("as_of")
    if not audit_as_of:
        status = "UNAVAILABLE"
        blockers = [*blockers, {"code": "missing_audit_as_of", "message": "audit evidence has no as_of metadata"}]
    else:
        try:
            audit_time = datetime.fromisoformat(str(audit_as_of).replace("Z", "+00:00"))
            if audit_time.tzinfo is None:
                audit_time = audit_time.replace(tzinfo=timezone.utc)
            generated_time = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
            age_seconds = (generated_time - audit_time.astimezone(timezone.utc)).total_seconds()
            if age_seconds < 0:
                status = "UNAVAILABLE"
                blockers = [*blockers, {"code": "future_audit_as_of", "message": "audit evidence as_of is in the future"}]
            elif age_seconds > max_source_age_seconds:
                status = "STALE"
                blockers = [*blockers, {"code": "stale_audit_evidence", "message": "audit evidence is stale", "details": {"age_seconds": age_seconds}}]
        except (TypeError, ValueError):
            status = "UNAVAILABLE"
            blockers = [*blockers, {"code": "invalid_audit_as_of", "message": "audit evidence as_of is invalid"}]
    if status not in {"PASS", "WARNING", "FAIL_CLOSED", "UNAVAILABLE", "FAILED", "PARTIAL", "MISSING", "STALE"}:
        status = "UNAVAILABLE"
        blockers = [*blockers, {"code": "invalid_audit_status", "message": "audit evidence has an unsupported status"}]
    return {
        "strategy_id": strategy_id,
        "status": status,
        "admission_status": "NOT_APPROVED",
        "economic_pnl": audit.get("economic_pnl"),
        "settled_economic_pnl": audit.get("settled_economic_pnl"),
        "unrealized_pnl": audit.get("unrealized_pnl"),
        "source": sources if isinstance(sources, list) else [],
        "as_of": audit_as_of,
        "blockers": blockers,
        "warnings": audit.get("warnings") if isinstance(audit.get("warnings"), list) else [],
    }


def build_capital_operation_shadow_report(
    *,
    ledger: CapitalLedger,
    portfolio_id: str,
    audit_dir: Path = DEFAULT_AUDIT_DIR,
    operation_audits: Mapping[str, Mapping[str, Any]] | None = None,
    required_liquidity: float | None = None,
    margin_buffer: float | None = None,
    stress_loss: float | None = None,
    risk_limits: CapitalRiskLimits | None = None,
    timestamp: datetime | str | None = None,
    max_source_age_seconds: int = DEFAULT_MAX_SOURCE_AGE_SECONDS,
) -> dict[str, Any]:
    """读取资本和预先计算的研究证据，生成无写入影子的只读报告。

    Read capital and precomputed research evidence to build a read-only report.
    """
    generated_at = _timestamp(timestamp)
    audits = operation_audits or {}
    try:
        capital_lots = ledger.get_capital_lots(portfolio_id)
        capital_summary = ledger.get_summary(portfolio_id)
        if not isinstance(capital_lots, list) or not isinstance(capital_summary, dict):
            raise ValueError("capital ledger returned an invalid snapshot shape")
    except Exception as exc:
        capital_lots = []
        capital_summary = {"portfolio_id": portfolio_id, "status": "UNAVAILABLE"}
        ledger_status = "UNAVAILABLE"
        ledger_warnings = [f"capital ledger read failed: {exc}"]
    else:
        ledger_status, ledger_warnings, age_summary = _data_age_status(
            capital_lots,
            timestamp=generated_at,
            max_source_age_seconds=max_source_age_seconds,
        )
        capital_summary["source_age"] = age_summary

    snapshot = CapitalRiskSnapshot(
        capital_lots=tuple(capital_lots),
        required_liquidity=required_liquidity,
        margin_buffer=margin_buffer,
        stress_loss=stress_loss,
        observed_at=generated_at,
        data_status=ledger_status,
        warnings=tuple(ledger_warnings),
    )
    risk = evaluate_capital_risk(
        snapshot,
        risk_limits or CapitalRiskLimits(
            max_encumbered_ratio=1.0,
            min_margin_buffer=0.0,
            max_stress_loss=0.0,
            min_liquidity_coverage=1.0,
        ),
    )

    entries = {
        item.strategy_id: _lending_entry(
            audits=audits, audit_dir=audit_dir, ledger=ledger, portfolio_id=portfolio_id,
            capital_lots=capital_lots, ledger_status=ledger_status, timestamp=generated_at,
            max_source_age_seconds=max_source_age_seconds,
        ) if item.strategy_id == _LENDING else _operation_entry(
            item.strategy_id,
            audits.get(item.strategy_id),
            timestamp=generated_at,
            max_source_age_seconds=max_source_age_seconds,
        )
        for item in list_capital_operations()
    }
    for unknown_id in sorted(set(audits) - set(entries)):
        entries[str(unknown_id)] = {
            "strategy_id": str(unknown_id),
            "status": "FAIL_CLOSED",
            "admission_status": "NOT_APPROVED",
            "economic_pnl": None,
            "settled_economic_pnl": None,
            "unrealized_pnl": None,
            "source": [],
            "as_of": None,
            "blockers": [{"code": "unregistered_operation", "message": "operation is not present in the capital-operation registry"}],
            "warnings": [],
        }

    strategy_statuses = [str(item["status"]).upper() for item in entries.values()]
    risk_status = str(risk.status).upper()
    if risk_status in _BLOCKING_STATUSES or any(status in _BLOCKING_STATUSES for status in strategy_statuses):
        status = "ATTENTION"
    elif risk_status == "WARNING" or any(status == "WARNING" for status in strategy_statuses):
        status = "ATTENTION"
    else:
        status = "OBSERVED"

    return {
        "timestamp": generated_at,
        "as_of": generated_at,
        "portfolio_id": portfolio_id,
        "stage": "Capital Operation Shadow Observation",
        "source": "local_capital_ledger_and_supplied_research_audits",
        "status": status,
        "requires_attention": status != "OBSERVED",
        "readonly": True,
        "dry_run": True,
        "trading_disabled": True,
        "live_execution_allowed": False,
        "live_leverage_approved": False,
        "human_review_required": True,
        "admission_status": "NOT_APPROVED",
        "capital_summary": capital_summary,
        "capital_lots": capital_lots,
        "risk_assessment": risk.to_dict(),
        "strategies": entries,
        "warnings": ledger_warnings,
    }


def persist_report(
    report: dict[str, Any],
    output_dir: Path,
    prefix: str = "capital_operation_shadow",
    *,
    db_path: Path | None = None,
) -> Path:
    """持久化不可执行报告文件。 / Persist a non-executable observation report."""
    output_dir.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.fromisoformat(report["timestamp"].replace("Z", "+00:00"))
    path = output_dir / f"{prefix}_{timestamp.strftime('%Y%m%d_%H%M%S')}.json"
    targets = (path, output_dir / f"latest_{prefix}.json")
    if db_path is not None and any(target.resolve() == db_path.resolve() for target in targets):
        raise ValueError("Shadow output must be separate from the database")
    payload = json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True, allow_nan=False)
    for target in targets:
        with NamedTemporaryFile(mode="w", encoding="utf-8", dir=output_dir, delete=False) as out:
            out.write(payload + "\n")
        Path(out.name).replace(target)
    return path


def run_capital_operation_shadow(
    *,
    db: Database | Path = DB_PATH,
    portfolio_id: str = "us",
    audit_dir: Path = DEFAULT_AUDIT_DIR,
    timestamp: datetime | str | None = None,
    operation_audits: Mapping[str, Mapping[str, Any]] | None = None,
    required_liquidity: float | None = None,
    margin_buffer: float | None = None,
    stress_loss: float | None = None,
    risk_limits: CapitalRiskLimits | None = None,
    output_dir: Path = DEFAULT_OUTPUT_DIR,
    max_source_age_seconds: int = DEFAULT_MAX_SOURCE_AGE_SECONDS,
) -> dict[str, Any]:
    """运行只读观察并只写JSON文件，不向账本写事件。 / Observe and write JSON only."""
    db_path = Path(db.db_path if isinstance(db, Database) else db)
    with closing(_ReadOnlySnapshot(db_path)) as snapshot:
        report = build_capital_operation_shadow_report(
            ledger=CapitalLedger(snapshot),
            portfolio_id=portfolio_id,
            audit_dir=audit_dir,
            timestamp=timestamp,
            operation_audits=operation_audits,
            required_liquidity=required_liquidity,
            margin_buffer=margin_buffer,
            stress_loss=stress_loss,
            risk_limits=risk_limits,
            max_source_age_seconds=max_source_age_seconds,
        )
    path = persist_report(report, output_dir, db_path=db_path)
    report["output_path"] = str(path)
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="Run a read-only capital-operation shadow observation.")
    parser.add_argument("--portfolio-id", default="us")
    parser.add_argument("--db-path", type=Path, default=DB_PATH)
    parser.add_argument("--audit-dir", type=Path, default=DEFAULT_AUDIT_DIR)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--required-liquidity", type=float, default=None)
    parser.add_argument("--margin-buffer", type=float, default=None)
    parser.add_argument("--stress-loss", type=float, default=None)
    parser.add_argument("--max-source-age-seconds", type=int, default=DEFAULT_MAX_SOURCE_AGE_SECONDS)
    args = parser.parse_args()
    report = run_capital_operation_shadow(
        db=args.db_path,
        audit_dir=args.audit_dir,
        portfolio_id=args.portfolio_id,
        output_dir=args.output_dir,
        required_liquidity=args.required_liquidity,
        margin_buffer=args.margin_buffer,
        stress_loss=args.stress_loss,
        max_source_age_seconds=args.max_source_age_seconds,
    )
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
