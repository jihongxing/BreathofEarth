"""在独立研究库计提出借损益。 / Accrue lending P&L in an isolated research ledger."""

from __future__ import annotations

import argparse
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
import json
import math
from pathlib import Path
import sqlite3
from tempfile import NamedTemporaryFile

from db.database import DB_PATH
from engine.operation_ledger import COSTS, OperationLedger
from engine.securities_lending import audit_securities_lending
from engine.securities_lending_evidence import canonical_json, digest, read_json, reservation_digest


DEFAULT_AUDIT_DIR = Path("backtest/output/operation_audits")
FILENAME = "latest_securities_lending_audit.json"


def _blocked(portfolio_id, report_as_of, code, message, status="FAIL_CLOSED"):
    report = audit_securities_lending(None, report_as_of=report_as_of)
    return {**report, "portfolio_id": portfolio_id, "status": status,
            "blockers": [{"code": code, "message": message}]}


def _events(report, observed, key):
    common = {name: report[name] for name in (
        "portfolio_id", "strategy_id", "lot_id", "currency", "borrower_id", "collateral_ref", "recall_ref",
    )}
    metadata = {name: report[name] for name in (
        "source_metadata", "evidence_digest", "reservation_digest", "lending_agent_id", "security_id",
        "accrual_start", "accrual_end", "gross_borrower_fee", "agent_fee_share", "borrower_fee_rate_bps",
    )}
    common.update(source="securities_lending_audit", source_as_of=report["data_as_of"],
                  as_of=observed.isoformat(), metadata=metadata, position_ref=report["security_id"])

    def entry(kind, amount, settled):
        return {**common, "idempotency_key": f"{key}:{kind}", "event_type": kind, "amount": amount,
                "settlement_status": "SETTLED" if settled else "PENDING"}

    # 出借收入已扣代理分成，不能再次扣费。 / Lender income already excludes the agent's share.
    yield entry("LENDING_INCOME", report["lender_gross_income"], report["income_settled"])
    if report["collateral_reinvestment_income"]:
        yield entry("REALIZED_PNL", report["collateral_reinvestment_income"], report["income_settled"])
    for kind, field in COSTS.items():
        if kind != "AGENT_SPLIT" and report[field]:
            yield entry(kind, -report[field], report["costs_settled"])


def _persist(db, report, observed):
    with db.transaction() as conn:
        conn.execute("BEGIN IMMEDIATE")
        report["reservation_digest"] = reservation_digest(conn, report)
        prior = conn.execute(
            """SELECT * FROM lending_accruals WHERE portfolio_id=? AND lot_id=? AND accrual_end=?""",
            (report["portfolio_id"], report["lot_id"], report["accrual_end"]),
        ).fetchone()
        ledger = OperationLedger(db)
        if prior:
            saved = json.loads(prior["report_json"])
            if (prior["report_digest"] != digest(saved) or prior["evidence_digest"] != report["evidence_digest"]
                    or saved["reservation_digest"] != report["reservation_digest"]
                    or _instant(saved["as_of"]) > _instant(report["as_of"])):
                raise ValueError("conflicting lending accrual")
            summary = ledger.summarize(
                report["portfolio_id"], report["strategy_id"], lot_id=report["lot_id"], conn=conn,
                period_start=report["accrual_end"], period_end=saved["as_of"],
            )
            if summary != saved["ledger_summary"]:
                raise ValueError("prior accrual no longer reconciles")
            return saved

        key = "lending:" + digest([report["portfolio_id"], report["lot_id"], report["accrual_end"]])
        events = list(_events(report, observed, key))
        ledger.record_events(events, conn=conn)
        mark = ledger.mark_pnl(
            report["portfolio_id"], report["strategy_id"], lot_id=report["lot_id"], conn=conn,
            period_start=report["accrual_end"], period_end=report["as_of"], idempotency_key=key,
        )
        amounts = ("gross_pnl", "realized_pnl", "unrealized_pnl", "economic_pnl", "settled_economic_pnl",
                   "settled_gross_pnl", "settled_costs", *set(COSTS.values()))
        if mark["event_count"] != len(events) or any(
            not math.isclose(mark[field], report[field], rel_tol=0, abs_tol=1e-8) for field in amounts
        ):
            raise ValueError("journal does not reconcile to lending evidence")
        report["ledger_mark_id"] = mark.pop("mark_id")
        mark.pop("idempotency_key")
        mark.pop("idempotent_replay")
        report["ledger_summary"] = mark
        conn.execute(
            """INSERT INTO lending_accruals
               (portfolio_id, lot_id, accrual_start, accrual_end, collateral_ref, evidence_digest,
                mark_id, report_digest, report_json)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (report["portfolio_id"], report["lot_id"], report["accrual_start"], report["accrual_end"],
             report["collateral_ref"], report["evidence_digest"], report["ledger_mark_id"],
             digest(report), canonical_json(report)),
        )
    return report


def _instant(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _research_path(path):
    path = Path(path).resolve(strict=True)
    if not path.is_file() or path == DB_PATH.resolve() or (DB_PATH.exists() and path.samefile(DB_PATH)):
        raise ValueError("an independent research database is required")
    return path


class _ResearchLedger:
    """只打开已有研究库，避免导入时自动迁移其他业务表。 / Open an existing ledger without running migrations."""

    def __init__(self, path):
        self.db_path = _research_path(path)

    @contextmanager
    def transaction(self):
        with closing(sqlite3.connect(self.db_path.as_uri() + "?mode=rw", uri=True)) as conn:
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA foreign_keys=ON")
            with conn:
                yield conn


def record_lending_audit(db, evidence, *, portfolio_id, report_as_of):
    """原子写入事件、损益快照和区间凭据。 / Atomically record events, mark and period receipt."""
    report = audit_securities_lending(evidence, report_as_of=report_as_of)
    if report["status"] != "PASS":
        return {**report, "portfolio_id": portfolio_id}
    try:
        _research_path(db.db_path)
        if report["portfolio_id"] != portfolio_id:
            raise ValueError("portfolio_id mismatch")
        observed = max(_instant(item["as_of"]) for item in report["source_metadata"].values())
        end = observed.date()
        if evidence.get("accrual_end") != end.isoformat():
            raise ValueError("accrual_end must match the latest UTC evidence date")
        start = end - timedelta(days=report["accrual_days"] - 1)
        report.update(accrual_start=start.isoformat(), accrual_end=end.isoformat(), evidence_digest=digest(evidence))
        return _persist(db, report, observed)
    except (ValueError, KeyError, TypeError, OverflowError, OSError, sqlite3.Error) as exc:
        return _blocked(portfolio_id, report_as_of, "lending_ledger_conflict", str(exc))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db-path", type=Path, required=True)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--portfolio-id", required=True)
    parser.add_argument("--as-of", default=datetime.now(timezone.utc).isoformat())
    parser.add_argument("--audit-dir", type=Path, default=DEFAULT_AUDIT_DIR)
    args = parser.parse_args(argv)
    path = args.audit_dir / FILENAME
    if path.resolve() in (args.db_path.resolve(), args.input.resolve(), DB_PATH.resolve()):
        parser.error("output must be separate from input and database")
    try:
        evidence = read_json(args.input)
        if not isinstance(evidence, dict):
            raise ValueError("expected one lending evidence object")
        db = _ResearchLedger(args.db_path)
        report = record_lending_audit(db, evidence, portfolio_id=args.portfolio_id, report_as_of=args.as_of)
    except (OSError, sqlite3.Error, ValueError, RecursionError) as exc:
        status = "UNAVAILABLE" if isinstance(exc, FileNotFoundError) else "FAIL_CLOSED"
        report = _blocked(args.portfolio_id, args.as_of, "lending_input_error", str(exc), status)
    args.audit_dir.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(mode="w", encoding="utf-8", dir=args.audit_dir, delete=False) as out:
        out.write(canonical_json(report))
    Path(out.name).replace(path)
    print(json.dumps({"status": report["status"], "blockers": report["blockers"], "path": str(path)}))
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
