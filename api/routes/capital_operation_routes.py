"""资本运营影子报告只读接口。 / Read-only API for capital-operation shadow reports."""

from __future__ import annotations

import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Depends

from api.deps import get_current_user
from engine.securities_lending_evidence import read_json


router = APIRouter(prefix="/api", tags=["capital-operations"])
DEFAULT_SHADOW_DIR = Path(os.environ.get("XIRANG_SHADOW_AUDIT_DIR", "data/shadow"))
DEFAULT_STALE_AFTER_HOURS = 24


def build_capital_operation_payload(
    portfolio_id: str,
    *,
    shadow_dir: Path | None = None,
    now: datetime | None = None,
    stale_after_hours: int = DEFAULT_STALE_AFTER_HOURS,
) -> dict[str, Any]:
    """读取最新影子文件并强制只读状态。 / Load the latest report and enforce read-only flags."""
    path = (shadow_dir or DEFAULT_SHADOW_DIR) / "latest_capital_operation_shadow.json"
    if not path.exists():
        return _missing_payload(portfolio_id, path, "missing")
    try:
        report = read_json(path)
    except (OSError, ValueError, RecursionError) as exc:
        return _missing_payload(portfolio_id, path, f"invalid report: {exc}")
    if not isinstance(report, dict):
        return _missing_payload(portfolio_id, path, "invalid report shape")
    if str(report.get("portfolio_id") or "") != portfolio_id:
        return _missing_payload(portfolio_id, path, "portfolio_id mismatch")
    required_shapes = {
        "capital_summary": dict,
        "capital_lots": list,
        "risk_assessment": dict,
        "strategies": dict,
    }
    malformed = [
        field
        for field, expected_type in required_shapes.items()
        if not isinstance(report.get(field), expected_type)
    ]
    if not isinstance(report.get("source"), str) or not report.get("source", "").strip():
        malformed.append("source")
    if malformed:
        return _missing_payload(portfolio_id, path, f"invalid report fields: {', '.join(malformed)}")

    warnings = list(report.get("warnings") or []) if isinstance(report.get("warnings"), list) else []
    observed = _parse_timestamp(report.get("timestamp") or report.get("as_of"))
    stale = observed is None
    age_hours = None
    if observed is not None:
        current = now or datetime.now(timezone.utc)
        if current.tzinfo is None:
            current = current.replace(tzinfo=timezone.utc)
        age_hours = (current.astimezone(timezone.utc) - observed).total_seconds() / 3600
        stale = age_hours < 0 or age_hours > stale_after_hours
    if stale:
        warnings.append("capital operation shadow report is missing, invalid, future-dated, or stale")

    status = str(report.get("status") or "UNAVAILABLE").upper()
    if stale and status not in {"MISSING", "UNAVAILABLE"}:
        status = "STALE" if age_hours is not None and age_hours >= 0 else "UNAVAILABLE"
    elif status not in {"OBSERVED", "ATTENTION", "UNAVAILABLE", "FAIL_CLOSED", "STALE", "MISSING"}:
        status = "UNAVAILABLE"
        warnings.append("capital operation shadow report has an unsupported status")

    # 资本和出借证据可能早于报告过期。 / Lending and capital evidence can expire before the file.
    lending = report["strategies"].get("securities_lending")
    if lending is not None:
        if not isinstance(lending, dict):
            return _missing_payload(portfolio_id, path, "invalid securities lending entry")
        flags = {"readonly": True, "research_only": True, "trading_disabled": True,
                 "live_execution_allowed": False, "live_leverage_approved": False}
        if lending.get("status") == "PASS":
            valid = (not stale and lending.get("portfolio_id") == portfolio_id
                     and lending.get("strategy_id") == "securities_lending"
                     and lending.get("admission_status") == "NOT_APPROVED"
                     and all(lending.get(key) is value for key, value in flags.items())
                     and _fresh_lending(report, lending, observed, age_hours, stale_after_hours))
            if not valid:
                warnings.append("securities lending evidence is invalid or stale")
                lending = {"strategy_id": "securities_lending", "status": "UNAVAILABLE",
                           "blockers": [{"code": "invalid_lending_snapshot",
                                         "message": "Fresh verified lending evidence required"}]}
        if lending.get("status") != "PASS":
            if status == "OBSERVED":
                status = "ATTENTION"
            report["requires_attention"] = True
            lending = {key: lending.get(key) for key in ("strategy_id", "status", "blockers", "warnings")}
            lending.update(economic_pnl=None, settled_economic_pnl=None, unrealized_pnl=None)
        report["strategies"]["securities_lending"] = {**lending, **flags, "admission_status": "NOT_APPROVED"}

    normalized = dict(report)
    normalized.update(
        {
            "status": status,
            "readonly": True,
            "dry_run": True,
            "trading_disabled": True,
            "live_execution_allowed": False,
            "live_leverage_approved": False,
            "human_review_required": True,
            "admission_status": "NOT_APPROVED",
            "stale_report": stale,
            "age_hours": round(age_hours, 3) if age_hours is not None else None,
            "source_path": str(path),
            "warnings": warnings,
        }
    )
    if stale:
        normalized["requires_attention"] = True
    return {
        "portfolio_id": portfolio_id,
        "status": status,
        "requires_attention": bool(normalized.get("requires_attention", status != "OBSERVED")),
        "readonly": True,
        "trading_disabled": True,
        "live_execution_allowed": False,
        "live_leverage_approved": False,
        "human_review_required": True,
        "stale_report": stale,
        "age_hours": normalized["age_hours"],
        "warnings": warnings,
        "capital_operation_shadow": normalized,
    }


def _fresh_lending(report, lending, observed, age_hours, stale_after_hours):
    try:
        capital = report["capital_summary"]["source_age"]
        limit = min(capital["max_source_age_seconds"], stale_after_hours * 3600, 86400)
        oldest = _parse_timestamp(lending["data_as_of"])
        generated = _parse_timestamp(lending["as_of"])
        elapsed = age_hours * 3600
        summary = lending["ledger_summary"]
        return (
            oldest <= generated <= observed
            and 0 <= capital["oldest_age_seconds"] <= limit - elapsed
            and (observed - oldest).total_seconds() <= limit - elapsed
            and summary["lot_id"] == lending["lot_id"]
            and summary["portfolio_id"] == lending["portfolio_id"]
            and summary["strategy_id"] == "securities_lending"
            and all(type(lending[k]) in (int, float) and abs(summary[k] - lending[k]) <= 1e-8
                    for k in ("economic_pnl", "settled_economic_pnl", "unrealized_pnl"))
        )
    except (ValueError, KeyError, TypeError, OverflowError):
        return False


def _missing_payload(portfolio_id: str, path: Path, reason: str) -> dict[str, Any]:
    status = "MISSING" if reason == "missing" else "UNAVAILABLE"
    report = {
        "portfolio_id": portfolio_id,
        "status": status,
        "timestamp": None,
        "as_of": None,
        "readonly": True,
        "dry_run": True,
        "trading_disabled": True,
        "live_execution_allowed": False,
        "live_leverage_approved": False,
        "human_review_required": True,
        "admission_status": "NOT_APPROVED",
        "capital_summary": None,
        "capital_lots": [],
        "risk_assessment": {"status": status, "blockers": [], "warnings": []},
        "strategies": {},
        "warnings": [f"capital operation shadow report unavailable: {reason}"],
        "source_path": str(path),
        "stale_report": False,
        "age_hours": None,
        "requires_attention": True,
    }
    return {
        "portfolio_id": portfolio_id,
        "status": status,
        "requires_attention": True,
        "readonly": True,
        "trading_disabled": True,
        "live_execution_allowed": False,
        "live_leverage_approved": False,
        "human_review_required": True,
        "stale_report": False,
        "age_hours": None,
        "warnings": report["warnings"],
        "capital_operation_shadow": report,
    }


def _parse_timestamp(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


@router.get("/capital-operations/{portfolio_id}")
async def get_capital_operation_shadow(
    portfolio_id: str,
    user: dict = Depends(get_current_user),
):
    """返回资本运营影子观察，只读且不创建或修改资本账本。 / Return read-only capital-operation observations."""
    return build_capital_operation_payload(portfolio_id)
