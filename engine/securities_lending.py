"""证券出借的增量损益与证据校验。 / Incremental securities-lending P&L and evidence validation."""

from __future__ import annotations

import json
import math
from datetime import datetime, timezone
from typing import Any, Mapping

from engine.capital_pnl import PnlInput, calculate_economic_pnl
from engine.strategy_registry import get_capital_operation


SOURCES = ("position", "borrow_quote", "borrower", "price", "collateral", "recall")
REQUIRED_TEXT_FIELDS = (
    "portfolio_id", "lot_id", "security_id", "currency", "price_security_id",
    "borrow_quote_security_id", "borrower_id", "lending_agent_id", "borrower_fee_rate_unit",
    "collateral_asset_id", "collateral_ref", "recall_ref", "recall_status",
    *(f"{name}_source" for name in SOURCES),
)
REQUIRED_DATE_FIELDS = tuple(f"{name}_as_of" for name in SOURCES)
REQUIRED_NUMBER_FIELDS = (
    "owned_quantity", "lent_quantity", "security_price", "borrower_fee_rate_bps",
    "lender_share_pct", "agent_fee_pct", "accrual_days", "collateral_market_value",
    "collateral_haircut_pct", "required_collateral_ratio_pct", "recall_notice_days",
    "tax_rate_pct", "capital_charge", "execution_cost", "broker_cost", "failure_cost",
)
REQUIRED_FLAGS = ("reinvest_collateral", "income_settled", "costs_settled", "recallable")


def _utc(value: Any, name: str) -> datetime:
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if not isinstance(value, datetime) or value.utcoffset() is None:
        raise ValueError(f"{name} requires a timestamp with UTC offset")
    return value.astimezone(timezone.utc)


def _iso(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


def _number(name: str, value: Any) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ValueError(f"{name} requires a finite number")
    return float(value)


def _validate_terms(row: Mapping[str, Any]) -> None:
    for key in REQUIRED_FLAGS:
        if type(row[key]) is not bool:
            raise ValueError(f"{key} must be true or false")
    for key in REQUIRED_NUMBER_FIELDS:
        if _number(key, row[key]) < 0:
            raise ValueError(f"{key} must be non-negative")
    for key in ("owned_quantity", "lent_quantity", "security_price", "collateral_market_value", "accrual_days"):
        if row[key] == 0:
            raise ValueError(f"{key} must be positive")
    for key in ("accrual_days", "recall_notice_days"):
        if not float(row[key]).is_integer():
            raise ValueError(f"{key} must be a whole number of days")
    if row["currency"] != "USD":
        raise ValueError("only USD evidence is supported")
    if row["price_source"] != "yahoo_adj_close_clean":
        raise ValueError("price_source must be yahoo_adj_close_clean")
    if row["price_security_id"] != row["security_id"] or row["borrow_quote_security_id"] != row["security_id"]:
        raise ValueError("security_id must match both the price and the borrow quote")
    if row["lent_quantity"] > row["owned_quantity"]:
        raise ValueError("lent_quantity exceeds owned_quantity")
    if row["borrower_fee_rate_unit"] != "annualized_bps":
        raise ValueError("borrower_fee_rate_unit must be annualized_bps")
    if max(row["lender_share_pct"], row["agent_fee_pct"]) > 100 or not math.isclose(
        row["lender_share_pct"] + row["agent_fee_pct"], 100, rel_tol=0, abs_tol=1e-9
    ):
        raise ValueError("lender and agent shares must sum to 100 percent")
    if row["collateral_haircut_pct"] >= 100 or row["required_collateral_ratio_pct"] < 100:
        raise ValueError("invalid collateral haircut or coverage requirement")
    if row["tax_rate_pct"] > 100:
        raise ValueError("tax_rate_pct exceeds 100")
    if row["recall_status"] not in {"NONE", "REQUESTED", "OVERDUE", "RETURNED"}:
        raise ValueError("unknown recall_status")
    if not row["reinvest_collateral"] and any(
        key in row for key in ("reinvestment_rate_bps", "reinvestment_as_of", "reinvestment_source")
    ):
        raise ValueError("reinvestment data conflicts with reinvest_collateral=false")


def audit_securities_lending(
    evidence: Mapping[str, Any] | None,
    *,
    report_as_of: datetime | str,
    max_staleness_days: int = 1,
    collateral_shock_bps: float = 1500,
    default_recovery_pct: float = 80,
    forced_liquidation_bps: float = 300,
) -> dict[str, Any]:
    """核对同一出借批次的来源和计息条件。 / Audit sourced evidence for one loan accrual."""
    report = {
        "strategy_id": get_capital_operation("securities_lending").strategy_id,
        "engine_type": "capital_operation", "status": "UNAVAILABLE", "admission_status": "NOT_APPROVED",
        "research_only": True, "readonly": True, "trading_disabled": True,
        "live_execution_allowed": False, "live_leverage_approved": False,
        "source": [], "source_metadata": {}, "as_of": None, "data_as_of": None,
        "economic_pnl": None, "settled_economic_pnl": None, "unrealized_pnl": None,
        "warnings": ["Research accrual only. Underlying market P&L stays in the asset-holding ledger."],
        "blockers": [],
    }

    def block(code: str, message: str, status: str = "FAIL_CLOSED") -> dict[str, Any]:
        return {**report, "status": status, "blockers": [{"code": code, "message": message}]}

    try:
        now = _utc(report_as_of, "report_as_of")
        report["as_of"] = _iso(now)
        if type(max_staleness_days) is not int or max_staleness_days < 0:
            raise ValueError("max_staleness_days must be a non-negative integer")
        if not isinstance(evidence, Mapping) or not evidence:
            return block("missing_lending_evidence", "No securities-lending evidence", "UNAVAILABLE")
        row = dict(evidence)
        for key in ("portfolio_id", "lot_id", "security_id", "currency"):
            if isinstance(row.get(key), str):
                report[key] = row[key]
        sources = SOURCES
        required = (*REQUIRED_TEXT_FIELDS, *REQUIRED_DATE_FIELDS, *REQUIRED_NUMBER_FIELDS, *REQUIRED_FLAGS)
        if row.get("reinvest_collateral") is True:
            sources = (*SOURCES, "reinvestment")
            required += ("reinvestment_rate_bps", "reinvestment_source", "reinvestment_as_of")
        missing = [key for key in required if row.get(key) is None]
        if missing:
            return block("missing_required_evidence", f"Missing fields: {', '.join(missing)}", "UNAVAILABLE")
        text_fields = REQUIRED_TEXT_FIELDS + (("reinvestment_source",) if row["reinvest_collateral"] is True else ())
        for key in text_fields:
            if not isinstance(row[key], str) or not row[key].strip() or row[key] != row[key].strip():
                raise ValueError(f"{key} must be non-empty text without surrounding whitespace")

        dates = {key: _utc(row[f"{key}_as_of"], f"{key}_as_of") for key in sources}
        oldest = min(dates.values())
        age = (now - oldest).total_seconds()
        report.update(
            source=sorted({row[f"{key}_source"] for key in sources}),
            source_metadata={
                key: {"source": row[f"{key}_source"], "as_of": _iso(value)} for key, value in dates.items()
            },
            data_as_of=_iso(oldest), data_age_seconds=age,
        )
        if max(dates.values()) > now:
            return block("future_lending_evidence", "Source timestamp is later than report_as_of")
        if age > max_staleness_days * 86400:
            return block("stale_lending_evidence", "Securities-lending evidence has expired", "UNAVAILABLE")
        _validate_terms(row)
        basis = row.get("day_count_basis", 360)
        if type(basis) is not int or basis not in (360, 365, 366):
            raise ValueError("day_count_basis must be 360, 365 or 366")

        exposure = row["lent_quantity"] * row["security_price"]
        effective = row["collateral_market_value"] * (1 - row["collateral_haircut_pct"] / 100)
        required_value = exposure * row["required_collateral_ratio_pct"] / 100
        if not (0 < effective < math.inf and 0 < required_value < math.inf and 0 < exposure < math.inf):
            raise ValueError("invalid collateral value or exposure")
        report.update(
            borrower_id=row["borrower_id"], lending_agent_id=row["lending_agent_id"],
            collateral_ref=row["collateral_ref"], recall_ref=row["recall_ref"],
            lent_quantity=row["lent_quantity"], owned_quantity=row["owned_quantity"],
            security_price=row["security_price"], tax_rate_pct=row["tax_rate_pct"],
            borrower_fee_rate_bps=row["borrower_fee_rate_bps"], borrower_fee_rate_unit=row["borrower_fee_rate_unit"],
            lender_share_pct=row["lender_share_pct"], agent_fee_pct=row["agent_fee_pct"],
            accrual_days=int(row["accrual_days"]), day_count_basis=basis, capital_used=exposure,
            collateral={
                "asset_id": row["collateral_asset_id"], "market_value": row["collateral_market_value"],
                "haircut_pct": row["collateral_haircut_pct"], "effective_value": effective,
                "required_ratio_pct": row["required_collateral_ratio_pct"],
                "required_value": required_value, "coverage_ratio": _number("coverage_ratio", effective / required_value),
                "reinvested": row["reinvest_collateral"], "available_as_free_cash": False,
            },
            recall={
                "status": row["recall_status"], "notice_days": int(row["recall_notice_days"]),
                "recallable": row["recallable"],
            },
        )
        if not row["recallable"] or row["recall_status"] != "NONE":
            return block("recall_restriction", "Recall terms or current recall status block further accrual")
        if effective < required_value:
            return block("collateral_coverage_breach", "Haircut-adjusted collateral is insufficient")

        fraction = row["accrual_days"] / basis
        borrower_fee = exposure * row["borrower_fee_rate_bps"] / 10_000 * fraction
        agent_fee = borrower_fee * row["agent_fee_pct"] / 100
        lender_income = borrower_fee * row["lender_share_pct"] / 100
        # 再投资利率已扣除返利和费用，允许亏损。 / Net reinvestment rates include rebates and fees and may be negative.
        net_rate = _number("reinvestment_rate_bps", row.get("reinvestment_rate_bps", 0))
        if row["reinvest_collateral"]:
            report["collateral"]["reinvestment_rate_bps"] = net_rate
        reinvestment_income = effective * net_rate / 10_000 * fraction
        gross_income = lender_income + reinvestment_income
        costs = {
            "execution_cost": row["execution_cost"], "funding_cost": 0.0, "broker_cost": row["broker_cost"],
            "borrow_fee": 0.0, "tax_cost": max(gross_income, 0) * row["tax_rate_pct"] / 100,
            "capital_charge": row["capital_charge"], "failure_cost": row["failure_cost"],
        }
        # 应计费用收入已赚取，结算只影响收款进度。 / Earned fees accrue independently of cash settlement.
        pnl = calculate_economic_pnl(PnlInput(
            gross_pnl=gross_income, realized_pnl=gross_income, unrealized_pnl=0,
            settled_gross_pnl=gross_income if row["income_settled"] else 0,
            settled_costs=sum(costs.values()) if row["costs_settled"] else 0, **costs,
        ))
        stress = _stress_collateral(
            exposure, effective, required_value, lender_income / row["accrual_days"], row["recall_notice_days"],
            collateral_shock_bps, default_recovery_pct, forced_liquidation_bps,
        )
        result = {
            **report, "status": "PASS", "gross_borrower_fee": borrower_fee, "agent_fee_share": agent_fee,
            "lender_gross_income": lender_income, "collateral_reinvestment_income": reinvestment_income,
            "income_settled": row["income_settled"], "costs_settled": row["costs_settled"],
            "stress": stress, **pnl.to_dict(), **costs,
        }
        json.dumps(result, allow_nan=False)
        return result
    except (TypeError, ValueError, OverflowError) as exc:
        return block("invalid_lending_evidence", str(exc))


def _stress_collateral(
    exposure: float, effective: float, required: float, daily_fee: float, notice_days: int,
    shock_bps: float, recovery_pct: float, liquidation_bps: float,
) -> dict[str, Any]:
    """压力损失仅用于研究，不计入账务。 / Stress losses are hypothetical and do not enter the ledger."""
    if not 0 <= _number("collateral_shock_bps", shock_bps) <= 10_000:
        raise ValueError("invalid collateral_shock_bps")
    if not 0 <= _number("default_recovery_pct", recovery_pct) <= 100:
        raise ValueError("invalid default_recovery_pct")
    if _number("forced_liquidation_bps", liquidation_bps) < 0:
        raise ValueError("invalid forced_liquidation_bps")
    shocked = effective * (1 - shock_bps / 10_000)
    shortfall = max(0, exposure - shocked * recovery_pct / 100)
    liquidation_cost = exposure * liquidation_bps / 10_000
    missed_income = daily_fee * notice_days
    return {
        "status": "HYPOTHETICAL_STRESS_ESTIMATE",
        "assumptions": {
            "collateral_shock_bps": shock_bps, "default_recovery_pct": recovery_pct,
            "forced_liquidation_bps": liquidation_bps, "recall_notice_days": notice_days,
        },
        "shocked_haircut_adjusted_collateral": shocked,
        "collateral_shortfall_after_stress": max(0, required - shocked),
        "estimated_default_principal_shortfall": shortfall,
        "forced_liquidation_cost": liquidation_cost,
        "recall_delay_lost_income": missed_income,
        "estimated_combined_loss": shortfall + liquidation_cost + missed_income,
    }
