"""资本运营逐期研究审计 / Periodic research audit for capital operations.

此模块只接受明确给定的研究数据，不读取账户或生成交易。
This module consumes explicit research inputs and never reads accounts or creates trades.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
import math
from typing import Any

import pandas as pd

from engine.capital_pnl import PnlInput, calculate_economic_pnl
from engine.strategy_registry import get_capital_operation


REQUIRED_COLUMNS = (
    "as_of",
    "source",
    "capital",
    "gross_pnl",
    "realized_pnl",
    "unrealized_pnl",
    "settled_gross_pnl",
    "execution_cost",
    "funding_cost",
    "broker_cost",
    "borrow_fee",
    "tax_cost",
    "capital_charge",
    "failure_cost",
    "settled_costs",
)


@dataclass(frozen=True)
class OperationStressScenario:
    """研究用线性冲击参数 / Linear stress assumptions for research only."""

    name: str
    adverse_mark_bps: float = 0.0
    capital_haircut_bps: float = 0.0
    forced_liquidation_bps: float = 0.0
    funding_spread_bps: float = 0.0

    def __post_init__(self) -> None:
        if not self.name.strip():
            raise ValueError("stress scenario name is required")
        for field_name in (
            "adverse_mark_bps",
            "capital_haircut_bps",
            "forced_liquidation_bps",
            "funding_spread_bps",
        ):
            value = float(getattr(self, field_name))
            if not math.isfinite(value) or value < 0:
                raise ValueError(f"{field_name} must be finite and non-negative")


def default_stress_scenarios() -> tuple[OperationStressScenario, ...]:
    """返回明确标注为假设的保守压力参数。 / Return conservative, explicitly hypothetical stress assumptions."""
    return (
        OperationStressScenario(
            name="moderate_liquidity_stress",
            adverse_mark_bps=300,
            capital_haircut_bps=500,
            forced_liquidation_bps=100,
            funding_spread_bps=200,
        ),
        OperationStressScenario(
            name="severe_liquidity_stress",
            adverse_mark_bps=1000,
            capital_haircut_bps=1500,
            forced_liquidation_bps=500,
            funding_spread_bps=500,
        ),
    )


def run_capital_operation_audit(
    strategy_id: str,
    periods: pd.DataFrame,
    *,
    initial_capital: float,
    report_as_of: str | date,
    max_staleness_days: int = 3,
    stress_scenarios: tuple[OperationStressScenario, ...] | None = None,
) -> dict[str, Any]:
    """审计逐期运营损益并返回失败关闭的 JSON 结果。

    每一行代表一个非重叠核算期，费用和已结算金额必须逐项提供。
    Each row is a non-overlapping period with explicit costs and settlement.
    """
    try:
        definition = get_capital_operation(strategy_id)
    except KeyError as exc:
        return _blocked("FAIL_CLOSED", "unknown_strategy", str(exc), strategy_id)

    if not isinstance(periods, pd.DataFrame) or periods.empty:
        return _blocked("UNAVAILABLE", "missing_period_data", "period data is empty", strategy_id)
    missing = [column for column in REQUIRED_COLUMNS if column not in periods.columns]
    if missing:
        return _blocked(
            "UNAVAILABLE",
            "missing_required_columns",
            f"missing required columns: {', '.join(missing)}",
            strategy_id,
            details={"missing_columns": missing},
        )
    if isinstance(max_staleness_days, bool) or max_staleness_days < 0:
        return _blocked("FAIL_CLOSED", "invalid_staleness_limit", "max_staleness_days must be non-negative", strategy_id)

    try:
        as_of = _parse_date(report_as_of, "report_as_of")
        initial = _finite_positive("initial_capital", initial_capital)
        frame = periods.loc[:, REQUIRED_COLUMNS].copy()
        frame["as_of"] = frame["as_of"].map(lambda value: _parse_date(value, "as_of"))
        if (frame["as_of"].map(lambda item: item > as_of)).any():
            raise ValueError("period as_of cannot be later than report_as_of")
        if frame["as_of"].duplicated().any():
            raise ValueError("period as_of values must be unique")
        frame = frame.sort_values("as_of", kind="stable").reset_index(drop=True)

        sources = frame["source"].map(lambda item: "" if pd.isna(item) else str(item).strip())
        if sources.eq("").any():
            raise ValueError("every period requires a non-empty source")

        stale_days = (as_of - frame["as_of"].iloc[-1]).days
        if stale_days > max_staleness_days:
            return _blocked(
                "UNAVAILABLE",
                "stale_research_data",
                f"latest period is {stale_days} days old",
                strategy_id,
                details={"latest_as_of": frame["as_of"].iloc[-1].isoformat(), "stale_days": stale_days},
            )

        numeric_columns = [column for column in REQUIRED_COLUMNS if column not in {"as_of", "source"}]
        for column in numeric_columns:
            frame[column] = pd.to_numeric(frame[column], errors="raise")
            if not frame[column].map(math.isfinite).all():
                raise ValueError(f"{column} contains a non-finite value")
        if (frame["capital"] <= 0).any():
            raise ValueError("capital must be positive in every period")
        if not frame["capital"].map(
            lambda value: math.isclose(float(value), initial, rel_tol=1e-9, abs_tol=0.01)
        ).all():
            raise ValueError("capital changes require an explicit capital-flow ledger and are unsupported in this audit")

        scenarios = stress_scenarios or default_stress_scenarios()
        scenario_by_name = {scenario.name: scenario for scenario in scenarios}
        if len(scenario_by_name) != len(scenarios):
            raise ValueError("stress scenario names must be unique")
        stress_results = _stress_results(frame, scenarios)
        rows: list[dict[str, Any]] = []
        for record in frame.to_dict(orient="records"):
            pnl = calculate_economic_pnl(
                PnlInput(
                    gross_pnl=record["gross_pnl"],
                    realized_pnl=record["realized_pnl"],
                    unrealized_pnl=record["unrealized_pnl"],
                    settled_gross_pnl=record["settled_gross_pnl"],
                    execution_cost=record["execution_cost"],
                    funding_cost=record["funding_cost"],
                    broker_cost=record["broker_cost"],
                    borrow_fee=record["borrow_fee"],
                    tax_cost=record["tax_cost"],
                    capital_charge=record["capital_charge"],
                    failure_cost=record["failure_cost"],
                    settled_costs=record["settled_costs"],
                )
            )
            rows.append(
                {
                    "as_of": record["as_of"].isoformat(),
                    "source": str(record["source"]).strip(),
                    "capital": float(record["capital"]),
                    **pnl.to_dict(),
                }
            )

        economic = pd.Series([row["economic_pnl"] for row in rows], dtype=float)
        nav = initial + economic.cumsum()
        if (nav <= 0).any():
            raise ValueError("research NAV becomes non-positive")
        nav_path = pd.concat([pd.Series([initial], dtype=float), nav], ignore_index=True)
        drawdown = (nav_path - nav_path.cummax()) / nav_path.cummax()
        start_day = frame["as_of"].iloc[0]
        end_day = frame["as_of"].iloc[-1]
        years = max((end_day - start_day).days / 365.25, 1 / 365.25)
        cagr = float((float(nav.iloc[-1]) / initial) ** (1 / years) - 1)
        settled_profit = sum(row["settled_economic_pnl"] for row in rows)
        final_stress = {
            name: {
                "worst_period_loss": min(values) if values else None,
                "max_capital_at_risk": float(frame["capital"].max()),
                "assumptions_bps": {
                    "adverse_mark": scenario_by_name[name].adverse_mark_bps,
                    "capital_haircut": scenario_by_name[name].capital_haircut_bps,
                    "forced_liquidation": scenario_by_name[name].forced_liquidation_bps,
                    "funding_spread": scenario_by_name[name].funding_spread_bps,
                },
                "status": "STRESS_ESTIMATE",
            }
            for name, values in stress_results.items()
        }

        return {
            "strategy_id": definition.strategy_id,
            "engine_type": "capital_operation",
            "status": "PASS",
            "admission_status": "NOT_APPROVED",
            "research_only": True,
            "live_execution_allowed": False,
            "trading_disabled": True,
            "source": sorted(set(row["source"] for row in rows)),
            "as_of": as_of.isoformat(),
            "data_as_of": rows[-1]["as_of"],
            "data_age_days": stale_days,
            "period_count": len(rows),
            "initial_capital": initial,
            "ending_nav": float(nav.iloc[-1]),
            "economic_pnl": float(economic.sum()),
            "settled_economic_pnl": float(settled_profit),
            "unrealized_pnl": float(sum(row["unrealized_pnl"] for row in rows)),
            "cagr": cagr,
            "mdd": float(drawdown.min()),
            "periods": rows,
            "stress_scenarios": final_stress,
            "warnings": [
                "research scenario only; input estimates are not broker statements",
                "no live execution, leverage, or strategy admission is authorized",
            ],
            "blockers": [],
        }
    except (TypeError, ValueError, OverflowError) as exc:
        return _blocked("FAIL_CLOSED", "invalid_research_input", str(exc), strategy_id)


def _stress_results(
    frame: pd.DataFrame,
    scenarios: tuple[OperationStressScenario, ...],
) -> dict[str, list[float]]:
    results: dict[str, list[float]] = {}
    for scenario in scenarios:
        losses = []
        for row in frame.to_dict(orient="records"):
            capital = float(row["capital"])
            # 独立叠加冲击，不假设存在有利对冲。 / Add independent shocks without assuming favorable hedging.
            loss = capital * (
                scenario.adverse_mark_bps
                + scenario.capital_haircut_bps
                + scenario.forced_liquidation_bps
                + scenario.funding_spread_bps
            ) / 10_000
            losses.append(-loss)
        results[scenario.name] = losses
    return results


def _blocked(
    status: str,
    code: str,
    message: str,
    strategy_id: str,
    *,
    details: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "strategy_id": strategy_id,
        "engine_type": "capital_operation",
        "status": status,
        "admission_status": "NOT_APPROVED",
        "research_only": True,
        "live_execution_allowed": False,
        "trading_disabled": True,
        "source": [],
        "as_of": None,
        "data_as_of": None,
        "period_count": 0,
        "warnings": [],
        "blockers": [{"code": code, "message": message, "details": details or {}}],
    }


def _finite_positive(name: str, value: Any) -> float:
    number = float(value)
    if not math.isfinite(number) or number <= 0:
        raise ValueError(f"{name} must be finite and positive")
    return number


def _parse_date(value: Any, name: str) -> date:
    try:
        parsed = pd.Timestamp(value)
    except Exception as exc:
        raise ValueError(f"{name} is not a valid date") from exc
    if pd.isna(parsed):
        raise ValueError(f"{name} is required")
    return parsed.date()
