"""运营损益按策略独立计算，资产持有引擎的持仓价格变动不计入此账。
Economic P&L is calculated per strategy and excludes asset-engine market moves.
"""

from __future__ import annotations

from dataclasses import dataclass
import math


_COST_FIELDS = (
    "execution_cost",
    "funding_cost",
    "broker_cost",
    "borrow_fee",
    "tax_cost",
    "capital_charge",
    "failure_cost",
)


def _finite(name: str, value: float) -> float:
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(f"{name} must be finite")
    return number


@dataclass(frozen=True)
class PnlInput:
    """单策略单核算期的金额，统一使用一种币种。 / Amounts for one strategy and period in a single currency."""

    gross_pnl: float
    realized_pnl: float
    unrealized_pnl: float
    settled_gross_pnl: float = 0.0
    execution_cost: float = 0.0
    funding_cost: float = 0.0
    broker_cost: float = 0.0
    borrow_fee: float = 0.0
    tax_cost: float = 0.0
    capital_charge: float = 0.0
    failure_cost: float = 0.0
    settled_costs: float | None = None


@dataclass(frozen=True)
class EconomicPnl:
    gross_pnl: float
    realized_pnl: float
    unrealized_pnl: float
    total_costs: float
    economic_pnl: float
    settled_gross_pnl: float
    settled_costs: float
    settled_economic_pnl: float
    realized_after_costs: float
    unrealized_after_costs: float

    def to_dict(self) -> dict[str, float]:
        return {
            "gross_pnl": self.gross_pnl,
            "realized_pnl": self.realized_pnl,
            "unrealized_pnl": self.unrealized_pnl,
            "total_costs": self.total_costs,
            "economic_pnl": self.economic_pnl,
            "settled_gross_pnl": self.settled_gross_pnl,
            "settled_costs": self.settled_costs,
            "settled_economic_pnl": self.settled_economic_pnl,
            "realized_after_costs": self.realized_after_costs,
            "unrealized_after_costs": self.unrealized_after_costs,
        }


def calculate_economic_pnl(values: PnlInput) -> EconomicPnl:
    """计算经济损益和已结算损益，并拒绝无效成本输入。 / Calculate economic and settled P&L, rejecting malformed costs.

    Costs are non-negative debits. `settled_costs` allows the caller to state
    which portion of period costs has settled. If omitted, no profit is treated
    as distributable solely from an accrued P&L calculation.
    """

    gross = _finite("gross_pnl", values.gross_pnl)
    realized = _finite("realized_pnl", values.realized_pnl)
    unrealized = _finite("unrealized_pnl", values.unrealized_pnl)
    settled_gross = _finite("settled_gross_pnl", values.settled_gross_pnl)
    costs = {}
    for field in _COST_FIELDS:
        value = _finite(field, getattr(values, field))
        if value < 0:
            raise ValueError(f"{field} must be non-negative")
        costs[field] = value
    total_costs = sum(costs.values())
    settled_costs = (
        total_costs if values.settled_costs is None
        else _finite("settled_costs", values.settled_costs)
    )
    if settled_costs < 0 or settled_costs > total_costs + 1e-9:
        raise ValueError("settled_costs must be between zero and total costs")

    # 按已实现与未实现损益绝对值比例分摊成本。 / Allocate costs pro rata across realized and unrealized P&L.
    gross_components = realized + unrealized
    if abs(gross_components - gross) > max(0.01, abs(gross) * 1e-6):
        raise ValueError("gross_pnl must equal realized_pnl + unrealized_pnl")
    component_abs = abs(realized) + abs(unrealized)
    realized_share = abs(realized) / component_abs if component_abs > 1e-12 else 0.0
    realized_costs = total_costs * realized_share

    return EconomicPnl(
        gross_pnl=gross,
        realized_pnl=realized,
        unrealized_pnl=unrealized,
        total_costs=total_costs,
        economic_pnl=gross - total_costs,
        settled_gross_pnl=settled_gross,
        settled_costs=settled_costs,
        settled_economic_pnl=settled_gross - settled_costs,
        realized_after_costs=realized - realized_costs,
        unrealized_after_costs=unrealized - (total_costs - realized_costs),
    )


def calculate_distributable_pnl(
    settled_economic_pnl: float,
    required_reserve: float,
    current_reserve: float,
) -> float:
    """只返回补足准备金后剩余的正向已结算利润。 / Return settled positive profit after reserve top-up."""

    settled = _finite("settled_economic_pnl", settled_economic_pnl)
    required = _finite("required_reserve", required_reserve)
    reserve = _finite("current_reserve", current_reserve)
    if required < 0 or reserve < 0:
        raise ValueError("reserve values must be non-negative")
    reserve_top_up = max(0.0, required - reserve)
    return max(0.0, settled - reserve_top_up)
