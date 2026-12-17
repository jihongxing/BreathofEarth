"""资本运营研究的确定性成本计算函数。

该模块只估算研究成本，不访问券商、不生成订单。
This module estimates research costs and never accesses a broker or creates orders.
"""

from __future__ import annotations

from dataclasses import dataclass
import math


def _finite_non_negative(name: str, value: float) -> float:
    number = float(value)
    if not math.isfinite(number) or number < 0:
        raise ValueError(f"{name} must be a finite non-negative number")
    return number


@dataclass(frozen=True)
class ExecutionCostModel:
    """按名义金额、价差和冲击假设估算执行成本。 / Estimate execution cost from notional, spread, and impact assumptions."""

    commission_rate: float = 0.0
    half_spread_bps: float = 0.0
    market_impact_bps: float = 0.0

    def __post_init__(self) -> None:
        for name in ("commission_rate", "half_spread_bps", "market_impact_bps"):
            _finite_non_negative(name, getattr(self, name))

    def estimate(self, notional: float) -> float:
        amount = _finite_non_negative("notional", notional)
        rate = self.commission_rate + (self.half_spread_bps + self.market_impact_bps) / 10_000
        return amount * rate


@dataclass(frozen=True)
class CapitalChargeModel:
    """估算已预留资本的机会成本和流动性成本。 / Estimate opportunity and liquidity cost of reserved capital."""

    annual_opportunity_rate: float
    annual_liquidity_rate: float = 0.0

    def __post_init__(self) -> None:
        for name in ("annual_opportunity_rate", "annual_liquidity_rate"):
            _finite_non_negative(name, getattr(self, name))

    def estimate(self, reserved_capital: float, days: int) -> float:
        amount = _finite_non_negative("reserved_capital", reserved_capital)
        if isinstance(days, bool) or int(days) != days or days < 0:
            raise ValueError("days must be a non-negative integer")
        return amount * (self.annual_opportunity_rate + self.annual_liquidity_rate) * int(days) / 365
