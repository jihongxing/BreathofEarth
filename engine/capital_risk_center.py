"""资本运营策略的资本和风险暴露检查，缺少关键证据时失败关闭。

该模块只评估快照，不产生交易动作或更改资本账本。
This module evaluates snapshots and never creates trades or changes the ledger.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
import math
from typing import Any, Mapping


RISK_STATUSES = frozenset({"OK", "WARNING", "FAIL_CLOSED", "UNAVAILABLE"})


def _number(name: str, value: Any, *, allow_negative: bool = False) -> float:
    try:
        number = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be numeric") from exc
    if not math.isfinite(number) or (not allow_negative and number < 0):
        raise ValueError(f"{name} must be finite and non-negative")
    return number


@dataclass(frozen=True)
class CapitalRiskLimits:
    max_encumbered_ratio: float = 0.80
    min_margin_buffer: float = 0.0
    max_stress_loss: float = 0.0
    min_liquidity_coverage: float = 1.0
    max_notional_by_strategy: Mapping[str, float] = field(default_factory=dict)
    max_exposure_by_factor: Mapping[str, float] = field(default_factory=dict)

    def __post_init__(self) -> None:
        ratio = _number("max_encumbered_ratio", self.max_encumbered_ratio)
        coverage = _number("min_liquidity_coverage", self.min_liquidity_coverage)
        if ratio > 1:
            raise ValueError("max_encumbered_ratio cannot exceed 1")
        if coverage < 1:
            raise ValueError("min_liquidity_coverage must be at least 1")
        _number("min_margin_buffer", self.min_margin_buffer)
        _number("max_stress_loss", self.max_stress_loss)
        for key, value in self.max_notional_by_strategy.items():
            _number(f"max_notional_by_strategy.{key}", value)
        for key, value in self.max_exposure_by_factor.items():
            _number(f"max_exposure_by_factor.{key}", value)


@dataclass(frozen=True)
class CapitalRiskSnapshot:
    capital_lots: tuple[Mapping[str, Any], ...]
    required_liquidity: float | None
    margin_buffer: float | None
    stress_loss: float | None
    strategy_notionals: Mapping[str, float] = field(default_factory=dict)
    factor_exposures: Mapping[str, float] = field(default_factory=dict)
    observed_at: str | None = None
    data_status: str = "OK"
    warnings: tuple[str, ...] = ()


@dataclass(frozen=True)
class RiskBlocker:
    code: str
    message: str
    details: Mapping[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {"code": self.code, "message": self.message, "details": dict(self.details)}


@dataclass(frozen=True)
class CapitalRiskAssessment:
    status: str
    free_cash: float | None
    allocated_capital: float | None
    encumbered_capital: float | None
    frozen_capital: float | None
    encumbered_ratio: float | None
    liquidity_coverage: float | None
    blockers: tuple[RiskBlocker, ...] = ()
    warnings: tuple[str, ...] = ()
    as_of: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "free_cash": self.free_cash,
            "allocated_capital": self.allocated_capital,
            "encumbered_capital": self.encumbered_capital,
            "frozen_capital": self.frozen_capital,
            "encumbered_ratio": self.encumbered_ratio,
            "liquidity_coverage": self.liquidity_coverage,
            "blockers": [item.to_dict() for item in self.blockers],
            "warnings": list(self.warnings),
            "as_of": self.as_of,
        }


def evaluate_capital_risk(
    snapshot: CapitalRiskSnapshot,
    limits: CapitalRiskLimits,
    *,
    max_age_seconds: int | None = None,
    now: datetime | None = None,
) -> CapitalRiskAssessment:
    """汇总标准化资本lot并评估硬性风险限额。 / Aggregate normalized capital-lot rows and evaluate hard risk limits.

    FREE is the only status treated as available cash. SETTLED amounts remain
    unavailable until a ledger implementation explicitly emits them as FREE.
    Each child row may include `source_lot_id` and `source_lot_amount` so the
    assessment can verify reservations against their parent lot.
    """

    blockers: list[RiskBlocker] = []
    warnings = list(snapshot.warnings)
    normalized_data_status = str(snapshot.data_status).upper()
    unavailable = normalized_data_status in {"UNAVAILABLE", "PARTIAL", "MISSING", "STALE"}
    if normalized_data_status == "WARNING":
        warnings.append("capital snapshot reports WARNING")
    elif normalized_data_status == "FAIL_CLOSED":
        blockers.append(RiskBlocker("capital_data_fail_closed", "capital snapshot is explicitly fail-closed"))
    elif normalized_data_status != "OK":
        blockers.append(RiskBlocker("capital_data_not_ok", f"capital data status is {snapshot.data_status}"))
        unavailable = True
    if snapshot.required_liquidity is None or snapshot.margin_buffer is None or snapshot.stress_loss is None:
        blockers.append(RiskBlocker("missing_risk_inputs", "required liquidity, margin buffer, or stress loss is missing"))
        unavailable = True
    if max_age_seconds is not None:
        if max_age_seconds < 0 or not snapshot.observed_at:
            blockers.append(RiskBlocker("missing_as_of", "freshness check requires observed_at and non-negative max_age_seconds"))
            unavailable = True
        else:
            try:
                observed = _parse_datetime(snapshot.observed_at)
                current = now or datetime.now(timezone.utc)
                age = (current - observed).total_seconds()
                if age < 0:
                    blockers.append(RiskBlocker("future_as_of", "risk snapshot timestamp is in the future", {"age_seconds": age}))
                    unavailable = True
                elif age > max_age_seconds:
                    blockers.append(RiskBlocker("stale_risk_snapshot", "risk snapshot is stale", {"age_seconds": age, "max_age_seconds": max_age_seconds}))
                    unavailable = True
            except (TypeError, ValueError) as exc:
                blockers.append(RiskBlocker("invalid_as_of", "risk snapshot timestamp cannot be parsed", {"error": str(exc)}))
                unavailable = True

    totals: dict[str, float] = {"FREE": 0.0, "ALLOCATED": 0.0, "ENCUMBERED": 0.0, "SETTLED": 0.0, "FROZEN": 0.0}
    parent_totals: dict[str, float] = {}
    parent_amounts: dict[str, float] = {}
    seen_row_ids: set[str] = set()
    currencies: set[str] = set()
    free_cash = 0.0
    for index, lot in enumerate(snapshot.capital_lots):
        lot_id = str(lot.get("lot_id") or "")
        if not lot_id:
            blockers.append(RiskBlocker("missing_capital_lot_id", "capital lot row id is missing", {"row": index}))
            unavailable = True
            continue
        if lot_id in seen_row_ids:
            blockers.append(RiskBlocker("duplicate_capital_lot_id", "capital lot row id is duplicated", {"row": index, "lot_id": lot_id}))
            continue
        seen_row_ids.add(lot_id)
        required_fields = {"amount", "currency", "status", "owner_strategy_id", "collateralized_by", "as_of", "allocation_eligible"}
        missing_fields = sorted(field_name for field_name in required_fields if field_name not in lot)
        if missing_fields:
            blockers.append(RiskBlocker("missing_capital_lot_fields", "capital lot row is missing required fields", {"lot_id": lot_id, "fields": missing_fields}))
            unavailable = True
        status = str(lot.get("status") or "").upper()
        if status not in totals:
            blockers.append(RiskBlocker("invalid_capital_status", "capital lot has an unsupported status", {"lot_id": lot_id, "status": status}))
            continue
        if status in {"ALLOCATED", "ENCUMBERED"} and not lot.get("owner_strategy_id"):
            blockers.append(RiskBlocker("missing_capital_owner", "allocated or encumbered capital requires an owner strategy", {"lot_id": lot_id, "status": status}))
            unavailable = True
        if status == "ENCUMBERED" and not lot.get("collateralized_by"):
            blockers.append(RiskBlocker("missing_collateral_reference", "encumbered capital requires a collateral reference", {"lot_id": lot_id}))
            unavailable = True
        if not str(lot.get("as_of") or "").strip():
            blockers.append(RiskBlocker("missing_capital_lot_as_of", "capital lot observation timestamp is empty", {"lot_id": lot_id}))
            unavailable = True
        if lot.get("allocation_eligible") is False and status != "FROZEN":
            blockers.append(RiskBlocker("ineligible_capital_marked_available", "ineligible capital must remain frozen", {"lot_id": lot_id, "status": status}))
            unavailable = True
        try:
            amount = _number(f"capital_lots[{lot_id}].amount", lot.get("amount"))
        except ValueError as exc:
            blockers.append(RiskBlocker("invalid_capital_amount", str(exc), {"lot_id": lot_id}))
            continue
        if status == "FREE" and lot.get("collateralized_by"):
            blockers.append(RiskBlocker("collateral_misclassified_as_free", "collateralized capital cannot be counted as free cash", {"lot_id": lot_id, "collateralized_by": lot.get("collateralized_by")}))
        # 未分配的证券仍需变现，不能覆盖即期现金义务。 / Unallocated securities cannot meet immediate cash obligations.
        if (status == "FREE" and not lot.get("asset_id") and not lot.get("collateralized_by")
                and lot.get("allocation_eligible") is True):
            free_cash += amount
        totals[status] += amount
        currency = str(lot.get("currency") or "").upper()
        if not currency:
            blockers.append(RiskBlocker("missing_capital_currency", "capital lot currency is missing", {"lot_id": lot_id}))
            unavailable = True
        currencies.add(currency)
        raw_source_id = lot.get("source_lot_id")
        source_id = str(raw_source_id or lot_id)
        if raw_source_id is not None and not lot.get("source_lot_amount"):
            blockers.append(RiskBlocker("missing_parent_lot_amount", "derived capital rows require source_lot_amount", {"lot_id": lot_id, "source_lot_id": source_id}))
            unavailable = True
        parent_totals[source_id] = parent_totals.get(source_id, 0.0) + amount
        source_amount = lot.get("source_lot_amount")
        if source_amount is not None:
            try:
                parent_value = _number(f"capital_lots[{lot_id}].source_lot_amount", source_amount)
                previous = parent_amounts.setdefault(source_id, parent_value)
                if abs(previous - parent_value) > 1e-6:
                    blockers.append(RiskBlocker("inconsistent_parent_lot_amount", "child rows disagree on parent lot amount", {"source_lot_id": source_id}))
            except ValueError as exc:
                blockers.append(RiskBlocker("invalid_parent_lot_amount", str(exc), {"source_lot_id": source_id}))

    if len(currencies - {""}) > 1:
        blockers.append(RiskBlocker("mixed_currency_capital", "capital lots use multiple currencies without an FX conversion snapshot", {"currencies": sorted(currencies - {""})}))
        unavailable = True
    for source_id, amount in parent_totals.items():
        parent_amount = parent_amounts.get(source_id)
        if parent_amount is None:
            continue
        if amount > parent_amount + 1e-6:
            blockers.append(RiskBlocker("capital_overallocated", "reservation rows exceed source capital lot amount", {"source_lot_id": source_id, "allocated_amount": amount, "source_lot_amount": parent_amount}))
        elif amount < parent_amount - 1e-6:
            blockers.append(RiskBlocker("capital_lot_unreconciled", "normalized child rows do not account for the full source lot", {"source_lot_id": source_id, "reported_amount": amount, "source_lot_amount": parent_amount}))
            unavailable = True

    if not snapshot.capital_lots:
        blockers.append(RiskBlocker("missing_capital_lots", "capital lot snapshot is empty"))
        unavailable = True

    try:
        required_liquidity = None if snapshot.required_liquidity is None else _number("required_liquidity", snapshot.required_liquidity)
        margin_buffer = None if snapshot.margin_buffer is None else _number("margin_buffer", snapshot.margin_buffer, allow_negative=True)
        stress_loss = None if snapshot.stress_loss is None else _number("stress_loss", snapshot.stress_loss)
    except ValueError as exc:
        blockers.append(RiskBlocker("invalid_risk_input", str(exc)))
        unavailable = True
        required_liquidity = margin_buffer = stress_loss = None

    total_capital = sum(totals.values())
    encumbered_ratio = totals["ENCUMBERED"] / total_capital if total_capital > 0 else 0.0
    liquidity_coverage = free_cash / required_liquidity if required_liquidity and required_liquidity > 0 else None

    if required_liquidity is not None and free_cash < required_liquidity:
        blockers.append(RiskBlocker("insufficient_free_liquidity", "free cash does not cover required liquidity", {"free_cash": free_cash, "required_liquidity": required_liquidity}))
    if margin_buffer is not None and margin_buffer < limits.min_margin_buffer:
        blockers.append(RiskBlocker("margin_buffer_breach", "margin buffer is below its minimum", {"observed": margin_buffer, "minimum": limits.min_margin_buffer}))
    if stress_loss is not None and stress_loss > limits.max_stress_loss:
        blockers.append(RiskBlocker("stress_loss_breach", "stress loss exceeds its limit", {"observed": stress_loss, "maximum": limits.max_stress_loss}))
    if encumbered_ratio > limits.max_encumbered_ratio:
        blockers.append(RiskBlocker("encumbered_ratio_breach", "encumbered capital ratio exceeds its limit", {"observed": encumbered_ratio, "maximum": limits.max_encumbered_ratio}))
    if liquidity_coverage is not None and liquidity_coverage < limits.min_liquidity_coverage:
        blockers.append(RiskBlocker("liquidity_coverage_breach", "liquidity coverage is below its minimum", {"observed": liquidity_coverage, "minimum": limits.min_liquidity_coverage}))

    for strategy_id, notional in snapshot.strategy_notionals.items():
        if strategy_id not in limits.max_notional_by_strategy:
            warnings.append(f"no notional limit configured for strategy {strategy_id}")
            continue
        try:
            amount = _number(f"strategy_notionals.{strategy_id}", notional)
        except ValueError as exc:
            blockers.append(RiskBlocker("invalid_strategy_notional", str(exc), {"strategy_id": strategy_id}))
            unavailable = True
            continue
        ceiling = float(limits.max_notional_by_strategy[strategy_id])
        if amount > ceiling:
            blockers.append(RiskBlocker("strategy_notional_breach", "strategy notional exceeds its limit", {"strategy_id": strategy_id, "observed": amount, "maximum": ceiling}))

    for factor, exposure in snapshot.factor_exposures.items():
        if factor not in limits.max_exposure_by_factor:
            warnings.append(f"no exposure limit configured for factor {factor}")
            continue
        try:
            amount = abs(_number(f"factor_exposures.{factor}", exposure, allow_negative=True))
        except ValueError as exc:
            blockers.append(RiskBlocker("invalid_factor_exposure", str(exc), {"factor": factor}))
            unavailable = True
            continue
        ceiling = float(limits.max_exposure_by_factor[factor])
        if amount > ceiling:
            blockers.append(RiskBlocker("factor_exposure_breach", "factor exposure exceeds its limit", {"factor": factor, "observed": amount, "maximum": ceiling}))

    hard_codes = {
        "duplicate_capital_lot_id", "invalid_capital_status", "invalid_capital_amount",
        "collateral_misclassified_as_free", "capital_overallocated", "insufficient_free_liquidity",
        "margin_buffer_breach", "stress_loss_breach", "encumbered_ratio_breach",
        "liquidity_coverage_breach", "strategy_notional_breach", "factor_exposure_breach",
        "invalid_strategy_notional", "invalid_factor_exposure", "capital_data_not_ok", "capital_data_fail_closed",
    }
    if unavailable:
        status = "UNAVAILABLE"
    elif any(item.code in hard_codes for item in blockers):
        status = "FAIL_CLOSED"
    elif blockers:
        status = "WARNING"
    elif warnings:
        status = "WARNING"
    else:
        status = "OK"

    return CapitalRiskAssessment(
        status=status,
        free_cash=free_cash,
        allocated_capital=totals["ALLOCATED"],
        encumbered_capital=totals["ENCUMBERED"],
        frozen_capital=totals["FROZEN"],
        encumbered_ratio=encumbered_ratio,
        liquidity_coverage=liquidity_coverage,
        blockers=tuple(blockers),
        warnings=tuple(warnings),
        as_of=snapshot.observed_at,
    )


def _parse_datetime(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)
