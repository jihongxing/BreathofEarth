"""Read-only strategy registry for the multi-strategy shadow audit platform."""

from __future__ import annotations

from dataclasses import dataclass
from types import MappingProxyType
from typing import Any


ALLOWED_STRATEGY_STATUSES = frozenset(
    {
        "research_baseline",
        "defensive_anchor",
        "production_candidate",
        "benchmark_proxy",
        "research_candidate",
    }
)

AUDIT_LAYER_SEQUENCE = (
    "data_validated",
    "research_gross",
    "execution_adjusted",
    "broker_adjusted",
    "tax_adjusted",
    "failure_adjusted",
    "shadow_observed",
    "admission_gated",
)

DEFAULT_STAGE95_STRATEGY_ID = "production_90_10"

CAPITAL_OPERATION_STATUSES = frozenset({"research_candidate"})
CAPITAL_MODES = frozenset({"segregated", "shared_with_haircut"})
COLLATERAL_POLICIES = frozenset({"none", "pledged_only", "no_rehypothecation"})


@dataclass(frozen=True)
class RiskPolicy:
    """Risk guardrails used by admission gates and shadow audit reports."""

    max_research_mdd: float
    max_failure_adjusted_mdd: float
    satellite_cap: float | None = None
    live_leverage_approved: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "max_research_mdd": self.max_research_mdd,
            "max_failure_adjusted_mdd": self.max_failure_adjusted_mdd,
            "satellite_cap": self.satellite_cap,
            "live_leverage_approved": self.live_leverage_approved,
        }


@dataclass(frozen=True)
class StrategyDefinition:
    """A strategy that can be observed by Stage 9.5, never executed from here."""

    strategy_id: str
    display_name: str
    status: str
    confidence: str
    assets: tuple[str, ...]
    base_currency: str
    data_policy: str
    risk_policy: RiskPolicy
    reference_weights: MappingProxyType[str, float]
    live_execution_allowed: bool = False
    stage95_default: bool = False
    notes: tuple[str, ...] = ()
    metadata: MappingProxyType[str, Any] = MappingProxyType({})

    def to_dict(self) -> dict[str, Any]:
        return {
            "strategy_id": self.strategy_id,
            "display_name": self.display_name,
            "status": self.status,
            "confidence": self.confidence,
            "assets": list(self.assets),
            "base_currency": self.base_currency,
            "data_policy": self.data_policy,
            "risk_policy": self.risk_policy.to_dict(),
            "reference_weights": dict(self.reference_weights),
            "live_execution_allowed": self.live_execution_allowed,
            "stage95_default": self.stage95_default,
            "notes": list(self.notes),
            "metadata": _plain_mapping(self.metadata),
        }


@dataclass(frozen=True)
class CapitalOperationDefinition:
    """资本运营研究策略定义 / Research-only definition for a capital operation."""

    strategy_id: str
    display_name: str
    status: str
    strategy_subtype: str
    capital_domain: str
    capital_limit: float | None
    capital_mode: str
    collateral_policy: str
    margin_model: str
    risk_factors: tuple[str, ...]
    pnl_policy: str
    liquidation_policy: str
    counterparty_policy: str
    data_policy: str
    live_execution_allowed: bool = False
    notes: tuple[str, ...] = ()
    metadata: MappingProxyType[str, Any] = MappingProxyType({})

    @property
    def engine_type(self) -> str:
        return "capital_operation"

    def to_dict(self) -> dict[str, Any]:
        return {
            "strategy_id": self.strategy_id,
            "display_name": self.display_name,
            "status": self.status,
            "engine_type": self.engine_type,
            "strategy_subtype": self.strategy_subtype,
            "capital_domain": self.capital_domain,
            "capital_limit": self.capital_limit,
            "capital_mode": self.capital_mode,
            "collateral_policy": self.collateral_policy,
            "margin_model": self.margin_model,
            "risk_factors": list(self.risk_factors),
            "pnl_policy": self.pnl_policy,
            "liquidation_policy": self.liquidation_policy,
            "counterparty_policy": self.counterparty_policy,
            "data_policy": self.data_policy,
            "live_execution_allowed": False,
            "notes": list(self.notes),
            "metadata": _plain_mapping(self.metadata),
        }


def _frozen_mapping(values: dict[str, Any]) -> MappingProxyType[str, Any]:
    return MappingProxyType(dict(values))


def _plain_mapping(values: MappingProxyType[str, Any] | dict[str, Any]) -> dict[str, Any]:
    plain: dict[str, Any] = {}
    for key, value in values.items():
        if isinstance(value, MappingProxyType):
            plain[key] = _plain_mapping(value)
        elif isinstance(value, dict):
            plain[key] = _plain_mapping(value)
        else:
            plain[key] = value
    return plain


def _capital_operation(
    *,
    strategy_id: str,
    display_name: str,
    strategy_subtype: str,
    capital_domain: str,
    capital_limit: float | None,
    capital_mode: str,
    collateral_policy: str,
    margin_model: str,
    risk_factors: tuple[str, ...],
    pnl_policy: str,
    liquidation_policy: str,
    counterparty_policy: str,
    data_policy: str,
    notes: tuple[str, ...] = (),
) -> CapitalOperationDefinition:
    """创建只读研究策略并执行 schema 校验 / Build and validate a research-only definition."""
    definition = CapitalOperationDefinition(
        strategy_id=strategy_id,
        display_name=display_name,
        status="research_candidate",
        strategy_subtype=strategy_subtype,
        capital_domain=capital_domain,
        capital_limit=capital_limit,
        capital_mode=capital_mode,
        collateral_policy=collateral_policy,
        margin_model=margin_model,
        risk_factors=risk_factors,
        pnl_policy=pnl_policy,
        liquidation_policy=liquidation_policy,
        counterparty_policy=counterparty_policy,
        data_policy=data_policy,
        live_execution_allowed=False,
        notes=notes,
        metadata=_frozen_mapping({}),
    )
    validate_capital_operation_definition(definition)
    return definition


def validate_capital_operation_definition(definition: CapitalOperationDefinition) -> None:
    """校验运营策略并对不完整准入参数失败关闭 / Fail closed on malformed or live definitions."""
    required_strings = {
        "strategy_id": definition.strategy_id,
        "display_name": definition.display_name,
        "strategy_subtype": definition.strategy_subtype,
        "capital_domain": definition.capital_domain,
        "margin_model": definition.margin_model,
        "pnl_policy": definition.pnl_policy,
        "liquidation_policy": definition.liquidation_policy,
        "counterparty_policy": definition.counterparty_policy,
        "data_policy": definition.data_policy,
    }
    missing = [name for name, value in required_strings.items() if not str(value).strip()]
    if missing:
        raise ValueError(f"capital operation required fields are missing: {', '.join(missing)}")
    if definition.status not in CAPITAL_OPERATION_STATUSES:
        raise ValueError(f"{definition.strategy_id}: unsupported capital operation status: {definition.status}")
    if definition.engine_type != "capital_operation":
        raise ValueError(f"{definition.strategy_id}: engine_type must be capital_operation")
    if definition.capital_limit is not None and not (0 < float(definition.capital_limit) <= 1.0):
        raise ValueError(f"{definition.strategy_id}: capital_limit must be a fraction in (0, 1]")
    if definition.capital_mode not in CAPITAL_MODES:
        raise ValueError(f"{definition.strategy_id}: unsupported capital_mode: {definition.capital_mode}")
    if definition.collateral_policy not in COLLATERAL_POLICIES:
        raise ValueError(f"{definition.strategy_id}: unsupported collateral_policy: {definition.collateral_policy}")
    if not definition.risk_factors or any(not str(item).strip() for item in definition.risk_factors):
        raise ValueError(f"{definition.strategy_id}: at least one non-empty risk factor is required")
    if len(definition.risk_factors) != len(set(definition.risk_factors)):
        raise ValueError(f"{definition.strategy_id}: risk_factors must be unique")
    if definition.live_execution_allowed:
        raise ValueError(f"{definition.strategy_id}: capital operation registry cannot authorize live execution")


CAPITAL_OPERATION_REGISTRY: MappingProxyType[str, CapitalOperationDefinition] = MappingProxyType(
    {
        "cash_management": _capital_operation(
            strategy_id="cash_management",
            display_name="Cash Management",
            strategy_subtype="cash_ladder",
            capital_domain="cash_and_short_duration_assets",
            capital_limit=None,
            capital_mode="segregated",
            collateral_policy="none",
            margin_model="not_applicable",
            risk_factors=("interest_rate", "inflation", "reinvestment", "liquidity"),
            pnl_policy="settled_interest_less_tax_fees_and_internal_capital_charge",
            liquidation_policy="maturity_ladder_with_cash_coverage",
            counterparty_policy="approved_deposit_or_broker_counterparty_required",
            data_policy="instrument_terms_and_asof_yield_required",
            notes=("Research and accounting infrastructure only; no live allocation is authorized.",),
        ),
        "securities_lending": _capital_operation(
            strategy_id="securities_lending",
            display_name="Securities Lending",
            strategy_subtype="fully_paid_lending",
            capital_domain="owned_security_lots",
            capital_limit=None,
            capital_mode="segregated",
            collateral_policy="pledged_only",
            margin_model="collateral_haircut_and_recall_stress",
            risk_factors=("borrower", "collateral", "recall", "reinvestment", "tax", "liquidity"),
            pnl_policy="settled_lending_fee_less_agent_split_tax_and_collateral_costs",
            liquidation_policy="recall_and_return_terms_required_before_admission",
            counterparty_policy="borrower_and_lending_agent_must_be_identified",
            data_policy="broker_lending_terms_and_collateral_feed_required",
            notes=("Underlying security market P&L remains in the asset ledger.",),
        ),
        "cash_and_carry": _capital_operation(
            strategy_id="cash_and_carry",
            display_name="Cash and Carry Basis",
            strategy_subtype="spot_future_basis",
            capital_domain="cash_security_future_margin",
            capital_limit=None,
            capital_mode="segregated",
            collateral_policy="pledged_only",
            margin_model="initial_maintenance_and_stress_margin",
            risk_factors=("basis", "funding", "margin", "borrow", "settlement", "counterparty", "liquidity"),
            pnl_policy="realized_basis_pnl_less_all_costs_and_capital_charge",
            liquidation_policy="basis_widening_and_margin_gap_exit_rules_required",
            counterparty_policy="clearing_broker_and_contract_specification_required",
            data_policy="synchronized_spot_future_quotes_rates_and_margin_required",
            notes=("Research only; basis convergence and capital availability are not guaranteed.",),
        ),
        "volatility_rebalance": _capital_operation(
            strategy_id="volatility_rebalance",
            display_name="Rebalancing Volatility Harvest",
            strategy_subtype="rebalancing_volatility",
            capital_domain="segregated_multi_asset_cash",
            capital_limit=None,
            capital_mode="segregated",
            collateral_policy="none",
            margin_model="unlevered_portfolio_stress",
            risk_factors=("trend", "correlation", "volatility", "turnover", "liquidity"),
            pnl_policy="incremental_rebalance_pnl_less_execution_tax_and_capital_costs",
            liquidation_policy="fixed_rebalance_band_and_risk_freeze_rules_required",
            counterparty_policy="custody_and_settlement_sources_required",
            data_policy="yahoo_adj_close_clean_and_execution_cost_inputs_required",
            notes=("This entry covers rebalancing harvest only, not short-volatility option selling.",),
        ),
    }
)


def validate_capital_operation_registry(
    registry: MappingProxyType[str, CapitalOperationDefinition] = CAPITAL_OPERATION_REGISTRY,
) -> None:
    if not registry:
        raise ValueError("capital operation registry cannot be empty")
    for strategy_id, definition in registry.items():
        if strategy_id != definition.strategy_id:
            raise ValueError(f"capital operation registry key mismatch: {strategy_id} != {definition.strategy_id}")
        validate_capital_operation_definition(definition)


def get_capital_operation(strategy_id: str) -> CapitalOperationDefinition:
    try:
        return CAPITAL_OPERATION_REGISTRY[strategy_id]
    except KeyError as exc:
        raise KeyError(f"unknown capital_operation_id: {strategy_id}") from exc


def list_capital_operations(status: str | None = None) -> tuple[CapitalOperationDefinition, ...]:
    if status is not None and status not in CAPITAL_OPERATION_STATUSES:
        raise ValueError(f"unsupported capital operation status: {status}")
    definitions = tuple(CAPITAL_OPERATION_REGISTRY.values())
    if status is None:
        return definitions
    return tuple(item for item in definitions if item.status == status)


def _strategy(
    *,
    strategy_id: str,
    display_name: str,
    status: str,
    confidence: str,
    assets: tuple[str, ...],
    risk_policy: RiskPolicy,
    reference_weights: dict[str, float],
    stage95_default: bool = False,
    notes: tuple[str, ...] = (),
    metadata: dict[str, Any] | None = None,
) -> StrategyDefinition:
    strategy = StrategyDefinition(
        strategy_id=strategy_id,
        display_name=display_name,
        status=status,
        confidence=confidence,
        assets=assets,
        base_currency="USD",
        data_policy="yahoo_adj_close_clean",
        risk_policy=risk_policy,
        reference_weights=_frozen_mapping(reference_weights),
        live_execution_allowed=False,
        stage95_default=stage95_default,
        notes=notes,
        metadata=_frozen_mapping(metadata or {}),
    )
    validate_strategy_definition(strategy)
    return strategy


def validate_strategy_definition(strategy: StrategyDefinition) -> None:
    """Validate a registry entry and fail closed on live or malformed definitions."""
    if not strategy.strategy_id:
        raise ValueError("strategy_id is required")
    if strategy.status not in ALLOWED_STRATEGY_STATUSES:
        raise ValueError(f"unsupported strategy status: {strategy.status}")
    if not strategy.assets:
        raise ValueError(f"{strategy.strategy_id}: at least one asset is required")
    if len(strategy.assets) != len(set(strategy.assets)):
        raise ValueError(f"{strategy.strategy_id}: assets must be unique")
    if set(strategy.reference_weights) != set(strategy.assets):
        raise ValueError(f"{strategy.strategy_id}: reference weights must match assets")
    weight_sum = sum(float(weight) for weight in strategy.reference_weights.values())
    if abs(weight_sum - 1.0) > 1e-9:
        raise ValueError(f"{strategy.strategy_id}: reference weights must sum to 1.0, got {weight_sum:.12f}")
    if any(float(weight) < 0 for weight in strategy.reference_weights.values()):
        raise ValueError(f"{strategy.strategy_id}: reference weights cannot be negative")
    if strategy.base_currency != "USD":
        raise ValueError(f"{strategy.strategy_id}: only USD strategies are supported in this registry")
    if strategy.data_policy != "yahoo_adj_close_clean":
        raise ValueError(f"{strategy.strategy_id}: US ETF research must use clean Yahoo Adj Close")
    if strategy.live_execution_allowed:
        raise ValueError(f"{strategy.strategy_id}: registry entries cannot authorize live execution")
    if strategy.risk_policy.live_leverage_approved:
        raise ValueError(f"{strategy.strategy_id}: registry entries cannot approve live leverage")
    if not (strategy.risk_policy.max_research_mdd < 0 and strategy.risk_policy.max_failure_adjusted_mdd < 0):
        raise ValueError(f"{strategy.strategy_id}: MDD guardrails must be negative")
    if strategy.risk_policy.satellite_cap is not None:
        if not (0 <= strategy.risk_policy.satellite_cap <= 0.10):
            raise ValueError(f"{strategy.strategy_id}: satellite cap cannot exceed 10%")


STRATEGY_REGISTRY: MappingProxyType[str, StrategyDefinition] = MappingProxyType(
    {
        "classic_permanent_portfolio": _strategy(
            strategy_id="classic_permanent_portfolio",
            display_name="Classic Permanent Portfolio",
            status="research_baseline",
            confidence="FULL_CYCLE_AUDITED",
            assets=("SPY", "TLT", "GLD", "SHV"),
            risk_policy=RiskPolicy(max_research_mdd=-0.18, max_failure_adjusted_mdd=-0.20),
            reference_weights={"SPY": 0.25, "TLT": 0.25, "GLD": 0.25, "SHV": 0.25},
            notes=("Research baseline only; not a production candidate.",),
        ),
        "fixed_defensive_core": _strategy(
            strategy_id="fixed_defensive_core",
            display_name="Fixed Defensive Core",
            status="defensive_anchor",
            confidence="FULL_CYCLE_AUDITED",
            assets=("SPY", "TLT", "GLD", "SHV"),
            risk_policy=RiskPolicy(max_research_mdd=-0.13, max_failure_adjusted_mdd=-0.16),
            reference_weights={"SPY": 0.25, "TLT": 0.25, "GLD": 0.25, "SHV": 0.25},
            notes=("MA150 + 8w fixed defensive core; used as the 90% hub.",),
            metadata={
                "macro_defense_weights": _frozen_mapping(
                    {"SPY": 0.10, "TLT": 0.05, "GLD": 0.35, "SHV": 0.50}
                ),
                "recovery_rule": "8w_both_recovery",
            },
        ),
        "production_90_10": _strategy(
            strategy_id="production_90_10",
            display_name="90% Defensive Core + 10% Satellite",
            status="production_candidate",
            confidence="FULL_CYCLE_AUDITED_CALIBRATED_ESTIMATION",
            assets=("SPY", "TLT", "GLD", "SHV", "QQQ"),
            risk_policy=RiskPolicy(
                max_research_mdd=-0.15,
                max_failure_adjusted_mdd=-0.1532,
                satellite_cap=0.10,
                live_leverage_approved=False,
            ),
            reference_weights={"SPY": 0.255, "TLT": 0.225, "GLD": 0.255, "SHV": 0.225, "QQQ": 0.04},
            stage95_default=True,
            notes=(
                "Current production design candidate.",
                "Research PASS / Production design APPROVED / Live leveraged execution NOT YET APPROVED.",
            ),
            metadata={
                "core_weight": 0.90,
                "satellite_weight": 0.10,
                "satellite_assets": ("QQQ", "SPY", "GLD"),
            },
        ),
        "benchmark_balanced_proxy": _strategy(
            strategy_id="benchmark_balanced_proxy",
            display_name="Balanced Benchmark Proxy",
            status="benchmark_proxy",
            confidence="REFERENCE_WINDOW_DEPENDENT",
            assets=("VTI", "AGG"),
            risk_policy=RiskPolicy(max_research_mdd=-0.30, max_failure_adjusted_mdd=-0.35),
            reference_weights={"VTI": 0.60, "AGG": 0.40},
            notes=("External reference proxy only; cannot enter production without a separate audit.",),
        ),
    }
)


def validate_registry(registry: MappingProxyType[str, StrategyDefinition] = STRATEGY_REGISTRY) -> None:
    if not registry:
        raise ValueError("strategy registry cannot be empty")
    default_count = 0
    production_count = 0
    for strategy_id, strategy in registry.items():
        if strategy_id != strategy.strategy_id:
            raise ValueError(f"registry key mismatch: {strategy_id} != {strategy.strategy_id}")
        validate_strategy_definition(strategy)
        default_count += int(strategy.stage95_default)
        production_count += int(strategy.status == "production_candidate")
    if default_count != 1:
        raise ValueError(f"exactly one Stage 9.5 default strategy is required, got {default_count}")
    if production_count != 1:
        raise ValueError(f"exactly one production candidate is required, got {production_count}")


def get_strategy(strategy_id: str) -> StrategyDefinition:
    try:
        return STRATEGY_REGISTRY[strategy_id]
    except KeyError as exc:
        raise KeyError(f"unknown strategy_id: {strategy_id}") from exc


def get_default_stage95_strategy() -> StrategyDefinition:
    return get_strategy(DEFAULT_STAGE95_STRATEGY_ID)


def list_strategies(status: str | None = None) -> tuple[StrategyDefinition, ...]:
    if status is not None and status not in ALLOWED_STRATEGY_STATUSES:
        raise ValueError(f"unsupported strategy status: {status}")
    strategies = tuple(STRATEGY_REGISTRY.values())
    if status is None:
        return strategies
    return tuple(strategy for strategy in strategies if strategy.status == status)


validate_registry()
validate_capital_operation_registry()
