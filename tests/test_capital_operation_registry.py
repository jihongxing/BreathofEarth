import pytest

from engine.strategy_registry import (
    CAPITAL_OPERATION_REGISTRY,
    CapitalOperationDefinition,
    get_capital_operation,
    list_capital_operations,
    validate_capital_operation_definition,
    validate_capital_operation_registry,
)


def _definition(**overrides):
    values = {
        "strategy_id": "candidate",
        "display_name": "Candidate",
        "status": "research_candidate",
        "strategy_subtype": "basis_research",
        "capital_domain": "cash_and_future_margin",
        "capital_limit": None,
        "capital_mode": "segregated",
        "collateral_policy": "pledged_only",
        "margin_model": "stress_margin",
        "risk_factors": ("basis", "funding", "liquidity"),
        "pnl_policy": "net_economic_pnl",
        "liquidation_policy": "basis_exit_rule_required",
        "counterparty_policy": "approved_counterparty_required",
        "data_policy": "synchronized_quotes_and_rates_required",
        "live_execution_allowed": False,
    }
    values.update(overrides)
    return CapitalOperationDefinition(**values)


def test_initial_operation_registry_is_separate_and_research_only():
    assert set(CAPITAL_OPERATION_REGISTRY) == {
        "cash_management",
        "securities_lending",
        "cash_and_carry",
        "volatility_rebalance",
    }
    assert all(item.engine_type == "capital_operation" for item in list_capital_operations())
    assert all(item.status == "research_candidate" for item in list_capital_operations())
    assert all(item.live_execution_allowed is False for item in list_capital_operations())


def test_cash_and_carry_definition_has_explicit_risk_and_data_requirements():
    definition = get_capital_operation("cash_and_carry")
    payload = definition.to_dict()

    assert payload["engine_type"] == "capital_operation"
    assert payload["capital_limit"] is None
    assert {"basis", "funding", "margin", "settlement"} <= set(payload["risk_factors"])
    assert "synchronized" in payload["data_policy"]
    assert payload["live_execution_allowed"] is False


def test_operation_definitions_are_immutable():
    definition = get_capital_operation("securities_lending")

    with pytest.raises(Exception):
        definition.status = "production_candidate"


def test_unknown_operation_fails_closed():
    with pytest.raises(KeyError, match="unknown capital_operation_id"):
        get_capital_operation("market_making")


@pytest.mark.parametrize(
    "overrides, message",
    [
        ({"status": "production_candidate"}, "unsupported capital operation status"),
        ({"live_execution_allowed": True}, "cannot authorize live execution"),
        ({"capital_limit": 0.0}, "capital_limit must be a fraction"),
        ({"capital_limit": 1.01}, "capital_limit must be a fraction"),
        ({"capital_mode": "automatic_cross_margin"}, "unsupported capital_mode"),
        ({"collateral_policy": "rehypothecation"}, "unsupported collateral_policy"),
        ({"risk_factors": ()}, "at least one non-empty risk factor"),
        ({"risk_factors": ("basis", "basis")}, "risk_factors must be unique"),
        ({"data_policy": ""}, "required fields are missing"),
    ],
)
def test_definition_rejects_unsafe_or_malformed_values(overrides, message):
    with pytest.raises(ValueError, match=message):
        validate_capital_operation_definition(_definition(**overrides))


def test_registry_rejects_key_mismatch():
    definition = get_capital_operation("cash_management")
    with pytest.raises(ValueError, match="registry key mismatch"):
        validate_capital_operation_registry({"other": definition})


def test_status_filter_and_unknown_status_validation():
    assert list_capital_operations("research_candidate") == tuple(CAPITAL_OPERATION_REGISTRY.values())
    with pytest.raises(ValueError, match="unsupported capital operation status"):
        list_capital_operations("enabled")
