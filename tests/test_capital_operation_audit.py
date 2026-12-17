from datetime import date

import pandas as pd
import pytest

from backtest.capital_operation_audit import (
    REQUIRED_COLUMNS,
    OperationStressScenario,
    run_capital_operation_audit,
)


def _periods():
    return pd.DataFrame(
        [
            {
                "as_of": "2026-12-16",
                "source": "synthetic_research_fixture",
                "capital": 100_000.0,
                "gross_pnl": 120.0,
                "realized_pnl": 100.0,
                "unrealized_pnl": 20.0,
                "settled_gross_pnl": 90.0,
                "execution_cost": 5.0,
                "funding_cost": 2.0,
                "broker_cost": 1.0,
                "borrow_fee": 3.0,
                "tax_cost": 1.0,
                "capital_charge": 4.0,
                "failure_cost": 0.0,
                "settled_costs": 8.0,
            },
            {
                "as_of": "2026-12-17",
                "source": "synthetic_research_fixture",
                "capital": 100_000.0,
                "gross_pnl": -20.0,
                "realized_pnl": -10.0,
                "unrealized_pnl": -10.0,
                "settled_gross_pnl": -10.0,
                "execution_cost": 1.0,
                "funding_cost": 1.0,
                "broker_cost": 0.0,
                "borrow_fee": 0.0,
                "tax_cost": 0.0,
                "capital_charge": 1.0,
                "failure_cost": 0.0,
                "settled_costs": 2.0,
            },
        ]
    )


def test_capital_operation_audit_builds_separate_economic_and_settled_pnl():
    result = run_capital_operation_audit(
        "securities_lending",
        _periods(),
        initial_capital=100_000,
        report_as_of="2026-12-17",
    )

    assert result["status"] == "PASS"
    assert result["admission_status"] == "NOT_APPROVED"
    assert result["live_execution_allowed"] is False
    assert result["trading_disabled"] is True
    assert result["economic_pnl"] == pytest.approx(81.0)
    assert result["settled_economic_pnl"] == pytest.approx(70.0)
    assert result["unrealized_pnl"] == pytest.approx(10.0)
    assert result["period_count"] == 2
    assert result["stress_scenarios"]["severe_liquidity_stress"]["worst_period_loss"] < 0


def test_mdd_includes_initial_capital_peak_when_first_period_loses():
    periods = _periods().iloc[[0]].copy()
    periods.loc[:, "gross_pnl"] = -1_000.0
    periods.loc[:, "realized_pnl"] = -500.0
    periods.loc[:, "unrealized_pnl"] = -500.0
    periods.loc[:, "settled_gross_pnl"] = -500.0
    periods.loc[:, "execution_cost"] = 0.0
    periods.loc[:, "funding_cost"] = 0.0
    periods.loc[:, "broker_cost"] = 0.0
    periods.loc[:, "borrow_fee"] = 0.0
    periods.loc[:, "tax_cost"] = 0.0
    periods.loc[:, "capital_charge"] = 0.0
    periods.loc[:, "failure_cost"] = 0.0
    periods.loc[:, "settled_costs"] = 0.0

    result = run_capital_operation_audit(
        "securities_lending",
        periods,
        initial_capital=100_000,
        report_as_of="2026-12-16",
    )

    assert result["status"] == "PASS"
    assert result["mdd"] == pytest.approx(-0.01)


def test_missing_data_returns_unavailable_fail_closed():
    result = run_capital_operation_audit(
        "cash_and_carry",
        pd.DataFrame(),
        initial_capital=100_000,
        report_as_of=date(2026, 12, 17),
    )

    assert result["status"] == "UNAVAILABLE"
    assert result["admission_status"] == "NOT_APPROVED"
    assert result["live_execution_allowed"] is False
    assert result["blockers"][0]["code"] == "missing_period_data"


def test_required_source_or_cost_column_missing_returns_unavailable():
    frame = _periods().drop(columns=["source", "borrow_fee"])
    result = run_capital_operation_audit(
        "securities_lending", frame, initial_capital=100_000, report_as_of="2026-12-17"
    )

    assert result["status"] == "UNAVAILABLE"
    assert set(result["blockers"][0]["details"]["missing_columns"]) == {"source", "borrow_fee"}


def test_null_source_is_rejected_and_capital_flows_require_a_ledger():
    missing_source = _periods()
    missing_source.loc[0, "source"] = None
    result = run_capital_operation_audit(
        "cash_management", missing_source, initial_capital=100_000, report_as_of="2026-12-17"
    )
    assert result["status"] == "FAIL_CLOSED"
    assert "source" in result["blockers"][0]["message"]

    capital_flow = _periods()
    capital_flow.loc[1, "capital"] = 101_000
    result = run_capital_operation_audit(
        "cash_management", capital_flow, initial_capital=100_000, report_as_of="2026-12-17"
    )
    assert result["status"] == "FAIL_CLOSED"
    assert "capital-flow ledger" in result["blockers"][0]["message"]


def test_stale_data_returns_unavailable():
    result = run_capital_operation_audit(
        "cash_management",
        _periods(),
        initial_capital=100_000,
        report_as_of="2026-12-25",
        max_staleness_days=3,
    )

    assert result["status"] == "UNAVAILABLE"
    assert result["blockers"][0]["code"] == "stale_research_data"


@pytest.mark.parametrize(
    "mutator, message",
    [
        (lambda frame: frame.assign(source=""), "source"),
        (lambda frame: frame.assign(capital=-1), "capital must be positive"),
        (lambda frame: frame.assign(execution_cost=-1), "execution_cost must be non-negative"),
        (lambda frame: frame.assign(gross_pnl=float("inf")), "non-finite"),
        (lambda frame: frame.assign(as_of=["2026-12-16", "2026-12-18"]), "later than report_as_of"),
    ],
)
def test_malformed_period_data_fails_closed(mutator, message):
    result = run_capital_operation_audit(
        "volatility_rebalance",
        mutator(_periods()),
        initial_capital=100_000,
        report_as_of="2026-12-17",
    )

    assert result["status"] == "FAIL_CLOSED"
    assert message.lower() in result["blockers"][0]["message"].lower()


def test_unknown_operation_is_fail_closed():
    result = run_capital_operation_audit(
        "unknown_operation", _periods(), initial_capital=100_000, report_as_of="2026-12-17"
    )

    assert result["status"] == "FAIL_CLOSED"
    assert result["blockers"][0]["code"] == "unknown_strategy"


def test_stress_assumptions_must_be_finite_and_non_negative():
    with pytest.raises(ValueError, match="finite and non-negative"):
        OperationStressScenario(name="bad", adverse_mark_bps=float("nan"))


def test_required_columns_include_every_cost_component():
    assert "capital_charge" in REQUIRED_COLUMNS
    assert "failure_cost" in REQUIRED_COLUMNS
    assert "settled_costs" in REQUIRED_COLUMNS
