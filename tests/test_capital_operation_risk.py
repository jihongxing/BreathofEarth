from datetime import datetime, timezone

import pytest

from engine.capital_pnl import PnlInput, calculate_distributable_pnl, calculate_economic_pnl
from engine.capital_risk_center import (
    CapitalRiskLimits,
    CapitalRiskSnapshot,
    evaluate_capital_risk,
)
from engine.friction_model import CapitalChargeModel, ExecutionCostModel
from engine.capital_ledger import CapitalLedger
from db.database import Database


def test_economic_pnl_separates_realized_unrealized_and_settled_amounts():
    result = calculate_economic_pnl(
        PnlInput(
            gross_pnl=150.0,
            realized_pnl=100.0,
            unrealized_pnl=50.0,
            settled_gross_pnl=80.0,
            execution_cost=10.0,
            funding_cost=5.0,
            capital_charge=5.0,
            settled_costs=8.0,
        )
    )

    assert result.economic_pnl == pytest.approx(130.0)
    assert result.settled_economic_pnl == pytest.approx(72.0)
    assert result.realized_after_costs == pytest.approx(86.6666667)
    assert result.unrealized_after_costs == pytest.approx(43.3333333)


def test_economic_pnl_rejects_costs_that_could_hide_loss():
    with pytest.raises(ValueError, match="execution_cost must be non-negative"):
        calculate_economic_pnl(PnlInput(gross_pnl=1, realized_pnl=1, unrealized_pnl=0, execution_cost=-2))

    with pytest.raises(ValueError, match="gross_pnl must equal"):
        calculate_economic_pnl(PnlInput(gross_pnl=5, realized_pnl=3, unrealized_pnl=1))


def test_distributable_profit_waits_for_settlement_and_reserve_topup():
    assert calculate_distributable_pnl(100, required_reserve=40, current_reserve=10) == pytest.approx(70)
    assert calculate_distributable_pnl(-100, required_reserve=40, current_reserve=40) == 0
    assert calculate_distributable_pnl(20, required_reserve=50, current_reserve=0) == 0


def test_execution_and_capital_cost_models_calculate_explicit_costs():
    execution = ExecutionCostModel(commission_rate=0.0001, half_spread_bps=2, market_impact_bps=3)
    assert execution.estimate(100_000) == pytest.approx(60)

    capital = CapitalChargeModel(annual_opportunity_rate=0.04, annual_liquidity_rate=0.01)
    assert capital.estimate(100_000, 30) == pytest.approx(410.9589041)


def test_cost_models_reject_negative_assumptions():
    with pytest.raises(ValueError, match="finite non-negative"):
        ExecutionCostModel(half_spread_bps=-1)
    with pytest.raises(ValueError, match="days must"):
        CapitalChargeModel(0.04).estimate(100, -1)


def _lot(lot_id, amount, status, **extra):
    default_owner = "strategy-x" if status in {"ALLOCATED", "ENCUMBERED"} else None
    default_collateral = "pledge-x" if status == "ENCUMBERED" else None
    return {
        "lot_id": lot_id,
        "amount": amount,
        "currency": "USD",
        "status": status,
        "owner_strategy_id": extra.pop("owner_strategy_id", default_owner),
        "collateralized_by": extra.pop("collateralized_by", default_collateral),
        "as_of": "2026-12-17T00:00:00Z",
        "allocation_eligible": extra.pop("allocation_eligible", True),
        **extra,
    }


def _snapshot(lots=None, **overrides):
    values = {
        "capital_lots": tuple(lots or [_lot("free-1", 100_000, "FREE"), _lot("enc-1", 10_000, "ENCUMBERED")]),
        "required_liquidity": 20_000,
        "margin_buffer": 50_000,
        "stress_loss": 5_000,
        "observed_at": "2026-12-17T00:00:00Z",
    }
    values.update(overrides)
    return CapitalRiskSnapshot(**values)


def test_capital_risk_aggregates_available_and_encumbered_capital():
    result = evaluate_capital_risk(
        _snapshot(),
        CapitalRiskLimits(max_encumbered_ratio=0.5, max_stress_loss=10_000, min_margin_buffer=10_000),
    )

    assert result.status == "OK"
    assert result.free_cash == pytest.approx(100_000)
    assert result.encumbered_capital == pytest.approx(10_000)
    assert result.liquidity_coverage == pytest.approx(5)


def test_capital_risk_does_not_count_settled_allocated_or_collateral_as_free_cash():
    rows = [_lot("free", 10, "FREE"), _lot("settled", 90, "SETTLED"), _lot("alloc", 50, "ALLOCATED")]
    result = evaluate_capital_risk(
        _snapshot(rows, required_liquidity=20),
        CapitalRiskLimits(max_stress_loss=10_000),
    )
    assert result.free_cash == pytest.approx(10)
    assert result.status == "FAIL_CLOSED"
    assert "insufficient_free_liquidity" in {b.code for b in result.blockers}

    pledged_free = evaluate_capital_risk(
        _snapshot([_lot("pledged", 50, "FREE", collateralized_by="strategy-a")]),
        CapitalRiskLimits(max_stress_loss=10_000),
    )
    assert pledged_free.status == "FAIL_CLOSED"
    assert "collateral_misclassified_as_free" in {b.code for b in pledged_free.blockers}


def test_capital_risk_detects_overallocated_source_lot_and_duplicate_rows():
    rows = [
        _lot("r1", 70, "ALLOCATED", source_lot_id="parent", source_lot_amount=100),
        _lot("r2", 40, "ENCUMBERED", source_lot_id="parent", source_lot_amount=100),
    ]
    result = evaluate_capital_risk(
        _snapshot(rows, required_liquidity=0),
        CapitalRiskLimits(max_stress_loss=10_000),
    )
    assert result.status == "FAIL_CLOSED"
    assert "capital_overallocated" in {b.code for b in result.blockers}

    duplicate = evaluate_capital_risk(
        _snapshot([_lot("same", 1, "FREE"), _lot("same", 1, "ENCUMBERED")]),
        CapitalRiskLimits(max_stress_loss=10_000),
    )
    assert duplicate.status == "FAIL_CLOSED"


def test_capital_risk_fails_closed_on_margin_stress_and_exposure_limits():
    result = evaluate_capital_risk(
        _snapshot(
            margin_buffer=-1,
            stress_loss=15_000,
            strategy_notionals={"cash_and_carry": 200_000},
            factor_exposures={"basis": -12_000},
        ),
        CapitalRiskLimits(
            max_encumbered_ratio=0.5,
            min_margin_buffer=1_000,
            max_stress_loss=10_000,
            max_notional_by_strategy={"cash_and_carry": 100_000},
            max_exposure_by_factor={"basis": 10_000},
        ),
    )
    assert result.status == "FAIL_CLOSED"
    codes = {b.code for b in result.blockers}
    assert {"margin_buffer_breach", "stress_loss_breach", "strategy_notional_breach", "factor_exposure_breach"} <= codes


def test_capital_risk_returns_unavailable_for_missing_or_stale_inputs():
    missing = evaluate_capital_risk(
        _snapshot(required_liquidity=None),
        CapitalRiskLimits(max_stress_loss=10_000),
    )
    assert missing.status == "UNAVAILABLE"

    stale = evaluate_capital_risk(
        _snapshot(),
        CapitalRiskLimits(max_stress_loss=10_000),
        max_age_seconds=60,
        now=datetime(2026, 12, 17, 1, 0, tzinfo=timezone.utc),
    )
    assert stale.status == "UNAVAILABLE"
    assert "stale_risk_snapshot" in {b.code for b in stale.blockers}


def test_capital_risk_marks_cross_currency_snapshot_unavailable():
    result = evaluate_capital_risk(
        _snapshot([_lot("usd", 100, "FREE"), _lot("eur", 100, "ALLOCATED", currency="EUR")]),
        CapitalRiskLimits(max_stress_loss=10_000),
    )
    assert result.status == "UNAVAILABLE"
    assert "mixed_currency_capital" in {b.code for b in result.blockers}


def test_risk_center_accepts_capital_ledger_normalized_lot_rows(tmp_path):
    ledger = CapitalLedger(Database(tmp_path / "capital-risk.db"))
    ledger.add_capital(
        portfolio_id="us",
        lot_id="source-lot",
        source_engine="operation",
        amount=100_000,
        idempotency_key="capital-add",
    )
    ledger.reserve_capital(
        portfolio_id="us",
        lot_id="source-lot",
        strategy_id="cash_and_carry",
        amount=25_000,
        idempotency_key="capital-reserve",
    )
    rows = ledger.get_capital_lots("us")
    result = evaluate_capital_risk(
        _snapshot(rows, required_liquidity=50_000),
        CapitalRiskLimits(max_stress_loss=10_000),
    )
    assert result.status == "OK"
    assert result.free_cash == pytest.approx(75_000)
    assert result.allocated_capital == pytest.approx(25_000)


def test_risk_center_fails_closed_on_missing_required_row_fields():
    row = _lot("incomplete", 100, "FREE")
    del row["allocation_eligible"]
    result = evaluate_capital_risk(
        _snapshot([row]),
        CapitalRiskLimits(max_stress_loss=10_000),
    )
    assert result.status == "UNAVAILABLE"
    assert "missing_capital_lot_fields" in {item.code for item in result.blockers}
