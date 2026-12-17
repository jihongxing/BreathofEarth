import json

import pytest

from engine.securities_lending import audit_securities_lending


NOW = "2026-12-17T11:00:00Z"


def lending_evidence():
    row = {
        "portfolio_id": "us", "lot_id": "lot-1", "security_id": "SPY", "currency": "USD",
        "borrower_id": "test-borrower", "lending_agent_id": "test-agent",
        "price_security_id": "SPY", "borrow_quote_security_id": "SPY",
        "owned_quantity": 120, "lent_quantity": 100, "security_price": 100,
        "borrower_fee_rate_bps": 360, "borrower_fee_rate_unit": "annualized_bps",
        "lender_share_pct": 80, "agent_fee_pct": 20,
        "accrual_days": 1, "accrual_end": "2026-12-17",
        "collateral_ref": "test-collateral", "collateral_asset_id": "USD",
        "collateral_market_value": 11_000, "collateral_haircut_pct": 5,
        "required_collateral_ratio_pct": 102, "reinvest_collateral": False,
        "recall_ref": "test-recall", "recallable": True, "recall_status": "NONE", "recall_notice_days": 2,
        "tax_rate_pct": 10, "capital_charge": .1, "execution_cost": .02,
        "broker_cost": .03, "failure_cost": .01, "income_settled": False, "costs_settled": False,
    }
    for key in ("position", "borrow_quote", "borrower", "price", "collateral", "recall"):
        row[f"{key}_source"] = f"synthetic-{key}"
        row[f"{key}_as_of"] = "2026-12-17T10:00:00Z"
    row["price_source"] = "yahoo_adj_close_clean"
    return row


def test_rebuild_incremental_lending_pnl_and_source_times():
    row = lending_evidence()
    row.update(recall_as_of="2026-12-17T11:50:30+02:00", underlying_market_pnl=1_000_000)
    audit = audit_securities_lending(row, report_as_of=NOW)
    assert audit["status"] == "PASS"
    assert audit["portfolio_id"] == "us"
    assert audit["source_metadata"]["recall"] == {"source": "synthetic-recall", "as_of": "2026-12-17T09:50:30Z"}
    assert audit["as_of"] == NOW
    assert audit["data_as_of"] == "2026-12-17T09:50:30Z"
    assert audit["capital_used"] == 10_000
    assert audit["gross_borrower_fee"] == pytest.approx(1)
    assert audit["agent_fee_share"] == pytest.approx(.2)
    assert audit["lender_gross_income"] == pytest.approx(.8)
    assert audit["tax_cost"] == pytest.approx(.08)
    assert audit["gross_pnl"] == audit["realized_pnl"] == pytest.approx(.8)
    assert audit["economic_pnl"] == pytest.approx(.56)
    assert audit["unrealized_pnl"] == audit["settled_economic_pnl"] == 0
    assert audit["collateral"]["effective_value"] == 10_450
    assert audit["collateral"]["available_as_free_cash"] is False
    assert audit["live_execution_allowed"] is audit["live_leverage_approved"] is False
    assert audit["readonly"] is audit["trading_disabled"] is True
    assert audit["admission_status"] == "NOT_APPROVED"
    json.dumps(audit, allow_nan=False)


def test_partial_settlement_and_stress_do_not_change_economic_pnl():
    row = dict(lending_evidence(), income_settled=True)
    audit = audit_securities_lending(row, report_as_of=NOW, collateral_shock_bps=2000)
    assert audit["settled_economic_pnl"] == pytest.approx(.8)
    assert audit["economic_pnl"] == pytest.approx(.56)
    stress = audit["stress"]
    assert stress["shocked_haircut_adjusted_collateral"] == pytest.approx(8360)
    assert stress["estimated_default_principal_shortfall"] == pytest.approx(3312)
    assert stress["recall_delay_lost_income"] == pytest.approx(1.6)
    assert stress["estimated_combined_loss"] == pytest.approx(3613.6)
    row["costs_settled"] = True
    audit = audit_securities_lending(row, report_as_of=NOW)
    assert audit["settled_economic_pnl"] == audit["economic_pnl"] == pytest.approx(.56)


def test_net_reinvestment_requires_sourced_earnings_and_can_lose_money():
    row = dict(lending_evidence(), reinvest_collateral=True)
    assert audit_securities_lending(row, report_as_of=NOW)["status"] == "UNAVAILABLE"
    row.update(reinvestment_source="synthetic", reinvestment_rate_bps=-360, reinvestment_as_of="2026-12-17T09:00:00Z")
    audit = audit_securities_lending(row, report_as_of=NOW)
    assert audit["status"] == "PASS"
    assert audit["data_as_of"] == row["reinvestment_as_of"]
    assert audit["collateral_reinvestment_income"] == pytest.approx(-1.045)
    assert audit["tax_cost"] == 0
    assert audit["economic_pnl"] == pytest.approx(-.405)
    row["reinvestment_as_of"] = "2026-12-16T10:59:59Z"
    assert audit_securities_lending(row, report_as_of=NOW)["status"] == "UNAVAILABLE"


@pytest.mark.parametrize("name", ["borrow_quote", "borrower", "position", "price", "recall", "collateral"])
def test_missing_stale_and_future_evidence_blocks_each_source(name):
    row = lending_evidence()
    key = f"{name}_as_of"
    row.pop(key)
    assert audit_securities_lending(row, report_as_of=NOW)["status"] == "UNAVAILABLE"
    row[key] = "2026-12-16T10:59:59Z"
    stale = audit_securities_lending(row, report_as_of=NOW)
    assert stale["status"] == "UNAVAILABLE"
    assert stale["data_as_of"] == row[key]
    assert stale["economic_pnl"] is None
    row[key] = "2026-12-17T11:00:01Z"
    assert audit_securities_lending(row, report_as_of=NOW)["status"] == "FAIL_CLOSED"
    row[key] = NOW
    row.pop(f"{name}_source")
    assert audit_securities_lending(row, report_as_of=NOW)["status"] == "UNAVAILABLE"


@pytest.mark.parametrize("overrides", [
    {"borrower_fee_rate_unit": "pct"}, {"broker_cost": True}, {"costs_settled": 1},
    {"borrower_fee_rate_bps": float("nan")}, {"lent_quantity": float("inf")},
    {"borrower_id": "  "}, {"lent_quantity": 121}, {"accrual_days": .5}, {"accrual_days": 0},
    {"price_source": "akshare_qfq"}, {"price_security_id": "TLT"}, {"borrow_quote_security_id": "GLD"},
    {"agent_fee_pct": 19}, {"agent_fee_pct": 21}, {"currency": "EUR"}, {"collateral_haircut_pct": 100},
    {"security_price": 0}, {"recallable": False}, {"recall_notice_days": .9}, {"recall_status": "REQUESTED"},
    {"recall_status": "OVERDUE"}, {"recall_status": "RETURNED"}, {"position_as_of": "2026-12-17T10:00:00"},
    {"collateral_market_value": 10_300}, {"required_collateral_ratio_pct": 99},
])
def test_bad_inputs_never_publish_profit(overrides):
    audit = audit_securities_lending({**lending_evidence(), **overrides}, report_as_of=NOW)
    assert audit["status"] == "FAIL_CLOSED"
    assert audit["economic_pnl"] is audit["settled_economic_pnl"] is None
    assert audit["admission_status"] == "NOT_APPROVED"
    assert audit["blockers"]
    json.dumps(audit, allow_nan=False)


@pytest.mark.parametrize("options", [
    {"max_staleness_days": float("nan")}, {"default_recovery_pct": 105},
    {"forced_liquidation_bps": -50}, {"collateral_shock_bps": True},
])
def test_invalid_stress_parameters_are_rejected(options):
    result = audit_securities_lending(lending_evidence(), report_as_of=NOW, **options)
    assert result["status"] == "FAIL_CLOSED"
    assert result["economic_pnl"] is None
