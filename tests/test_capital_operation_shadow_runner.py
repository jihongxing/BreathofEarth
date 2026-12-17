import json
import sys

import pytest

from backtest.securities_lending_audit import record_lending_audit
from db.database import Database
from engine.capital_ledger import CapitalLedger
from engine.operation_ledger import OperationLedger
from live.capital_operation_shadow_runner import (
    build_capital_operation_shadow_report,
    main,
    run_capital_operation_shadow,
)
from tests.test_securities_lending import NOW, lending_evidence


def _db(tmp_path):
    return Database(tmp_path / "shadow.sqlite")


def _ledger_with_lot(db, as_of="2026-12-17T00:00:00Z"):
    ledger = CapitalLedger(db)
    ledger.add_capital(
        portfolio_id="us", lot_id="lot-1", source_engine="cash_management", amount=1000,
        as_of=as_of, idempotency_key="add-1",
    )
    return ledger


def _event_count(db):
    with db._conn() as conn:
        return conn.execute("SELECT COUNT(*) AS n FROM capital_events").fetchone()["n"]


def test_shadow_report_is_readonly_and_fail_closed_when_evidence_missing(tmp_path):
    db = _db(tmp_path)
    ledger = _ledger_with_lot(db)
    report = build_capital_operation_shadow_report(
        ledger=ledger, portfolio_id="us", timestamp="2026-12-17T12:00:00Z",
        required_liquidity=100, margin_buffer=100, stress_loss=0,
    )
    assert report["trading_disabled"] is True
    assert report["live_execution_allowed"] is False
    assert report["live_leverage_approved"] is False
    assert report["admission_status"] == "NOT_APPROVED"
    assert report["status"] == "ATTENTION"
    assert all(item["status"] == "UNAVAILABLE" for item in report["strategies"].values())
    assert _event_count(db) == 1


def test_shadow_report_consumes_supplied_audit_without_promoting_admission(tmp_path):
    db = _db(tmp_path)
    ledger = _ledger_with_lot(db)
    audits = {
        "cash_management": {
            "status": "PASS", "source": ["synthetic"], "data_as_of": "2026-12-17",
            "economic_pnl": 5.0, "settled_economic_pnl": 4.0, "unrealized_pnl": 1.0,
            "warnings": [], "blockers": [],
        }
    }
    report = build_capital_operation_shadow_report(
        ledger=ledger, portfolio_id="us", operation_audits=audits,
        required_liquidity=100, margin_buffer=100, stress_loss=0,
        timestamp="2026-12-17T12:00:00Z",
    )
    assert report["strategies"]["cash_management"]["status"] == "PASS"
    assert report["strategies"]["cash_management"]["economic_pnl"] == 5.0
    assert report["strategies"]["cash_management"]["admission_status"] == "NOT_APPROVED"
    assert report["status"] == "ATTENTION"


def test_shadow_report_marks_stale_capital_unavailable(tmp_path):
    db = _db(tmp_path)
    ledger = _ledger_with_lot(db, as_of="2026-12-15T00:00:00Z")
    report = build_capital_operation_shadow_report(
        ledger=ledger, portfolio_id="us", timestamp="2026-12-17T12:00:00Z",
        required_liquidity=100, margin_buffer=100, stress_loss=0,
        max_source_age_seconds=3600,
    )
    assert report["status"] == "ATTENTION"
    assert report["risk_assessment"]["status"] == "UNAVAILABLE"
    assert any("stale" in warning for warning in report["warnings"])


def test_fresh_reservation_does_not_refresh_capital_origin(tmp_path):
    ledger = _ledger_with_lot(_db(tmp_path), as_of="2026-12-16T11:59:59Z")
    ledger.reserve_capital(
        portfolio_id="us", lot_id="lot-1", strategy_id="securities_lending", amount=1000,
        idempotency_key="reserve", as_of="2026-12-17T11:00:00Z",
    )
    report = build_capital_operation_shadow_report(
        ledger=ledger, portfolio_id="us", timestamp="2026-12-17T12:00:00Z", audit_dir=tmp_path,
    )
    assert report["capital_summary"]["source_age"]["oldest_age_seconds"] == 86401
    assert any("stale" in warning for warning in report["warnings"])


def test_run_writes_json_report_without_capital_events(tmp_path):
    db = _db(tmp_path)
    _ledger_with_lot(db)
    before = _event_count(db)
    report = run_capital_operation_shadow(
        db=db, output_dir=tmp_path / "reports", portfolio_id="us",
        required_liquidity=100, margin_buffer=100, stress_loss=0,
    )
    after = _event_count(db)
    assert before == after == 1
    assert (tmp_path / "reports" / "latest_capital_operation_shadow.json").exists()
    assert report["readonly"] is True


def test_cli_does_not_create_or_migrate_database(tmp_path, monkeypatch, capsys):
    database = tmp_path / "not-initialized.sqlite"
    monkeypatch.setattr(sys, "argv", [
        "shadow", "--db-path", str(database), "--audit-dir", str(tmp_path), "--output-dir", str(tmp_path),
    ])
    main()
    payload = json.loads(capsys.readouterr().out)
    assert not database.exists()
    assert payload["capital_summary"]["status"] == "UNAVAILABLE"
    assert payload["strategies"]["securities_lending"]["status"] == "UNAVAILABLE"
    database.touch()
    main()
    assert database.read_bytes() == b""


def test_output_path_must_not_overwrite_research_database(tmp_path):
    database = tmp_path / "latest_capital_operation_shadow.json"
    db = Database(database)
    before = database.read_bytes()
    with pytest.raises(ValueError, match="separate"):
        run_capital_operation_shadow(db=db, audit_dir=tmp_path, output_dir=tmp_path)
    assert database.read_bytes() == before


def _shadow_lending(tmp_path, db, **kwargs):
    payload = run_capital_operation_shadow(
        db=db, audit_dir=tmp_path, output_dir=tmp_path, timestamp="2026-12-17T12:00:00Z", **kwargs,
    )
    assert payload["status"] == "ATTENTION"
    assert payload["trading_disabled"] is True
    entry = payload["strategies"]["securities_lending"]
    assert entry["admission_status"] == "NOT_APPROVED"
    assert entry["live_execution_allowed"] is entry["live_leverage_approved"] is False
    for private in ("test-borrower", "test-agent", "test-collateral", "test-recall"):
        assert private not in json.dumps(payload)
    if entry["status"] != "PASS":
        assert entry["economic_pnl"] is entry["settled_economic_pnl"] is entry["unrealized_pnl"] is None
        assert entry["blockers"]
    return entry


@pytest.mark.parametrize("text", ["{", "[]", "null", '{"economic_pnl":NaN}', '{"economic_pnl":1e9999}'])
def test_bad_lending_audit_cannot_publish_pnl(tmp_path, text):
    (tmp_path / "latest_securities_lending_audit.json").write_text(text, encoding="utf-8")
    assert _shadow_lending(tmp_path, _db(tmp_path))["status"] == "FAIL_CLOSED"


@pytest.fixture
def recorded_lending(tmp_path):
    db = _db(tmp_path)
    ledger = CapitalLedger(db)
    scope = dict(portfolio_id="us", lot_id="lot-1", as_of="2026-12-17T09:00:00Z")
    ledger.add_capital(
        **scope, asset_id="SPY", source_engine="asset_holding", amount=12_000, idempotency_key="add",
    )
    reservation = ledger.reserve_capital(
        **scope, strategy_id="securities_lending", amount=10_000, idempotency_key="reserve",
    )
    report = record_lending_audit(db, lending_evidence(), portfolio_id="us", report_as_of=NOW)
    assert report["status"] == "PASS", report["blockers"]
    (tmp_path / "latest_securities_lending_audit.json").write_text(json.dumps(report), encoding="utf-8")
    return db, report, reservation


def test_lending_shadow_verifies_journal_in_readonly_snapshot(tmp_path, recorded_lending):
    db, audit, reservation = recorded_lending
    before = db.db_path.read_bytes()
    entry = _shadow_lending(tmp_path, db.db_path)
    assert entry["status"] == "PASS", entry["blockers"]
    assert entry["economic_pnl"] == pytest.approx(.56)
    assert entry["settled_economic_pnl"] == 0
    for name in ("source_metadata", "ledger_summary", "borrower_fee_rate_bps", "collateral", "recall", "stress",
                 "accrual_start", "accrual_end"):
        assert entry[name] == audit[name]
    assert db.db_path.read_bytes() == before
    CapitalLedger(db).release_reservation(
        portfolio_id="us", reservation_id=reservation["reservation_id"], idempotency_key="release",
        as_of="2026-12-17T11:30:00Z",
    )
    assert _shadow_lending(tmp_path, db)["status"] == "FAIL_CLOSED"


@pytest.mark.parametrize(("as_of", "blocker"), [
    (NOW, "lending_ledger_mismatch"), ("2026-12-17T11:00:00.000001Z", "outdated_lending_ledger"),
])
def test_lending_shadow_rebuilds_period_after_late_adjustment(tmp_path, recorded_lending, as_of, blocker):
    db, _, _ = recorded_lending
    OperationLedger(db).record_event(
        portfolio_id="us", lot_id="lot-1", strategy_id="securities_lending",
        source="synthetic", source_as_of=NOW, as_of=as_of, event_type="UNREALIZED_MARK",
        amount=-17, idempotency_key="late-adjustment",
    )
    entry = _shadow_lending(tmp_path, db)
    assert entry["status"] == "FAIL_CLOSED"
    assert entry["blockers"][0]["code"] == blocker


def test_lending_shadow_rejects_duplicate_fields_even_when_last_value_matches_receipt(tmp_path, recorded_lending):
    db, audit, _ = recorded_lending
    path = tmp_path / "latest_securities_lending_audit.json"
    path.write_text('{"status":"FAIL_CLOSED",' + json.dumps(audit)[1:], encoding="utf-8")
    assert _shadow_lending(tmp_path, db)["status"] == "FAIL_CLOSED"


def test_single_lot_audit_cannot_hide_other_lending_losses(tmp_path, recorded_lending):
    db, _, _ = recorded_lending
    OperationLedger(db).record_event(
        portfolio_id="us", strategy_id="securities_lending", source="synthetic", source_as_of=NOW,
        as_of=NOW, event_type="FAILURE_COST", amount=-100, idempotency_key="strategy-cost",
    )
    entry = _shadow_lending(tmp_path, db)
    assert entry["status"] == "FAIL_CLOSED"
    assert entry["blockers"][0]["code"] == "incomplete_lending_scope"


def test_lending_shadow_surfaces_recall_block_without_counterparty_details(tmp_path, recorded_lending):
    db, _, _ = recorded_lending
    blocked = record_lending_audit(
        db, dict(lending_evidence(), recall_status="REQUESTED"), portfolio_id="us", report_as_of=NOW,
    )
    entry = _shadow_lending(tmp_path, db, operation_audits={"securities_lending": blocked})
    assert entry["status"] == "FAIL_CLOSED"
    assert entry["blockers"][0]["code"] == "recall_restriction"


def test_in_memory_lending_report_cannot_bypass_file_checks(tmp_path, recorded_lending):
    db, audit, _ = recorded_lending
    for update in (
        {"portfolio_id": "other"}, {"strategy_id": "cash_management"}, {"currency": "EUR"},
        {"admission_status": "APPROVED"}, {"trading_disabled": False}, {"live_execution_allowed": True},
        {"source": []}, {"source_metadata": {}}, {"data_as_of": "2026-12-17T10:00:00"},
        {"as_of": "2026-12-17T13:00:00Z"}, {"economic_pnl": 999}, {"settled_economic_pnl": False},
        {"borrower_fee_rate_bps": 999}, {"execution_cost": float("inf")}, {"ledger_summary": {}},
        {"blockers": [{"code": "recall_restriction"}]},
    ):
        entry = _shadow_lending(tmp_path, db, operation_audits={"securities_lending": {**audit, **update}})
        assert entry["status"] in {"FAIL_CLOSED", "UNAVAILABLE"}, update
    assert _shadow_lending(tmp_path, db, max_source_age_seconds=4000)["status"] == "UNAVAILABLE"
