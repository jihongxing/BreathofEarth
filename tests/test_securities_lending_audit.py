import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import pytest

from api.routes.capital_operation_routes import build_capital_operation_payload
from backtest.securities_lending_audit import FILENAME, main, record_lending_audit
from db.database import Database
from engine.capital_ledger import CapitalLedger
from engine.operation_ledger import OperationLedger
from engine.securities_lending_evidence import read_json, verify_lending_receipt
from live.capital_operation_shadow_runner import run_capital_operation_shadow
from tests.test_securities_lending import lending_evidence, NOW


def _reserve(db, lot="lot-1", portfolio="us", at="2026-12-17T09:00:00Z", amount=10_000):
    capital = CapitalLedger(db)
    scope = dict(lot_id=lot, portfolio_id=portfolio, as_of=at)
    capital.add_capital(**scope, source_engine="asset_holding", asset_id="SPY",
                        amount=12_000, idempotency_key="add-" + lot)
    return capital.reserve_capital(**scope, strategy_id="securities_lending", amount=amount,
                                   idempotency_key="reserve-" + lot)


@pytest.fixture
def db(tmp_path):
    db = Database(tmp_path / "research.sqlite")
    _reserve(db)
    return db


def _audit(db, at=NOW, **changes):
    evidence = {**lending_evidence(), **changes}
    return record_lending_audit(db, evidence, portfolio_id=evidence["portfolio_id"], report_as_of=at)


def _counts(db):
    with db._conn() as conn:
        return tuple(conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                     for table in ("operation_events", "operation_pnl_marks", "lending_accruals"))


def test_replay_preserves_original_receipt_and_source_details(db):
    with ThreadPoolExecutor(max_workers=2) as pool:
        a, b = pool.map(lambda _: _audit(db), range(2))
    assert a == b == _audit(db, at="2026-12-17T12:00:00Z")
    assert a["status"] == "PASS", a["blockers"]
    verify_lending_receipt(db, a)
    assert _counts(db) == (6, 1, 1)
    events = OperationLedger(db).list_events("us", "securities_lending")
    assert all(e["metadata"]["source_metadata"] == a["source_metadata"] for e in events)
    assert all(e["metadata"]["evidence_digest"] == a["evidence_digest"] for e in events)
    assert sum(e["amount"] for e in events) == pytest.approx(.56)
    assert a["settled_economic_pnl"] == 0
    assert a["ledger_summary"]["event_count"] == 6
    assert _audit(db, borrower_fee_rate_bps=500)["status"] == "FAIL_CLOSED"
    assert _counts(db) == (6, 1, 1)
    with pytest.raises(sqlite3.IntegrityError), db.transaction() as conn:
        conn.execute("INSERT OR REPLACE INTO lending_accruals SELECT * FROM lending_accruals")


def test_reinvestment_loss_and_costs_enter_separate_events(db):
    report = _audit(db, reinvest_collateral=True, reinvestment_source="synthetic", reinvestment_rate_bps=-360,
                    reinvestment_as_of="2026-12-17T09:30:00Z", costs_settled=True)
    assert report["status"] == "PASS"
    assert report["ledger_summary"]["economic_pnl"] == pytest.approx(-.405)
    assert report["settled_economic_pnl"] == pytest.approx(-.16)
    assert report["ledger_summary"]["source_as_of_min"] == "2026-12-17T09:30:00.000000Z"
    assert any(e["event_type"] == "REALIZED_PNL" and e["amount"] < 0
               for e in OperationLedger(db).list_events("us", "securities_lending"))


def test_overlapping_lot_and_cross_portfolio_collateral_roll_back_every_table(db):
    assert _audit(db)["status"] == "PASS"
    _reserve(db, "another", "other")
    assert _audit(db, lot_id="another", portfolio_id="other")["status"] == "FAIL_CLOSED"
    assert _counts(db) == (6, 1, 1)
    next_day = {k: "2026-12-18T07:00:00Z" for k in lending_evidence() if k.endswith("_as_of")}
    terms = dict(next_day, accrual_end="2026-12-18", at="2026-12-18T08:00:00Z", collateral_ref="other")
    assert _audit(db, **terms, accrual_days=2)["status"] == "FAIL_CLOSED"
    assert _counts(db) == (6, 1, 1)
    assert _audit(db, **terms)["status"] == "PASS"
    assert _counts(db) == (12, 2, 2)


def test_refuse_collateral_used_by_another_strategy(db):
    capital = CapitalLedger(db)
    held = capital.reserve_capital(portfolio_id="us", lot_id="lot-1", amount=1000, strategy_id="cash_and_carry",
                                   as_of=NOW, idempotency_key="reserve-other")
    capital.encumber_reservation(portfolio_id="us", reservation_id=held["reservation_id"],
                                 collateralized_by="test-collateral", as_of=NOW, idempotency_key="encumber")
    assert _audit(db)["status"] == "FAIL_CLOSED"
    assert _counts(db) == (0, 0, 0)


def test_bad_capital_or_period_never_generates_pnl(db):
    _reserve(db, lot="old", at="2026-12-16T08:00:00Z")
    _reserve(db, lot="future", at="2026-12-17T11:01:00Z")
    _reserve(db, lot="small", amount=9999)
    for changes in ({"lot_id": "missing"}, {"lot_id": "small"}, {"lot_id": "old"}, {"lot_id": "future"},
                    {"security_id": "QQQ", "price_security_id": "QQQ", "borrow_quote_security_id": "QQQ"},
                    {"accrual_end": "2026-12-16"}, {"portfolio_id": "other"}, {"recall_status": "OVERDUE"}):
        report = _audit(db, **changes)
        assert report["status"] == "FAIL_CLOSED", changes
        assert report["economic_pnl"] is None
    mismatch = record_lending_audit(db, lending_evidence(), portfolio_id="other", report_as_of=NOW)
    assert mismatch["status"] == "FAIL_CLOSED"
    assert _counts(db) == (0, 0, 0)


def _args(tmp_path, db):
    return ["--input", str(tmp_path / "input.json"), "--db-path", str(db.db_path),
            "--portfolio-id", "us", "--as-of", NOW, "--audit-dir", str(tmp_path)]


def test_cli_to_shadow_to_api_and_expiry(tmp_path, db):
    (tmp_path / "input.json").write_text(json.dumps(lending_evidence()), encoding="utf-8")
    assert main(_args(tmp_path, db)) == 0
    audit = read_json(tmp_path / FILENAME)
    before = db.db_path.read_bytes()
    shadow = run_capital_operation_shadow(db=db.db_path, audit_dir=tmp_path, output_dir=tmp_path,
                                          timestamp="2026-12-17T12:00:00Z", required_liquidity=100,
                                          margin_buffer=100, stress_loss=0)
    assert shadow["risk_assessment"]["free_cash"] == 0
    assert shadow["capital_summary"]["free"] == 2000
    assert "insufficient_free_liquidity" in [b["code"] for b in shadow["risk_assessment"]["blockers"]]

    def api(day, hour):
        return build_capital_operation_payload("us", shadow_dir=tmp_path,
                                               now=datetime(2026, 12, day, hour, tzinfo=timezone.utc))

    payload = api(17, 13)
    lending = payload["capital_operation_shadow"]["strategies"]["securities_lending"]
    assert lending["status"] == "PASS", lending
    assert lending["ledger_summary"] == audit["ledger_summary"]
    assert lending["economic_pnl"] == pytest.approx(.56)
    assert lending["admission_status"] == "NOT_APPROVED"
    assert lending["live_execution_allowed"] is False
    assert "test-borrower" not in json.dumps(payload)
    stale = api(18, 10)
    assert not stale["stale_report"]
    entry = stale["capital_operation_shadow"]["strategies"]["securities_lending"]
    assert entry["status"] == "UNAVAILABLE" and entry["economic_pnl"] is None
    assert "ledger_summary" not in entry
    assert db.db_path.read_bytes() == before


def test_failed_cli_replaces_pass_without_mutating_ledger(tmp_path, db, monkeypatch):
    source = tmp_path / "input.json"
    source.write_text(json.dumps(lending_evidence()), encoding="utf-8")
    args = _args(tmp_path, db)
    assert main(args) == 0
    before = db.db_path.read_bytes()
    for payload in ('{"fee":1,"fee":2}', '{"amount":1e9999}', '[]', '{', '{"amount":NaN}'):
        source.write_text(payload, encoding="utf-8")
        assert main(args) == 1
        assert read_json(tmp_path / FILENAME)["status"] == "FAIL_CLOSED"
    source.write_text(json.dumps(lending_evidence()), encoding="utf-8")
    assert main([*args, "--db-path", str(tmp_path / "missing.sqlite")]) == 1
    assert not (tmp_path / "missing.sqlite").exists()
    assert read_json(tmp_path / FILENAME)["status"] == "UNAVAILABLE"
    monkeypatch.setattr("backtest.securities_lending_audit.DB_PATH", db.db_path)
    assert main(args) == 1
    assert read_json(tmp_path / FILENAME)["status"] == "FAIL_CLOSED"
    assert db.db_path.read_bytes() == before
