import sqlite3
from concurrent.futures import ThreadPoolExecutor

import pytest

from db.database import Database
from engine.capital_ledger import CapitalLedger
from engine.operation_ledger import OperationLedger, OperationLedgerError


SCOPE = ("us", "securities_lending")


@pytest.fixture
def journal(tmp_path):
    db = Database(tmp_path / "operations.sqlite")
    CapitalLedger(db).add_capital(
        portfolio_id="us", source_engine="holding", lot_id="shares", amount=1000,
        asset_id="SPY", as_of="2026-10-10", idempotency_key="portfolio",
    )
    return OperationLedger(db)


def _entry(kind="LENDING_INCOME", amount=15, **changes):
    return {
        "portfolio_id": "us", "strategy_id": "securities_lending", "lot_id": "shares",
        "event_type": kind, "amount": amount, "source": "synthetic-loan",
        "source_as_of": "2026-10-10T09:30:00Z", "as_of": "2026-10-10T12:00:00+02:00",
        "idempotency_key": kind, **changes,
    }


def test_rebuild_from_signed_events_excludes_trade_principal(journal):
    journal.record_events([
        _entry("TRADE", -1000, settlement_status="SETTLED"),
        _entry(settlement_status="SETTLED", borrower_id="b", collateral_ref="c", recall_ref="r"),
        _entry("UNREALIZED_MARK", -20),
        _entry("EXECUTION_COST", -1, settlement_status="SETTLED"),
        _entry("TAX", -2), _entry("FAILURE_COST", -3), _entry("CAPITAL_CHARGE", -4),
        _entry("FUNDING_COST", -5), _entry("BORROW_FEE", -6), _entry("BROKER_COST", -7),
    ])
    report = journal.summarize(*SCOPE, lot_id="shares")
    assert report["gross_pnl"] == -5
    assert report["economic_pnl"] == -33
    assert report["settled_economic_pnl"] == 14
    assert report["unrealized_pnl"] == -20
    assert report["realized_pnl"] == 15
    assert report["source"] == ["synthetic-loan"]
    assert report["as_of"] == "2026-10-10T10:00:00.000000Z"
    assert report["source_as_of_min"] == "2026-10-10T09:30:00.000000Z"
    assert report["event_count"] == 10
    assert CapitalLedger(journal.db).get_summary("us")["free"] == 1000


def test_settlement_across_periods_never_books_income_twice(journal):
    journal.record_events([_entry(event_id="fee"), _entry("TAX", -4, event_id="tax")])
    settlement = _entry(
        "SETTLEMENT", parent_event_id="fee", as_of="2026-10-11", source_as_of="2026-10-11"
    )
    with pytest.raises(OperationLedgerError, match="parent"):
        journal.record_event(**{**settlement, "amount": 14})
    journal.record_events([
        settlement, {**settlement, "parent_event_id": "tax", "amount": -4, "idempotency_key": "tax-pay"},
    ])
    with pytest.raises(OperationLedgerError, match="duplicate"):
        journal.record_event(**{**settlement, "idempotency_key": "duplicate"})
    first = journal.summarize(*SCOPE, period_end="2026-10-10")
    second = journal.summarize(*SCOPE, period_start="2026-10-11")
    assert (first["economic_pnl"], first["settled_economic_pnl"]) == (11, 0)
    assert (second["economic_pnl"], second["settled_economic_pnl"]) == (0, 11)
    assert journal.summarize(*SCOPE)["economic_pnl"] == 11


def test_event_replay_concurrency_and_conflicts(journal):
    with ThreadPoolExecutor(max_workers=2) as pool:
        a, b = pool.map(lambda _: journal.record_event(**_entry(metadata={"seq": 1})), range(2))
    assert a["event_id"] == b["event_id"]
    assert a["idempotent_replay"] != b["idempotent_replay"]
    with pytest.raises(OperationLedgerError, match="conflict"):
        journal.record_event(**_entry(metadata={"seq": 2}))
    assert journal.summarize(*SCOPE)["event_count"] == 1


def test_marks_are_append_only_and_digest_replays(journal):
    journal.record_event(**_entry(position_ref="loan"))
    mark = journal.mark_pnl(*SCOPE, position_ref="loan", idempotency_key="mark")
    replay = OperationLedger(Database(journal.db.db_path)).mark_pnl(
        *SCOPE, position_ref="loan", idempotency_key="mark"
    )
    assert replay["idempotent_replay"] is True
    assert replay["mark_id"] == mark["mark_id"]
    assert replay["event_digest"] == mark["event_digest"]
    journal.record_event(**_entry("TAX", -1, position_ref="loan"))
    with pytest.raises(OperationLedgerError, match="conflict"):
        journal.mark_pnl(*SCOPE, position_ref="loan", idempotency_key="mark")
    for table in ("operation_events", "operation_pnl_marks"):
        for sql in (f"UPDATE {table} SET portfolio_id='cn'", f"DELETE FROM {table}",
                    f"INSERT OR REPLACE INTO {table} SELECT * FROM {table}"):
            with pytest.raises(sqlite3.IntegrityError, match="append-only"), journal.db.transaction() as conn:
                conn.execute(sql)


def test_period_close_cannot_refresh_an_old_source(journal):
    journal.record_event(**_entry())
    mark = journal.mark_pnl(*SCOPE, period_end="2026-10-12", idempotency_key="late")
    assert mark["freshness_status"] == "STALE"
    with pytest.raises(OperationLedgerError):
        journal.record_event(**_entry(max_source_age_seconds=86401))


def test_atomic_batch_and_caller_managed_rollback(journal):
    with journal.db.transaction() as conn:
        conn.execute("BEGIN IMMEDIATE")
        with pytest.raises(OperationLedgerError, match="lot"):
            journal.record_events([_entry(), _entry("TAX", -1, lot_id="bad")], conn=conn)
        assert not journal.list_events(*SCOPE, conn=conn)
        journal.record_event(**_entry(), conn=conn)
        assert journal.mark_pnl(*SCOPE, idempotency_key="mark", conn=conn)["event_count"] == 1
        conn.rollback()
    assert not journal.list_events(*SCOPE)
    with journal.db._conn() as conn:
        assert not conn.execute("SELECT * FROM operation_pnl_marks").fetchall()


def test_filters_and_capital_link_validation(journal):
    journal.record_event(**_entry(position_ref="loan"))
    for scope in ({"lot_id": "wrong"}, {"position_ref": "bad"}, {"currency": "EUR"}):
        with pytest.raises(OperationLedgerError):
            journal.summarize(*SCOPE, **scope)
    assert not journal.list_events("cn", "securities_lending")
    assert not journal.list_events("us", "cash_management")
    for changes in ({"portfolio_id": "cn"}, {"currency": "EUR"}):
        with pytest.raises(OperationLedgerError, match="lot"):
            journal.record_event(**_entry(**changes))
    CapitalLedger(journal.db).add_capital(
        portfolio_id="us", source_engine="received_collateral", lot_id="received", amount=1500,
        idempotency_key="received",
    )
    with pytest.raises(OperationLedgerError, match="ineligible"):
        journal.record_event(**_entry(lot_id="received"))


@pytest.mark.parametrize("changes", [
    {"amount": True}, {"amount": float("inf")}, {"amount": -1},
    {"event_type": "TAX"}, {"source": ""}, {"as_of": "invalid"},
    {"source_as_of": "2026-10-08"}, {"source_as_of": "2026-10-11"},
    {"event_type": "UNREALIZED_MARK", "settlement_status": "SETTLED"},
    {"strategy_id": "production_90_10"}, {"metadata": {"invalid": float("nan")}},
])
def test_bad_event_never_enters_journal(journal, changes):
    with pytest.raises(OperationLedgerError):
        journal.record_event(**{**_entry(), **changes})
    assert not journal.list_events(*SCOPE)
