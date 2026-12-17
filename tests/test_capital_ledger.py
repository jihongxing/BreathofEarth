import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from db.database import Database
from engine.capital_ledger import CapitalLedger, CapitalLedgerError


@pytest.fixture
def ledger():
    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as handle:
        path = Path(handle.name)
    db = Database(path)
    yield CapitalLedger(db)
    path.unlink(missing_ok=True)


def _add_lot(ledger, *, amount=1000.0, lot_id="lot-1", key="fund-lot"):
    return ledger.add_capital(
        portfolio_id="us",
        lot_id=lot_id,
        source_engine="cash_management",
        amount=amount,
        currency="USD",
        as_of="2026-12-17T00:00:00Z",
        idempotency_key=key,
    )


def _reserve(ledger, *, amount=500.0, strategy_id="cash_and_carry", key="reserve-1", lot_id="lot-1"):
    return ledger.reserve_capital(
        portfolio_id="us",
        lot_id=lot_id,
        strategy_id=strategy_id,
        amount=amount,
        currency="USD",
        as_of="2026-12-17T00:00:00Z",
        idempotency_key=key,
    )


def test_capital_lot_and_reservation_are_recorded_with_free_balance(ledger):
    _add_lot(ledger)
    reservation = _reserve(ledger)

    snapshot = ledger.get_capital_lots("us")
    by_status = {row["status"]: row for row in snapshot}

    assert reservation["status"] == "ALLOCATED"
    assert by_status["ALLOCATED"]["amount"] == pytest.approx(500)
    assert by_status["FREE"]["amount"] == pytest.approx(500)
    assert by_status["ALLOCATED"]["source_lot_id"] == "lot-1"
    assert by_status["ALLOCATED"]["owner_strategy_id"] == "cash_and_carry"
    assert ledger.get_summary("us")["free"] == pytest.approx(500)


def test_capital_is_not_double_allocated(ledger):
    _add_lot(ledger)
    _reserve(ledger, amount=700, key="reserve-a")

    with pytest.raises(CapitalLedgerError, match="over-allocation"):
        _reserve(ledger, amount=400, key="reserve-b")

    assert ledger.get_summary("us")["allocated"] == pytest.approx(700)
    assert ledger.get_summary("us")["free"] == pytest.approx(300)


def test_partial_reservations_split_one_parent_lot_without_exceeding_parent(ledger):
    _add_lot(ledger, amount=1000)
    _reserve(ledger, amount=200, key="slice-a")
    _reserve(ledger, amount=300, key="slice-b")
    _reserve(ledger, amount=500, key="slice-c")

    snapshot = ledger.get_capital_lots("us")
    assert sum(row["amount"] for row in snapshot) == pytest.approx(1000)
    assert all(row["source_lot_id"] == "lot-1" for row in snapshot)
    assert sum(row["amount"] for row in snapshot if row["status"] == "ALLOCATED") == pytest.approx(1000)
    with pytest.raises(CapitalLedgerError, match="over-allocation"):
        _reserve(ledger, amount=0.01, key="slice-overflow")


def test_concurrent_reservations_cannot_overallocate_one_lot(ledger):
    _add_lot(ledger, amount=1000)

    def try_reserve(key):
        try:
            _reserve(ledger, amount=600, key=key)
            return "reserved"
        except CapitalLedgerError as exc:
            return str(exc)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(try_reserve, ("concurrent-a", "concurrent-b")))

    assert results.count("reserved") == 1
    assert sum(1 for value in results if "over-allocation" in value) == 1
    summary = ledger.get_summary("us")
    assert summary["allocated"] == pytest.approx(600)
    assert summary["free"] == pytest.approx(400)


def test_reservation_idempotency_replays_same_request_only(ledger):
    _add_lot(ledger)
    first = _reserve(ledger, amount=250, key="same-request")
    replay = _reserve(ledger, amount=250, key="same-request")

    assert first["reservation_id"] == replay["reservation_id"]
    assert replay["idempotent_replay"] is True
    with pytest.raises(CapitalLedgerError, match="does not match"):
        _reserve(ledger, amount=300, key="same-request")


def test_reservation_transitions_do_not_treat_collateral_as_free(ledger):
    _add_lot(ledger)
    reservation = _reserve(ledger, amount=600)
    reservation_id = reservation["reservation_id"]

    encumbered = ledger.encumber_reservation(
        portfolio_id="us",
        reservation_id=reservation_id,
        collateralized_by="broker-margin-1",
        idempotency_key="encumber-1",
    )
    assert encumbered["status"] == "ENCUMBERED"
    assert ledger.get_summary("us")["encumbered"] == pytest.approx(600)
    assert ledger.get_summary("us")["free"] == pytest.approx(400)

    with pytest.raises(CapitalLedgerError, match="invalid reservation transition"):
        ledger.release_reservation(
            portfolio_id="us",
            reservation_id=reservation_id,
            idempotency_key="release-while-encumbered",
        )

    ledger.unencumber_reservation(
        portfolio_id="us",
        reservation_id=reservation_id,
        idempotency_key="unencumber-1",
    )
    released = ledger.release_reservation(
        portfolio_id="us",
        reservation_id=reservation_id,
        idempotency_key="release-1",
    )
    assert released["status"] == "RELEASED"
    assert ledger.get_summary("us")["free"] == pytest.approx(1000)


def test_freeze_blocks_new_allocations_and_unfreeze_restores_prior_state(ledger):
    _add_lot(ledger)
    reservation = _reserve(ledger, amount=250)
    frozen = ledger.freeze_reservation(
        portfolio_id="us",
        reservation_id=reservation["reservation_id"],
        idempotency_key="freeze-1",
        reason="manual review",
    )
    assert frozen["status"] == "FROZEN"
    with pytest.raises(CapitalLedgerError, match="over-allocation"):
        _reserve(ledger, amount=800, key="reserve-after-freeze")

    restored = ledger.unfreeze_reservation(
        portfolio_id="us",
        reservation_id=reservation["reservation_id"],
        idempotency_key="unfreeze-1",
    )
    assert restored["status"] == "ALLOCATED"
    assert ledger.get_summary("us")["allocated"] == pytest.approx(250)


def test_settled_lot_is_not_available_for_reservation(ledger):
    _add_lot(ledger)
    settled = ledger.set_lot_status(
        portfolio_id="us",
        lot_id="lot-1",
        status="SETTLED",
        idempotency_key="settle-lot",
    )

    assert settled["status"] == "SETTLED"
    with pytest.raises(CapitalLedgerError, match="not allocatable"):
        _reserve(ledger, amount=1)


def test_received_collateral_is_never_defaulted_to_free_capital(ledger):
    lot = ledger.add_capital(
        portfolio_id="us",
        lot_id="received-collateral",
        source_engine="received_collateral",
        amount=500,
        idempotency_key="received-collateral-1",
    )
    assert lot["allocation_eligible"] == 0
    assert lot["status"] == "FROZEN"
    assert ledger.get_summary("us")["frozen"] == pytest.approx(500)
    with pytest.raises(CapitalLedgerError, match="ineligible for allocation"):
        ledger.reserve_capital(
            portfolio_id="us",
            lot_id="received-collateral",
            strategy_id="carry",
            amount=100,
            idempotency_key="try-use-collateral",
        )
    with pytest.raises(CapitalLedgerError, match="cannot be made allocatable"):
        ledger.set_lot_status(
            portfolio_id="us",
            lot_id="received-collateral",
            status="ACTIVE",
            idempotency_key="activate-collateral",
        )


def test_cannot_settle_lot_with_active_reservation(ledger):
    _add_lot(ledger)
    _reserve(ledger, amount=100)

    with pytest.raises(CapitalLedgerError, match="active reservations"):
        ledger.set_lot_status(
            portfolio_id="us",
            lot_id="lot-1",
            status="SETTLED",
            idempotency_key="settle-lot",
        )


def test_invalid_amounts_fail_closed(ledger):
    for amount in (0, -1, float("inf"), float("nan")):
        with pytest.raises(CapitalLedgerError, match="positive finite"):
            _add_lot(ledger, amount=amount)


def test_event_history_is_append_only_and_idempotent(ledger):
    _add_lot(ledger)
    reservation = _reserve(ledger, amount=300)
    ledger.release_reservation(
        portfolio_id="us",
        reservation_id=reservation["reservation_id"],
        idempotency_key="release-1",
    )
    replay = ledger.release_reservation(
        portfolio_id="us",
        reservation_id=reservation["reservation_id"],
        idempotency_key="release-1",
    )

    assert replay["idempotent_replay"] is True
    events = ledger.list_events("us")
    assert {event["event_type"] for event in events} == {
        "CAPITAL_ADDED", "CAPITAL_RESERVED", "CAPITAL_RELEASED"
    }
    assert all("metadata" in event for event in events)
