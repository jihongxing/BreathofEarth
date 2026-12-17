import tempfile
from pathlib import Path

import pytest

from db.database import Database
from engine.alpha.capital_adapter import build_alpha_capital_reconciliation
from engine.capital_ledger import CapitalLedger


@pytest.fixture
def temp_db():
    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as handle:
        path = Path(handle.name)
    db = Database(path)
    yield db
    path.unlink(missing_ok=True)


def _seed_alpha(db: Database, balance: float = 1000.0):
    db.ensure_alpha_account("us")
    with db._conn() as conn:
        conn.execute(
            "UPDATE alpha_accounts SET cash_balance = ?, total_inflows = ? WHERE portfolio_id = 'us'",
            (balance, balance),
        )


def test_missing_alpha_account_is_unavailable_and_readonly(temp_db):
    report = build_alpha_capital_reconciliation(temp_db, CapitalLedger(temp_db), "missing")

    assert report["status"] == "UNAVAILABLE"
    assert report["readonly"] is True
    assert report["capital_transfer_performed"] is False


def test_unmatched_alpha_cash_creates_manual_proposal_without_migration(temp_db):
    _seed_alpha(temp_db, 1000.0)

    report = build_alpha_capital_reconciliation(temp_db, CapitalLedger(temp_db), "us")

    assert report["status"] == "PARTIAL"
    assert report["migration_proposal"]["action"] == "MANUAL_REVIEW_REQUIRED"
    assert report["capital_transfer_performed"] is False
    assert CapitalLedger(temp_db).get_capital_lots("us") == []


def test_matching_legacy_lot_reconciles_without_touching_alpha(temp_db):
    _seed_alpha(temp_db, 1000.0)
    ledger = CapitalLedger(temp_db)
    ledger.add_capital(
        portfolio_id="us",
        lot_id="legacy-alpha-us",
        source_engine="legacy_alpha",
        source_ref="legacy_alpha_cash:us",
        amount=1000.0,
        idempotency_key="add-legacy-alpha-us",
    )

    report = build_alpha_capital_reconciliation(temp_db, ledger, "us")

    assert report["status"] == "RECONCILED"
    assert report["capital_transfer_performed"] is False
    assert report["capital_ledger"]["matched_legacy_capital"] == pytest.approx(1000.0)
    assert temp_db.get_alpha_account("us")["cash_balance"] == pytest.approx(1000.0)


def test_mismatched_legacy_lot_fails_closed(temp_db):
    _seed_alpha(temp_db, 1000.0)
    ledger = CapitalLedger(temp_db)
    ledger.add_capital(
        portfolio_id="us",
        lot_id="legacy-alpha-us",
        source_engine="legacy_alpha",
        source_ref="legacy_alpha_cash:us",
        amount=900.0,
        idempotency_key="add-legacy-alpha-us",
    )

    report = build_alpha_capital_reconciliation(temp_db, ledger, "us")

    assert report["status"] == "FAIL_CLOSED"
    assert "differs" in report["blockers"][0]


def test_multiple_legacy_lots_fail_closed(temp_db):
    _seed_alpha(temp_db, 1000.0)
    ledger = CapitalLedger(temp_db)
    for index in (1, 2):
        ledger.add_capital(
            portfolio_id="us",
            lot_id=f"legacy-alpha-us-{index}",
            source_engine="legacy_alpha",
            source_ref="legacy_alpha_cash:us",
            amount=500.0,
            idempotency_key=f"add-legacy-alpha-us-{index}",
        )

    report = build_alpha_capital_reconciliation(temp_db, ledger, "us")

    assert report["status"] == "FAIL_CLOSED"
    assert "multiple capital lots" in report["blockers"][0]
