"""旧 Alpha 沙盒与资本账本的只读核对适配层。 / Read-only reconciliation adapter for legacy Alpha and capital ledger."""

from __future__ import annotations

import math
from typing import Any

from db.database import Database
from engine.capital_ledger import CapitalLedger


LEGACY_ALPHA_SOURCE_REF = "legacy_alpha_cash"


def build_alpha_capital_reconciliation(
    db: Database,
    capital_ledger: CapitalLedger,
    portfolio_id: str = "us",
) -> dict[str, Any]:
    """生成 Alpha 余额与资本账本对账报告，不写入或迁移资金。

    Build a reconciliation report without writing to either ledger or migrating funds.
    """

    if not isinstance(portfolio_id, str) or not portfolio_id.strip():
        raise ValueError("portfolio_id is required")
    portfolio_id = portfolio_id.strip()

    with db._conn() as conn:
        account_row = conn.execute(
            "SELECT * FROM alpha_accounts WHERE portfolio_id = ?",
            (portfolio_id,),
        ).fetchone()
        if account_row is None:
            return _unavailable_report(portfolio_id, "legacy Alpha account is missing")

        strategy_rows = conn.execute(
            "SELECT * FROM alpha_strategies WHERE portfolio_id = ? ORDER BY id",
            (portfolio_id,),
        ).fetchall()
        transaction_rows = conn.execute(
            """SELECT strategy_id, COUNT(*) AS transaction_count,
                      COALESCE(SUM(premium), 0) AS recorded_premium,
                      COALESCE(SUM(pnl), 0) AS recorded_pnl
               FROM alpha_transactions WHERE portfolio_id = ? GROUP BY strategy_id ORDER BY strategy_id""",
            (portfolio_id,),
        ).fetchall()
        source_lots = conn.execute(
            """SELECT * FROM capital_lots
               WHERE portfolio_id = ? AND source_ref = ? ORDER BY lot_id""",
            (portfolio_id, _source_ref(portfolio_id)),
        ).fetchall()

    try:
        legacy_balance = _finite_non_negative("legacy cash_balance", account_row["cash_balance"])
        inflows = _finite_non_negative("legacy total_inflows", account_row["total_inflows"])
        outflows = _finite_non_negative("legacy total_outflows", account_row["total_outflows"])
    except (KeyError, TypeError, ValueError) as exc:
        return _unavailable_report(portfolio_id, f"legacy Alpha account has invalid balance fields: {exc}")

    strategies = []
    active_allocation_pct = 0.0
    allocation_error = None
    for row in strategy_rows:
        item = dict(row)
        try:
            allocation_pct = _finite_non_negative(
                f"strategy {item.get('id')} allocation_pct", item.get("allocation_pct")
            )
        except ValueError as exc:
            allocation_error = str(exc)
            allocation_pct = 0.0
        active = str(item.get("status") or "").upper() == "ENABLED"
        if active:
            active_allocation_pct += allocation_pct
        strategies.append(
            {
                "strategy_id": item.get("id"),
                "status": str(item.get("status") or "UNKNOWN").upper(),
                "allocation_pct": allocation_pct,
                "implied_allocated_capital": round(legacy_balance * allocation_pct, 8),
                "capital_source": "legacy_alpha_accounts.cash_balance",
            }
        )

    transaction_summary = []
    for row in transaction_rows:
        transaction_summary.append(
            {
                "strategy_id": row["strategy_id"],
                "transaction_count": int(row["transaction_count"]),
                "recorded_premium": _round_finite(row["recorded_premium"]),
                "recorded_pnl_unverified": _round_finite(row["recorded_pnl"]),
                "pnl_note": "Legacy Alpha P&L semantics are not reconciled to economic P&L.",
            }
        )

    normalized_lots = capital_ledger.get_capital_lots(portfolio_id)
    normalized_amounts = [
        _finite_non_negative("capital ledger amount", lot.get("amount"))
        for lot in normalized_lots
    ]
    if source_lots:
        if len(source_lots) != 1:
            status = "FAIL_CLOSED"
            blockers = ["multiple capital lots claim the same legacy Alpha source"]
            matched_capital = sum(_finite_non_negative("capital lot amount", row["amount"]) for row in source_lots)
        else:
            lot = source_lots[0]
            matched_capital = _finite_non_negative("capital lot amount", lot["amount"])
            if str(lot["currency"]).upper() != "USD":
                status = "FAIL_CLOSED"
                blockers = ["legacy Alpha reconciliation requires an explicit currency conversion"]
            elif not math.isclose(matched_capital, legacy_balance, rel_tol=0.0, abs_tol=0.01):
                status = "FAIL_CLOSED"
                blockers = ["legacy Alpha cash balance differs from its capital ledger lot"]
            else:
                status = "RECONCILED"
                blockers = []
    elif legacy_balance > 0:
        matched_capital = 0.0
        status = "PARTIAL"
        blockers = ["legacy Alpha cash has no matching capital ledger lot"]
    else:
        matched_capital = 0.0
        status = "RECONCILED"
        blockers = []

    if active_allocation_pct > 1.0 + 1e-9:
        status = "FAIL_CLOSED"
        blockers.append("enabled Alpha strategies allocate more than 100% of the legacy cash balance")
    if allocation_error:
        status = "FAIL_CLOSED"
        blockers.append(allocation_error)

    migration_proposal = None
    if status == "PARTIAL" and legacy_balance > 0:
        migration_proposal = {
            "action": "MANUAL_REVIEW_REQUIRED",
            "proposed_source_ref": _source_ref(portfolio_id),
            "proposed_amount": round(legacy_balance, 8),
            "currency": "USD",
            "allocation_eligible": False,
            "reason": "This is a proposal only. No capital lot was created and no funds were moved.",
        }

    return {
        "portfolio_id": portfolio_id,
        "status": status,
        "readonly": True,
        "capital_transfer_performed": False,
        "legacy_alpha": {
            "cash_balance": round(legacy_balance, 8),
            "total_inflows": round(inflows, 8),
            "total_outflows": round(outflows, 8),
            "enabled_allocation_pct": round(active_allocation_pct, 8),
            "strategies": strategies,
            "transactions": transaction_summary,
        },
        "capital_ledger": {
            "legacy_source_lot_count": len(source_lots),
            "matched_legacy_capital": round(matched_capital, 8),
            "portfolio_capital_row_count": len(normalized_lots),
            "portfolio_capital_total": round(sum(normalized_amounts), 8),
            "source_ref": _source_ref(portfolio_id),
        },
        "blockers": blockers,
        "migration_proposal": migration_proposal,
        "warnings": [
            "This report does not migrate funds or enable Alpha strategies.",
            "Legacy transaction P&L is reported as unverified and is not treated as economic P&L.",
        ],
    }


def _source_ref(portfolio_id: str) -> str:
    return f"{LEGACY_ALPHA_SOURCE_REF}:{portfolio_id}"


def _finite_non_negative(name: str, value: Any) -> float:
    number = float(value)
    if not math.isfinite(number) or number < 0:
        raise ValueError(f"{name} must be finite and non-negative")
    return number


def _round_finite(value: Any) -> float:
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("legacy transaction summary must be finite")
    return round(number, 8)


def _unavailable_report(portfolio_id: str, reason: str) -> dict[str, Any]:
    return {
        "portfolio_id": portfolio_id,
        "status": "UNAVAILABLE",
        "readonly": True,
        "capital_transfer_performed": False,
        "legacy_alpha": None,
        "capital_ledger": None,
        "blockers": [reason],
        "migration_proposal": None,
        "warnings": ["Missing legacy Alpha data cannot be interpreted as zero or safe."],
    }
