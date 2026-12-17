"""资本运营资本占用账本。 / Capital reservation ledger for operation research."""

from __future__ import annotations

import json
import math
import uuid
from datetime import datetime, timezone
from typing import Any

from db.database import Database


ACTIVE_RESERVATION_STATUSES = frozenset({"ALLOCATED", "ENCUMBERED", "FROZEN"})
TERMINAL_RESERVATION_STATUSES = frozenset({"RELEASED", "SETTLED"})
CAPITAL_STATUSES = frozenset({"FREE", "ALLOCATED", "ENCUMBERED", "SETTLED", "FROZEN"})
EPSILON = 1e-7


class CapitalLedgerError(ValueError):
    """资本账本校验失败。 / Capital ledger validation failure."""


class CapitalLedger:
    """记录资本lot及其唯一占用，不提交交易指令。 / Track capital lots and exclusive reservations without submitting orders."""

    def __init__(self, db: Database):
        self.db = db

    def add_capital(
        self,
        *,
        portfolio_id: str,
        lot_id: str,
        source_engine: str,
        amount: float,
        currency: str = "USD",
        as_of: str | None = None,
        source_ref: str | None = None,
        asset_id: str | None = None,
        allocation_eligible: bool = True,
        idempotency_key: str,
    ) -> dict[str, Any]:
        """登记一个资本lot并写入事件。 / Register a capital lot and append its event."""
        self._required_text(portfolio_id, "portfolio_id")
        self._required_text(lot_id, "lot_id")
        self._required_text(source_engine, "source_engine")
        self._required_text(currency, "currency")
        self._required_text(idempotency_key, "idempotency_key")
        amount = self._positive_amount(amount)
        if source_engine.strip().lower() == "received_collateral":
            allocation_eligible = False
        initial_status = "ACTIVE" if allocation_eligible else "FROZEN"
        timestamp = as_of or _utc_now()

        with self.db.transaction() as conn:
            conn.execute("BEGIN IMMEDIATE")
            existing_event = self._find_event(conn, portfolio_id, idempotency_key)
            if existing_event:
                self._assert_same_event(existing_event, "CAPITAL_ADDED", lot_id, amount, currency)
                row = conn.execute("SELECT * FROM capital_lots WHERE lot_id = ?", (lot_id,)).fetchone()
                if row is None:
                    raise CapitalLedgerError("idempotent capital event has no matching lot")
                return dict(row)

            existing_lot = conn.execute(
                "SELECT * FROM capital_lots WHERE lot_id = ?", (lot_id,)
            ).fetchone()
            if existing_lot:
                raise CapitalLedgerError(f"capital lot already exists: {lot_id}")

            conn.execute(
                """INSERT INTO capital_lots
                   (lot_id, portfolio_id, source_engine, source_ref, asset_id, amount, currency,
                    allocation_eligible, status, as_of)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (lot_id, portfolio_id, source_engine, source_ref, asset_id, amount, currency,
                 int(allocation_eligible), initial_status, timestamp),
            )
            self._append_event(
                conn,
                portfolio_id=portfolio_id,
                event_type="CAPITAL_ADDED",
                lot_id=lot_id,
                amount=amount,
                currency=currency,
                idempotency_key=idempotency_key,
                as_of=timestamp,
                metadata={
                    "source_engine": source_engine,
                    "source_ref": source_ref,
                    "asset_id": asset_id,
                    "allocation_eligible": allocation_eligible,
                },
            )
            return dict(conn.execute("SELECT * FROM capital_lots WHERE lot_id = ?", (lot_id,)).fetchone())

    def reserve_capital(
        self,
        *,
        portfolio_id: str,
        lot_id: str,
        strategy_id: str,
        amount: float,
        idempotency_key: str,
        currency: str = "USD",
        as_of: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """原子分配资本并阻止重复占用。 / Atomically allocate capital and prevent overlapping reservations."""
        self._required_text(portfolio_id, "portfolio_id")
        self._required_text(lot_id, "lot_id")
        self._required_text(strategy_id, "strategy_id")
        self._required_text(idempotency_key, "idempotency_key")
        self._required_text(currency, "currency")
        amount = self._positive_amount(amount)
        timestamp = as_of or _utc_now()

        with self.db.transaction() as conn:
            conn.execute("BEGIN IMMEDIATE")
            existing = self._find_reservation_by_key(conn, portfolio_id, idempotency_key)
            if existing:
                self._assert_same_reservation(existing, lot_id, strategy_id, amount, currency)
                return {**dict(existing), "idempotent_replay": True}
            if self._find_event(conn, portfolio_id, idempotency_key):
                raise CapitalLedgerError("idempotency_key is already used by a different capital event")

            lot = conn.execute(
                "SELECT * FROM capital_lots WHERE portfolio_id = ? AND lot_id = ?",
                (portfolio_id, lot_id),
            ).fetchone()
            if lot is None:
                raise CapitalLedgerError(f"capital lot is unavailable: {lot_id}")
            if not bool(lot["allocation_eligible"]):
                raise CapitalLedgerError("capital lot is ineligible for allocation, including received collateral")
            if lot["status"] != "ACTIVE":
                raise CapitalLedgerError(f"capital lot is not allocatable: {lot['status']}")
            if lot["currency"] != currency:
                raise CapitalLedgerError("reservation currency must match capital lot currency")

            occupied = conn.execute(
                """SELECT COALESCE(SUM(amount), 0) AS occupied FROM capital_reservations
                   WHERE portfolio_id = ? AND lot_id = ? AND status IN ('ALLOCATED', 'ENCUMBERED', 'FROZEN')""",
                (portfolio_id, lot_id),
            ).fetchone()["occupied"]
            free_amount = float(lot["amount"]) - float(occupied)
            if amount - free_amount > EPSILON:
                raise CapitalLedgerError(
                    f"capital lot over-allocation: requested={amount:.8f}, free={max(0.0, free_amount):.8f}"
                )

            reservation_id = str(uuid.uuid4())
            conn.execute(
                """INSERT INTO capital_reservations
                   (reservation_id, portfolio_id, lot_id, strategy_id, amount, currency, status,
                    idempotency_key, as_of)
                   VALUES (?, ?, ?, ?, ?, ?, 'ALLOCATED', ?, ?)""",
                (reservation_id, portfolio_id, lot_id, strategy_id, amount, currency, idempotency_key, timestamp),
            )
            self._append_event(
                conn,
                portfolio_id=portfolio_id,
                event_type="CAPITAL_RESERVED",
                lot_id=lot_id,
                reservation_id=reservation_id,
                strategy_id=strategy_id,
                amount=amount,
                currency=currency,
                idempotency_key=f"{idempotency_key}:event",
                as_of=timestamp,
                metadata=metadata or {},
            )
            return dict(
                conn.execute(
                    "SELECT * FROM capital_reservations WHERE reservation_id = ?", (reservation_id,)
                ).fetchone()
            )

    def encumber_reservation(
        self,
        *,
        portfolio_id: str,
        reservation_id: str,
        collateralized_by: str,
        idempotency_key: str,
        as_of: str | None = None,
    ) -> dict[str, Any]:
        """将分配资本标记为抵押占用。 / Mark allocated capital as encumbered collateral."""
        self._required_text(collateralized_by, "collateralized_by")
        return self._transition_reservation(
            portfolio_id=portfolio_id,
            reservation_id=reservation_id,
            target_status="ENCUMBERED",
            event_type="CAPITAL_ENCUMBERED",
            idempotency_key=idempotency_key,
            as_of=as_of,
            collateralized_by=collateralized_by,
        )

    def unencumber_reservation(
        self,
        *,
        portfolio_id: str,
        reservation_id: str,
        idempotency_key: str,
        as_of: str | None = None,
    ) -> dict[str, Any]:
        """解除抵押状态但保留策略分配。 / Remove the collateral state while retaining the allocation."""
        return self._transition_reservation(
            portfolio_id=portfolio_id,
            reservation_id=reservation_id,
            target_status="ALLOCATED",
            event_type="CAPITAL_UNENCUMBERED",
            idempotency_key=idempotency_key,
            as_of=as_of,
            collateralized_by=None,
        )

    def release_reservation(
        self,
        *,
        portfolio_id: str,
        reservation_id: str,
        idempotency_key: str,
        as_of: str | None = None,
    ) -> dict[str, Any]:
        """释放未抵押的分配资本。 / Release an allocation that is no longer collateralized."""
        return self._transition_reservation(
            portfolio_id=portfolio_id,
            reservation_id=reservation_id,
            target_status="RELEASED",
            event_type="CAPITAL_RELEASED",
            idempotency_key=idempotency_key,
            as_of=as_of,
            allowed_current={"ALLOCATED"},
        )

    def settle_reservation(
        self,
        *,
        portfolio_id: str,
        reservation_id: str,
        idempotency_key: str,
        as_of: str | None = None,
    ) -> dict[str, Any]:
        """结算未抵押的资本占用并归还可用池。 / Settle an unencumbered reservation back into the available pool."""
        return self._transition_reservation(
            portfolio_id=portfolio_id,
            reservation_id=reservation_id,
            target_status="SETTLED",
            event_type="CAPITAL_SETTLED",
            idempotency_key=idempotency_key,
            as_of=as_of,
            allowed_current={"ALLOCATED"},
        )

    def freeze_reservation(
        self,
        *,
        portfolio_id: str,
        reservation_id: str,
        idempotency_key: str,
        as_of: str | None = None,
        reason: str = "",
    ) -> dict[str, Any]:
        """冻结占用，继续从可用资本中扣除。 / Freeze a reservation while keeping it unavailable."""
        return self._transition_reservation(
            portfolio_id=portfolio_id,
            reservation_id=reservation_id,
            target_status="FROZEN",
            event_type="CAPITAL_FROZEN",
            idempotency_key=idempotency_key,
            as_of=as_of,
            metadata={"reason": reason},
        )

    def unfreeze_reservation(
        self,
        *,
        portfolio_id: str,
        reservation_id: str,
        idempotency_key: str,
        as_of: str | None = None,
    ) -> dict[str, Any]:
        """恢复冻结前的分配或抵押状态。 / Restore the pre-freeze allocation or collateral status."""
        return self._transition_reservation(
            portfolio_id=portfolio_id,
            reservation_id=reservation_id,
            target_status=None,
            event_type="CAPITAL_UNFROZEN",
            idempotency_key=idempotency_key,
            as_of=as_of,
        )

    def set_lot_status(
        self,
        *,
        portfolio_id: str,
        lot_id: str,
        status: str,
        idempotency_key: str,
        as_of: str | None = None,
    ) -> dict[str, Any]:
        """冻结或结清整个lot；结清要求无有效占用。 / Freeze or settle a lot; settlement requires no active reservations."""
        if status not in {"FROZEN", "SETTLED", "ACTIVE"}:
            raise CapitalLedgerError(f"unsupported lot status: {status}")
        timestamp = as_of or _utc_now()
        event_type = {
            "FROZEN": "CAPITAL_LOT_FROZEN",
            "SETTLED": "CAPITAL_LOT_SETTLED",
            "ACTIVE": "CAPITAL_UNFROZEN",
        }[status]
        with self.db.transaction() as conn:
            conn.execute("BEGIN IMMEDIATE")
            prior_event = self._find_event(conn, portfolio_id, idempotency_key)
            if prior_event:
                self._assert_same_event(prior_event, event_type, lot_id, float(prior_event["amount"]), str(prior_event["currency"]))
                row = conn.execute("SELECT * FROM capital_lots WHERE lot_id = ?", (lot_id,)).fetchone()
                return dict(row)
            lot = conn.execute(
                "SELECT * FROM capital_lots WHERE portfolio_id = ? AND lot_id = ?",
                (portfolio_id, lot_id),
            ).fetchone()
            if lot is None:
                raise CapitalLedgerError(f"capital lot is unavailable: {lot_id}")
            if status == "SETTLED":
                active = conn.execute(
                    """SELECT COUNT(*) AS n FROM capital_reservations
                       WHERE portfolio_id = ? AND lot_id = ? AND status IN ('ALLOCATED', 'ENCUMBERED', 'FROZEN')""",
                    (portfolio_id, lot_id),
                ).fetchone()["n"]
                if active:
                    raise CapitalLedgerError("cannot settle a lot with active reservations")
            if status == "ACTIVE" and not bool(lot["allocation_eligible"]):
                raise CapitalLedgerError("ineligible capital lot cannot be made allocatable")
            conn.execute(
                "UPDATE capital_lots SET status = ?, as_of = ?, updated_at = CURRENT_TIMESTAMP WHERE lot_id = ?",
                ("ACTIVE" if status == "ACTIVE" else status, timestamp, lot_id),
            )
            self._append_event(
                conn,
                portfolio_id=portfolio_id,
                event_type=event_type,
                lot_id=lot_id,
                amount=float(lot["amount"]),
                currency=str(lot["currency"]),
                idempotency_key=f"{idempotency_key}:event",
                as_of=timestamp,
            )
            return dict(conn.execute("SELECT * FROM capital_lots WHERE lot_id = ?", (lot_id,)).fetchone())

    def get_capital_lots(self, portfolio_id: str) -> list[dict[str, Any]]:
        """读取标准化资本快照，不把抵押品算作自由现金。 / Return normalized lots without treating collateral as free cash."""
        with self.db._conn() as conn:
            lots = conn.execute(
                "SELECT * FROM capital_lots WHERE portfolio_id = ? ORDER BY lot_id", (portfolio_id,)
            ).fetchall()
            output: list[dict[str, Any]] = []
            for lot in lots:
                origin = {
                    "asset_id": lot["asset_id"],
                    "source_engine": lot["source_engine"],
                    "source_lot_status": lot["status"],
                    "source_lot_as_of": lot["as_of"],
                }
                reservations = conn.execute(
                    """SELECT * FROM capital_reservations
                       WHERE portfolio_id = ? AND lot_id = ? AND status IN ('ALLOCATED', 'ENCUMBERED', 'FROZEN')
                       ORDER BY reservation_id""",
                    (portfolio_id, lot["lot_id"]),
                ).fetchall()
                occupied = sum(float(row["amount"]) for row in reservations)
                free = float(lot["amount"]) - occupied
                if free < -EPSILON:
                    raise CapitalLedgerError(f"capital lot has overallocated reservations: {lot['lot_id']}")
                for reservation in reservations:
                    output.append(
                        {
                            **origin,
                            "lot_id": f"{lot['lot_id']}:reservation:{reservation['reservation_id']}",
                            "source_lot_id": lot["lot_id"],
                            "source_lot_amount": float(lot["amount"]),
                            "amount": float(reservation["amount"]),
                            "currency": reservation["currency"],
                            "status": reservation["status"],
                            "owner_strategy_id": reservation["strategy_id"],
                            "collateralized_by": reservation["collateralized_by"],
                            "as_of": reservation["as_of"],
                            "allocation_eligible": bool(lot["allocation_eligible"]),
                        }
                    )
                if free > EPSILON:
                    free_status = "FREE"
                    if lot["status"] == "FROZEN" or not bool(lot["allocation_eligible"]):
                        free_status = "FROZEN"
                    elif lot["status"] == "SETTLED":
                        free_status = "SETTLED"
                    output.append(
                        {
                            **origin,
                            "lot_id": f"{lot['lot_id']}:free",
                            "source_lot_id": lot["lot_id"],
                            "source_lot_amount": float(lot["amount"]),
                            "amount": free,
                            "currency": lot["currency"],
                            "status": free_status,
                            "owner_strategy_id": None,
                            "collateralized_by": None,
                            "as_of": lot["as_of"],
                            "allocation_eligible": bool(lot["allocation_eligible"]),
                        }
                    )
            return output

    def get_summary(self, portfolio_id: str) -> dict[str, Any]:
        """汇总资本快照状态。 / Summarize normalized capital states."""
        lots = self.get_capital_lots(portfolio_id)
        result: dict[str, Any] = {status.lower(): 0.0 for status in CAPITAL_STATUSES}
        result["portfolio_id"] = portfolio_id
        result["lot_count"] = len({row["source_lot_id"] for row in lots})
        result["capital_row_count"] = len(lots)
        result["currency_totals"] = {}
        for row in lots:
            status = row["status"].lower()
            result[status] = result.get(status, 0.0) + float(row["amount"])
            by_currency = result["currency_totals"].setdefault(row["currency"], {})
            by_currency[status] = by_currency.get(status, 0.0) + float(row["amount"])
        return result

    def list_events(self, portfolio_id: str, limit: int = 100) -> list[dict[str, Any]]:
        """列出不可变资本事件。 / List immutable capital events."""
        if limit < 1 or limit > 1000:
            raise CapitalLedgerError("limit must be between 1 and 1000")
        with self.db._conn() as conn:
            rows = conn.execute(
                "SELECT * FROM capital_events WHERE portfolio_id = ? ORDER BY created_at DESC, event_id DESC LIMIT ?",
                (portfolio_id, limit),
            ).fetchall()
            result = []
            for row in rows:
                item = dict(row)
                try:
                    item["metadata"] = json.loads(item.pop("metadata_json"))
                except (TypeError, json.JSONDecodeError):
                    item["metadata"] = {}
                result.append(item)
            return result

    def _transition_reservation(
        self,
        *,
        portfolio_id: str,
        reservation_id: str,
        target_status: str | None,
        event_type: str,
        idempotency_key: str,
        as_of: str | None,
        collateralized_by: str | None = None,
        allowed_current: set[str] | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        self._required_text(portfolio_id, "portfolio_id")
        self._required_text(reservation_id, "reservation_id")
        self._required_text(idempotency_key, "idempotency_key")
        timestamp = as_of or _utc_now()
        with self.db.transaction() as conn:
            conn.execute("BEGIN IMMEDIATE")
            prior_event = self._find_event(conn, portfolio_id, idempotency_key)
            if prior_event:
                row = conn.execute(
                    "SELECT * FROM capital_reservations WHERE reservation_id = ? AND portfolio_id = ?",
                    (reservation_id, portfolio_id),
                ).fetchone()
                if row is None or prior_event["reservation_id"] != reservation_id or prior_event["event_type"] != event_type:
                    raise CapitalLedgerError("idempotency_key is already used by a different transition")
                return {**dict(row), "idempotent_replay": True}
            if self._find_reservation_by_key(conn, portfolio_id, idempotency_key):
                raise CapitalLedgerError("idempotency_key is already used by a reservation")
            row = conn.execute(
                "SELECT * FROM capital_reservations WHERE portfolio_id = ? AND reservation_id = ?",
                (portfolio_id, reservation_id),
            ).fetchone()
            if row is None:
                raise CapitalLedgerError(f"capital reservation is unavailable: {reservation_id}")
            current_status = str(row["status"])
            current_allowed = allowed_current or {"ALLOCATED", "ENCUMBERED"}
            if event_type == "CAPITAL_UNFROZEN":
                if current_status != "FROZEN":
                    raise CapitalLedgerError(f"cannot unfreeze reservation in status {current_status}")
                target_status = str(row["frozen_from_status"] or "ALLOCATED")
            elif current_status not in current_allowed:
                raise CapitalLedgerError(f"invalid reservation transition from {current_status} via {event_type}")
            if target_status is None:
                raise CapitalLedgerError("transition target status is required")

            frozen_from = current_status if target_status == "FROZEN" else None
            collateral_value = collateralized_by if target_status == "ENCUMBERED" else (
                row["collateralized_by"] if target_status == "FROZEN" else None
            )
            if target_status == "ENCUMBERED" and not collateralized_by:
                raise CapitalLedgerError("collateralized_by is required when encumbering capital")
            if event_type == "CAPITAL_UNFROZEN":
                collateral_value = row["collateralized_by"] if target_status == "ENCUMBERED" else None
            conn.execute(
                """UPDATE capital_reservations SET status = ?, collateralized_by = ?,
                   frozen_from_status = ?, as_of = ?, updated_at = CURRENT_TIMESTAMP
                   WHERE portfolio_id = ? AND reservation_id = ?""",
                (target_status, collateral_value, frozen_from, timestamp, portfolio_id, reservation_id),
            )
            self._append_event(
                conn,
                portfolio_id=portfolio_id,
                event_type=event_type,
                lot_id=row["lot_id"],
                reservation_id=reservation_id,
                strategy_id=row["strategy_id"],
                amount=float(row["amount"]),
                currency=row["currency"],
                idempotency_key=f"{idempotency_key}:event",
                as_of=timestamp,
                metadata=metadata or ({"collateralized_by": collateral_value} if collateral_value else {}),
            )
            updated = conn.execute(
                "SELECT * FROM capital_reservations WHERE reservation_id = ?", (reservation_id,)
            ).fetchone()
            return dict(updated)

    @staticmethod
    def _append_event(
        conn,
        *,
        portfolio_id: str,
        event_type: str,
        lot_id: str,
        amount: float,
        currency: str,
        idempotency_key: str,
        as_of: str,
        reservation_id: str | None = None,
        strategy_id: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        conn.execute(
            """INSERT INTO capital_events
               (event_id, portfolio_id, event_type, lot_id, reservation_id, strategy_id,
                amount, currency, idempotency_key, metadata_json, as_of)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                str(uuid.uuid4()), portfolio_id, event_type, lot_id, reservation_id,
                strategy_id, amount, currency, idempotency_key,
                json.dumps(metadata or {}, ensure_ascii=False, sort_keys=True), as_of,
            ),
        )

    @staticmethod
    def _find_event(conn, portfolio_id: str, idempotency_key: str):
        return conn.execute(
            "SELECT * FROM capital_events WHERE portfolio_id = ? AND idempotency_key IN (?, ?) ORDER BY created_at DESC LIMIT 1",
            (portfolio_id, idempotency_key, f"{idempotency_key}:event"),
        ).fetchone()

    @staticmethod
    def _find_reservation_by_key(conn, portfolio_id: str, idempotency_key: str):
        return conn.execute(
            "SELECT * FROM capital_reservations WHERE portfolio_id = ? AND idempotency_key = ?",
            (portfolio_id, idempotency_key),
        ).fetchone()

    @staticmethod
    def _assert_same_event(row, event_type: str, lot_id: str, amount: float, currency: str) -> None:
        if (
            row["event_type"] != event_type
            or row["lot_id"] != lot_id
            or abs(float(row["amount"]) - amount) > EPSILON
            or row["currency"] != currency
        ):
            raise CapitalLedgerError("idempotency_key replay payload does not match original event")

    @staticmethod
    def _assert_same_reservation(row, lot_id: str, strategy_id: str, amount: float, currency: str) -> None:
        if (
            row["lot_id"] != lot_id
            or row["strategy_id"] != strategy_id
            or abs(float(row["amount"]) - amount) > EPSILON
            or row["currency"] != currency
        ):
            raise CapitalLedgerError("idempotency_key replay payload does not match original reservation")

    @staticmethod
    def _positive_amount(value: float) -> float:
        try:
            amount = float(value)
        except (TypeError, ValueError) as exc:
            raise CapitalLedgerError("amount must be a positive finite number") from exc
        if not math.isfinite(amount) or amount <= 0:
            raise CapitalLedgerError("amount must be a positive finite number")
        return amount

    @staticmethod
    def _required_text(value: str, name: str) -> str:
        if not isinstance(value, str) or not value.strip():
            raise CapitalLedgerError(f"{name} is required")
        return value.strip()


def _utc_now() -> str:
    """返回UTC ISO时间。 / Return a UTC ISO timestamp."""
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
