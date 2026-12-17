"""只追加的研究运营流水和损益快照。 / Append-only research operation journal and P&L marks."""

from __future__ import annotations

from contextlib import contextmanager, nullcontext
from datetime import datetime, timezone
import hashlib
import json
import math
import sqlite3
from typing import Any
import uuid

from db.database import Database
from engine.capital_pnl import PnlInput, calculate_economic_pnl
from engine.strategy_registry import get_capital_operation


COSTS = {
    "EXECUTION_COST": "execution_cost",
    "FUNDING_COST": "funding_cost",
    "AGENT_SPLIT": "broker_cost",
    "BROKER_COST": "broker_cost",
    "BORROW_FEE": "borrow_fee",
    "TAX": "tax_cost",
    "CAPITAL_CHARGE": "capital_charge",
    "FAILURE_COST": "failure_cost",
}
EARNINGS = {"INCOME", "LENDING_INCOME", "REALIZED_PNL"}
EVENT_TYPES = EARNINGS | COSTS.keys() | {"TRADE", "UNREALIZED_MARK", "SETTLEMENT"}


class OperationLedgerError(ValueError):
    """运营账校验失败。 / Invalid operation journal entry or reporting scope."""


def _text(value, name):
    if not isinstance(value, str) or not value.strip():
        raise OperationLedgerError(f"{name} must be nonempty text")
    return value.strip()


def _utc(value, *, end=False):
    text = _text(value, "timestamp")
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if len(text) == 10:
            parsed = parsed.replace(tzinfo=timezone.utc)
            if end:
                parsed = parsed.replace(hour=23, minute=59, second=59, microsecond=999999)
        if parsed.tzinfo is None:
            raise ValueError
        return parsed.astimezone(timezone.utc)
    except (ValueError, OverflowError) as exc:
        raise OperationLedgerError("timestamp requires an ISO date or explicit timezone") from exc


def _iso(value):
    return value.isoformat(timespec="microseconds").replace("+00:00", "Z")


def _json(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


def _scope(portfolio_id, strategy_id, currency, lot_id, position_ref):
    try:
        get_capital_operation(_text(strategy_id, "strategy_id"))
    except KeyError as exc:
        raise OperationLedgerError("unregistered capital operation") from exc
    code = _text(currency, "currency").upper()
    if len(code) != 3 or not code.isascii() or not code.isalpha():
        raise OperationLedgerError("invalid currency")
    return {
        "portfolio_id": _text(portfolio_id, "portfolio_id"),
        "strategy_id": strategy_id.strip(),
        "currency": code,
        "lot_id": _text(lot_id, "lot_id") if lot_id is not None else None,
        "position_ref": _text(position_ref, "position_ref") if position_ref is not None else None,
    }


def _normalize(*, portfolio_id, strategy_id, event_type, amount, as_of, source, source_as_of,
               idempotency_key, lot_id=None, position_ref=None, currency="USD", metadata=None,
               parent_event_id=None, event_id=None, borrower_id=None, collateral_ref=None,
               recall_ref=None, settlement_status=None, max_source_age_seconds=86400):
    event = _scope(portfolio_id, strategy_id, currency, lot_id, position_ref)
    kind = _text(event_type, "event_type").upper()
    if kind not in EVENT_TYPES:
        raise OperationLedgerError("unsupported event_type")
    if type(amount) not in (int, float) or not math.isfinite(amount):
        raise OperationLedgerError("amount must be finite")
    if (kind in COSTS and amount > 0) or (kind in {"INCOME", "LENDING_INCOME"} and amount < 0):
        raise OperationLedgerError("invalid amount sign for event_type")
    if (kind == "SETTLEMENT") != (parent_event_id is not None):
        raise OperationLedgerError("only a settlement must reference its parent_event_id")
    allowed = ("PENDING", "SETTLED")
    if kind == "SETTLEMENT":
        allowed = ("SETTLED",)
    elif kind == "UNREALIZED_MARK":
        allowed = ("NOT_APPLICABLE",)
    if settlement_status is None:
        settlement_status = allowed[0]
    if settlement_status not in allowed:
        raise OperationLedgerError("invalid settlement_status")
    if type(max_source_age_seconds) is not int or not 0 <= max_source_age_seconds <= 86400:
        raise OperationLedgerError("invalid source age limit")
    effective = _utc(as_of)
    observed = _utc(source_as_of)
    age = (effective - observed).total_seconds()
    if not 0 <= age <= max_source_age_seconds:
        raise OperationLedgerError("future or stale source_as_of")
    if metadata is not None and not isinstance(metadata, dict):
        raise OperationLedgerError("metadata must be a mapping")
    for field, value in (("parent_event_id", parent_event_id), ("borrower_id", borrower_id),
                         ("collateral_ref", collateral_ref), ("recall_ref", recall_ref)):
        event[field] = _text(value, field) if value is not None else None
    if event_id is not None:
        event["event_id"] = _text(event_id, "event_id")
    event.update(
        event_type=kind, amount=float(amount), settlement_status=settlement_status,
        source=_text(source, "source"), source_as_of=_iso(observed), as_of=_iso(effective),
        source_age_seconds=age, metadata_json=_json(metadata or {}),
        idempotency_key=_text(idempotency_key, "idempotency_key"),
    )
    return event


def _insert(conn, table, key, values):
    prior = conn.execute(
        f"SELECT * FROM {table} WHERE portfolio_id=? AND idempotency_key=?",
        (values["portfolio_id"], values["idempotency_key"]),
    ).fetchone()
    if prior:
        if any(prior[name] != v for name, v in values.items()):
            raise OperationLedgerError("idempotency key conflict")
        return prior[key], True
    values.setdefault(key, str(uuid.uuid4()))
    columns = ", ".join(values)
    placeholders = ", ".join("?" for _ in values)
    try:
        conn.execute(f"INSERT INTO {table} ({columns}) VALUES ({placeholders})", tuple(values.values()))
    except sqlite3.IntegrityError as exc:
        raise OperationLedgerError(f"duplicate or invalid {table} row: {exc}") from exc
    return values[key], False


def _check_links(conn, event):
    if event["lot_id"] is not None:
        lot = conn.execute(
            "SELECT currency, allocation_eligible FROM capital_lots WHERE portfolio_id=? AND lot_id=?",
            (event["portfolio_id"], event["lot_id"]),
        ).fetchone()
        if not lot or not lot["allocation_eligible"] or lot["currency"] != event["currency"]:
            raise OperationLedgerError("capital lot is missing, ineligible or currency mismatched")
    if event["event_type"] == "SETTLEMENT":
        parent = conn.execute(
            "SELECT * FROM operation_events WHERE event_id=?", (event["parent_event_id"],)
        ).fetchone()
        fields = ("portfolio_id", "strategy_id", "currency", "lot_id", "position_ref", "amount")
        optional = ("borrower_id", "collateral_ref", "recall_ref")
        if (not parent or parent["settlement_status"] != "PENDING" or parent["as_of"] > event["as_of"]
                or any(parent[field] != event[field] for field in fields)
                or any(event[field] is not None and parent[field] != event[field] for field in optional)):
            raise OperationLedgerError("missing, mismatched or non-pending settlement parent")


def _public(row):
    item = dict(row)
    item["metadata"] = json.loads(item.pop("metadata_json"))
    return item


class OperationLedger:
    def __init__(self, db: Database):
        self.db = db

    @contextmanager
    def _write(self, conn):
        if conn is None:
            with self.db.transaction() as owned:
                owned.execute("BEGIN IMMEDIATE")
                yield owned
        else:
            if not conn.in_transaction:
                raise OperationLedgerError("external connection requires an active transaction")
            conn.execute("SAVEPOINT operation_batch")
            try:
                yield conn
            except BaseException:
                conn.execute("ROLLBACK TO operation_batch")
                raise
            finally:
                conn.execute("RELEASE operation_batch")

    def record_event(self, *, conn=None, **event):
        return self.record_events([event], conn=conn)[0]

    def record_events(self, events, *, conn=None):
        """原子写入有符号流水，成本为负，估值记变动额，成交本金不计损益。
        Append signed rows atomically. Costs are negative, marks are deltas and trades exclude P&L.
        """
        try:
            rows = [_normalize(**event) for event in events]
        except (ValueError, TypeError, OverflowError) as exc:
            raise OperationLedgerError(str(exc)) from exc
        if not rows:
            raise OperationLedgerError("empty event batch")
        written = []
        with self._write(conn) as tx:
            for row in rows:
                _check_links(tx, row)
                event_id, replay = _insert(tx, "operation_events", "event_id", row)
                written.append({**_public(row), "event_id": event_id, "idempotent_replay": replay})
        return written

    def list_events(self, portfolio_id, strategy_id, *, period_start=None, period_end=None,
                    currency="USD", lot_id=None, position_ref=None, conn=None):
        scope = _scope(portfolio_id, strategy_id, currency, lot_id, position_ref)
        start = _iso(_utc(period_start)) if period_start is not None else None
        end = _iso(_utc(period_end, end=True)) if period_end is not None else None
        if start and end and start > end:
            raise OperationLedgerError("inverted reporting period")
        where = ["e.portfolio_id=:portfolio_id", "e.strategy_id=:strategy_id"]
        for field in ("lot_id", "position_ref"):
            if scope[field] is not None:
                where.append(f"e.{field}=:{field}")
        if start:
            where.append("e.as_of>=:start")
        if end:
            where.append("e.as_of<=:end")
        with self.db._conn() if conn is None else nullcontext(conn) as tx:
            records = tx.execute(
                f"""SELECT e.*, p.event_type AS parent_type
                    FROM operation_events e LEFT JOIN operation_events p ON p.event_id=e.parent_event_id
                    WHERE {' AND '.join(where)} ORDER BY e.as_of,e.event_id""",
                {**scope, "start": start, "end": end},
            ).fetchall()
        if any(row["currency"] != scope["currency"] for row in records):
            raise OperationLedgerError("currency mismatch in operation journal")
        return [_public(row) for row in records]

    def summarize(self, portfolio_id, strategy_id, *, period_start=None, period_end=None,
                  currency="USD", lot_id=None, position_ref=None, conn=None) -> dict[str, Any]:
        """按事件时点汇总，结算仅影响到账额。 / Summarize by event time, counting settlement only in settled totals."""
        scope = _scope(portfolio_id, strategy_id, currency, lot_id, position_ref)
        rows = self.list_events(**scope, period_start=period_start, period_end=period_end, conn=conn)
        if not rows:
            raise OperationLedgerError("no events for reporting scope")
        costs = {field: [] for field in sorted(set(COSTS.values()))}
        realized, unrealized, settled_gross, settled_costs = [], [], [], []
        for row in rows:
            kind, amount = row["event_type"], row["amount"]
            if kind in EARNINGS:
                realized.append(amount)
            elif kind == "UNREALIZED_MARK":
                unrealized.append(amount)
            elif kind in COSTS:
                costs[COSTS[kind]].append(-amount)
            if row["settlement_status"] == "SETTLED":
                parent_type = row["parent_type"] or kind
                if parent_type in EARNINGS:
                    settled_gross.append(amount)
                elif parent_type in COSTS:
                    settled_costs.append(-amount)
        cost_summary = {name: math.fsum(values) for name, values in costs.items()}
        # 当期结算可能属于往期成本，单列现金口径。 / Settled costs can originate in earlier periods.
        gross, settled = math.fsum(realized + unrealized), math.fsum(settled_gross)
        pnl = calculate_economic_pnl(PnlInput(
            gross_pnl=gross, realized_pnl=math.fsum(realized), unrealized_pnl=math.fsum(unrealized),
            settled_gross_pnl=settled, settled_costs=0.0, **cost_summary,
        ))
        times = [row["source_as_of"] for row in rows]
        end = _utc(period_end, end=True) if period_end else _utc(rows[-1]["as_of"])
        # 历史账期按期末与最新来源的时间差标注，实时观察另行检查各来源。 / Age the last source at period close.
        fresh = (end - _utc(max(times))).total_seconds() <= 86400
        return {
            **scope, "period_start": _iso(_utc(period_start)) if period_start else rows[0]["as_of"],
            "period_end": _iso(end),
            "as_of": rows[-1]["as_of"], "event_count": len(rows),
            "event_digest": hashlib.sha256(_json(rows).encode()).hexdigest(),
            "source": sorted({row["source"] for row in rows}), "source_as_of_min": min(times),
            "source_as_of_max": max(times), "freshness_status": "FRESH" if fresh else "STALE",
            **cost_summary, "gross_pnl": gross, "realized_pnl": pnl.realized_pnl,
            "unrealized_pnl": pnl.unrealized_pnl, "economic_pnl": pnl.economic_pnl,
            "settled_gross_pnl": settled, "settled_costs": math.fsum(settled_costs),
            "settled_economic_pnl": settled - math.fsum(settled_costs),
        }

    def mark_pnl(self, portfolio_id, strategy_id, *, idempotency_key, conn=None, **filters):
        """在同一事务中重建并保存期间损益。 / Rebuild and persist a period mark in one transaction."""
        key = _text(idempotency_key, "idempotency_key")
        with self._write(conn) as tx:
            mark = self.summarize(portfolio_id, strategy_id, conn=tx, **filters)
            row = {**mark, "idempotency_key": key}
            row["source_json"] = _json(row.pop("source"))
            mark_id, replay = _insert(tx, "operation_pnl_marks", "mark_id", row)
            return {**mark, "mark_id": mark_id, "idempotency_key": key, "idempotent_replay": replay}
