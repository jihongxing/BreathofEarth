"""出借审计的文件和账本凭据。 / File and ledger evidence for lending audits."""

from __future__ import annotations

import hashlib
import json
import math
from datetime import datetime
from pathlib import Path


def canonical_json(value) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def digest(value) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


def read_json(path: Path):
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate JSON field")
            result[key] = value
        return result

    data = json.loads(path.read_text(encoding="utf-8-sig"), object_pairs_hook=unique)
    canonical_json(data).encode("utf-8")
    return data


def reservation_digest(conn, report) -> str:
    """绑定同一批已预留证券和抵押引用。 / Bind the reserved securities and collateral reference."""
    lot = conn.execute(
        "SELECT * FROM capital_lots WHERE portfolio_id=? AND lot_id=?",
        (report["portfolio_id"], report["lot_id"]),
    ).fetchone()
    if (not lot or lot["status"] != "ACTIVE" or not lot["allocation_eligible"]
            or lot["source_engine"].strip().lower() == "received_collateral"
            or lot["asset_id"] != report["security_id"] or lot["currency"] != report["currency"]):
        raise ValueError("ineligible or mismatched capital lot")
    rows = conn.execute(
        """SELECT * FROM capital_reservations
           WHERE lot_id=? AND status IN ('ALLOCATED', 'FROZEN', 'ENCUMBERED') ORDER BY reservation_id""",
        (lot["lot_id"],),
    ).fetchall()
    if (any(r["portfolio_id"] != lot["portfolio_id"] or r["currency"] != lot["currency"]
            or not math.isfinite(r["amount"]) for r in rows)
            or not math.isfinite(lot["amount"])
            or math.fsum(r["amount"] for r in rows) > lot["amount"] + 1e-8):
        raise ValueError("inconsistent capital allocation")
    active = [r for r in rows if r["strategy_id"] == "securities_lending"
              and r["status"] == "ALLOCATED" and not r["collateralized_by"]]
    if math.fsum(r["amount"] for r in active) + 1e-8 < report["capital_used"]:
        raise ValueError("insufficient active securities lending reservation")
    now = datetime.fromisoformat(report["as_of"].replace("Z", "+00:00"))
    for entry in [lot, *active]:
        observed = datetime.fromisoformat(entry["as_of"].replace("Z", "+00:00"))
        if observed.utcoffset() is None or not 0 <= (now - observed).total_seconds() <= 86400:
            raise ValueError("stale, invalid or future capital evidence")
    ref = report["collateral_ref"]
    conflict = conn.execute(
        """SELECT 1 FROM capital_reservations WHERE collateralized_by=?
               AND status IN ('ALLOCATED', 'FROZEN', 'ENCUMBERED')
           UNION ALL SELECT 1 FROM capital_lots WHERE (lot_id=? OR source_ref=?)
               AND allocation_eligible=1 AND status='ACTIVE' LIMIT 1""", (ref, ref, ref)
    ).fetchone()
    if conflict:
        raise ValueError("collateral already in use or allocatable")
    return digest([dict(lot), *map(dict, active)])


def verify_lending_receipt(db, report) -> None:
    """在只读快照中核对凭据、损益标记和资本预留。 / Check receipt, mark and allocations in a read snapshot."""
    with db._conn() as conn:
        row = conn.execute(
            """SELECT a.*, m.* FROM lending_accruals a
               JOIN operation_pnl_marks m ON m.mark_id=a.mark_id AND m.portfolio_id=a.portfolio_id
                 AND m.lot_id=a.lot_id AND m.strategy_id='securities_lending'
               WHERE a.portfolio_id=? AND a.lot_id=? AND a.accrual_end=?""",
            (report["portfolio_id"], report["lot_id"], report["accrual_end"]),
        ).fetchone()
        if (not row or row["report_digest"] != digest(report) or row["report_json"] != canonical_json(report)
                or row["mark_id"] != report["ledger_mark_id"]
                or any(row[k] != value for k, value in report["ledger_summary"].items() if k != "source")
                or row["source_json"] != canonical_json(report["ledger_summary"]["source"])
                or any(row[k] != report[k] for k in ("accrual_start", "collateral_ref", "evidence_digest"))
                or report["reservation_digest"] != reservation_digest(conn, report)):
            raise ValueError("unverified lending receipt")
