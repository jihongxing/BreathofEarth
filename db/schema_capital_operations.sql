-- 资本运营账本，仅记录研究和影子资本分配。 / Capital operations ledger for research and shadow allocations only.
CREATE TABLE IF NOT EXISTS capital_lots (
    lot_id TEXT PRIMARY KEY,
    portfolio_id TEXT NOT NULL,
    source_engine TEXT NOT NULL,
    source_ref TEXT,
    asset_id TEXT,
    amount REAL NOT NULL CHECK (amount > 0),
    currency TEXT NOT NULL DEFAULT 'USD',
    allocation_eligible INTEGER NOT NULL DEFAULT 1 CHECK (allocation_eligible IN (0, 1)),
    status TEXT NOT NULL DEFAULT 'ACTIVE'
        CHECK (status IN ('ACTIVE', 'FROZEN', 'SETTLED')),
    as_of TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_capital_lots_portfolio
ON capital_lots (portfolio_id, status, created_at);

CREATE TABLE IF NOT EXISTS capital_reservations (
    reservation_id TEXT PRIMARY KEY,
    portfolio_id TEXT NOT NULL,
    lot_id TEXT NOT NULL REFERENCES capital_lots(lot_id),
    strategy_id TEXT NOT NULL,
    amount REAL NOT NULL CHECK (amount > 0),
    currency TEXT NOT NULL DEFAULT 'USD',
    status TEXT NOT NULL DEFAULT 'ALLOCATED'
        CHECK (status IN ('ALLOCATED', 'ENCUMBERED', 'FROZEN', 'RELEASED', 'SETTLED')),
    collateralized_by TEXT,
    frozen_from_status TEXT,
    idempotency_key TEXT NOT NULL,
    as_of TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (portfolio_id, idempotency_key)
);

CREATE INDEX IF NOT EXISTS idx_capital_reservations_lot
ON capital_reservations (portfolio_id, lot_id, status);

CREATE INDEX IF NOT EXISTS idx_capital_reservations_strategy
ON capital_reservations (portfolio_id, strategy_id, status);

CREATE TABLE IF NOT EXISTS capital_events (
    event_id TEXT PRIMARY KEY,
    portfolio_id TEXT NOT NULL,
    event_type TEXT NOT NULL CHECK (
        event_type IN (
            'CAPITAL_ADDED', 'CAPITAL_RESERVED', 'CAPITAL_ENCUMBERED',
            'CAPITAL_RELEASED', 'CAPITAL_SETTLED', 'CAPITAL_FROZEN', 'CAPITAL_UNENCUMBERED',
            'CAPITAL_UNFROZEN', 'CAPITAL_LOT_FROZEN', 'CAPITAL_LOT_SETTLED'
        )
    ),
    lot_id TEXT NOT NULL,
    reservation_id TEXT,
    strategy_id TEXT,
    amount REAL NOT NULL CHECK (amount > 0),
    currency TEXT NOT NULL DEFAULT 'USD',
    idempotency_key TEXT NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    as_of TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (portfolio_id, idempotency_key)
);

CREATE INDEX IF NOT EXISTS idx_capital_events_lot
ON capital_events (portfolio_id, lot_id, created_at);

-- 逐笔运营事件以不可变原始证据记录现金流与损益归属。 / Store immutable operational cash and P&L evidence.
CREATE TABLE IF NOT EXISTS operation_events (
    event_id TEXT PRIMARY KEY,
    portfolio_id TEXT NOT NULL,
    strategy_id TEXT NOT NULL,
    lot_id TEXT REFERENCES capital_lots(lot_id),
    position_ref TEXT,
    parent_event_id TEXT UNIQUE REFERENCES operation_events(event_id),
    event_type TEXT NOT NULL CHECK (event_type IN (
        'TRADE', 'INCOME', 'EXECUTION_COST', 'FUNDING_COST', 'BROKER_COST',
        'LENDING_INCOME', 'AGENT_SPLIT', 'BORROW_FEE', 'TAX', 'CAPITAL_CHARGE',
        'FAILURE_COST', 'UNREALIZED_MARK', 'SETTLEMENT', 'REALIZED_PNL'
    )),
    amount REAL NOT NULL,
    currency TEXT NOT NULL,
    settlement_status TEXT NOT NULL CHECK (settlement_status IN ('SETTLED', 'PENDING', 'NOT_APPLICABLE')),
    borrower_id TEXT,
    collateral_ref TEXT,
    recall_ref TEXT,
    source TEXT NOT NULL,
    source_as_of TEXT NOT NULL,
    as_of TEXT NOT NULL,
    source_age_seconds REAL NOT NULL CHECK (source_age_seconds >= 0),
    idempotency_key TEXT NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (portfolio_id, idempotency_key),
    CHECK ((event_type = 'SETTLEMENT') = (parent_event_id IS NOT NULL)),
    CHECK ((event_type = 'UNREALIZED_MARK') = (settlement_status = 'NOT_APPLICABLE')),
    CHECK (event_type != 'SETTLEMENT' OR settlement_status = 'SETTLED'),
    CHECK (event_type NOT IN ('INCOME', 'LENDING_INCOME') OR amount >= 0),
    CHECK (event_type NOT IN ('EXECUTION_COST', 'FUNDING_COST', 'BROKER_COST', 'AGENT_SPLIT',
        'BORROW_FEE', 'TAX', 'CAPITAL_CHARGE', 'FAILURE_COST') OR amount <= 0)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS idx_operation_events_strategy_asof
ON operation_events (portfolio_id, strategy_id, as_of, event_id);

CREATE INDEX IF NOT EXISTS idx_operation_events_lot
ON operation_events (portfolio_id, lot_id, as_of);

-- SQLite 的 REPLACE 可能跳过删除触发器。 / SQLite REPLACE may bypass delete triggers.
CREATE TRIGGER IF NOT EXISTS trg_operation_events_no_replace
BEFORE INSERT ON operation_events
WHEN EXISTS (
    SELECT 1 FROM operation_events WHERE event_id=NEW.event_id OR parent_event_id=NEW.parent_event_id
        OR (portfolio_id=NEW.portfolio_id AND idempotency_key=NEW.idempotency_key)
)
BEGIN
    SELECT RAISE(ABORT, 'operation_events is append-only');
END;

CREATE TRIGGER IF NOT EXISTS trg_operation_events_no_update
BEFORE UPDATE ON operation_events
BEGIN
    SELECT RAISE(ABORT, 'operation_events is append-only');
END;

CREATE TRIGGER IF NOT EXISTS trg_operation_events_no_delete
BEFORE DELETE ON operation_events
BEGIN
    SELECT RAISE(ABORT, 'operation_events is append-only');
END;

-- 从逐笔明细派生损益快照，并保存可复核的事件摘要。 / Derive P&L marks with a reproducible event digest.
CREATE TABLE IF NOT EXISTS operation_pnl_marks (
    mark_id TEXT PRIMARY KEY,
    portfolio_id TEXT NOT NULL,
    strategy_id TEXT NOT NULL,
    lot_id TEXT,
    position_ref TEXT,
    period_start TEXT NOT NULL,
    period_end TEXT NOT NULL,
    as_of TEXT NOT NULL,
    currency TEXT NOT NULL,
    event_count INTEGER NOT NULL CHECK (event_count > 0),
    event_digest TEXT NOT NULL,
    gross_pnl REAL NOT NULL,
    realized_pnl REAL NOT NULL,
    unrealized_pnl REAL NOT NULL,
    execution_cost REAL NOT NULL CHECK (execution_cost >= 0),
    funding_cost REAL NOT NULL CHECK (funding_cost >= 0),
    broker_cost REAL NOT NULL CHECK (broker_cost >= 0),
    borrow_fee REAL NOT NULL CHECK (borrow_fee >= 0),
    tax_cost REAL NOT NULL CHECK (tax_cost >= 0),
    capital_charge REAL NOT NULL CHECK (capital_charge >= 0),
    failure_cost REAL NOT NULL CHECK (failure_cost >= 0),
    economic_pnl REAL NOT NULL,
    settled_gross_pnl REAL NOT NULL,
    settled_costs REAL NOT NULL CHECK (settled_costs >= 0),
    settled_economic_pnl REAL NOT NULL,
    source_json TEXT NOT NULL,
    source_as_of_min TEXT NOT NULL,
    source_as_of_max TEXT NOT NULL,
    freshness_status TEXT NOT NULL CHECK (freshness_status IN ('FRESH', 'STALE', 'UNAVAILABLE')),
    idempotency_key TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (portfolio_id, idempotency_key),
    CHECK (ABS(gross_pnl - realized_pnl - unrealized_pnl) <= 0.01),
    CHECK (ABS(settled_economic_pnl - settled_gross_pnl + settled_costs) <= 0.01),
    CHECK (ABS(economic_pnl - gross_pnl + execution_cost + funding_cost + broker_cost
        + borrow_fee + tax_cost + capital_charge + failure_cost) <= 0.01)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS idx_operation_pnl_marks_strategy
ON operation_pnl_marks (portfolio_id, strategy_id, period_end, mark_id);

CREATE TRIGGER IF NOT EXISTS trg_operation_pnl_marks_no_replace
BEFORE INSERT ON operation_pnl_marks
WHEN EXISTS (
    SELECT 1 FROM operation_pnl_marks WHERE mark_id=NEW.mark_id
        OR (portfolio_id=NEW.portfolio_id AND idempotency_key=NEW.idempotency_key)
)
BEGIN
    SELECT RAISE(ABORT, 'operation_pnl_marks is append-only');
END;

CREATE TRIGGER IF NOT EXISTS trg_operation_pnl_marks_no_update
BEFORE UPDATE ON operation_pnl_marks
BEGIN
    SELECT RAISE(ABORT, 'operation_pnl_marks is append-only');
END;

CREATE TRIGGER IF NOT EXISTS trg_operation_pnl_marks_no_delete
BEFORE DELETE ON operation_pnl_marks
BEGIN
    SELECT RAISE(ABORT, 'operation_pnl_marks is append-only');
END;

-- 同一证券批次或抵押品的计息区间不得重叠。 / Neither a loan lot nor its collateral can accrue twice.
CREATE TABLE IF NOT EXISTS lending_accruals (
    portfolio_id TEXT NOT NULL,
    lot_id TEXT NOT NULL REFERENCES capital_lots(lot_id),
    accrual_start TEXT NOT NULL,
    accrual_end TEXT NOT NULL CHECK (accrual_end >= accrual_start),
    collateral_ref TEXT NOT NULL,
    evidence_digest TEXT NOT NULL,
    mark_id TEXT NOT NULL UNIQUE REFERENCES operation_pnl_marks(mark_id),
    report_digest TEXT NOT NULL,
    report_json TEXT NOT NULL,
    PRIMARY KEY (portfolio_id, lot_id, accrual_end)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS idx_lending_collateral ON lending_accruals(collateral_ref, accrual_end);
CREATE INDEX IF NOT EXISTS idx_lending_lot ON lending_accruals(lot_id, accrual_end);

CREATE TRIGGER IF NOT EXISTS trg_lending_accruals_no_overlap
BEFORE INSERT ON lending_accruals
WHEN EXISTS (
    SELECT 1 FROM lending_accruals
    WHERE mark_id = NEW.mark_id OR (
        (lot_id = NEW.lot_id OR collateral_ref = NEW.collateral_ref)
        AND accrual_start <= NEW.accrual_end AND accrual_end >= NEW.accrual_start
    )
)
BEGIN
    SELECT RAISE(ABORT, 'overlapping lending accrual or reused mark');
END;

CREATE TRIGGER IF NOT EXISTS trg_lending_accruals_no_update
BEFORE UPDATE ON lending_accruals
BEGIN
    SELECT RAISE(ABORT, 'lending_accruals is append-only');
END;

CREATE TRIGGER IF NOT EXISTS trg_lending_accruals_no_delete
BEFORE DELETE ON lending_accruals
BEGIN
    SELECT RAISE(ABORT, 'lending_accruals is append-only');
END;
