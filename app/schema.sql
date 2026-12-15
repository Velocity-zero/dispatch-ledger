-- Idempotent crash-safe schema for The Dispatch Ledger

CREATE TABLE IF NOT EXISTS customer_cursors (
    customer_id TEXT PRIMARY KEY,
    next_expected_seq INTEGER NOT NULL DEFAULT 1,
    gap_detected_at INTEGER
);

CREATE TABLE IF NOT EXISTS customer_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    customer_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING',
    decision TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE (customer_id, seq)
);

CREATE INDEX IF NOT EXISTS idx_customer_events_customer_status
    ON customer_events (customer_id, status, seq);

CREATE TABLE IF NOT EXISTS orders (
    order_id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    sku TEXT NOT NULL,
    qty INTEGER NOT NULL,
    amount REAL NOT NULL,
    address TEXT NOT NULL DEFAULT '',
    state TEXT NOT NULL,
    failure_reason TEXT,
    cancel_seq INTEGER,
    notify_retry_count INTEGER NOT NULL DEFAULT 0,
    last_notify_drain_at INTEGER,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_orders_customer_seq
    ON orders (customer_id, seq);

CREATE INDEX IF NOT EXISTS idx_orders_state
    ON orders (state);

CREATE TABLE IF NOT EXISTS saga_steps (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id TEXT NOT NULL REFERENCES orders(order_id) ON DELETE RESTRICT,
    step_name TEXT NOT NULL,
    tool_name TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'IN_FLIGHT', 'SUCCEEDED', 'FAILED', 'COMPENSATED')),
    attempt_count INTEGER NOT NULL DEFAULT 0,
    idempotency_key TEXT,
    external_ref_id TEXT,
    last_error TEXT,
    updated_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE (order_id, step_name)
);

CREATE INDEX IF NOT EXISTS idx_saga_steps_order_status
    ON saga_steps (order_id, status);

CREATE TABLE IF NOT EXISTS audit_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    customer_id TEXT,
    order_id TEXT,
    seq INTEGER,
    decision TEXT NOT NULL,
    details_json TEXT,
    created_at TEXT NOT NULL DEFAULT (datetime('now'))
);

CREATE INDEX IF NOT EXISTS idx_audit_log_decision
    ON audit_log (decision, customer_id, seq);
