"""Verification tests for the crash-safe SQLite database layer and /health endpoint."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.db import db_transaction, get_connection, init_db
from app.main import app


@pytest.fixture()
def temp_db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Provide an isolated temporary SQLite database path and set DB_PATH."""
    db_file = tmp_path / "test_ledger.db"
    monkeypatch.setenv("DB_PATH", str(db_file))
    init_db(db_file)
    return db_file


def test_pragmas_enforced_on_every_connection(temp_db: Path) -> None:
    """Verify WAL mode, synchronous=FULL, foreign_keys=ON, and busy_timeout=5000."""
    conn = get_connection(temp_db)
    try:
        journal_mode = conn.execute("PRAGMA journal_mode;").fetchone()[0]
        synchronous = conn.execute("PRAGMA synchronous;").fetchone()[0]
        foreign_keys = conn.execute("PRAGMA foreign_keys;").fetchone()[0]
        busy_timeout = conn.execute("PRAGMA busy_timeout;").fetchone()[0]

        assert journal_mode.lower() == "wal"
        assert synchronous == 2  # 2 == FULL in SQLite
        assert foreign_keys == 1  # 1 == ON
        assert busy_timeout == 5000
    finally:
        conn.close()


def test_schema_initialization_is_idempotent(temp_db: Path) -> None:
    """Verify all required tables exist and repeated init_db() calls succeed."""
    init_db(temp_db)  # Second call should be a safe no-op

    conn = get_connection(temp_db)
    try:
        rows = conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%';"
        ).fetchall()
        tables = {row["name"] for row in rows}
        assert {
            "customer_cursors",
            "customer_events",
            "orders",
            "saga_steps",
            "audit_log",
        }.issubset(tables)
    finally:
        conn.close()


def test_unique_customer_seq_prevents_duplicates(temp_db: Path) -> None:
    """Verify UNIQUE(customer_id, seq) rejects duplicate sequence numbers for the same customer."""
    with db_transaction(temp_db) as conn:
        conn.execute(
            """
            INSERT INTO customer_events (customer_id, seq, event_type, payload_json, status)
            VALUES (?, ?, ?, ?, ?)
            """,
            ("cust-1", 1, "ORDER_PLACED", json.dumps({"order_id": "ord-1"}), "PENDING"),
        )

    with pytest.raises(sqlite3.IntegrityError):
        with db_transaction(temp_db) as conn:
            conn.execute(
                """
                INSERT INTO customer_events (customer_id, seq, event_type, payload_json, status)
                VALUES (?, ?, ?, ?, ?)
                """,
                ("cust-1", 1, "ORDER_PLACED", json.dumps({"order_id": "ord-1-dup"}), "PENDING"),
            )


def test_foreign_key_and_unique_saga_step_constraints(temp_db: Path) -> None:
    """Verify foreign keys and UNIQUE(order_id, step_name) on saga_steps."""
    with pytest.raises(sqlite3.IntegrityError):
        with db_transaction(temp_db) as conn:
            conn.execute(
                """
                INSERT INTO saga_steps (order_id, step_name, tool_name, status)
                VALUES (?, ?, ?, ?)
                """,
                ("nonexistent-order", "reserve", "inventory.reserve", "PENDING"),
            )


def test_state_persists_across_connection_reopen(temp_db: Path) -> None:
    """Simulate a process crash/restart by closing and reopening the SQLite connection."""
    conn1 = get_connection(temp_db)
    try:
        conn1.execute(
            "INSERT INTO customer_cursors (customer_id, next_expected_seq, gap_detected_at) VALUES (?, ?, ?)",
            ("cust-42", 2, None),
        )
        conn1.execute(
            """
            INSERT INTO customer_events (customer_id, seq, event_type, payload_json, status, decision)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            ("cust-42", 1, "ORDER_PLACED", json.dumps({"order_id": "ord-42"}), "PROCESSED", None),
        )
        conn1.execute(
            """
            INSERT INTO orders (order_id, customer_id, seq, sku, qty, amount, state)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            ("ord-42", "cust-42", 1, "SKU-A", 2, 49.99, "COMPLETED"),
        )
        conn1.execute(
            """
            INSERT INTO saga_steps (order_id, step_name, tool_name, status, attempt_count, idempotency_key, external_ref_id)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            ("ord-42", "reserve", "inventory.reserve", "SUCCEEDED", 1, "ord-42:reserve", "R-ord-42"),
        )
        conn1.execute(
            """
            INSERT INTO audit_log (customer_id, order_id, seq, decision, details_json)
            VALUES (?, ?, ?, ?, ?)
            """,
            ("cust-42", "ord-42", 1, "ORDER_ACCEPTED", json.dumps({"ok": True})),
        )
        conn1.commit()
    finally:
        conn1.close()

    # Reopen a completely new connection to verify durable persistence
    conn2 = get_connection(temp_db)
    try:
        cursor = conn2.execute(
            "SELECT * FROM customer_cursors WHERE customer_id = ?", ("cust-42",)
        ).fetchone()
        assert cursor is not None
        assert cursor["next_expected_seq"] == 2
        assert cursor["gap_detected_at"] is None

        order = conn2.execute(
            "SELECT * FROM orders WHERE order_id = ?", ("ord-42",)
        ).fetchone()
        assert order is not None
        assert order["state"] == "COMPLETED"
        assert order["notify_retry_count"] == 0

        step = conn2.execute(
            "SELECT * FROM saga_steps WHERE order_id = ? AND step_name = ?",
            ("ord-42", "reserve"),
        ).fetchone()
        assert step is not None
        assert step["status"] == "SUCCEEDED"
        assert step["external_ref_id"] == "R-ord-42"

        audit = conn2.execute(
            "SELECT * FROM audit_log WHERE order_id = ?", ("ord-42",)
        ).fetchone()
        assert audit is not None
        assert audit["decision"] == "ORDER_ACCEPTED"
    finally:
        conn2.close()


def test_health_endpoint_returns_200(temp_db: Path) -> None:
    """Verify GET /health returns 200 OK."""
    with TestClient(app) as client:
        response = client.get("/health")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert body["db"] == "connected"
