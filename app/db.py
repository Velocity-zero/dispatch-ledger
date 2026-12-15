"""Crash-safe SQLite database layer for The Dispatch Ledger."""

from __future__ import annotations

import os
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

DEFAULT_DB_PATH = Path("./data/dispatch_ledger.db")
SCHEMA_PATH = Path(__file__).resolve().parent / "schema.sql"


def get_db_path(db_path: str | Path | None = None) -> Path:
    """Resolve the SQLite database path from explicit argument or DB_PATH env var."""
    if db_path is not None:
        return Path(db_path)
    env_path = os.environ.get("DB_PATH")
    if env_path:
        return Path(env_path)
    return DEFAULT_DB_PATH


def _apply_pragmas(conn: sqlite3.Connection) -> None:
    """Enforce crash-safety and integrity PRAGMAs on every connection open."""
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=FULL;")
    conn.execute("PRAGMA foreign_keys=ON;")
    conn.execute("PRAGMA busy_timeout=5000;")


def get_connection(db_path: str | Path | None = None) -> sqlite3.Connection:
    """Open a SQLite connection with WAL, FULL sync, FK enforcement, and busy timeout."""
    resolved = get_db_path(db_path)
    if str(resolved) != ":memory:":
        resolved.parent.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(
        str(resolved),
        timeout=5.0,
        check_same_thread=False,
    )
    conn.row_factory = sqlite3.Row
    _apply_pragmas(conn)
    return conn


def init_db(db_path: str | Path | None = None) -> Path:
    """Idempotently initialize the SQLite database schema."""
    resolved = get_db_path(db_path)
    schema_sql = SCHEMA_PATH.read_text(encoding="utf-8")
    conn = get_connection(resolved)
    try:
        conn.executescript(schema_sql)
        # Re-apply PRAGMAs after executescript to be certain session state is consistent.
        _apply_pragmas(conn)
        conn.commit()
    finally:
        conn.close()
    return resolved


@contextmanager
def db_transaction(db_path: str | Path | None = None) -> Iterator[sqlite3.Connection]:
    """Yield a connection wrapped in an atomic transaction, committing or rolling back cleanly."""
    conn = get_connection(db_path)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
