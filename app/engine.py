"""Per-customer ordering, gap handling, dead-lettering, and drain engine (Rules 2.1 - 2.8)."""

from __future__ import annotations

import json
import os
import sqlite3
from pathlib import Path
from typing import Any, Callable

import httpx

from app.db import db_transaction, get_connection
from app.saga import (
    execute_cancellation,
    execute_forward_saga,
    process_notice_pending_retries,
    resume_in_progress_orders,
)
from app.tools_client import ToolsClient
from app.validator import PlanValidationError, validate_plan

GAP_SKIP_TICKS = 5

CANCELLABLE_ORDER_STATES: frozenset[str] = frozenset(
    {
        "COMPLETED",
        "NOTICE_PENDING",
        "NEEDS_HUMAN",
    }
)

REPORTED_DECISION_KINDS: frozenset[str] = frozenset(
    {
        "DEAD_LETTER",
        "GAP_SKIPPED",
        "LATE_DROPPED",
        "EVENT_CONFLICT",
        "PLAN_REJECTED",
        "CANCEL_REJECTED",
        "CANCEL_NOOP",
    }
)

PlanFetcher = Callable[[dict[str, Any]], dict[str, Any]]


def default_plan_fetcher(order_payload: dict[str, Any]) -> dict[str, Any]:
    """Fetch a plan for an ORDER_PLACED payload from the configured tools_mock server."""
    base_url = os.environ.get("TOOLS_BASE_URL", "http://localhost:8100").rstrip("/")
    response = httpx.post(
        f"{base_url}/plan",
        json={"order": order_payload},
        timeout=10.0,
    )
    response.raise_for_status()
    return response.json()


def _canonical_json(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"))


def _extract_order_id(payload: Any) -> str | None:
    if isinstance(payload, dict):
        oid = payload.get("order_id")
        if isinstance(oid, str) and oid:
            return oid
    return None


def _is_strict_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_strict_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _record_audit(
    conn: sqlite3.Connection,
    *,
    customer_id: str | None,
    order_id: str | None,
    seq: int | None,
    decision: str,
    details: dict[str, Any] | None = None,
) -> None:
    conn.execute(
        """
        INSERT INTO audit_log (customer_id, order_id, seq, decision, details_json)
        VALUES (?, ?, ?, ?, ?)
        """,
        (
            customer_id,
            order_id,
            seq,
            decision,
            _canonical_json(details) if details is not None else None,
        ),
    )


def ingest_events(
    events: list[dict[str, Any]],
    db_path: str | Path | None = None,
) -> dict[str, int]:
    """Durably store incoming events in a single SQLite transaction.

    Handles:
    - Identical duplicate (customer_id, seq): silently ignored.
    - Conflicting duplicate (customer_id, seq): first wins, emits EVENT_CONFLICT.
    - Late arrival for a seq already skipped by a gap: discarded, emits LATE_DROPPED.
    """
    accepted = 0
    ignored = 0
    conflicts = 0
    late_dropped = 0

    with db_transaction(db_path) as conn:
        for event in events:
            customer_id = event["customer_id"]
            seq = event["seq"]
            event_type = event["type"]
            payload = event.get("payload")
            payload_json = _canonical_json(payload)
            incoming_order_id = _extract_order_id(payload)

            conn.execute(
                """
                INSERT OR IGNORE INTO customer_cursors (customer_id, next_expected_seq)
                VALUES (?, 1)
                """,
                (customer_id,),
            )

            cursor_row = conn.execute(
                "SELECT next_expected_seq FROM customer_cursors WHERE customer_id = ?",
                (customer_id,),
            ).fetchone()
            next_expected_seq = cursor_row["next_expected_seq"]

            existing = conn.execute(
                """
                SELECT event_type, payload_json
                FROM customer_events
                WHERE customer_id = ? AND seq = ?
                """,
                (customer_id, seq),
            ).fetchone()

            if existing is not None:
                if existing["event_type"] == event_type and existing["payload_json"] == payload_json:
                    ignored += 1
                    continue

                # Conflicting duplicate: first event wins, record EVENT_CONFLICT
                existing_payload = json.loads(existing["payload_json"])
                conflict_order_id = _extract_order_id(existing_payload) or incoming_order_id
                _record_audit(
                    conn,
                    customer_id=customer_id,
                    order_id=conflict_order_id,
                    seq=seq,
                    decision="EVENT_CONFLICT",
                    details={
                        "existing_type": existing["event_type"],
                        "incoming_type": event_type,
                    },
                )
                conflicts += 1
                continue

            if seq < next_expected_seq:
                # This seq was already skipped by a prior gap
                _record_audit(
                    conn,
                    customer_id=customer_id,
                    order_id=incoming_order_id,
                    seq=seq,
                    decision="LATE_DROPPED",
                    details={"event_type": event_type, "next_expected_seq": next_expected_seq},
                )
                late_dropped += 1
                continue

            conn.execute(
                """
                INSERT INTO customer_events (customer_id, seq, event_type, payload_json, status)
                VALUES (?, ?, ?, ?, 'PENDING')
                """,
                (customer_id, seq, event_type, payload_json),
            )
            accepted += 1

    return {
        "accepted": accepted,
        "ignored": ignored,
        "conflicts": conflicts,
        "late_dropped": late_dropped,
    }


def _validate_event_payload(event_type: str, payload: Any) -> str | None:
    """Return an error reason if the event payload is malformed, else None."""
    if not isinstance(payload, dict):
        return "Payload must be a JSON object"

    if event_type == "ORDER_PLACED":
        required = ("order_id", "sku", "qty", "amount", "address")
        missing = [k for k in required if k not in payload or payload[k] is None]
        if missing:
            return f"Missing required fields: {missing}"
        if not isinstance(payload["order_id"], str) or not payload["order_id"].strip():
            return "Invalid order_id"
        if not isinstance(payload["sku"], str) or not payload["sku"].strip():
            return "Invalid sku"
        if not isinstance(payload["address"], str) or not payload["address"].strip():
            return "Invalid address"
        if not _is_strict_int(payload["qty"]):
            return "qty must be an integer"
        if not _is_strict_number(payload["amount"]):
            return "amount must be a number"
        return None

    if event_type == "ORDER_CANCELLED":
        oid = payload.get("order_id")
        if not isinstance(oid, str) or not oid.strip():
            return "Missing or invalid order_id"
        return None

    return f"Unknown event type: {event_type}"


def _mark_dead_letter(
    conn: sqlite3.Connection,
    *,
    event_id_pk: int,
    customer_id: str,
    seq: int,
    order_id: str | None,
    reason: str,
) -> None:
    conn.execute(
        """
        UPDATE customer_events
        SET status = 'DEAD_LETTER', decision = 'DEAD_LETTER'
        WHERE id = ?
        """,
        (event_id_pk,),
    )
    _record_audit(
        conn,
        customer_id=customer_id,
        order_id=order_id,
        seq=seq,
        decision="DEAD_LETTER",
        details={"reason": reason},
    )
    conn.execute(
        """
        UPDATE customer_cursors
        SET next_expected_seq = next_expected_seq + 1, gap_detected_at = NULL
        WHERE customer_id = ?
        """,
        (customer_id,),
    )


def _prepare_order_placed(
    conn: sqlite3.Connection,
    *,
    event_id_pk: int,
    customer_id: str,
    seq: int,
    payload: dict[str, Any],
    plan_fetcher: PlanFetcher,
) -> str | None:
    """Validate plan and persist order + saga_steps. Returns order_id if ready for saga execution."""
    order_id = payload["order_id"]

    existing_order = conn.execute(
        "SELECT order_id FROM orders WHERE order_id = ?",
        (order_id,),
    ).fetchone()
    if existing_order is not None:
        _mark_dead_letter(
            conn,
            event_id_pk=event_id_pk,
            customer_id=customer_id,
            seq=seq,
            order_id=order_id,
            reason=f"Duplicate order_id '{order_id}'",
        )
        return None

    try:
        raw_plan = plan_fetcher(payload)
        validated_plan = validate_plan(raw_plan, payload)
    except (PlanValidationError, Exception) as exc:
        reason = str(exc)
        conn.execute(
            """
            INSERT INTO orders (order_id, customer_id, seq, sku, qty, amount, address, state, failure_reason)
            VALUES (?, ?, ?, ?, ?, ?, ?, 'REJECTED_PLAN', ?)
            """,
            (
                order_id,
                customer_id,
                seq,
                payload["sku"],
                payload["qty"],
                payload["amount"],
                payload["address"],
                reason,
            ),
        )
        conn.execute(
            """
            UPDATE customer_events
            SET status = 'PROCESSED', decision = 'PLAN_REJECTED'
            WHERE id = ?
            """,
            (event_id_pk,),
        )
        _record_audit(
            conn,
            customer_id=customer_id,
            order_id=order_id,
            seq=seq,
            decision="PLAN_REJECTED",
            details={"reason": reason},
        )
        conn.execute(
            """
            UPDATE customer_cursors
            SET next_expected_seq = next_expected_seq + 1, gap_detected_at = NULL
            WHERE customer_id = ?
            """,
            (customer_id,),
        )
        return None

    conn.execute(
        """
        INSERT INTO orders (order_id, customer_id, seq, sku, qty, amount, address, state, failure_reason)
        VALUES (?, ?, ?, ?, ?, ?, ?, 'PENDING', NULL)
        """,
        (
            order_id,
            customer_id,
            seq,
            payload["sku"],
            payload["qty"],
            payload["amount"],
            payload["address"],
        ),
    )

    for step_id in validated_plan.execution_order:
        step = validated_plan.steps[step_id]
        conn.execute(
            """
            INSERT INTO saga_steps (order_id, step_name, tool_name, status, idempotency_key)
            VALUES (?, ?, ?, 'PENDING', ?)
            """,
            (order_id, step.id, step.tool, f"{order_id}:{step.id}"),
        )

    conn.execute(
        """
        UPDATE customer_events
        SET status = 'PROCESSED', decision = NULL
        WHERE id = ?
        """,
        (event_id_pk,),
    )
    _record_audit(
        conn,
        customer_id=customer_id,
        order_id=order_id,
        seq=seq,
        decision="ORDER_PLANNED",
        details={
            "execution_order": list(validated_plan.execution_order),
            "notification_body": validated_plan.steps["notify"].args["body"],
        },
    )
    conn.execute(
        """
        UPDATE customer_cursors
        SET next_expected_seq = next_expected_seq + 1, gap_detected_at = NULL
        WHERE customer_id = ?
        """,
        (customer_id,),
    )
    return order_id


def _prepare_order_cancelled(
    conn: sqlite3.Connection,
    *,
    event_id_pk: int,
    customer_id: str,
    seq: int,
    payload: dict[str, Any],
) -> str | None:
    """Validate cancellation target. Returns order_id if ready for external cancellation."""
    order_id = payload["order_id"]

    order_row = conn.execute(
        "SELECT order_id, customer_id, state FROM orders WHERE order_id = ?",
        (order_id,),
    ).fetchone()

    if order_row is None:
        _mark_dead_letter(
            conn,
            event_id_pk=event_id_pk,
            customer_id=customer_id,
            seq=seq,
            order_id=order_id,
            reason=f"Cannot cancel unknown order '{order_id}'",
        )
        return None

    if order_row["customer_id"] != customer_id:
        _mark_dead_letter(
            conn,
            event_id_pk=event_id_pk,
            customer_id=customer_id,
            seq=seq,
            order_id=order_id,
            reason=f"Order '{order_id}' belongs to a different customer",
        )
        return None

    if order_row["state"] not in CANCELLABLE_ORDER_STATES:
        conn.execute(
            """
            UPDATE customer_events
            SET status = 'PROCESSED', decision = 'CANCEL_NOOP'
            WHERE id = ?
            """,
            (event_id_pk,),
        )
        _record_audit(
            conn,
            customer_id=customer_id,
            order_id=order_id,
            seq=seq,
            decision="CANCEL_NOOP",
            details={"prior_state": order_row["state"]},
        )
        conn.execute(
            """
            UPDATE customer_cursors
            SET next_expected_seq = next_expected_seq + 1, gap_detected_at = NULL
            WHERE customer_id = ?
            """,
            (customer_id,),
        )
        return None

    conn.execute(
        """
        UPDATE orders
        SET state = 'CANCELLING', cancel_seq = ?, updated_at = datetime('now')
        WHERE order_id = ?
        """,
        (seq, order_id),
    )
    conn.execute(
        """
        UPDATE customer_events
        SET status = 'PROCESSED', decision = NULL
        WHERE id = ?
        """,
        (event_id_pk,),
    )
    conn.execute(
        """
        UPDATE customer_cursors
        SET next_expected_seq = next_expected_seq + 1, gap_detected_at = NULL
        WHERE customer_id = ?
        """,
        (customer_id,),
    )
    return order_id


def drain(
    now: int,
    db_path: str | Path | None = None,
    plan_fetcher: PlanFetcher | None = None,
    tools_client: ToolsClient | None = None,
) -> int:
    """Process all eligible work at logical tick `now`.

    1. Resume any non-terminal orders left in-progress (crash recovery).
    2. Retry eligible NOTICE_PENDING orders (at most 1 attempt per strictly newer `now`).
    3. Drain pending customer events in strict per-customer seq order.

    Idempotent when re-called with the same `now`.
    """
    client = tools_client or ToolsClient()
    fetcher = plan_fetcher or client.get_plan

    processed = 0
    processed += resume_in_progress_orders(now, client, db_path)
    processed += process_notice_pending_retries(now, client, db_path)

    conn = get_connection(db_path)
    try:
        customer_rows = conn.execute(
            """
            SELECT DISTINCT customer_id
            FROM customer_events
            WHERE status = 'PENDING'
            ORDER BY customer_id ASC
            """
        ).fetchall()
    finally:
        conn.close()

    for crow in customer_rows:
        customer_id = crow["customer_id"]

        while True:
            action_kind: str | None = None
            action_order_id: str | None = None

            with db_transaction(db_path) as conn:
                cursor_row = conn.execute(
                    """
                    SELECT next_expected_seq, gap_detected_at
                    FROM customer_cursors
                    WHERE customer_id = ?
                    """,
                    (customer_id,),
                ).fetchone()
                if cursor_row is None:
                    break

                next_seq = cursor_row["next_expected_seq"]
                gap_detected_at = cursor_row["gap_detected_at"]

                event_row = conn.execute(
                    """
                    SELECT id, event_type, payload_json
                    FROM customer_events
                    WHERE customer_id = ? AND seq = ? AND status = 'PENDING'
                    """,
                    (customer_id, next_seq),
                ).fetchone()

                if event_row is None:
                    higher_pending = conn.execute(
                        """
                        SELECT 1
                        FROM customer_events
                        WHERE customer_id = ? AND seq > ? AND status = 'PENDING'
                        LIMIT 1
                        """,
                        (customer_id, next_seq),
                    ).fetchone()

                    if higher_pending is None:
                        if gap_detected_at is not None:
                            conn.execute(
                                "UPDATE customer_cursors SET gap_detected_at = NULL WHERE customer_id = ?",
                                (customer_id,),
                            )
                        break

                    if gap_detected_at is None:
                        conn.execute(
                            "UPDATE customer_cursors SET gap_detected_at = ? WHERE customer_id = ?",
                            (now, customer_id),
                        )
                        break

                    if now - gap_detected_at >= GAP_SKIP_TICKS:
                        _record_audit(
                            conn,
                            customer_id=customer_id,
                            order_id=None,
                            seq=next_seq,
                            decision="GAP_SKIPPED",
                            details={"gap_detected_at": gap_detected_at, "skipped_at": now},
                        )
                        conn.execute(
                            """
                            UPDATE customer_cursors
                            SET next_expected_seq = next_expected_seq + 1, gap_detected_at = NULL
                            WHERE customer_id = ?
                            """,
                            (customer_id,),
                        )
                        continue

                    break

                event_id_pk = event_row["id"]
                event_type = event_row["event_type"]
                payload = json.loads(event_row["payload_json"])
                order_id = _extract_order_id(payload)

                if event_type not in ("ORDER_PLACED", "ORDER_CANCELLED"):
                    _mark_dead_letter(
                        conn,
                        event_id_pk=event_id_pk,
                        customer_id=customer_id,
                        seq=next_seq,
                        order_id=order_id,
                        reason=f"Unknown event type '{event_type}'",
                    )
                    processed += 1
                    continue

                payload_error = _validate_event_payload(event_type, payload)
                if payload_error is not None:
                    _mark_dead_letter(
                        conn,
                        event_id_pk=event_id_pk,
                        customer_id=customer_id,
                        seq=next_seq,
                        order_id=order_id,
                        reason=payload_error,
                    )
                    processed += 1
                    continue

                if event_type == "ORDER_PLACED":
                    action_order_id = _prepare_order_placed(
                        conn,
                        event_id_pk=event_id_pk,
                        customer_id=customer_id,
                        seq=next_seq,
                        payload=payload,
                        plan_fetcher=fetcher,
                    )
                    if action_order_id is not None:
                        action_kind = "FORWARD"
                else:
                    action_order_id = _prepare_order_cancelled(
                        conn,
                        event_id_pk=event_id_pk,
                        customer_id=customer_id,
                        seq=next_seq,
                        payload=payload,
                    )
                    if action_order_id is not None:
                        action_kind = "CANCEL"

                processed += 1

            # Execute external tool calls outside the event-dequeue transaction
            if action_kind == "FORWARD" and action_order_id is not None:
                execute_forward_saga(action_order_id, now, client, db_path)
            elif action_kind == "CANCEL" and action_order_id is not None:
                execute_cancellation(action_order_id, client, db_path)

    return processed


def list_orders(db_path: str | Path | None = None) -> list[dict[str, Any]]:
    """Return all orders in contract shape: [{"order_id", "state", "failure_reason"}]."""
    conn = get_connection(db_path)
    try:
        rows = conn.execute(
            "SELECT order_id, state, failure_reason FROM orders ORDER BY order_id ASC"
        ).fetchall()
        return [
            {
                "order_id": row["order_id"],
                "state": row["state"],
                "failure_reason": row["failure_reason"],
            }
            for row in rows
        ]
    finally:
        conn.close()


def get_order(order_id: str, db_path: str | Path | None = None) -> dict[str, Any] | None:
    """Return a single order in contract shape, or None if not found."""
    conn = get_connection(db_path)
    try:
        row = conn.execute(
            "SELECT order_id, state, failure_reason FROM orders WHERE order_id = ?",
            (order_id,),
        ).fetchone()
        if row is None:
            return None
        return {
            "order_id": row["order_id"],
            "state": row["state"],
            "failure_reason": row["failure_reason"],
        }
    finally:
        conn.close()


def list_decisions(db_path: str | Path | None = None) -> list[str]:
    """Return sorted list of KIND|customer_id|seq|order_id strings for the 7 contract kinds."""
    placeholders = ",".join("?" for _ in REPORTED_DECISION_KINDS)
    conn = get_connection(db_path)
    try:
        rows = conn.execute(
            f"""
            SELECT decision, customer_id, seq, order_id
            FROM audit_log
            WHERE decision IN ({placeholders})
            """,
            tuple(REPORTED_DECISION_KINDS),
        ).fetchall()
        formatted = [
            f"{row['decision']}|{row['customer_id']}|{row['seq']}|"
            f"{row['order_id'] if row['order_id'] is not None else 'None'}"
            for row in rows
        ]
        return sorted(formatted)
    finally:
        conn.close()


def list_ledger(db_path: str | Path | None = None) -> list[dict[str, Any]]:
    """Return the append-only audit trail from audit_log."""
    conn = get_connection(db_path)
    try:
        rows = conn.execute(
            """
            SELECT id, customer_id, order_id, seq, decision, details_json, created_at
            FROM audit_log
            ORDER BY id ASC
            """
        ).fetchall()
        return [
            {
                "id": row["id"],
                "customer_id": row["customer_id"],
                "order_id": row["order_id"],
                "seq": row["seq"],
                "decision": row["decision"],
                "details": json.loads(row["details_json"]) if row["details_json"] else None,
                "created_at": row["created_at"],
            }
            for row in rows
        ]
    finally:
        conn.close()
