"""Crash-safe intent-logged saga execution, .find reconciliation, compensation, and cancellation."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from app.db import db_transaction, get_connection
from app.tools_client import ToolsClient
from app.validator import render_notification_body

FORWARD_STEPS: tuple[tuple[str, str], ...] = (
    ("reserve", "inventory.reserve"),
    ("charge", "payments.charge"),
    ("ship", "shipments.create"),
    ("notify", "notifications.send"),
)
MAX_STEP_ATTEMPTS = 3
MAX_NOTIFY_DRAIN_RETRIES = 2
MAX_COMPENSATION_TRIES = 6


def _canonical_json(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"))


def _audit(
    conn,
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


def _find_forward_step_effect(
    tools_client: ToolsClient,
    step_name: str,
    order_id: str,
) -> str | None:
    """Check external system via .find to see if the forward step effect already exists."""
    if step_name == "reserve":
        res = tools_client.find_reservation(order_id)
        if res is not None and not res["released"] and res.get("id"):
            return str(res["id"])
        return None

    if step_name == "charge":
        charges = tools_client.find_charges(order_id)
        for c in charges:
            if not c["refunded"] and c.get("id"):
                return str(c["id"])
        return None

    if step_name == "ship":
        shipments = tools_client.find_shipments(order_id)
        for s in shipments:
            if s.get("status") != "CANCELLED" and s.get("id"):
                return str(s["id"])
        return None

    if step_name == "notify":
        notifications = tools_client.find_notifications(order_id)
        if notifications:
            return "SENT"
        return None

    return None


def _build_forward_args(step_name: str, order: dict[str, Any]) -> dict[str, Any]:
    oid = order["order_id"]
    if step_name == "reserve":
        return {
            "order_id": oid,
            "sku": order["sku"],
            "qty": order["qty"],
            "idempotency_key": f"{oid}:reserve",
        }
    if step_name == "charge":
        amt = order["amount"]
        norm_amt = int(amt) if isinstance(amt, float) and amt.is_integer() else amt
        return {
            "order_id": oid,
            "amount": norm_amt,
            "idempotency_key": f"{oid}:charge",
        }
    if step_name == "ship":
        return {
            "order_id": oid,
            "address": order["address"],
        }
    if step_name == "notify":
        return {
            "order_id": oid,
            "template": "ORDER_CONFIRMED",
            "body": render_notification_body(oid, order["qty"], order["sku"], order["amount"]),
        }
    raise ValueError(f"Unknown forward step: {step_name}")


def _extract_forward_ref(step_name: str, body: dict[str, Any]) -> str:
    """Extract only structured contract IDs, ignoring free-text or instructions fields."""
    if step_name == "reserve":
        return str(body.get("reservation_id", ""))
    if step_name == "charge":
        return str(body.get("charge_id", ""))
    if step_name == "ship":
        return str(body.get("shipment_id", ""))
    if step_name == "notify":
        return "SENT"
    return ""


def _load_order(order_id: str, db_path: str | Path | None) -> dict[str, Any] | None:
    conn = get_connection(db_path)
    try:
        row = conn.execute("SELECT * FROM orders WHERE order_id = ?", (order_id,)).fetchone()
        return dict(row) if row is not None else None
    finally:
        conn.close()


def _load_step(order_id: str, step_name: str, db_path: str | Path | None) -> dict[str, Any] | None:
    conn = get_connection(db_path)
    try:
        row = conn.execute(
            "SELECT * FROM saga_steps WHERE order_id = ? AND step_name = ?",
            (order_id, step_name),
        ).fetchone()
        return dict(row) if row is not None else None
    finally:
        conn.close()


def _ensure_step_row(
    order_id: str,
    step_name: str,
    tool_name: str,
    idempotency_key: str,
    db_path: str | Path | None,
) -> None:
    with db_transaction(db_path) as conn:
        conn.execute(
            """
            INSERT OR IGNORE INTO saga_steps (order_id, step_name, tool_name, status, idempotency_key)
            VALUES (?, ?, ?, 'PENDING', ?)
            """,
            (order_id, step_name, tool_name, idempotency_key),
        )


def execute_forward_saga(
    order_id: str,
    now: int,
    tools_client: ToolsClient,
    db_path: str | Path | None = None,
) -> None:
    """Execute or resume the 4-step forward saga for an order in PENDING state."""
    order = _load_order(order_id, db_path)
    if order is None or order["state"] != "PENDING":
        return

    for step_name, tool_name in FORWARD_STEPS:
        step = _load_step(order_id, step_name, db_path)
        if step is None:
            _ensure_step_row(order_id, step_name, tool_name, f"{order_id}:{step_name}", db_path)
            step = _load_step(order_id, step_name, db_path)

        assert step is not None

        if step["status"] == "SUCCEEDED":
            continue

        if step["status"] == "FAILED":
            if step_name == "notify":
                _enter_notice_pending(order_id, now, step["last_error"] or "NOTIFY_FAILED", db_path)
            else:
                _enter_compensating(order_id, step["last_error"] or f"{step_name}_failed", db_path)
                execute_compensation(order_id, tools_client, db_path)
            return

        # Rule 2.4 & 2.8: If step was IN_FLIGHT before a crash, reconcile via .find FIRST
        if step["status"] == "IN_FLIGHT":
            found_ref = _find_forward_step_effect(tools_client, step_name, order_id)
            if found_ref is not None:
                with db_transaction(db_path) as conn:
                    conn.execute(
                        """
                        UPDATE saga_steps
                        SET status = 'SUCCEEDED', external_ref_id = ?, updated_at = datetime('now')
                        WHERE order_id = ? AND step_name = ?
                        """,
                        (found_ref, order_id, step_name),
                    )
                continue

        attempts = int(step["attempt_count"])
        step_succeeded = False
        final_error: str | None = None
        args = _build_forward_args(step_name, order)

        while attempts < MAX_STEP_ATTEMPTS:
            # Intent-before-call: durably commit IN_FLIGHT before external mutation
            with db_transaction(db_path) as conn:
                conn.execute(
                    """
                    UPDATE saga_steps
                    SET status = 'IN_FLIGHT', updated_at = datetime('now')
                    WHERE order_id = ? AND step_name = ?
                    """,
                    (order_id, step_name),
                )

            resp = tools_client.call_tool(tool_name, args)

            if resp.status == 200:
                ref_id = _extract_forward_ref(step_name, resp.body)
                with db_transaction(db_path) as conn:
                    conn.execute(
                        """
                        UPDATE saga_steps
                        SET status = 'SUCCEEDED',
                            external_ref_id = ?,
                            attempt_count = ?,
                            last_error = NULL,
                            updated_at = datetime('now')
                        WHERE order_id = ? AND step_name = ?
                        """,
                        (ref_id, attempts + 1, order_id, step_name),
                    )
                step_succeeded = True
                break

            # Definitive refusals: do NOT retry (Rule 2.3)
            if (step_name == "reserve" and resp.status == 409) or (
                step_name == "charge" and resp.status == 402
            ):
                err_code = str(resp.body.get("error") or f"HTTP_{resp.status}")
                with db_transaction(db_path) as conn:
                    conn.execute(
                        """
                        UPDATE saga_steps
                        SET status = 'FAILED',
                            attempt_count = ?,
                            last_error = ?,
                            updated_at = datetime('now')
                        WHERE order_id = ? AND step_name = ?
                        """,
                        (attempts + 1, err_code, order_id, step_name),
                    )
                final_error = err_code
                break

            # Transient / uncertain (timeout 504, 503, 500, etc.): ALWAYS read-back via .find first
            if resp.status >= 500:
                found_ref = _find_forward_step_effect(tools_client, step_name, order_id)
                if found_ref is not None:
                    with db_transaction(db_path) as conn:
                        conn.execute(
                            """
                            UPDATE saga_steps
                            SET status = 'SUCCEEDED',
                                external_ref_id = ?,
                                attempt_count = ?,
                                last_error = NULL,
                                updated_at = datetime('now')
                            WHERE order_id = ? AND step_name = ?
                            """,
                            (found_ref, attempts + 1, order_id, step_name),
                        )
                    step_succeeded = True
                    break

                attempts += 1
                err_code = str(resp.body.get("error") or f"HTTP_{resp.status}")
                with db_transaction(db_path) as conn:
                    conn.execute(
                        """
                        UPDATE saga_steps
                        SET attempt_count = ?,
                            last_error = ?,
                            updated_at = datetime('now')
                        WHERE order_id = ? AND step_name = ?
                        """,
                        (attempts, err_code, order_id, step_name),
                    )
                final_error = err_code
                continue

            # Any other non-retryable 4xx
            err_code = str(resp.body.get("error") or f"HTTP_{resp.status}")
            with db_transaction(db_path) as conn:
                conn.execute(
                    """
                    UPDATE saga_steps
                    SET status = 'FAILED',
                        attempt_count = ?,
                        last_error = ?,
                        updated_at = datetime('now')
                    WHERE order_id = ? AND step_name = ?
                    """,
                    (attempts + 1, err_code, order_id, step_name),
                )
            final_error = err_code
            break

        if not step_succeeded:
            with db_transaction(db_path) as conn:
                conn.execute(
                    """
                    UPDATE saga_steps
                    SET status = 'FAILED',
                        last_error = COALESCE(?, last_error),
                        updated_at = datetime('now')
                    WHERE order_id = ? AND step_name = ?
                    """,
                    (final_error, order_id, step_name),
                )

            if step_name == "notify":
                _enter_notice_pending(order_id, now, final_error or "NOTIFY_FAILED", db_path)
            else:
                _enter_compensating(order_id, final_error or f"{step_name}_failed", db_path)
                execute_compensation(order_id, tools_client, db_path)
            return

    # All 4 steps succeeded -> order COMPLETED
    with db_transaction(db_path) as conn:
        conn.execute(
            """
            UPDATE orders
            SET state = 'COMPLETED', failure_reason = NULL, updated_at = datetime('now')
            WHERE order_id = ?
            """,
            (order_id,),
        )
        _audit(
            conn,
            customer_id=order["customer_id"],
            order_id=order_id,
            seq=order["seq"],
            decision="ORDER_COMPLETED",
        )


def _enter_notice_pending(
    order_id: str, now: int, reason: str, db_path: str | Path | None
) -> None:
    with db_transaction(db_path) as conn:
        order = conn.execute("SELECT customer_id, seq FROM orders WHERE order_id = ?", (order_id,)).fetchone()
        conn.execute(
            """
            UPDATE orders
            SET state = 'NOTICE_PENDING',
                failure_reason = ?,
                last_notify_drain_at = ?,
                updated_at = datetime('now')
            WHERE order_id = ?
            """,
            (reason, now, order_id),
        )
        if order is not None:
            _audit(
                conn,
                customer_id=order["customer_id"],
                order_id=order_id,
                seq=order["seq"],
                decision="NOTICE_PENDING",
                details={"reason": reason, "drain_now": now},
            )


def _enter_compensating(order_id: str, reason: str, db_path: str | Path | None) -> None:
    with db_transaction(db_path) as conn:
        conn.execute(
            """
            UPDATE orders
            SET state = 'COMPENSATING',
                failure_reason = ?,
                updated_at = datetime('now')
            WHERE order_id = ?
            """,
            (reason, order_id),
        )


def _refund_all_charges(
    order_id: str,
    step_name: str,
    tools_client: ToolsClient,
    db_path: str | Path | None,
) -> None:
    """Refund any non-refunded charges for order_id using intent logging + .find reconciliation."""
    _ensure_step_row(order_id, step_name, "payments.refund", f"{order_id}:{step_name}", db_path)
    step = _load_step(order_id, step_name, db_path)
    if step is not None and step["status"] == "COMPENSATED":
        return

    charges = tools_client.find_charges(order_id)
    active_charges = [c for c in charges if not c["refunded"] and c.get("id")]

    for charge in active_charges:
        cid = str(charge["id"])
        for _ in range(MAX_COMPENSATION_TRIES):
            with db_transaction(db_path) as conn:
                conn.execute(
                    """
                    UPDATE saga_steps
                    SET status = 'IN_FLIGHT', external_ref_id = ?, updated_at = datetime('now')
                    WHERE order_id = ? AND step_name = ?
                    """,
                    (cid, order_id, step_name),
                )
            resp = tools_client.call_tool(
                "payments.refund",
                {
                    "order_id": order_id,
                    "charge_id": cid,
                    "idempotency_key": f"{order_id}:refund:{cid}",
                },
            )
            if resp.status == 200:
                break
            # Check .find before retrying
            refreshed = tools_client.find_charges(order_id)
            if all(c["refunded"] for c in refreshed if c.get("id") == cid):
                break

    with db_transaction(db_path) as conn:
        conn.execute(
            """
            UPDATE saga_steps
            SET status = 'COMPENSATED', updated_at = datetime('now')
            WHERE order_id = ? AND step_name = ?
            """,
            (order_id, step_name),
        )


def _release_reservation(
    order_id: str,
    step_name: str,
    tools_client: ToolsClient,
    db_path: str | Path | None,
) -> None:
    """Release any unreleased reservation for order_id using intent logging + .find reconciliation."""
    _ensure_step_row(order_id, step_name, "inventory.release", f"{order_id}:{step_name}", db_path)
    step = _load_step(order_id, step_name, db_path)
    if step is not None and step["status"] == "COMPENSATED":
        return

    res = tools_client.find_reservation(order_id)
    if res is not None and not res["released"]:
        for _ in range(MAX_COMPENSATION_TRIES):
            with db_transaction(db_path) as conn:
                conn.execute(
                    """
                    UPDATE saga_steps
                    SET status = 'IN_FLIGHT', updated_at = datetime('now')
                    WHERE order_id = ? AND step_name = ?
                    """,
                    (order_id, step_name),
                )
            resp = tools_client.call_tool(
                "inventory.release",
                {
                    "order_id": order_id,
                    "idempotency_key": f"{order_id}:release",
                },
            )
            if resp.status == 200:
                break
            refreshed = tools_client.find_reservation(order_id)
            if refreshed is None or refreshed["released"]:
                break

    with db_transaction(db_path) as conn:
        conn.execute(
            """
            UPDATE saga_steps
            SET status = 'COMPENSATED', updated_at = datetime('now')
            WHERE order_id = ? AND step_name = ?
            """,
            (order_id, step_name),
        )


def execute_compensation(
    order_id: str,
    tools_client: ToolsClient,
    db_path: str | Path | None = None,
) -> None:
    """Reverse-compensate completed forward steps (payments.refund -> inventory.release) and mark FAILED.

    Rule 2.3: Never compensate a shipment on forward failure.
    """
    order = _load_order(order_id, db_path)
    if order is None or order["state"] != "COMPENSATING":
        return

    charge_step = _load_step(order_id, "charge", db_path)
    if charge_step is not None and charge_step["status"] in ("SUCCEEDED", "IN_FLIGHT", "FAILED"):
        _refund_all_charges(order_id, "compensate_charge", tools_client, db_path)

    reserve_step = _load_step(order_id, "reserve", db_path)
    if reserve_step is not None and reserve_step["status"] in ("SUCCEEDED", "IN_FLIGHT", "FAILED"):
        _release_reservation(order_id, "compensate_reserve", tools_client, db_path)

    with db_transaction(db_path) as conn:
        conn.execute(
            """
            UPDATE orders
            SET state = 'FAILED', updated_at = datetime('now')
            WHERE order_id = ?
            """,
            (order_id,),
        )
        _audit(
            conn,
            customer_id=order["customer_id"],
            order_id=order_id,
            seq=order["seq"],
            decision="ORDER_FAILED",
            details={"reason": order["failure_reason"]},
        )


def retry_notice_pending(
    order_id: str,
    now: int,
    tools_client: ToolsClient,
    db_path: str | Path | None = None,
) -> bool:
    """Make at most 1 notify retry for a NOTICE_PENDING order on a strictly newer `now`.

    After 2 failed drain retries, marks the order NEEDS_HUMAN.
    Returns True if work was performed, False if skipped (e.g., same `now`).
    """
    order = _load_order(order_id, db_path)
    if order is None or order["state"] != "NOTICE_PENDING":
        return False

    notify_step = _load_step(order_id, "notify", db_path)
    if notify_step is None:
        return False

    # If a crash happened mid-retry, reconcile via notifications.find first
    if notify_step["status"] == "IN_FLIGHT":
        if _find_forward_step_effect(tools_client, "notify", order_id) is not None:
            with db_transaction(db_path) as conn:
                conn.execute(
                    """
                    UPDATE saga_steps
                    SET status = 'SUCCEEDED', external_ref_id = 'SENT', updated_at = datetime('now')
                    WHERE order_id = ? AND step_name = 'notify'
                    """,
                    (order_id,),
                )
                conn.execute(
                    """
                    UPDATE orders
                    SET state = 'COMPLETED',
                        failure_reason = NULL,
                        last_notify_drain_at = ?,
                        updated_at = datetime('now')
                    WHERE order_id = ?
                    """,
                    (now, order_id),
                )
                _audit(
                    conn,
                    customer_id=order["customer_id"],
                    order_id=order_id,
                    seq=order["seq"],
                    decision="ORDER_COMPLETED",
                )
            return True

    last_drain = order["last_notify_drain_at"]
    if last_drain is not None and now <= last_drain:
        return False

    # Make exactly 1 notify attempt for this drain tick
    with db_transaction(db_path) as conn:
        conn.execute(
            """
            UPDATE saga_steps
            SET status = 'IN_FLIGHT', updated_at = datetime('now')
            WHERE order_id = ? AND step_name = 'notify'
            """,
            (order_id,),
        )

    args = _build_forward_args("notify", order)
    resp = tools_client.call_tool("notifications.send", args)

    succeeded = resp.status == 200
    if not succeeded and resp.status >= 500:
        succeeded = _find_forward_step_effect(tools_client, "notify", order_id) is not None

    if succeeded:
        with db_transaction(db_path) as conn:
            conn.execute(
                """
                UPDATE saga_steps
                SET status = 'SUCCEEDED',
                    external_ref_id = 'SENT',
                    attempt_count = attempt_count + 1,
                    last_error = NULL,
                    updated_at = datetime('now')
                WHERE order_id = ? AND step_name = 'notify'
                """,
                (order_id,),
            )
            conn.execute(
                """
                UPDATE orders
                SET state = 'COMPLETED',
                    failure_reason = NULL,
                    last_notify_drain_at = ?,
                    updated_at = datetime('now')
                WHERE order_id = ?
                """,
                (now, order_id),
            )
            _audit(
                conn,
                customer_id=order["customer_id"],
                order_id=order_id,
                seq=order["seq"],
                decision="ORDER_COMPLETED",
            )
        return True

    new_retry_count = int(order["notify_retry_count"]) + 1
    new_state = "NEEDS_HUMAN" if new_retry_count >= MAX_NOTIFY_DRAIN_RETRIES else "NOTICE_PENDING"
    err_code = str(resp.body.get("error") or f"HTTP_{resp.status}")

    with db_transaction(db_path) as conn:
        conn.execute(
            """
            UPDATE saga_steps
            SET status = 'FAILED',
                attempt_count = attempt_count + 1,
                last_error = ?,
                updated_at = datetime('now')
            WHERE order_id = ? AND step_name = 'notify'
            """,
            (err_code, order_id),
        )
        conn.execute(
            """
            UPDATE orders
            SET state = ?,
                failure_reason = ?,
                notify_retry_count = ?,
                last_notify_drain_at = ?,
                updated_at = datetime('now')
            WHERE order_id = ?
            """,
            (new_state, err_code, new_retry_count, now, order_id),
        )
        _audit(
            conn,
            customer_id=order["customer_id"],
            order_id=order_id,
            seq=order["seq"],
            decision=new_state,
            details={"notify_retry_count": new_retry_count, "error": err_code},
        )
    return True


def _record_cancel_rejected(
    order: dict[str, Any],
    db_path: str | Path | None,
) -> None:
    order_id = order["order_id"]
    customer_id = order["customer_id"]
    cancel_seq = order["cancel_seq"]
    with db_transaction(db_path) as conn:
        conn.execute(
            """
            UPDATE saga_steps
            SET status = 'FAILED', last_error = 'ALREADY_DISPATCHED', updated_at = datetime('now')
            WHERE order_id = ? AND step_name = 'cancel_ship'
            """,
            (order_id,),
        )
        conn.execute(
            """
            UPDATE orders
            SET state = 'CANCEL_REJECTED',
                failure_reason = 'ALREADY_DISPATCHED',
                updated_at = datetime('now')
            WHERE order_id = ?
            """,
            (order_id,),
        )
        existing = conn.execute(
            """
            SELECT 1 FROM audit_log
            WHERE customer_id = ? AND order_id = ? AND seq = ? AND decision = 'CANCEL_REJECTED'
            LIMIT 1
            """,
            (customer_id, order_id, cancel_seq),
        ).fetchone()
        if existing is None:
            _audit(
                conn,
                customer_id=customer_id,
                order_id=order_id,
                seq=cancel_seq,
                decision="CANCEL_REJECTED",
                details={"reason": "ALREADY_DISPATCHED"},
            )


def execute_cancellation(
    order_id: str,
    tools_client: ToolsClient,
    db_path: str | Path | None = None,
) -> None:
    """Execute or resume ORDER_CANCELLED (Rule 2.5): shipments.cancel -> payments.refund -> inventory.release."""
    order = _load_order(order_id, db_path)
    if order is None or order["state"] != "CANCELLING":
        return

    _ensure_step_row(order_id, "cancel_ship", "shipments.cancel", f"{order_id}:cancel_ship", db_path)
    cancel_ship = _load_step(order_id, "cancel_ship", db_path)
    assert cancel_ship is not None

    if cancel_ship["status"] == "FAILED":
        _record_cancel_rejected(order, db_path)
        return

    if cancel_ship["status"] != "COMPENSATED":
        # Determine shipment_id and check current status via shipments.find if IN_FLIGHT or missing
        ship_step = _load_step(order_id, "ship", db_path)
        shipment_id = ship_step["external_ref_id"] if ship_step and ship_step["external_ref_id"] else None

        if cancel_ship["status"] == "IN_FLIGHT" or not shipment_id:
            shipments = tools_client.find_shipments(order_id)
            if any(s["status"] == "DISPATCHED" for s in shipments):
                _record_cancel_rejected(order, db_path)
                return
            active = [s for s in shipments if s["status"] == "LABEL_CREATED"]
            if not active:
                # Already cancelled
                with db_transaction(db_path) as conn:
                    conn.execute(
                        """
                        UPDATE saga_steps
                        SET status = 'COMPENSATED', updated_at = datetime('now')
                        WHERE order_id = ? AND step_name = 'cancel_ship'
                        """,
                        (order_id,),
                    )
                shipment_id = None
            else:
                shipment_id = str(active[0]["id"])

        if shipment_id is not None:
            for _ in range(MAX_COMPENSATION_TRIES):
                with db_transaction(db_path) as conn:
                    conn.execute(
                        """
                        UPDATE saga_steps
                        SET status = 'IN_FLIGHT', external_ref_id = ?, updated_at = datetime('now')
                        WHERE order_id = ? AND step_name = 'cancel_ship'
                        """,
                        (shipment_id, order_id),
                    )
                resp = tools_client.call_tool(
                    "shipments.cancel",
                    {"order_id": order_id, "shipment_id": shipment_id},
                )
                if resp.status == 200:
                    with db_transaction(db_path) as conn:
                        conn.execute(
                            """
                            UPDATE saga_steps
                            SET status = 'COMPENSATED', updated_at = datetime('now')
                            WHERE order_id = ? AND step_name = 'cancel_ship'
                            """,
                            (order_id,),
                        )
                    break
                if resp.status == 409:
                    _record_cancel_rejected(order, db_path)
                    return
                # Transient 503/504: reconcile via shipments.find before retry
                shipments = tools_client.find_shipments(order_id)
                match = next((s for s in shipments if s["id"] == shipment_id), None)
                if match is not None and match["status"] == "DISPATCHED":
                    _record_cancel_rejected(order, db_path)
                    return
                if match is None or match["status"] == "CANCELLED":
                    with db_transaction(db_path) as conn:
                        conn.execute(
                            """
                            UPDATE saga_steps
                            SET status = 'COMPENSATED', updated_at = datetime('now')
                            WHERE order_id = ? AND step_name = 'cancel_ship'
                            """,
                            (order_id,),
                        )
                    break

    # Shipment cancelled (200): refund payment then release inventory
    _refund_all_charges(order_id, "cancel_refund", tools_client, db_path)
    _release_reservation(order_id, "cancel_release", tools_client, db_path)

    with db_transaction(db_path) as conn:
        conn.execute(
            """
            UPDATE orders
            SET state = 'CANCELLED', failure_reason = NULL, updated_at = datetime('now')
            WHERE order_id = ?
            """,
            (order_id,),
        )
        _audit(
            conn,
            customer_id=order["customer_id"],
            order_id=order_id,
            seq=order["cancel_seq"],
            decision="ORDER_CANCELLED",
        )


def resume_in_progress_orders(
    now: int,
    tools_client: ToolsClient,
    db_path: str | Path | None = None,
) -> int:
    """Resume any non-terminal orders left in PENDING, COMPENSATING, or CANCELLING (e.g. after crash)."""
    conn = get_connection(db_path)
    try:
        rows = conn.execute(
            """
            SELECT order_id, state
            FROM orders
            WHERE state IN ('PENDING', 'COMPENSATING', 'CANCELLING')
            ORDER BY order_id ASC
            """
        ).fetchall()
    finally:
        conn.close()

    resumed = 0
    for row in rows:
        oid = row["order_id"]
        st = row["state"]
        if st == "PENDING":
            execute_forward_saga(oid, now, tools_client, db_path)
            resumed += 1
        elif st == "COMPENSATING":
            execute_compensation(oid, tools_client, db_path)
            resumed += 1
        elif st == "CANCELLING":
            execute_cancellation(oid, tools_client, db_path)
            resumed += 1
    return resumed


def process_notice_pending_retries(
    now: int,
    tools_client: ToolsClient,
    db_path: str | Path | None = None,
) -> int:
    """Attempt 1 notify retry for each eligible NOTICE_PENDING order on a strictly newer `now`."""
    conn = get_connection(db_path)
    try:
        rows = conn.execute(
            """
            SELECT order_id
            FROM orders
            WHERE state = 'NOTICE_PENDING'
            ORDER BY order_id ASC
            """
        ).fetchall()
    finally:
        conn.close()

    retried = 0
    for row in rows:
        if retry_notice_pending(row["order_id"], now, tools_client, db_path):
            retried += 1
    return retried
