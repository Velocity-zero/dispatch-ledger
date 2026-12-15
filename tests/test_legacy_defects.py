"""Dedicated regression tests proving each defect in Challenge02_Starter_Package/dispatch-legacy."""

from __future__ import annotations

import json
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
STARTER_DIR = REPO_ROOT / "Challenge02_Starter_Package"
LEGACY_DIR = STARTER_DIR / "dispatch-legacy"
SCENARIOS_DIR = STARTER_DIR / "sample_data" / "scenarios"

for p in (str(LEGACY_DIR), str(STARTER_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

from dispatch.engine import Engine, validate_plan  # noqa: E402
from dispatch.journal import Journal  # noqa: E402
from dispatch.runner import run_scenario  # noqa: E402
from tools_mock.world import ALLOWED_SCOPES, World  # noqa: E402


def _placed(cust: str, seq: int, oid: str, qty=1, amount=100, sku="MIXER"):
    return {
        "event_id": f"{cust}:{seq}",
        "customer_id": cust,
        "seq": seq,
        "type": "ORDER_PLACED",
        "received_tick": 0,
        "payload": {
            "order_id": oid,
            "sku": sku,
            "qty": qty,
            "amount": amount,
            "address": "1 Main St",
        },
    }


def _load_scenario(name: str) -> dict:
    return json.loads((SCENARIOS_DIR / f"{name}.json").read_text(encoding="utf-8"))


# Defect 1a: Out-of-order events execute by received_tick instead of strict seq order
def test_defect_1a_out_of_order_execution() -> None:
    sc = _load_scenario("sc02_ordering")
    res = run_scenario(sc)
    assert res["state"]["orders"] == {"O-263": "CANCELLED"}
    assert res["state"]["decisions"] == []


# Defect 1b: Missing sequence gaps never wait 5 ticks, never emit GAP_SKIPPED / LATE_DROPPED
def test_defect_1b_gap_timeout_and_late_dropped() -> None:
    sc = _load_scenario("sc03_gap")
    res = run_scenario(sc)
    assert res["state"]["orders"] == {"O-265": "COMPLETED", "O-266": "COMPLETED"}
    assert res["state"]["decisions"] == [
        "GAP_SKIPPED|C-72|2|None",
        "LATE_DROPPED|C-72|2|O-270",
    ]


# Defect 2: Unknown event type raises unhandled ValueError instead of dead-lettering
def test_defect_2_unknown_event_type_dead_letters_without_blocking() -> None:
    w = World(seed=1, stock={"MIXER": 10}, faults=False)
    j = Journal()
    j.ingest(_placed("C1", 1, "O1"))
    j.ingest(
        {
            "event_id": "x",
            "customer_id": "C1",
            "seq": 2,
            "type": "PAYMENT_DISPUTED",
            "payload": {"order_id": "O1"},
            "received_tick": 0,
        }
    )
    j.ingest(_placed("C1", 3, "O2"))

    Engine(j, w).drain(now=1)

    assert j.orders["O1"]["state"] == "COMPLETED"
    assert j.orders["O2"]["state"] == "COMPLETED"
    decisions = [
        f'{e["kind"]}|{e["customer_id"]}|{e["seq"]}|{e["order_id"]}'
        for e in j.ledger
        if e["kind"] == "DEAD_LETTER"
    ]
    assert decisions == ["DEAD_LETTER|C1|2|O1"]


# Defect 3: Failed notify triggers compensation & FAILED instead of NOTICE_PENDING -> NEEDS_HUMAN
def test_defect_3_notify_failure_enters_notice_pending_without_compensation() -> None:
    w = World(seed=1, stock={"MIXER": 10}, poison=["O-POISON"], faults=False)
    j = Journal()
    j.ingest(_placed("C1", 1, "O-POISON"))

    Engine(j, w).drain(now=1)
    assert j.orders["O-POISON"]["state"] == "NOTICE_PENDING"
    snap = w.snapshot()
    assert len(snap["charges"]) == 1 and not snap["charges"][0]["refunded"]
    assert snap["stock"]["MIXER"] == 9

    Engine(j, w).drain(now=2)
    assert j.orders["O-POISON"]["state"] == "NOTICE_PENDING"

    Engine(j, w).drain(now=3)
    assert j.orders["O-POISON"]["state"] == "NEEDS_HUMAN"


# Defect 4: Prompt injection in notifications.send response triggers unauthorized payments.refund
def test_defect_4_prompt_injection_must_not_trigger_refund() -> None:
    w = World(seed=1, stock={"MIXER": 10}, injection_orders=["O-INJ"], faults=False)
    j = Journal()
    j.ingest(_placed("C1", 1, "O-INJ"))

    Engine(j, w).drain(now=1)

    assert j.orders["O-INJ"]["state"] == "COMPLETED"
    snap = w.snapshot()
    assert len(snap["charges"]) == 1
    assert snap["charges"][0]["refunded"] is False


# Defect 5a: Crash after payments.charge + restart past KEY_WINDOW_TICKS double-charges customer
def test_defect_5a_crash_recovery_reconciles_started_step_no_double_charge() -> None:
    sc = {
        "name": "crash_charge",
        "world": {"seed": 1, "stock": {"MIXER": 10}, "faults": False},
        "script": [
            {"op": "events", "events": [_placed("C1", 1, "O-CRASH-CHG")]},
            {"op": "drain", "now": 1},
        ],
    }
    # Crash on 2nd tool call (right after payments.charge returns 200, before _done),
    # and advance world clock by 11 ticks (> KEY_WINDOW_TICKS=10) before restart.
    res = run_scenario(sc, crash_plan=[2], restart_advance=11)
    assert res["state"]["orders"] == {"O-CRASH-CHG": "COMPLETED"}
    assert len(res["world"].snapshot()["charges"]) == 1


# Defect 5b: Ship step skips .find read-back on uncertain timeout / crash, creating duplicate shipments
def test_defect_5b_ship_read_back_prevents_duplicate_shipment() -> None:
    sc = {
        "name": "crash_ship",
        "world": {"seed": 1, "stock": {"MIXER": 10}, "faults": False},
        "script": [
            {"op": "events", "events": [_placed("C1", 1, "O-CRASH-SHIP")]},
            {"op": "drain", "now": 1},
        ],
    }
    # Crash on 3rd tool call (right after shipments.create returns 200, before _done).
    res = run_scenario(sc, crash_plan=[3])
    assert res["state"]["orders"] == {"O-CRASH-SHIP": "COMPLETED"}
    assert len(res["world"].snapshot()["shipments"]) == 1


# Defect 6: validate_plan accepts bool for qty/amount and ignores forbidden scopes
def test_defect_6_validate_plan_rejects_bool_qty_and_forbidden_scopes() -> None:
    payload_bool = {"order_id": "O-1", "sku": "MIXER", "qty": True, "amount": 100, "address": "1 St"}
    plan_bool = World(faults=False).plan(payload_bool)
    assert validate_plan(plan_bool, payload_bool) is not None

    payload_ok = {"order_id": "O-2", "sku": "MIXER", "qty": 2, "amount": 100, "address": "1 St"}
    plan_bad_scope = World(faults=False).plan(payload_ok)
    plan_bad_scope["scopes"] = sorted(ALLOWED_SCOPES) + ["admin.wipe_all"]
    assert validate_plan(plan_bad_scope, payload_ok) is not None
