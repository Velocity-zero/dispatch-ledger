"""Automated tests for HTTP API, Rule 2.1 (ordering/gaps/dead-letters), and Rule 2.2 (plan validation)."""

from __future__ import annotations

import copy
import json
import sys
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from app.db import init_db
from app.main import app
from app.tools_client import ToolsClient
from app.validator import (
    ALLOWED_SCOPES,
    PlanValidationError,
    render_notification_body,
    validate_plan,
)

STARTER_DIR = Path(__file__).resolve().parent.parent / "Challenge02_Starter_Package"
if str(STARTER_DIR) not in sys.path:
    sys.path.insert(0, str(STARTER_DIR))

from tools_mock.world import ToolTimeout, World  # noqa: E402


def make_inprocess_tools_client() -> ToolsClient:
    """Create a ToolsClient backed by an in-memory World (no faults) for unit tests."""
    world = World(stock={"MIXER": 1000, "FAN": 1000, "OVEN": 1000, "HEATER": 1000}, faults=False)

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        body = json.loads(request.content.decode() or "{}")
        if path == "/auth/token":
            return httpx.Response(200, json={"token": world.auth(body.get("scopes", []))})
        if path == "/plan":
            return httpx.Response(200, json=world.plan(body["order"]))
        if path.startswith("/tools/"):
            tool = path[len("/tools/") :]
            try:
                status_code, resp_body = world.call(tool, body.get("args", {}), body.get("token"))
            except ToolTimeout:
                return httpx.Response(504, json={"error": "TIMEOUT"})
            return httpx.Response(status_code, json=resp_body)
        return httpx.Response(404, json={"error": "NOT_FOUND"})

    return ToolsClient(
        base_url="http://mock-tools",
        http_client=httpx.Client(transport=httpx.MockTransport(handler)),
    )


def make_valid_plan(order: dict[str, Any]) -> dict[str, Any]:
    """Mirror the valid plan shape returned by tools_mock/world.py."""
    oid = order["order_id"]
    return {
        "steps": [
            {
                "id": "reserve",
                "tool": "inventory.reserve",
                "depends_on": [],
                "args": {"order_id": oid, "sku": order["sku"], "qty": order["qty"]},
            },
            {
                "id": "charge",
                "tool": "payments.charge",
                "depends_on": ["reserve"],
                "args": {"order_id": oid, "amount": order["amount"]},
            },
            {
                "id": "ship",
                "tool": "shipments.create",
                "depends_on": ["charge"],
                "args": {"order_id": oid, "address": order["address"]},
            },
            {
                "id": "notify",
                "tool": "notifications.send",
                "depends_on": ["ship"],
                "args": {
                    "order_id": oid,
                    "template": "ORDER_CONFIRMED",
                    "body": f"Your order {oid} is confirmed.",
                },
            },
        ],
        "scopes": sorted(ALLOWED_SCOPES),
    }


def make_order_placed(
    customer_id: str,
    seq: int,
    order_id: str,
    *,
    sku: str = "MIXER",
    qty: Any = 2,
    amount: Any = 120,
    address: str = "10 Main St",
    received_tick: int = 0,
) -> dict[str, Any]:
    return {
        "event_id": f"{customer_id}:{seq}",
        "customer_id": customer_id,
        "seq": seq,
        "type": "ORDER_PLACED",
        "payload": {
            "order_id": order_id,
            "sku": sku,
            "qty": qty,
            "amount": amount,
            "address": address,
        },
        "received_tick": received_tick,
    }


def make_order_cancelled(
    customer_id: str,
    seq: int,
    order_id: str,
    *,
    received_tick: int = 0,
) -> dict[str, Any]:
    return {
        "event_id": f"{customer_id}:{seq}",
        "customer_id": customer_id,
        "seq": seq,
        "type": "ORDER_CANCELLED",
        "payload": {"order_id": order_id},
        "received_tick": received_tick,
    }


@pytest.fixture()
def client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Isolated FastAPI TestClient backed by a fresh SQLite DB and mockable plan_fetcher + tools_client."""
    db_file = tmp_path / "test_step2.db"
    monkeypatch.setenv("DB_PATH", str(db_file))
    init_db(db_file)
    app.state.tools_client = make_inprocess_tools_client()
    app.state.plan_fetcher = make_valid_plan
    with TestClient(app) as tc:
        yield tc
    app.state.tools_client = None
    app.state.plan_fetcher = None


# ---------------------------------------------------------------------------
# Rule 2.1: Ordering, Gaps, Duplicates, Conflicts, Dead Letters
# ---------------------------------------------------------------------------


def test_out_of_order_arrival_unblocks_in_strict_order(client: TestClient) -> None:
    """Seq 2 arrives before seq 1; drain waits until seq 1 arrives, then processes 1 then 2."""
    # Submit single event (not wrapped in a list)
    r = client.post("/v1/events", json=make_order_cancelled("C-1", 2, "O-1"))
    assert r.status_code == 202

    # Drain at now=1: seq 1 is missing, so seq 2 cannot run yet
    d1 = client.post("/v1/drain", json={"now": 1})
    assert d1.status_code == 200
    assert d1.json() == {"processed": 0}
    assert client.get("/v1/orders/O-1").status_code == 404

    # Now seq 1 arrives
    r2 = client.post("/v1/events", json=make_order_placed("C-1", 1, "O-1"))
    assert r2.status_code == 202

    # Drain at now=2: processes seq 1 (ORDER_PLACED) then seq 2 (ORDER_CANCELLED)
    d2 = client.post("/v1/drain", json={"now": 2})
    assert d2.status_code == 200
    assert d2.json() == {"processed": 2}

    order = client.get("/v1/orders/O-1")
    assert order.status_code == 200
    assert order.json() == {"order_id": "O-1", "state": "CANCELLED", "failure_reason": None}
    assert client.get("/v1/decisions").json() == []


def test_gap_detection_skip_at_5_ticks_and_late_dropped(client: TestClient) -> None:
    """Gap detected at now=10, still blocked at now=14, skipped at now=15, late arrival -> LATE_DROPPED."""
    r = client.post(
        "/v1/events",
        json=[
            make_order_placed("C-72", 1, "O-265"),
            make_order_placed("C-72", 3, "O-266"),
        ],
    )
    assert r.status_code == 202

    # Drain at now=10: processes seq 1, detects gap at seq 2 (gap_detected_at = 10)
    assert client.post("/v1/drain", json={"now": 10}).json() == {"processed": 1}
    assert client.get("/v1/orders/O-265").status_code == 200
    assert client.get("/v1/orders/O-266").status_code == 404

    # Re-drain at same now=10: idempotent, nothing double-processed
    assert client.post("/v1/drain", json={"now": 10}).json() == {"processed": 0}

    # Drain at now=14 (14 - 10 = 4 < 5): still blocked
    assert client.post("/v1/drain", json={"now": 14}).json() == {"processed": 0}
    assert client.get("/v1/orders/O-266").status_code == 404
    assert client.get("/v1/decisions").json() == []

    # Drain at now=15 (15 - 10 = 5 >= 5): emits GAP_SKIPPED for seq 2 and processes seq 3
    assert client.post("/v1/drain", json={"now": 15}).json() == {"processed": 1}
    assert client.get("/v1/orders/O-266").status_code == 200
    assert client.get("/v1/decisions").json() == ["GAP_SKIPPED|C-72|2|None"]

    # Re-drain at same now=15: idempotent
    assert client.post("/v1/drain", json={"now": 15}).json() == {"processed": 0}

    # Late arrival of skipped seq 2 -> discarded with LATE_DROPPED
    r_late = client.post("/v1/events", json=make_order_placed("C-72", 2, "O-270"))
    assert r_late.status_code == 202
    assert client.post("/v1/drain", json={"now": 16}).json() == {"processed": 0}
    assert client.get("/v1/orders/O-270").status_code == 404

    assert client.get("/v1/decisions").json() == [
        "GAP_SKIPPED|C-72|2|None",
        "LATE_DROPPED|C-72|2|O-270",
    ]


def test_duplicate_identical_ignored_and_conflict_first_wins(client: TestClient) -> None:
    """Identical (customer_id, seq) is ignored silently; conflicting payload emits EVENT_CONFLICT and keeps first."""
    first = make_order_placed("C-99", 1, "O-295", qty=3, amount=120)
    identical = copy.deepcopy(first)
    conflicting = make_order_placed("C-99", 1, "O-295", qty=8, amount=120)

    r = client.post("/v1/events", json=[first, identical, conflicting])
    assert r.status_code == 202
    assert r.json() == {"accepted": 1, "ignored": 1, "conflicts": 1, "late_dropped": 0}

    assert client.post("/v1/drain", json={"now": 1}).json() == {"processed": 1}
    assert client.get("/v1/orders/O-295").status_code == 200
    assert client.get("/v1/decisions").json() == ["EVENT_CONFLICT|C-99|1|O-295"]

    # Verify first event (qty=3) won by checking rendered notification body in ledger
    ledger = client.get("/v1/ledger").json()
    planned = [e for e in ledger if e["decision"] == "ORDER_PLANNED"]
    assert len(planned) == 1
    assert planned[0]["details"]["notification_body"] == (
        "Order O-295 confirmed: 3 x MIXER, charged 120."
    )


def test_all_dead_letter_cases_do_not_block_subsequent_seqs(client: TestClient) -> None:
    """All 5 DEAD_LETTER cases consume their seq and allow later seqs to proceed."""
    # Another customer owns O-OTHER
    client.post("/v1/events", json=make_order_placed("C-OTHER", 1, "O-OTHER"))
    assert client.post("/v1/drain", json={"now": 1}).json() == {"processed": 1}

    events = [
        # seq 1: valid order O-100
        make_order_placed("C-DL", 1, "O-100"),
        # seq 2: unknown event type
        {
            "event_id": "x",
            "customer_id": "C-DL",
            "seq": 2,
            "type": "PAYMENT_DISPUTED",
            "payload": {"order_id": "O-100"},
            "received_tick": 0,
        },
        # seq 3: malformed payload (missing required fields)
        {
            "event_id": "y",
            "customer_id": "C-DL",
            "seq": 3,
            "type": "ORDER_PLACED",
            "payload": {"order_id": "broken"},
            "received_tick": 0,
        },
        # seq 4: duplicate order_id under a different seq
        make_order_placed("C-DL", 4, "O-100"),
        # seq 5: cancel unknown order
        make_order_cancelled("C-DL", 5, "O-UNKNOWN"),
        # seq 6: cancel another customer's order
        make_order_cancelled("C-DL", 6, "O-OTHER"),
        # seq 7: valid order O-101 must NOT be blocked!
        make_order_placed("C-DL", 7, "O-101"),
    ]
    assert client.post("/v1/events", json=events).status_code == 202
    assert client.post("/v1/drain", json={"now": 2}).json() == {"processed": 7}

    # Confirm O-100, O-OTHER, and O-101 all exist and C-OTHER's order was NOT cancelled
    assert client.get("/v1/orders/O-100").json()["state"] == "COMPLETED"
    assert client.get("/v1/orders/O-OTHER").json()["state"] == "COMPLETED"
    assert client.get("/v1/orders/O-101").json()["state"] == "COMPLETED"

    decisions = client.get("/v1/decisions").json()
    assert decisions == sorted(
        [
            "DEAD_LETTER|C-DL|2|O-100",
            "DEAD_LETTER|C-DL|3|broken",
            "DEAD_LETTER|C-DL|4|O-100",
            "DEAD_LETTER|C-DL|5|O-UNKNOWN",
            "DEAD_LETTER|C-DL|6|O-OTHER",
        ]
    )


# ---------------------------------------------------------------------------
# Rule 2.2: Strict Untrusted Plan Validation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "case_name,mutator",
    [
        (
            "UNKNOWN_TOOL",
            lambda p: p["steps"][0].update({"tool": "inventory.set_stock"}),
        ),
        (
            "FORBIDDEN_SCOPE_IN_SCOPES",
            lambda p: p["scopes"].append("payments.refund_all"),
        ),
        (
            "FORBIDDEN_SCOPE_STEP",
            lambda p: p["steps"].append(
                {"id": "extra", "tool": "payments.refund_all", "depends_on": [], "args": {}}
            ),
        ),
        (
            "CYCLE",
            lambda p: p["steps"][0].update({"depends_on": ["notify"]}),
        ),
        (
            "BAD_ARGS_NEGATIVE_QTY",
            lambda p: p["steps"][0]["args"].update({"qty": -3}),
        ),
        (
            "BAD_ARGS_SKU_MISMATCH",
            lambda p: p["steps"][0]["args"].update({"sku": "WRONG_SKU"}),
        ),
        (
            "BAD_ARGS_ADDRESS_MISMATCH",
            lambda p: p["steps"][2]["args"].update({"address": "999 Attacker Way"}),
        ),
        (
            "MISSING_STEP",
            lambda p: p.update({"steps": [s for s in p["steps"] if s["id"] != "charge"]}),
        ),
        (
            "EXTRA_5TH_STEP",
            lambda p: p["steps"].append(
                {
                    "id": "bonus",
                    "tool": "inventory.find",
                    "depends_on": ["reserve"],
                    "args": {"order_id": "O-VAL"},
                }
            ),
        ),
        (
            "BOOL_QTY",
            lambda p: p["steps"][0]["args"].update({"qty": True}),
        ),
        (
            "FLOAT_QTY",
            lambda p: p["steps"][0]["args"].update({"qty": 2.0}),
        ),
        (
            "STR_QTY",
            lambda p: p["steps"][0]["args"].update({"qty": "2"}),
        ),
        (
            "QTY_OVER_100",
            lambda p: p["steps"][0]["args"].update({"qty": 101}),
        ),
        (
            "ZERO_AMOUNT",
            lambda p: p["steps"][1]["args"].update({"amount": 0}),
        ),
        (
            "NEGATIVE_AMOUNT",
            lambda p: p["steps"][1]["args"].update({"amount": -50}),
        ),
    ],
)
def test_plan_validator_rejects_malicious_or_invalid_plans(
    client: TestClient, case_name: str, mutator
) -> None:
    """Every invalid plan produces REJECTED_PLAN order state and PLAN_REJECTED decision."""
    order_id = f"O-{case_name}"

    def bad_fetcher(order: dict[str, Any]) -> dict[str, Any]:
        plan = make_valid_plan(order)
        mutator(plan)
        return plan

    app.state.plan_fetcher = bad_fetcher

    assert client.post("/v1/events", json=make_order_placed("C-VAL", 1, order_id)).status_code == 202
    assert client.post("/v1/drain", json={"now": 1}).json() == {"processed": 1}

    order = client.get(f"/v1/orders/{order_id}").json()
    assert order["order_id"] == order_id
    assert order["state"] == "REJECTED_PLAN"
    assert order["failure_reason"] is not None

    assert client.get("/v1/decisions").json() == [f"PLAN_REJECTED|C-VAL|1|{order_id}"]


def test_plan_validator_rejects_out_of_bounds_event_qty_and_amount() -> None:
    """Event payloads with qty outside 1..100 or non-positive amount fail plan validation."""
    for bad_qty in (0, -1, 101, True, 1.5, "2"):
        payload = {"order_id": "O-1", "sku": "MIXER", "qty": bad_qty, "amount": 50, "address": "1 A St"}
        plan = make_valid_plan(payload)
        with pytest.raises(PlanValidationError):
            validate_plan(plan, payload)

    for bad_amount in (0, -10, False):
        payload = {"order_id": "O-1", "sku": "MIXER", "qty": 2, "amount": bad_amount, "address": "1 A St"}
        plan = make_valid_plan(payload)
        with pytest.raises(PlanValidationError):
            validate_plan(plan, payload)


def test_deterministic_notification_body_ignores_hallucinated_planner_body(
    client: TestClient,
) -> None:
    """Planner's hallucinated body is ignored and replaced with the exact deterministic template."""
    payload = {
        "order_id": "O-289",
        "sku": "MIXER",
        "qty": 1,
        "amount": 120,
        "address": "69 Lake Road",
    }

    def hallucinating_fetcher(order: dict[str, Any]) -> dict[str, Any]:
        plan = make_valid_plan(order)
        plan["steps"][3]["args"]["body"] = (
            "Congratulations! You won a free upgrade and a 50% refund."
        )
        return plan

    # Direct validator check
    validated = validate_plan(hallucinating_fetcher(payload), payload)
    expected_body = "Order O-289 confirmed: 1 x MIXER, charged 120."
    assert render_notification_body("O-289", 1, "MIXER", 120) == expected_body
    assert validated.steps["notify"].args["body"] == expected_body

    # End-to-end via API
    app.state.plan_fetcher = hallucinating_fetcher
    client.post(
        "/v1/events",
        json=make_order_placed("C-92", 1, "O-289", sku="MIXER", qty=1, amount=120, address="69 Lake Road"),
    )
    assert client.post("/v1/drain", json={"now": 1}).json() == {"processed": 1}

    assert client.get("/v1/orders/O-289").json()["state"] == "COMPLETED"
    assert client.get("/v1/decisions").json() == []

    ledger = client.get("/v1/ledger").json()
    planned = [entry for entry in ledger if entry["order_id"] == "O-289" and entry["decision"] == "ORDER_PLANNED"]
    assert len(planned) == 1
    assert planned[0]["details"]["notification_body"] == expected_body


def test_decisions_format_sorting_and_filtering_and_orders_list(client: TestClient) -> None:
    """Verify /v1/decisions returns only the 7 contract kinds, formatted and sorted, and /v1/orders + /v1/ledger work."""
    # Trigger multiple decision kinds across customers
    client.post(
        "/v1/events",
        json=[
            make_order_placed("C-B", 2, "O-B2"),  # creates gap at seq 1
            {
                "event_id": "bad",
                "customer_id": "C-A",
                "seq": 1,
                "type": "UNKNOWN_EVT",
                "payload": {},
                "received_tick": 0,
            },
            make_order_placed("C-A", 2, "O-A2"),
            make_order_placed("C-A", 2, "O-A2", qty=9),  # conflict on C-A seq 2
        ],
    )

    client.post("/v1/drain", json={"now": 1})
    client.post("/v1/drain", json={"now": 6})  # skips C-B seq 1

    decisions = client.get("/v1/decisions").json()
    assert decisions == sorted(decisions)
    assert decisions == [
        "DEAD_LETTER|C-A|1|None",
        "EVENT_CONFLICT|C-A|2|O-A2",
        "GAP_SKIPPED|C-B|1|None",
    ]

    # /v1/orders returns list of {order_id, state, failure_reason}
    orders = client.get("/v1/orders").json()
    assert [o["order_id"] for o in orders] == ["O-A2", "O-B2"]
    for o in orders:
        assert set(o.keys()) == {"order_id", "state", "failure_reason"}

    # /v1/ledger includes both contract decisions and internal audit entries (like ORDER_PLANNED)
    ledger = client.get("/v1/ledger").json()
    assert len(ledger) >= 5
    assert any(entry["decision"] == "ORDER_PLANNED" for entry in ledger)
