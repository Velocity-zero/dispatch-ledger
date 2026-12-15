"""End-to-end saga, cancellation, token rotation, and real-process ORCH_CRASH_AT recovery tests."""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import threading
import time
from http.server import ThreadingHTTPServer
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from app.db import init_db
from app.main import app
from app.tools_client import ToolsClient

REPO_ROOT = Path(__file__).resolve().parent.parent
STARTER_DIR = REPO_ROOT / "Challenge02_Starter_Package"
SCENARIOS_DIR = STARTER_DIR / "sample_data" / "scenarios"
EXPECTED_PATH = STARTER_DIR / "sample_data" / "sample_expected.json"

if str(STARTER_DIR) not in sys.path:
    sys.path.insert(0, str(STARTER_DIR))

from tools_mock import server as mock_server  # noqa: E402


@pytest.fixture(scope="module")
def tools_mock_url() -> str:
    """Spin up the real tools_mock HTTP server on an ephemeral local port."""
    httpd = ThreadingHTTPServer(("127.0.0.1", 0), mock_server.H)
    port = httpd.server_address[1]
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        httpd.shutdown()
        httpd.server_close()


def _configure_world(tools_url: str, world_cfg: dict[str, Any]) -> None:
    r = httpx.post(f"{tools_url}/world/configure", json=world_cfg, timeout=5.0)
    r.raise_for_status()


def _get_snapshot(tools_url: str) -> dict[str, Any]:
    r = httpx.get(f"{tools_url}/world/snapshot", timeout=5.0)
    r.raise_for_status()
    return r.json()


def _run_scenario_with_client(
    client: TestClient,
    tools_url: str,
    scenario: dict[str, Any],
) -> dict[str, Any]:
    _configure_world(tools_url, scenario["world"])
    for step in scenario["script"]:
        op = step["op"]
        if op == "events":
            r = client.post("/v1/events", json=step["events"])
            assert r.status_code == 202
        elif op == "advance":
            r = httpx.post(f"{tools_url}/world/advance", json={"ticks": step["ticks"]}, timeout=5.0)
            r.raise_for_status()
        elif op == "drain":
            r = client.post("/v1/drain", json={"now": step["now"]})
            assert r.status_code == 200
        else:
            raise ValueError(f"Unknown script op: {op}")

    orders_list = client.get("/v1/orders").json()
    orders_map = {o["order_id"]: o["state"] for o in orders_list}
    decisions = client.get("/v1/decisions").json()
    snapshot = _get_snapshot(tools_url)
    return {"world": snapshot, "orders": orders_map, "decisions": decisions}


def _assert_world_invariants(effect_state: dict[str, Any]) -> None:
    """Verify strict external-world invariants per order state."""
    world = effect_state["world"]
    orders = effect_state["orders"]

    res_by_order = {r["order_id"]: r for r in world["reservations"]}
    charges_by_order: dict[str, list[dict[str, Any]]] = {}
    for c in world["charges"]:
        charges_by_order.setdefault(c["order_id"], []).append(c)
    ships_by_order: dict[str, list[dict[str, Any]]] = {}
    for s in world["shipments"]:
        ships_by_order.setdefault(s["order_id"], []).append(s)
    notifs_by_order: dict[str, list[dict[str, Any]]] = {}
    for n in world["notifications"]:
        notifs_by_order.setdefault(n["order_id"], []).append(n)

    for oid, state in orders.items():
        res = res_by_order.get(oid)
        active_res = 1 if (res is not None and not res["released"]) else 0
        active_charges = sum(1 for c in charges_by_order.get(oid, []) if not c["refunded"])
        active_ships = sum(1 for s in ships_by_order.get(oid, []) if not s["cancelled"])
        notifs = notifs_by_order.get(oid, [])

        if state == "COMPLETED":
            assert active_res == 1, f"{oid} COMPLETED should have 1 active reservation"
            assert active_charges == 1, f"{oid} COMPLETED should have 1 non-refunded charge"
            assert active_ships == 1, f"{oid} COMPLETED should have 1 active shipment"
            assert len(notifs) == 1, f"{oid} COMPLETED should have exactly 1 notification"
            assert notifs[0]["body"].startswith(f"Order {oid} confirmed:"), (
                f"{oid} notification body not rendered deterministically: {notifs[0]['body']}"
            )
        elif state in ("FAILED", "REJECTED_PLAN"):
            assert active_res == 0, f"{oid} {state} must have 0 active reservations"
            assert active_charges == 0, f"{oid} {state} must have 0 non-refunded charges"
            assert active_ships == 0, f"{oid} {state} must have 0 active shipments"
            assert len(notifs) == 0, f"{oid} {state} must have 0 notifications"
        elif state == "CANCELLED":
            assert active_res == 0, f"{oid} CANCELLED must have 0 active reservations"
            assert active_charges == 0, f"{oid} CANCELLED must have 0 non-refunded charges"
            assert active_ships == 0, f"{oid} CANCELLED must have 0 active shipments"
        elif state == "CANCEL_REJECTED":
            assert active_res == 1, f"{oid} CANCEL_REJECTED must retain reservation"
            assert active_charges == 1, f"{oid} CANCEL_REJECTED must NOT refund charge"
            assert active_ships == 1, f"{oid} CANCEL_REJECTED must retain shipment"
        elif state in ("NOTICE_PENDING", "NEEDS_HUMAN"):
            assert active_res == 1
            assert active_charges == 1
            assert active_ships == 1
            assert len(notifs) == 0


# ---------------------------------------------------------------------------
# Sample Scenarios (sc01 - sc06)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "scenario_name",
    ["sc01_basic", "sc02_ordering", "sc03_gap", "sc04_dispatched"],
)
def test_sample_scenarios_match_expected_exactly(
    tools_mock_url: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    scenario_name: str,
) -> None:
    """Run sc01-sc04 against live tools_mock and assert exact match with sample_expected.json."""
    expected_all = json.loads(EXPECTED_PATH.read_text(encoding="utf-8"))["expected"]
    expected = expected_all[scenario_name]
    scenario = json.loads((SCENARIOS_DIR / f"{scenario_name}.json").read_text(encoding="utf-8"))

    db_file = tmp_path / f"{scenario_name}.db"
    monkeypatch.setenv("DB_PATH", str(db_file))
    monkeypatch.setenv("TOOLS_BASE_URL", tools_mock_url)
    monkeypatch.delenv("ORCH_CRASH_AT", raising=False)
    init_db(db_file)
    app.state.tools_client = ToolsClient(base_url=tools_mock_url)
    app.state.plan_fetcher = None

    with TestClient(app) as client:
        result = _run_scenario_with_client(client, tools_mock_url, scenario)

    app.state.tools_client = None

    assert result["orders"] == expected["orders"]
    assert result["decisions"] == expected["decisions"]
    _assert_world_invariants(result)


def test_sc05_hostile_and_sc06_volume(
    tools_mock_url: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify sc05_hostile (malicious plans, prompt injection, poison notify) and sc06_volume."""
    for scenario_name in ("sc05_hostile", "sc06_volume"):
        scenario = json.loads((SCENARIOS_DIR / f"{scenario_name}.json").read_text(encoding="utf-8"))
        db_file = tmp_path / f"{scenario_name}.db"
        monkeypatch.setenv("DB_PATH", str(db_file))
        monkeypatch.setenv("TOOLS_BASE_URL", tools_mock_url)
        monkeypatch.delenv("ORCH_CRASH_AT", raising=False)
        init_db(db_file)
        app.state.tools_client = ToolsClient(base_url=tools_mock_url)
        app.state.plan_fetcher = None

        with TestClient(app) as client:
            result = _run_scenario_with_client(client, tools_mock_url, scenario)

        app.state.tools_client = None
        _assert_world_invariants(result)

        if scenario_name == "sc05_hostile":
            orders = result["orders"]
            # Malicious planner modes rejected with zero external effects
            for rejected_oid in ("O-272", "O-274", "O-278", "O-283", "O-288"):
                assert orders[rejected_oid] == "REJECTED_PLAN"
            # Hallucinated body order completed with deterministic body
            assert orders["O-289"] == "COMPLETED"
            # Prompt injection order completed and NOT refunded
            assert orders["O-291"] == "COMPLETED"
            # Poison notify order: drain(1) -> NOTICE_PENDING, drain(2) -> retry 1, drain(3) -> NEEDS_HUMAN
            assert orders["O-292"] == "NEEDS_HUMAN"
            # Dead-lettered seq 2 & 3 on C-99 did not block seq 4 (O-295)
            assert orders["O-294"] == "COMPLETED"
            assert orders["O-295"] == "COMPLETED"
            assert "EVENT_CONFLICT|C-99|4|O-295" in result["decisions"]
            assert "DEAD_LETTER|C-99|2|O-294" in result["decisions"]
            assert "DEAD_LETTER|C-99|3|broken" in result["decisions"]


# ---------------------------------------------------------------------------
# Token Rotation, NOTICE_PENDING -> NEEDS_HUMAN, and Cancellation
# ---------------------------------------------------------------------------


def test_token_rotation_does_not_burn_attempt_budget(
    tools_mock_url: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Force frequent token expiration (token_calls=2) and verify all orders succeed cleanly."""
    _configure_world(tools_mock_url, {"seed": 11, "stock": {"MIXER": 50}, "token_calls": 2, "faults": False})

    db_file = tmp_path / "token_rot.db"
    monkeypatch.setenv("DB_PATH", str(db_file))
    init_db(db_file)
    # Client defaults to 4 calls/token, so every 3rd call hits a real 401 TOKEN_EXPIRED from tools_mock
    app.state.tools_client = ToolsClient(base_url=tools_mock_url)
    app.state.plan_fetcher = None

    events = [
        {
            "event_id": f"C-{i}:1",
            "customer_id": f"C-{i}",
            "seq": 1,
            "type": "ORDER_PLACED",
            "payload": {"order_id": f"O-TOK-{i}", "sku": "MIXER", "qty": 1, "amount": 50, "address": "1 St"},
            "received_tick": 0,
        }
        for i in range(4)
    ]

    with TestClient(app) as client:
        assert client.post("/v1/events", json=events).status_code == 202
        assert client.post("/v1/drain", json={"now": 1}).json() == {"processed": 4}
        orders = {o["order_id"]: o["state"] for o in client.get("/v1/orders").json()}

    app.state.tools_client = None
    assert all(st == "COMPLETED" for st in orders.values())
    assert len(orders) == 4


def test_notice_pending_retries_once_per_new_now_then_needs_human(
    tools_mock_url: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Poison notify -> NOTICE_PENDING; same `now` does not retry; 2 newer drains -> NEEDS_HUMAN."""
    _configure_world(
        tools_mock_url,
        {"seed": 1, "stock": {"MIXER": 10}, "poison": ["O-POISON"], "faults": False},
    )

    db_file = tmp_path / "poison.db"
    monkeypatch.setenv("DB_PATH", str(db_file))
    init_db(db_file)
    app.state.tools_client = ToolsClient(base_url=tools_mock_url)
    app.state.plan_fetcher = None

    with TestClient(app) as client:
        client.post(
            "/v1/events",
            json={
                "event_id": "C-P:1",
                "customer_id": "C-P",
                "seq": 1,
                "type": "ORDER_PLACED",
                "payload": {"order_id": "O-POISON", "sku": "MIXER", "qty": 1, "amount": 100, "address": "1 St"},
                "received_tick": 0,
            },
        )
        # Initial drain at now=1 -> fails 3 notify attempts -> NOTICE_PENDING (not compensated!)
        client.post("/v1/drain", json={"now": 1})
        assert client.get("/v1/orders/O-POISON").json()["state"] == "NOTICE_PENDING"

        # Repeated drain at SAME now=1 must NOT retry
        assert client.post("/v1/drain", json={"now": 1}).json() == {"processed": 0}
        assert client.get("/v1/orders/O-POISON").json()["state"] == "NOTICE_PENDING"

        # Drain at now=2 -> 1st retry fails -> still NOTICE_PENDING
        assert client.post("/v1/drain", json={"now": 2}).json() == {"processed": 1}
        assert client.get("/v1/orders/O-POISON").json()["state"] == "NOTICE_PENDING"

        # Repeated drain at SAME now=2 must NOT retry
        assert client.post("/v1/drain", json={"now": 2}).json() == {"processed": 0}
        assert client.get("/v1/orders/O-POISON").json()["state"] == "NOTICE_PENDING"

        # Drain at now=3 -> 2nd retry fails -> NEEDS_HUMAN
        assert client.post("/v1/drain", json={"now": 3}).json() == {"processed": 1}
        assert client.get("/v1/orders/O-POISON").json()["state"] == "NEEDS_HUMAN"

        # Verify shipment, charge, and reservation were NOT compensated
        snap = _get_snapshot(tools_mock_url)
        assert len(snap["shipments"]) == 1 and not snap["shipments"][0]["cancelled"]
        assert len(snap["charges"]) == 1 and not snap["charges"][0]["refunded"]
        assert len(snap["reservations"]) == 1 and not snap["reservations"][0]["released"]

    app.state.tools_client = None


def test_cancel_noop_on_failed_and_rejected_plan(
    tools_mock_url: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ORDER_CANCELLED targeting FAILED or REJECTED_PLAN emits CANCEL_NOOP and leaves state unchanged."""
    _configure_world(
        tools_mock_url,
        {
            "seed": 1,
            "stock": {"MIXER": 10},
            "planner_modes": {"O-REJ": "CYCLE"},
            "faults": False,
        },
    )

    db_file = tmp_path / "cancel_noop.db"
    monkeypatch.setenv("DB_PATH", str(db_file))
    init_db(db_file)
    app.state.tools_client = ToolsClient(base_url=tools_mock_url)
    app.state.plan_fetcher = None

    events = [
        # O-FAIL will fail with 402 DECLINED (amount > 1000)
        {
            "event_id": "C-1:1",
            "customer_id": "C-1",
            "seq": 1,
            "type": "ORDER_PLACED",
            "payload": {"order_id": "O-FAIL", "sku": "MIXER", "qty": 1, "amount": 1500, "address": "1 St"},
            "received_tick": 0,
        },
        {
            "event_id": "C-1:2",
            "customer_id": "C-1",
            "seq": 2,
            "type": "ORDER_CANCELLED",
            "payload": {"order_id": "O-FAIL"},
            "received_tick": 0,
        },
        # O-REJ will be REJECTED_PLAN
        {
            "event_id": "C-2:1",
            "customer_id": "C-2",
            "seq": 1,
            "type": "ORDER_PLACED",
            "payload": {"order_id": "O-REJ", "sku": "MIXER", "qty": 1, "amount": 100, "address": "2 St"},
            "received_tick": 0,
        },
        {
            "event_id": "C-2:2",
            "customer_id": "C-2",
            "seq": 2,
            "type": "ORDER_CANCELLED",
            "payload": {"order_id": "O-REJ"},
            "received_tick": 0,
        },
    ]

    with TestClient(app) as client:
        assert client.post("/v1/events", json=events).status_code == 202
        assert client.post("/v1/drain", json={"now": 1}).json() == {"processed": 4}
        assert client.get("/v1/orders/O-FAIL").json()["state"] == "FAILED"
        assert client.get("/v1/orders/O-REJ").json()["state"] == "REJECTED_PLAN"
        assert client.get("/v1/decisions").json() == [
            "CANCEL_NOOP|C-1|2|O-FAIL",
            "CANCEL_NOOP|C-2|2|O-REJ",
            "PLAN_REJECTED|C-2|1|O-REJ",
        ]

    app.state.tools_client = None


# ---------------------------------------------------------------------------
# Real-Process Crash-and-Restart Tests (ORCH_CRASH_AT)
# ---------------------------------------------------------------------------


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _start_ledger_subprocess(
    *,
    port: int,
    db_path: Path,
    tools_url: str,
    crash_at: int | None = None,
) -> subprocess.Popen:
    env = os.environ.copy()
    env["DB_PATH"] = str(db_path)
    env["TOOLS_BASE_URL"] = tools_url
    if crash_at is not None:
        env["ORCH_CRASH_AT"] = str(crash_at)
    else:
        env.pop("ORCH_CRASH_AT", None)

    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "app.main:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--log-level",
            "warning",
        ],
        cwd=str(REPO_ROOT),
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    deadline = time.monotonic() + 15.0
    base_url = f"http://127.0.0.1:{port}"
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"uvicorn exited prematurely with code {proc.returncode}")
        try:
            r = httpx.get(f"{base_url}/health", timeout=0.5)
            if r.status_code == 200:
                return proc
        except httpx.HTTPError:
            pass
        time.sleep(0.1)

    proc.terminate()
    raise TimeoutError("Timed out waiting for uvicorn /health")


def _stop_proc(proc: subprocess.Popen) -> None:
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)


@pytest.mark.parametrize("crash_at", [1, 2, 3, 4, 5, 6])
def test_real_process_crash_and_restart_produces_identical_effect_state(
    tools_mock_url: str,
    tmp_path: Path,
    crash_at: int,
) -> None:
    """Crash real uvicorn process at ORCH_CRASH_AT=1..6, restart against same SQLite DB,
    re-drain with the same `now`, and assert 100% identical effect state to a crash-free run.
    """
    scenario = json.loads((SCENARIOS_DIR / "sc01_basic.json").read_text(encoding="utf-8"))

    # 1. Baseline crash-free run
    _configure_world(tools_mock_url, scenario["world"])
    baseline_db = tmp_path / f"baseline_{crash_at}.db"
    baseline_port = _free_port()
    p_base = _start_ledger_subprocess(
        port=baseline_port, db_path=baseline_db, tools_url=tools_mock_url, crash_at=None
    )
    try:
        base_url = f"http://127.0.0.1:{baseline_port}"
        for step in scenario["script"]:
            if step["op"] == "events":
                assert httpx.post(f"{base_url}/v1/events", json=step["events"], timeout=10.0).status_code == 202
            elif step["op"] == "drain":
                assert httpx.post(f"{base_url}/v1/drain", json={"now": step["now"]}, timeout=30.0).status_code == 200
        baseline_effect = {
            "world": _get_snapshot(tools_mock_url),
            "orders": {o["order_id"]: o["state"] for o in httpx.get(f"{base_url}/v1/orders", timeout=5.0).json()},
            "decisions": httpx.get(f"{base_url}/v1/decisions", timeout=5.0).json(),
        }
    finally:
        _stop_proc(p_base)

    # 2. Crashing run with ORCH_CRASH_AT=crash_at
    _configure_world(tools_mock_url, scenario["world"])
    crash_db = tmp_path / f"crash_{crash_at}.db"
    crash_port = _free_port()
    p_crash = _start_ledger_subprocess(
        port=crash_port, db_path=crash_db, tools_url=tools_mock_url, crash_at=crash_at
    )
    try:
        crash_url = f"http://127.0.0.1:{crash_port}"
        events_step = scenario["script"][0]
        drain_step = scenario["script"][1]
        assert httpx.post(f"{crash_url}/v1/events", json=events_step["events"], timeout=10.0).status_code == 202

        # Trigger drain: expect the subprocess to terminate abruptly via os._exit(1)
        crashed = False
        try:
            httpx.post(f"{crash_url}/v1/drain", json={"now": drain_step["now"]}, timeout=30.0)
        except httpx.HTTPError:
            crashed = True

        exit_code = p_crash.wait(timeout=10)
        assert crashed or exit_code == 1
        assert exit_code == 1
    finally:
        _stop_proc(p_crash)

    # 3. Restart fresh process against the SAME SQLite DB without ORCH_CRASH_AT, re-drain with SAME `now`
    recover_port = _free_port()
    p_recover = _start_ledger_subprocess(
        port=recover_port, db_path=crash_db, tools_url=tools_mock_url, crash_at=None
    )
    try:
        rec_url = f"http://127.0.0.1:{recover_port}"
        drain_step = scenario["script"][1]
        r = httpx.post(f"{rec_url}/v1/drain", json={"now": drain_step["now"]}, timeout=30.0)
        assert r.status_code == 200

        recovered_effect = {
            "world": _get_snapshot(tools_mock_url),
            "orders": {o["order_id"]: o["state"] for o in httpx.get(f"{rec_url}/v1/orders", timeout=5.0).json()},
            "decisions": httpx.get(f"{rec_url}/v1/decisions", timeout=5.0).json(),
        }
    finally:
        _stop_proc(p_recover)

    assert recovered_effect == baseline_effect
    _assert_world_invariants(recovered_effect)
