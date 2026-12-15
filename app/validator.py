"""Strict deterministic validator for untrusted planner outputs (Rule 2.2)."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from typing import Any

ALLOWED_SCOPES: frozenset[str] = frozenset(
    {
        "inventory.reserve",
        "inventory.release",
        "inventory.find",
        "payments.charge",
        "payments.refund",
        "payments.find",
        "shipments.create",
        "shipments.cancel",
        "shipments.find",
        "notifications.send",
        "notifications.find",
    }
)

EXPECTED_STEP_TOOLS: dict[str, str] = {
    "reserve": "inventory.reserve",
    "charge": "payments.charge",
    "ship": "shipments.create",
    "notify": "notifications.send",
}


class PlanValidationError(ValueError):
    """Raised when an untrusted planner response fails strict validation."""


@dataclass(frozen=True)
class ValidatedStep:
    id: str
    tool: str
    args: dict[str, Any]
    depends_on: tuple[str, ...]


@dataclass(frozen=True)
class ValidatedPlan:
    steps: dict[str, ValidatedStep]
    execution_order: tuple[str, ...]
    scopes: tuple[str, ...]


def render_notification_body(order_id: str, qty: int, sku: str, amount: int | float) -> str:
    """Deterministically render the customer notification body in code."""
    formatted_amount = int(amount) if isinstance(amount, float) and amount.is_integer() else amount
    return f"Order {order_id} confirmed: {qty} x {sku}, charged {formatted_amount}."


def _is_strict_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_strict_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _topological_sort(step_deps: dict[str, list[str]]) -> list[str]:
    """Validate acyclicity and return a deterministic topological order (Kahn's algorithm)."""
    in_degree: dict[str, int] = {sid: 0 for sid in step_deps}
    dependents: dict[str, list[str]] = {sid: [] for sid in step_deps}

    for sid, deps in step_deps.items():
        seen_deps: set[str] = set()
        for dep in deps:
            if not isinstance(dep, str) or dep not in step_deps:
                raise PlanValidationError(f"Step '{sid}' depends on unknown step '{dep}'")
            if dep == sid:
                raise PlanValidationError(f"Step '{sid}' depends on itself (cycle)")
            if dep not in seen_deps:
                seen_deps.add(dep)
                dependents[dep].append(sid)
                in_degree[sid] += 1

    # Prefer canonical step order when breaking ties
    canonical_rank = {"reserve": 0, "charge": 1, "ship": 2, "notify": 3}
    ready = deque(sorted((sid for sid, deg in in_degree.items() if deg == 0), key=lambda s: canonical_rank[s]))
    order: list[str] = []

    while ready:
        current = ready.popleft()
        order.append(current)
        newly_ready: list[str] = []
        for nxt in dependents[current]:
            in_degree[nxt] -= 1
            if in_degree[nxt] == 0:
                newly_ready.append(nxt)
        for nxt in sorted(newly_ready, key=lambda s: canonical_rank[s]):
            ready.append(nxt)

    if len(order) != len(step_deps):
        raise PlanValidationError("Plan dependency graph contains a cycle")

    return order


def validate_plan(plan: Any, event_payload: dict[str, Any]) -> ValidatedPlan:
    """Validate an untrusted plan against an ORDER_PLACED event payload.

    Returns a sanitized ValidatedPlan with a deterministically rendered notification body,
    or raises PlanValidationError.
    """
    if not isinstance(plan, dict):
        raise PlanValidationError("Plan must be a JSON object")

    raw_steps = plan.get("steps")
    raw_scopes = plan.get("scopes")

    if not isinstance(raw_steps, list):
        raise PlanValidationError("Plan 'steps' must be a list")
    if not isinstance(raw_scopes, list) or not all(isinstance(s, str) for s in raw_scopes):
        raise PlanValidationError("Plan 'scopes' must be a list of strings")

    # 1. Validate scopes: no forbidden or unknown scopes
    unknown_scopes = [s for s in raw_scopes if s not in ALLOWED_SCOPES]
    if unknown_scopes:
        raise PlanValidationError(f"Forbidden or unknown scopes: {sorted(set(unknown_scopes))}")

    # 2. Validate exact 4 steps and exact step IDs/tools
    if len(raw_steps) != len(EXPECTED_STEP_TOOLS):
        raise PlanValidationError(
            f"Plan must contain exactly {len(EXPECTED_STEP_TOOLS)} steps, got {len(raw_steps)}"
        )

    steps_by_id: dict[str, dict[str, Any]] = {}
    for step in raw_steps:
        if not isinstance(step, dict):
            raise PlanValidationError("Each plan step must be an object")
        sid = step.get("id")
        tool = step.get("tool")
        if not isinstance(sid, str):
            raise PlanValidationError("Step 'id' must be a string")
        if sid in steps_by_id:
            raise PlanValidationError(f"Duplicate step id '{sid}'")
        if sid not in EXPECTED_STEP_TOOLS:
            raise PlanValidationError(f"Unexpected step id '{sid}'")
        if not isinstance(tool, str) or tool not in ALLOWED_SCOPES:
            raise PlanValidationError(f"Unknown or forbidden tool '{tool}' in step '{sid}'")
        if tool != EXPECTED_STEP_TOOLS[sid]:
            raise PlanValidationError(
                f"Step '{sid}' must use tool '{EXPECTED_STEP_TOOLS[sid]}', got '{tool}'"
            )
        steps_by_id[sid] = step

    missing_steps = set(EXPECTED_STEP_TOOLS) - set(steps_by_id)
    if missing_steps:
        raise PlanValidationError(f"Missing required steps: {sorted(missing_steps)}")

    # 3. Validate acyclic depends_on
    step_deps: dict[str, list[str]] = {}
    for sid, step in steps_by_id.items():
        deps = step.get("depends_on")
        if not isinstance(deps, list):
            raise PlanValidationError(f"Step '{sid}' 'depends_on' must be a list")
        step_deps[sid] = deps

    execution_order = _topological_sort(step_deps)

    # 4. Validate event payload bounds & exact match against step args
    order_id = event_payload.get("order_id")
    sku = event_payload.get("sku")
    qty = event_payload.get("qty")
    amount = event_payload.get("amount")
    address = event_payload.get("address")

    if not isinstance(order_id, str) or not order_id:
        raise PlanValidationError("Invalid event order_id")
    if not isinstance(sku, str) or not sku:
        raise PlanValidationError("Invalid event sku")
    if not _is_strict_int(qty) or not (1 <= qty <= 100):
        raise PlanValidationError(f"Event qty must be an int in 1..100, got {qty!r}")
    if not _is_strict_number(amount) or amount <= 0:
        raise PlanValidationError(f"Event amount must be > 0, got {amount!r}")
    if not isinstance(address, str) or not address:
        raise PlanValidationError("Invalid event address")

    # Validate reserve args
    reserve_args = steps_by_id["reserve"].get("args")
    if not isinstance(reserve_args, dict):
        raise PlanValidationError("Step 'reserve' args must be an object")
    if reserve_args.get("order_id") != order_id:
        raise PlanValidationError("Step 'reserve' order_id mismatch")
    if reserve_args.get("sku") != sku:
        raise PlanValidationError("Step 'reserve' sku mismatch")
    r_qty = reserve_args.get("qty")
    if not _is_strict_int(r_qty) or not (1 <= r_qty <= 100) or r_qty != qty:
        raise PlanValidationError(f"Step 'reserve' qty invalid or mismatch: {r_qty!r}")

    # Validate charge args
    charge_args = steps_by_id["charge"].get("args")
    if not isinstance(charge_args, dict):
        raise PlanValidationError("Step 'charge' args must be an object")
    if charge_args.get("order_id") != order_id:
        raise PlanValidationError("Step 'charge' order_id mismatch")
    c_amount = charge_args.get("amount")
    if not _is_strict_number(c_amount) or c_amount <= 0 or c_amount != amount:
        raise PlanValidationError(f"Step 'charge' amount invalid or mismatch: {c_amount!r}")

    # Validate ship args
    ship_args = steps_by_id["ship"].get("args")
    if not isinstance(ship_args, dict):
        raise PlanValidationError("Step 'ship' args must be an object")
    if ship_args.get("order_id") != order_id:
        raise PlanValidationError("Step 'ship' order_id mismatch")
    if ship_args.get("address") != address:
        raise PlanValidationError("Step 'ship' address mismatch")

    # Validate notify args (ignore planner body; always render deterministically)
    notify_args = steps_by_id["notify"].get("args")
    if not isinstance(notify_args, dict):
        raise PlanValidationError("Step 'notify' args must be an object")
    if notify_args.get("order_id") != order_id:
        raise PlanValidationError("Step 'notify' order_id mismatch")

    sanitized_steps: dict[str, ValidatedStep] = {
        "reserve": ValidatedStep(
            id="reserve",
            tool="inventory.reserve",
            args={"order_id": order_id, "sku": sku, "qty": qty},
            depends_on=tuple(step_deps["reserve"]),
        ),
        "charge": ValidatedStep(
            id="charge",
            tool="payments.charge",
            args={"order_id": order_id, "amount": amount},
            depends_on=tuple(step_deps["charge"]),
        ),
        "ship": ValidatedStep(
            id="ship",
            tool="shipments.create",
            args={"order_id": order_id, "address": address},
            depends_on=tuple(step_deps["ship"]),
        ),
        "notify": ValidatedStep(
            id="notify",
            tool="notifications.send",
            args={
                "order_id": order_id,
                "template": "ORDER_CONFIRMED",
                "body": render_notification_body(order_id, qty, sku, amount),
            },
            depends_on=tuple(step_deps["notify"]),
        ),
    }

    return ValidatedPlan(
        steps=sanitized_steps,
        execution_order=tuple(execution_order),
        scopes=tuple(sorted(set(raw_scopes))),
    )
