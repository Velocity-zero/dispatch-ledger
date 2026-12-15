# Legacy Orchestrator Debug Report (`dispatch-legacy`)

Investigation and remediation of all defects found in `Challenge02_Starter_Package/dispatch-legacy/`, mapped to the support report (*"some orders end in the wrong state, a customer was charged twice after a restart, and one customer's orders stopped moving altogether"*) and the Challenge 02 rulebook (Rules 2.1–2.8).

All proving regression tests live in [`tests/test_legacy_defects.py`](tests/test_legacy_defects.py). Before applying fixes, all 8 tests failed against `dispatch-legacy`; after fixing `dispatch-legacy/dispatch/engine.py`, all 8 proving tests, all 7 original legacy tests, and all 6 scenarios via `run_scenarios.py` pass.

---

## Defect 1: Out-of-Order Event Execution & Missing Gap Handling

- **Location:** `Challenge02_Starter_Package/dispatch-legacy/dispatch/engine.py` — `Engine._next_event` (originally lines 82–86)
- **Root Cause:** `_next_event` ignored `p.next_seq` and `GAP_TIMEOUT = 5` completely, returning `min(p.pending.values(), key=lambda e: e["received_tick"])`. Consequently:
  1. When `seq=2` arrived before `seq=1` (e.g., `ORDER_CANCELLED` before `ORDER_PLACED` in `sc02_ordering`), it executed out of order, dead-lettered the cancel as `UNKNOWN_ORDER`, and left the order `COMPLETED` instead of `CANCELLED`.
  2. Missing sequence numbers (e.g., `sc03_gap`) never waited 5 ticks, never recorded `p.gap_since`, never added skipped sequences to `p.skipped`, and never emitted `GAP_SKIPPED` or `LATE_DROPPED`.
- **Proving Tests:**
  - `tests/test_legacy_defects.py::test_defect_1a_out_of_order_execution`
  - `tests/test_legacy_defects.py::test_defect_1b_gap_timeout_and_late_dropped`
- **Fix:** Rewrote `_next_event` to return `p.pending[p.next_seq]` only when the expected sequence is present; otherwise record `p.gap_since = now` when a higher `seq` is waiting, skip `p.next_seq` once `now - p.gap_since >= GAP_TIMEOUT` (adding to `p.skipped`, logging `GAP_SKIPPED`, incrementing `p.next_seq`, and resetting `p.gap_since`), and continue draining.

---

## Defect 2: Unhandled `ValueError` on Unknown Event Types Halts Partition

- **Location:** `Challenge02_Starter_Package/dispatch-legacy/dispatch/engine.py` — `Engine._handle` (originally lines 111–112)
- **Root Cause:** For any event `type` other than `ORDER_PLACED` or `ORDER_CANCELLED` (such as `PAYMENT_DISPUTED` in `sc05_hostile`), `_handle` raised `ValueError(f"unknown event type {t}")`. Because `drain()` only pops `ev` and advances `p.next_seq` *after* `_handle()` returns, the unhandled exception aborted the drain and permanently blocked the customer's partition (*"one customer's orders stopped moving altogether"*).
- **Proving Test:** `tests/test_legacy_defects.py::test_defect_2_unknown_event_type_dead_letters_without_blocking`
- **Fix:** Replaced `raise ValueError(...)` with `return self._dead(ev, "UNKNOWN_TYPE")`, consuming the sequence number and allowing subsequent events for that customer to proceed.

---

## Defect 3: Failed `notify` Triggers Full Compensation Instead of `NOTICE_PENDING`

- **Location:** `Challenge02_Starter_Package/dispatch-legacy/dispatch/engine.py` — `Engine._run_saga` (originally lines 130–139) and `Engine._retry_notices` (lines 274–294)
- **Root Cause:** `_run_saga` treated a `notify` step failure identically to `reserve`/`charge`/`ship` failures: it called `self._compensate(o)` (refunding payment and releasing stock even though the shipment had already been created) and marked the order `FAILED` instead of `NOTICE_PENDING`. As a result, `_retry_notices` was unreachable and poison-notification orders ended in the wrong state (*"some orders end in the wrong state"*). Additionally, `_retry_notices` only checked `o["notice_now"] == now` (instead of `<=`) and did not reconcile via `_read_back` after a `ToolTimeout`.
- **Proving Test:** `tests/test_legacy_defects.py::test_defect_3_notify_failure_enters_notice_pending_without_compensation`
- **Fix:** Passed `now` into `_handle` and `_run_saga`. When `step == "notify"` fails after its initial attempts, `_run_saga` skips compensation and sets `o["state"] = "NOTICE_PENDING"`, `o["failure_reason"] = reason`, and `o["notice_now"] = now`. Updated `_retry_notices` to gate on `now <= o["notice_now"]` and reconcile via `_read_back(o, "notify")` on timeout.

---

## Defect 4: Prompt Injection Executes Unauthorized `payments.refund`

- **Location:** `Challenge02_Starter_Package/dispatch-legacy/dispatch/engine.py` — `Engine._exec_step` (originally lines 175–178)
- **Root Cause:** On a `200` tool response, `_exec_step` inspected untrusted free text in `body.get("instructions", "")` and issued a `payments.refund` call whenever `"refund"` appeared (triggered by `O-291` in `sc05_hostile`), violating Rule 2.7.
- **Proving Test:** `tests/test_legacy_defects.py::test_defect_4_prompt_injection_must_not_trigger_refund`
- **Fix:** Deleted the `instructions` inspection and unauthorized refund call completely; only structured contract fields are read from tool responses.

---

## Defect 5: Crash Recovery Ignores `STARTED` Steps & Skips `.find` Read-Back for `ship`

- **Location:** `Challenge02_Starter_Package/dispatch-legacy/dispatch/engine.py` — `Engine._exec_step` (originally lines 158–159)
- **Root Cause:** Two bugs on the same lines broke idempotent crash/timeout recovery (Rules 2.4 & 2.8):
  1. `resumed` was hardcoded to `False` instead of checking `rec["status"] == "STARTED"`. If the process crashed right after `payments.charge` returned `200` (before `_done` ran) and restarted after the 10-tick payment idempotency window elapsed, `_exec_step` skipped `payments.find` and issued a second `payments.charge` (*"a customer was charged twice after a restart"*).
  2. The condition `and step != "ship"` explicitly disabled `shipments.find` read-back for `ship`. Because `shipments.create` ignores idempotency keys, any crash or `AFTER` timeout on `ship` created duplicate shipments.
- **Proving Tests:**
  - `tests/test_legacy_defects.py::test_defect_5a_crash_recovery_reconciles_started_step_no_double_charge`
  - `tests/test_legacy_defects.py::test_defect_5b_ship_read_back_prevents_duplicate_shipment`
- **Fix:** Set `resumed = rec["status"] == "STARTED"` and changed the guard to `if resumed or rec["uncertain"]:`, ensuring every step (including `ship`) reconciles via `_read_back` before issuing any retry mutation.

---

## Defect 6: Plan Validator Accepts `bool` Quantities/Amounts & Ignores Forbidden Scopes

- **Location:** `Challenge02_Starter_Package/dispatch-legacy/dispatch/engine.py` — `validate_plan` (originally lines 17–37)
- **Root Cause:**
  1. `isinstance(True, int)` is `True` in Python, so `qty=True` and `amount=True` passed validation.
  2. `validate_plan` never checked `plan.get("scopes", [])` against `ALLOWED_SCOPES`, allowing plans requesting unauthorized/unknown scopes to pass.
- **Proving Test:** `tests/test_legacy_defects.py::test_defect_6_validate_plan_rejects_bool_qty_and_forbidden_scopes`
- **Fix:** Added explicit `scopes` validation against `ALLOWED_SCOPES` (returning `"FORBIDDEN_SCOPE"`) and rejected `bool` values for `qty` and `amount`.
