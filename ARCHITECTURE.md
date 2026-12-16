# The Dispatch Ledger — Architecture

## 1. High-Level System Flow

![The Dispatch Ledger — System Architecture](docs/images/system_architecture.jpg)

- **Durable Ingest:** Every event commits to SQLite (`WAL` + `synchronous=FULL`) before returning `202`. Identical duplicates are ignored, conflicts keep the first event (`EVENT_CONFLICT`), and missing sequences skip after 5 ticks (`GAP_SKIPPED` / `LATE_DROPPED`).
- **Untrusted Planner Guard:** `app/validator.py` rejects unknown tools, forbidden scopes, cycles, and bad arguments—and always renders the customer notification body deterministically in code.
- **Hostile-Content Immunity:** `app/tools_client.py` rotates 4-call tokens transparently on `401` and ignores any free-text `instructions` returned by external tools.

---

## 2. Crash-Safe Execution Loop

![Crash-Safe Execution and .find Reconciliation Loop](docs/images/crash_safe_loop.jpg)

- **Intent before side effect:** `saga_steps.status = 'IN_FLIGHT'` is durably committed *before* every outbound mutation.
- **Read-back before retry:** On any crash recovery (`ORCH_CRASH_AT` / `os._exit(1)`) or `5xx`/`504` timeout, the engine **always** queries the domain's `.find` endpoint (`inventory.find`, `payments.find`, `shipments.find`, `notifications.find`) before retrying—preventing double charges and duplicate shipments.

---

## 3. Order Lifecycle, Compensation & Cancellation

![Order Lifecycle, Compensation and Cancellation State Transitions](docs/images/state_transitions.jpg)

- **Forward Failure Compensation:** Permanent failures on `reserve`, `charge`, or `ship` roll back completed steps in reverse (`payments.refund` -> `inventory.release`) and mark the order `FAILED`.
- **Notification Degraded Path:** If `notify` fails after `ship` succeeded, the order enters `NOTICE_PENDING` with **no** refund/release and retries once per strictly newer `now` tick before escalating to `NEEDS_HUMAN` after 2 failed drain retries.
- **Cancellation Rules:** Orders in `COMPLETED`, `NOTICE_PENDING`, or `NEEDS_HUMAN` call `shipments.cancel`—succeeding (`200`) triggers refund + release (`CANCELLED`), while already-dispatched shipments (`409`) transition to `CANCEL_REJECTED` with zero compensation.
