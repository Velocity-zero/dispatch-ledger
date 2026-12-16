# The Dispatch Ledger — Architecture

## 1. High-Level System Flow

```mermaid
%%{init: {'look': 'handDrawn', 'theme': 'neutral'}}%%
flowchart LR
    Events["Customer Events"] -->|"POST /v1/events (202)"| API["Dispatch Ledger API"]
    API -->|"Durable commit"| DB[("SQLite WAL Store")]
    DB -->|"Strict seq + 5-tick gap"| Validator["Plan Validator"]
    Validator -->|"4 validated steps"| Saga["Saga Engine"]
    Saga <-->|"Scoped tokens + .find"| Tools["4 Unreliable Tools"]
    Saga -->|"State + Audit Log"| DB
```

- **Durable Ingest:** Every event commits to SQLite (`WAL` + `synchronous=FULL`) before returning `202`. Identical duplicates are ignored, conflicts keep the first event (`EVENT_CONFLICT`), and missing sequences skip after 5 ticks (`GAP_SKIPPED` / `LATE_DROPPED`).
- **Untrusted Planner Guard:** `app/validator.py` rejects unknown tools, forbidden scopes, cycles, and bad arguments—and always renders the customer notification body deterministically in code.
- **Hostile-Content Immunity:** `app/tools_client.py` rotates 4-call tokens transparently on `401` and ignores any free-text `instructions` returned by external tools.

---

## 2. Crash-Safe Execution Loop

```mermaid
%%{init: {'look': 'handDrawn', 'theme': 'neutral'}}%%
flowchart LR
    Intent["1. Commit IN_FLIGHT to SQLite"] --> Call["2. Call External Tool"]
    Call --> Outcome{"Crash or 5xx / 504?"}
    Outcome -->|"200 OK"| Advance["Mark SUCCEEDED & Advance"]
    Outcome -->|"Yes"| Find["3. Restart / Recover: Call .find"]
    Find --> Exists{"Effect exists?"}
    Exists -->|"Yes (No duplicate)"| Advance
    Exists -->|"No"| Retry["Retry (max 3 attempts)"] --> Intent
```

- **Intent before side effect:** `saga_steps.status = 'IN_FLIGHT'` is durably committed *before* every outbound mutation.
- **Read-back before retry:** On any crash recovery (`ORCH_CRASH_AT` / `os._exit(1)`) or `5xx`/`504` timeout, the engine **always** queries the domain's `.find` endpoint (`inventory.find`, `payments.find`, `shipments.find`, `notifications.find`) before retrying—preventing double charges and duplicate shipments.

---

## 3. Compensation & Cancellation State Transitions

```mermaid
%%{init: {'look': 'handDrawn', 'theme': 'neutral'}}%%
stateDiagram-v2
    [*] --> REJECTED_PLAN: "Invalid plan (0 tool calls)"
    [*] --> PENDING: "Valid 4-step plan"
    PENDING --> COMPLETED: "All 4 steps succeed"
    PENDING --> FAILED: "reserve/charge/ship fails -> refund + release"
    PENDING --> NOTICE_PENDING: "notify fails (no refund/release)"
    NOTICE_PENDING --> COMPLETED: "Retry succeeds on newer now"
    NOTICE_PENDING --> NEEDS_HUMAN: "2 newer-now retries fail"
    COMPLETED --> CANCELLED: "shipments.cancel 200 -> refund + release"
    COMPLETED --> CANCEL_REJECTED: "shipments.cancel 409 (dispatched)"
    NOTICE_PENDING --> CANCELLED: "shipments.cancel 200 -> refund + release"
    NEEDS_HUMAN --> CANCELLED: "shipments.cancel 200 -> refund + release"
```
