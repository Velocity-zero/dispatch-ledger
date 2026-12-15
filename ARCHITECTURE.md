# The Dispatch Ledger — Architecture

## 1. High-Level System Flow

```mermaid
%%{init: {'look': 'handDrawn', 'theme': 'neutral'}}%%
flowchart LR
    Events["Customer Events\n(Out-of-order / Dupes)"]
    API["Dispatch Ledger API\n(FastAPI)"]
    DB[("SQLite WAL Store\nCursors, Orders, Steps, Audit")]
    Validator["Plan Validator\n(4 exact steps, no cycles)"]
    Saga["Saga Engine\n(Forward + Compensate)"]
    Tools["4 Unreliable Tools\ninventory · payments\nshipments · notifications"]

    Events -->|"POST /v1/events (202)"| API
    API -->|"Durable commit"| DB
    DB -->|"Strict seq order"| Validator
    Validator -->|"Safe plan"| Saga
    Saga <-->|"Scoped tokens + .find"| Tools
    Saga -->|"State + Audit"| DB
```

**How it works:**
- **Durable Ingest:** Every incoming event is saved to SQLite (`WAL` + `synchronous=FULL`) inside a transaction before returning HTTP `202`. Duplicates are ignored, conflicts keep the first event (`EVENT_CONFLICT`), and missing sequences skip after 5 ticks (`GAP_SKIPPED`).
- **Untrusted Planner Guard:** Before any tool runs, `app/validator.py` verifies the plan has the exact 4 steps (`reserve`, `charge`, `ship`, `notify`), valid scopes, no dependency cycles, matching arguments, and renders the notification text deterministically in code.
- **Fault-Tolerant Execution:** `app/tools_client.py` rotates 4-call tokens transparently on `401` and ignores any free-text `instructions` returned by external tools.

---

## 2. Crash-Safe Step Loop

```mermaid
%%{init: {'look': 'handDrawn', 'theme': 'neutral'}}%%
flowchart LR
    Intent["1. Commit IN_FLIGHT\nto SQLite"]
    Call["2. Call External Tool"]
    Outcome{"Crash or\n5xx / 504?"}
    Find["3. Restart / Recover:\nCall .find Read-Back"]
    Exists{"Effect already\nexists?"}
    Advance["4. Mark SUCCEEDED\n& Advance"]
    Retry["Retry Safely\n(up to 3 attempts)"]

    Intent --> Call --> Outcome
    Outcome -->|"200 OK"| Advance
    Outcome -->|"Yes"| Find --> Exists
    Exists -->|"Yes (No duplicate!)"| Advance
    Exists -->|"No"| Retry --> Intent
```

**Why crashes never cause double charges or duplicate shipments:**
- **Intent before side effect:** `saga_steps.status = 'IN_FLIGHT'` is committed to disk *before* every outbound mutation.
- **Read-back before retry:** After any abrupt kill (`ORCH_CRASH_AT` / `os._exit(1)`) or `5xx`/`504` timeout, the engine **always** calls the domain's `.find` endpoint (`inventory.find`, `payments.find`, `shipments.find`, `notifications.find`) before retrying.
- **Compensation & degraded path:** Permanent failures on `reserve`/`charge`/`ship` roll back in reverse (`payments.refund` → `inventory.release`) without cancelling shipments; `notify` failures enter `NOTICE_PENDING` and retry once per newer `now` before escalating to `NEEDS_HUMAN`.
