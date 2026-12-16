# The Dispatch Ledger

[![CI](https://github.com/Velocity-zero/dispatch-ledger/actions/workflows/ci.yml/badge.svg)](https://github.com/Velocity-zero/dispatch-ledger/actions/workflows/ci.yml)
![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-0.115-009688?logo=fastapi&logoColor=white)
![SQLite WAL](https://img.shields.io/badge/SQLite-WAL%20%2B%20FULL%20Sync-003B57?logo=sqlite&logoColor=white)
![Docker Compose](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![Tests](https://img.shields.io/badge/Tests-57%2F57%20Passing-2EA44F)

An untrusted LLM planner proposes order steps, and four external tools are actively trying to ruin your day—timing out right after charging a card, expiring tokens every four calls, ignoring idempotency keys, and slipping prompt injections into responses. **The Dispatch Ledger** is the deterministic bouncer in front of them: a crash-safe FastAPI + SQLite WAL orchestrator that keeps the external world 100% consistent even if you yank the power cord mid-flight.

> **Demo & Crash-Recovery Screen Recording:** [Watch the live walkthrough on Google Drive](https://drive.google.com/file/d/1XltzfqMGC3aQTQ0Bj-IfclTrqLVLW4tj/view?usp=sharing)

---

## End-to-End Flow at a Glance

```mermaid
%%{init: {'look': 'handDrawn', 'theme': 'neutral'}}%%
flowchart LR
    Events["Customer Events"] -->|"POST /v1/events"| API["FastAPI + SQLite WAL"]
    API -->|"Strict seq order"| Guard["Plan Validator"]
    Guard -->|"4 safe steps"| Saga["Saga Engine"]
    Saga <-->|"IN_FLIGHT + .find"| Tools["4 Unreliable Tools"]
```

---

## Proof in Action (Live E2E Smoke Run)

Running the live FastAPI service (`:8000`) against `tools_mock` (`:8100`) with a valid order, an identical duplicate, a conflicting payload, and an unknown event type:

```text
1. GET /health:       200 {'status': 'ok', 'db': 'connected'}
2. POST /v1/events:   202 {'accepted': 2, 'ignored': 1, 'conflicts': 1, 'late_dropped': 0}
3. POST /v1/drain:    200 {'processed': 2}
4a. GET /v1/orders:   [{"order_id": "O-DEMO-1", "state": "COMPLETED", "failure_reason": null}]
4b. GET /v1/decisions:["DEAD_LETTER|C-DEMO|2|O-DEMO-1", "EVENT_CONFLICT|C-DEMO|1|O-DEMO-1"]
4c. GET /world/snapshot:
    - stock["MIXER"]: 8  (started at 10, reserved 2)
    - charges:        1  (amount: 250, refunded: false)
    - shipments:      1  (cancelled: false)
    - notifications:  1  ("Order O-DEMO-1 confirmed: 2 x MIXER, charged 250.")
```

---

## Quickstart

### Docker Compose (Recommended)
```bash
docker compose up --build
```
- **Dispatch Ledger API:** `http://localhost:8000` (`GET /health`)
- **Simulated External Tools (`tools_mock`):** `http://localhost:8100` (`GET /world/snapshot`)

### Local Virtual Environment (`.venv`)
```bash
python -m venv .venv
# Windows PowerShell:
.\.venv\Scripts\Activate.ps1
# macOS / Linux:
# source .venv/bin/activate

pip install -r requirements.txt

# Terminal 1: start simulated external systems
PYTHONPATH=Challenge02_Starter_Package python -m tools_mock.server --port 8100

# Terminal 2: start Dispatch Ledger
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

---

## Test Suite (`57/57` Passing)

```bash
pytest -v
```

| Test File | Count | What It Verifies |
|---|---:|---|
| [`tests/test_db_setup.py`](tests/test_db_setup.py) | 6 | SQLite `WAL`, `synchronous=FULL`, `foreign_keys=ON`, `busy_timeout=5000`, idempotent DDL, `UNIQUE(customer_id, seq)`, crash/reopen persistence, `GET /health` |
| [`tests/test_ordering_and_validation.py`](tests/test_ordering_and_validation.py) | 22 | Out-of-order buffering, 5-tick gap skip (`GAP_SKIPPED` / `LATE_DROPPED`), duplicate/conflict (`EVENT_CONFLICT`), all 5 `DEAD_LETTER` cases, 15+ plan rejections, deterministic notification text |
| [`tests/test_saga_and_crash.py`](tests/test_saga_and_crash.py) | 14 | All 6 starter scenarios (`sc01`–`sc06`) vs. live `tools_mock`, 4-call token rotation, `NOTICE_PENDING` -> `NEEDS_HUMAN`, cancellation (`CANCELLED` / `CANCEL_REJECTED` / `CANCEL_NOOP`), real `uvicorn` kills with `ORCH_CRASH_AT=1..6` |
| [`tests/test_legacy_defects.py`](tests/test_legacy_defects.py) + `dispatch-legacy` | 15 | 8 regression proofs + fixes for all 6 defects in `dispatch-legacy`, plus all 7 original legacy tests |

---

## Documentation

- **[ARCHITECTURE.md](ARCHITECTURE.md)** — Hand-drawn system flow, crash-safe `.find` loop, and state-transition diagrams.
- **[ANALYSIS.md](ANALYSIS.md)** — Engineering trade-offs, residual failure modes, split-brain unsafe window, Kafka mapping, and test-result caveats.
- **[LEGACY_DEBUG_REPORT.md](LEGACY_DEBUG_REPORT.md)** — Root-cause analysis and proving tests for all 6 `dispatch-legacy` defects.
- **[AI_DISCLOSURE.md](AI_DISCLOSURE.md)** — Disclosure of AI tools used and human validation.
