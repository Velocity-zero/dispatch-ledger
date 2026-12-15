# The Dispatch Ledger

A crash-safe, idempotent order orchestration service built for **Splexus Challenge 02**, powered by FastAPI, SQLite (WAL + `synchronous=FULL`), strict untrusted-plan validation, and `.find` read-back reconciliation.

---

## Quickstart

### Run with Docker Compose
```bash
docker compose up --build
```
- **Dispatch Ledger API:** `http://localhost:8000` (health check: `GET /health`)
- **Mock External Tools (`tools_mock`):** `http://localhost:8100` (world snapshot: `GET /world/snapshot`)

### Run Locally (`.venv`)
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

## Running Tests

```bash
pytest -v
```

**Test Coverage (57 tests):**
- [`tests/test_db_setup.py`](tests/test_db_setup.py) (6 tests): SQLite PRAGMAs (`WAL`, `synchronous=FULL`, `foreign_keys=ON`, `busy_timeout=5000`), idempotent schema init, `UNIQUE(customer_id, seq)`, persistence across connection reopen, and `GET /health`.
- [`tests/test_ordering_and_validation.py`](tests/test_ordering_and_validation.py) (22 tests): Per-customer strict `seq` ordering, 5-tick gap skip & `LATE_DROPPED`, duplicate/conflict handling (`EVENT_CONFLICT`), all 5 `DEAD_LETTER` cases, 15+ plan-validation rejections, deterministic notification rendering, and `/v1/decisions` formatting.
- [`tests/test_saga_and_crash.py`](tests/test_saga_and_crash.py) (14 tests): All 6 starter scenarios (`sc01`–`sc06`) against live `tools_mock`, token rotation (`401`), `NOTICE_PENDING` → `NEEDS_HUMAN`, cancellation (`CANCELLED` / `CANCEL_REJECTED` / `CANCEL_NOOP`), and real-process `uvicorn` crash-and-restart tests with `ORCH_CRASH_AT=1..6`.
- [`tests/test_legacy_defects.py`](tests/test_legacy_defects.py) + `dispatch-legacy/tests/test_engine.py` (15 tests): Proving regression tests and fixes for all 6 defects in `dispatch-legacy`.

---

## Documentation

- [ARCHITECTURE.md](ARCHITECTURE.md) — Simplified system architecture & crash-safe step loop diagrams.
- [ANALYSIS.md](ANALYSIS.md) — Trade-offs, residual failure modes, split-brain unsafe window, Kafka mapping, and test-result caveats.
- [LEGACY_DEBUG_REPORT.md](LEGACY_DEBUG_REPORT.md) — Root-cause analysis and proving tests for all 6 `dispatch-legacy` defects.
- [AI_DISCLOSURE.md](AI_DISCLOSURE.md) — Disclosure of AI tools used and human verification.

---

## Demo & Crash-Recovery Screen Recording

> _[Add Demo / Crash-Recovery Screen Recording Link Here]_
