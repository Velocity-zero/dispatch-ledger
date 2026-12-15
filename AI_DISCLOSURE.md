# AI Disclosure

In accordance with Challenge 02 guidelines, this document discloses how AI tools were used during development of **The Dispatch Ledger**.

## Tools Used
- **Google Gemini** via an agentic coding assistant (Antigravity IDE).

## How AI Contributed
- **Scaffolding & Boilerplate:** Generated the initial FastAPI project layout, `Dockerfile`, `docker-compose.yml`, GitHub Actions CI workflow (`.github/workflows/ci.yml`), and SQLite schema DDL (`app/schema.sql`, `app/db.py`).
- **Core Implementation Assistance:** Assisted in implementing the per-customer ordering/gap engine (`app/engine.py`), strict untrusted plan validator (`app/validator.py`), token-rotating tool client with `ORCH_CRASH_AT` hook (`app/tools_client.py`), and intent-logged saga/reconciliation engine (`app/saga.py`).
- **Test Generation & Legacy Debugging:** Assisted in writing unit, end-to-end, and real-process crash-recovery tests (`tests/test_db_setup.py`, `tests/test_ordering_and_validation.py`, `tests/test_saga_and_crash.py`), and in isolating and writing proving regression tests (`tests/test_legacy_defects.py`) for the 6 defects in `dispatch-legacy`.
- **Documentation:** Assisted in drafting `LEGACY_DEBUG_REPORT.md`, `ARCHITECTURE.md`, and `ANALYSIS.md`.

## Human Review & Validation
All architectural trade-offs, state-machine transitions, crash-recovery invariants, legacy defect fixes, and written analyses were reviewed, verified against `contract/README.md` and `tools_mock/world.py`, and validated by running the full automated test suite (`pytest -v`) and real subprocess crash-and-restart tests.
