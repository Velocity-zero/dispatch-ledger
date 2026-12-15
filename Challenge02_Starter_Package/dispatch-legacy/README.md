# dispatch-legacy

An earlier attempt at the orchestrator by another team: a small in-process Python library (standard library only, Python 3.10+), driven by the same simulated systems in `../tools_mock`.

Support reports: **some orders end in the wrong state, a customer was charged twice after a restart, and one customer's orders stopped moving altogether.** The existing tests pass.

```
python -m unittest discover -s tests
python run_scenarios.py ../sample_data/scenarios
```

Tier 3 of the challenge: find the defects, show each one with a **failing test**, fix it, and explain the root cause in a short note. Do not assume the existing tests are sufficient. Fixes must not change the rules in the challenge document. You may reuse any of this code or ignore it.
