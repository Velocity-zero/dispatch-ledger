"""In-process scenario runner (the real harness drives your HTTP service instead)."""
from tools_mock.world import World

from .engine import Crash, Engine
from .journal import Journal, effect_hash, effect_state


def run_scenario(sc, engine_cls=Engine, crash_plan=(), restart_advance=0, max_restarts=400):
    """crash_plan: crash points (n-th tool-call response) for successive engine instances; after the plan is used up, engines run clean."""
    plan = list(crash_plan)
    w = World(**sc["world"])
    j = Journal()
    restarts = 0
    for step in sc["script"]:
        op = step["op"]
        if op == "events":
            for ev in step["events"]:
                j.ingest(ev)
        elif op == "advance":
            w.advance(step["ticks"])
        elif op == "drain":
            while True:
                try:
                    engine_cls(j, w, crash_at=plan.pop(0) if plan else None).drain(step["now"])
                    break
                except Crash:
                    restarts += 1
                    w.advance(restart_advance)
                    if restarts > max_restarts:
                        raise RuntimeError("no progress after restarts")
    return {"hash": effect_hash(w, j), "state": effect_state(w, j), "restarts": restarts, "journal": j, "world": w}
