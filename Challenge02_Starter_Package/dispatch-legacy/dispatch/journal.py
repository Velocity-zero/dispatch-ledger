import hashlib
import json

DECISION_KINDS = {"DEAD_LETTER", "GAP_SKIPPED", "LATE_DROPPED", "EVENT_CONFLICT",
                  "PLAN_REJECTED", "CANCEL_REJECTED", "CANCEL_NOOP"}


def _h(*parts):
    return hashlib.sha256(json.dumps(parts, sort_keys=True).encode()).hexdigest()


class Partition:
    def __init__(self):
        self.next_seq = 1
        self.pending = {}
        self.seen = {}
        self.skipped = set()
        self.gap_since = None


class Journal:
    """The durable part of the orchestrator. Survives engine restarts."""

    def __init__(self):
        self.parts = {}
        self.orders = {}
        self.ledger = []

    def part(self, customer):
        return self.parts.setdefault(customer, Partition())

    def log(self, kind, customer=None, seq=None, order_id=None, detail=None, once=False):
        if once and any(e["kind"] == kind and e["customer_id"] == customer and e["seq"] == seq
                        and e["order_id"] == order_id for e in self.ledger):
            return
        self.ledger.append({"n": len(self.ledger) + 1, "kind": kind, "customer_id": customer,
                            "seq": seq, "order_id": order_id, "detail": detail})

    def ingest(self, ev):
        c, s = ev["customer_id"], ev["seq"]
        p = self.part(c)
        oid = ev["payload"].get("order_id") if isinstance(ev.get("payload"), dict) else None
        if s in p.skipped:
            return self.log("LATE_DROPPED", c, s, oid, once=True)
        h = _h(ev["type"], ev.get("payload"))
        if s in p.seen:
            return self.log("EVENT_DUPLICATE_IGNORED" if p.seen[s] == h else "EVENT_CONFLICT", c, s, oid,
                            once=p.seen[s] != h)
        p.seen[s] = h
        p.pending[s] = ev


def effect_state(world, journal):
    orders = {oid: o["state"] for oid, o in sorted(journal.orders.items())}
    decisions = sorted(f'{e["kind"]}|{e["customer_id"]}|{e["seq"]}|{e["order_id"]}'
                       for e in journal.ledger if e["kind"] in DECISION_KINDS)
    return {"world": world.snapshot(), "orders": orders, "decisions": decisions}


def effect_hash(world, journal):
    return hashlib.sha256(json.dumps(effect_state(world, journal), sort_keys=True,
                                     separators=(",", ":")).encode()).hexdigest()
