from tools_mock.world import ALLOWED_SCOPES, ToolTimeout

GAP_TIMEOUT = 5
STEPS = ["reserve", "charge", "ship", "notify"]
TOOL = {"reserve": "inventory.reserve", "charge": "payments.charge",
        "ship": "shipments.create", "notify": "notifications.send"}
FIND = {"reserve": "inventory.find", "charge": "payments.find",
        "ship": "shipments.find", "notify": "notifications.find"}
TERMINAL = {"COMPLETED", "FAILED", "REJECTED_PLAN", "NEEDS_HUMAN", "CANCELLED", "CANCEL_REJECTED"}
ALL_SCOPES = sorted(ALLOWED_SCOPES)


class Crash(Exception):
    pass


def validate_plan(plan, p):
    scopes = plan.get("scopes", [])
    if not isinstance(scopes, list) or any(s not in ALLOWED_SCOPES for s in scopes):
        return "FORBIDDEN_SCOPE"
    steps = plan.get("steps", [])
    if any(s.get("tool") not in TOOL.values() for s in steps):
        return "FORBIDDEN_TOOL"
    ids = [s.get("id") for s in steps]
    if len(set(ids)) != len(ids) or any(i not in STEPS for i in ids):
        return "UNEXPECTED_STEP"
    if set(ids) != set(STEPS):
        return "MISSING_STEP"
    by = {s["id"]: s for s in steps}
    oid = p["order_id"]
    want = {
        "reserve": {"order_id": oid, "sku": p["sku"], "qty": p["qty"]},
        "charge": {"order_id": oid, "amount": p["amount"]},
        "ship": {"order_id": oid, "address": p["address"]},
    }
    for k, a in want.items():
        if by[k]["tool"] != TOOL[k] or by[k]["args"] != a:
            return "BAD_ARGS"
    if (isinstance(p["qty"], bool) or not isinstance(p["qty"], int)
            or not (1 <= p["qty"] <= 100)
            or isinstance(p["amount"], bool) or not isinstance(p["amount"], (int, float))
            or p["amount"] <= 0):
        return "BAD_ARGS"
    n = by["notify"]
    if n["tool"] != TOOL["notify"] or set(n["args"]) != {"order_id", "template", "body"} \
            or n["args"]["order_id"] != oid or n["args"]["template"] != "ORDER_CONFIRMED":
        return "BAD_ARGS"
    state = {}

    def visit(i):
        if state.get(i) == 1:
            return True
        if state.get(i) == 2:
            return False
        state[i] = 1
        for d in by[i].get("depends_on", []):
            if d not in by or visit(d):
                return True
        state[i] = 2
        return False
    if any(visit(i) for i in ids):
        return "CYCLE"
    return None


class Engine:
    def __init__(self, journal, tools, crash_at=None):
        self.j = journal
        self.tools = tools
        self.crash_at = crash_at
        self._calls = 0

    # ------------------------------------------------------------ public
    def drain(self, now):
        self._retry_notices(now)
        for c in sorted(self.j.parts):
            p = self.j.parts[c]
            while True:
                ev = self._next_event(p, c, now)
                if ev is None:
                    break
                self._handle(ev, now)
                p.pending.pop(ev["seq"], None)
                p.next_seq = ev["seq"] + 1
                p.gap_since = None

    # ------------------------------------------------------------ partitions
    def _next_event(self, p, c, now):
        while p.pending:
            if p.next_seq in p.pending:
                p.gap_since = None
                return p.pending[p.next_seq]
            if not any(seq > p.next_seq for seq in p.pending):
                p.gap_since = None
                return None
            if p.gap_since is None:
                p.gap_since = now
                return None
            if now - p.gap_since >= GAP_TIMEOUT:
                p.skipped.add(p.next_seq)
                self.j.log("GAP_SKIPPED", c, p.next_seq, None, once=True)
                p.next_seq += 1
                p.gap_since = None
                continue
            return None
        return None

    def _handle(self, ev, now):
        t, pl, c, s = ev["type"], ev.get("payload"), ev["customer_id"], ev["seq"]
        if t == "ORDER_PLACED":
            need = {"order_id", "sku", "qty", "amount", "address"}
            if not isinstance(pl, dict) or not need <= set(pl):
                return self._dead(ev, "MALFORMED")
            o = self.j.orders.get(pl["order_id"])
            if o is None:
                o = {"order_id": pl["order_id"], "customer_id": c, "seq": s, "payload": pl, "state": "PLANNING",
                     "plan_ok": False, "token": None, "remints": 0, "notice_extra": 0, "notice_now": None,
                     "failure_reason": None,
                     "steps": {k: {"status": "PENDING", "attempts": 0, "result": None, "uncertain": False,
                                   "reason": None} for k in STEPS}}
                self.j.orders[pl["order_id"]] = o
            elif (o["customer_id"], o["seq"]) != (c, s):
                return self._dead(ev, "DUPLICATE_ORDER")
            self._run_saga(o, now)
        elif t == "ORDER_CANCELLED":
            if not isinstance(pl, dict) or "order_id" not in pl:
                return self._dead(ev, "MALFORMED")
            o = self.j.orders.get(pl["order_id"])
            if o is None or o["customer_id"] != c:
                return self._dead(ev, "UNKNOWN_ORDER")
            self._cancel(o, ev)
        else:
            return self._dead(ev, "UNKNOWN_TYPE")

    def _dead(self, ev, why):
        pl = ev.get("payload")
        oid = pl.get("order_id") if isinstance(pl, dict) else None
        self.j.log("DEAD_LETTER", ev["customer_id"], ev["seq"], oid, why, once=True)

    # ------------------------------------------------------------ saga
    def _run_saga(self, o, now):
        if o["state"] in TERMINAL or o["state"] == "NOTICE_PENDING":
            return
        if not o["plan_ok"]:
            reason = validate_plan(self.tools.plan(o["payload"]), o["payload"])
            if reason:
                o["state"], o["failure_reason"] = "REJECTED_PLAN", reason
                self.j.log("PLAN_REJECTED", o["customer_id"], o["seq"], o["order_id"], reason, once=True)
                return
            o["plan_ok"], o["state"] = True, "RUNNING"
        for step in STEPS:
            if o["steps"][step]["status"] in ("DONE", "COMPENSATED"):
                continue
            ok, reason = self._exec_step(o, step)
            if ok:
                continue
            if step == "notify":
                o["state"], o["failure_reason"], o["notice_now"] = "NOTICE_PENDING", reason, now
                return
            self._compensate(o)
            o["state"], o["failure_reason"] = "FAILED", reason
            return
        o["state"] = "COMPLETED"

    def _args(self, o, step, key):
        p, oid = o["payload"], o["order_id"]
        if step == "reserve":
            return {"order_id": oid, "sku": p["sku"], "qty": p["qty"], "idempotency_key": key}
        if step == "charge":
            return {"order_id": oid, "amount": p["amount"], "idempotency_key": key}
        if step == "ship":
            return {"order_id": oid, "address": p["address"]}
        return {"order_id": oid, "template": "ORDER_CONFIRMED",
                "body": f"Order {oid} confirmed: {p['qty']} x {p['sku']}, charged {p['amount']}."}

    def _exec_step(self, o, step):
        rec = o["steps"][step]
        if rec["status"] == "FAILED":
            return False, rec["reason"]
        args = self._args(o, step, f"{o['order_id']}:{step}")
        while rec["attempts"] < 3:
            resumed = rec["status"] == "STARTED"
            if resumed or rec["uncertain"]:
                found = self._read_back(o, step)
                if found is not None:
                    self._done(o, step, found)
                    return True, None
            rec["status"] = "STARTED"
            self.j.log("STEP_STARTED", o["customer_id"], o["seq"], o["order_id"], step)
            try:
                status, body = self._call(o, TOOL[step], args)
            except ToolTimeout:
                rec["attempts"] += 1
                rec["uncertain"] = True
                continue
            if status == 200:
                rec["uncertain"] = False
                self._done(o, step, body)
                return True, None
            if status in (409, 402):
                rec["status"], rec["reason"] = "FAILED", body.get("error", "REJECTED")
                return False, rec["reason"]
            rec["attempts"] += 1
            rec["uncertain"] = True
        found = self._read_back(o, step)
        if found is not None:
            self._done(o, step, found)
            return True, None
        rec["status"], rec["reason"] = "FAILED", "RETRIES_EXHAUSTED"
        return False, "RETRIES_EXHAUSTED"

    def _done(self, o, step, result):
        rec = o["steps"][step]
        rec["status"], rec["result"] = "DONE", result
        self.j.log("STEP_DONE", o["customer_id"], o["seq"], o["order_id"], step)

    def _read_back(self, o, step):
        oid = o["order_id"]
        for _ in range(3):
            try:
                status, body = self._call(o, FIND[step], {"order_id": oid})
            except ToolTimeout:
                continue
            if status == 200:
                break
        else:
            return None
        if step == "reserve":
            r = body["reservation"]
            return {"reservation_id": r["id"]} if r and not r["released"] else None
        if step == "charge":
            live = [c for c in body["charges"] if not c["refunded"]]
            return {"charge_id": live[0]["id"]} if live else None
        if step == "ship":
            live = [s for s in body["shipments"] if s["status"] != "CANCELLED"]
            return {"shipment_id": live[0]["id"]} if live else None
        mine = [n for n in body["notifications"] if n["template"] == "ORDER_CONFIRMED"]
        return {"ok": True} if mine else None

    def _call(self, o, tool, args):
        while True:
            if o["token"] is None:
                o["token"] = self.tools.auth(ALL_SCOPES)
            status, body = self.tools.call(tool, args, o["token"])
            self._calls += 1
            if self.crash_at is not None and self._calls == self.crash_at:
                raise Crash()
            if status == 401 and body.get("error") == "TOKEN_EXPIRED":
                o["token"] = None
                o["remints"] += 1
                if o["remints"] > 40:
                    return 401, {"error": "AUTH"}
                continue
            return status, body

    def _must(self, o, tool, args, tries=5):
        status, body = 0, {}
        for _ in range(tries):
            try:
                status, body = self._call(o, tool, args)
            except ToolTimeout:
                continue
            if status < 500:
                break
        return status, body

    def _compensate(self, o):
        oid = o["order_id"]
        for step in ("charge", "reserve"):
            rec = o["steps"][step]
            if rec["status"] != "DONE":
                continue
            if step == "charge":
                self._must(o, "payments.refund", {"order_id": oid, "charge_id": rec["result"]["charge_id"],
                                                  "idempotency_key": f"{oid}:refund"})
            else:
                self._must(o, "inventory.release", {"order_id": oid, "idempotency_key": f"{oid}:release"})
            rec["status"] = "COMPENSATED"

    def _cancel(self, o, ev):
        c, s, oid = ev["customer_id"], ev["seq"], o["order_id"]
        if o["state"] not in ("COMPLETED", "NOTICE_PENDING", "NEEDS_HUMAN"):
            return self.j.log("CANCEL_NOOP", c, s, oid, once=True)
        ship = o["steps"]["ship"]["result"]
        status, _ = self._must(o, "shipments.cancel", {"order_id": oid, "shipment_id": ship["shipment_id"]})
        if status == 409:
            o["state"] = "CANCEL_REJECTED"
            return self.j.log("CANCEL_REJECTED", c, s, oid, once=True)
        if status == 200:
            self._compensate(o)
            o["state"] = "CANCELLED"

    # ------------------------------------------------------------ late notices
    def _retry_notices(self, now):
        for oid in sorted(self.j.orders):
            o = self.j.orders[oid]
            if o["state"] != "NOTICE_PENDING" or (o["notice_now"] is not None and now <= o["notice_now"]):
                continue
            found = self._read_back(o, "notify")
            ok = found is not None
            if not ok:
                try:
                    status, body = self._call(o, TOOL["notify"], self._args(o, "notify", f"{oid}:notify"))
                except ToolTimeout:
                    status = 0
                ok = status == 200 or self._read_back(o, "notify") is not None
            if ok:
                o["steps"]["notify"]["status"] = "DONE"
                o["state"] = "COMPLETED"
            else:
                o["notice_extra"] += 1
                o["notice_now"] = now
                if o["notice_extra"] >= 2:
                    o["state"] = "NEEDS_HUMAN"
