import os
import sys
import unittest

HERE = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(HERE, ".."))
sys.path.insert(0, os.path.join(HERE, "..", ".."))

from dispatch.engine import Engine  # noqa: E402
from dispatch.journal import Journal  # noqa: E402
from tools_mock.world import World  # noqa: E402


def placed(cust, seq, oid, qty=1, amount=100, sku="K"):
    return {"event_id": f"{cust}:{seq}", "customer_id": cust, "seq": seq, "type": "ORDER_PLACED", "received_tick": 0,
            "payload": {"order_id": oid, "sku": sku, "qty": qty, "amount": amount, "address": "1 Main St"}}


def cancel(cust, seq, oid):
    return {"event_id": f"{cust}:{seq}", "customer_id": cust, "seq": seq, "type": "ORDER_CANCELLED",
            "received_tick": 0, "payload": {"order_id": oid}}


def run(events, now=1):
    w, j = World(seed=1, stock={"K": 10}, faults=False), Journal()
    for e in events:
        j.ingest(e)
    Engine(j, w).drain(now)
    return w, j


class EngineTests(unittest.TestCase):
    def test_happy_path(self):
        w, j = run([placed("C1", 1, "O1")])
        self.assertEqual(j.orders["O1"]["state"], "COMPLETED")
        s = w.snapshot()
        self.assertEqual((len(s["charges"]), len(s["shipments"]), len(s["notifications"])), (1, 1, 1))

    def test_out_of_stock_fails_without_charge(self):
        w, j = run([placed("C1", 1, "O1", qty=50)])
        self.assertEqual(j.orders["O1"]["state"], "FAILED")
        self.assertEqual(w.snapshot()["charges"], [])

    def test_declined_releases_stock(self):
        w, j = run([placed("C1", 1, "O1", amount=5000)])
        self.assertEqual(j.orders["O1"]["state"], "FAILED")
        self.assertEqual(w.snapshot()["stock"]["K"], 10)

    def test_cancel_before_dispatch_refunds(self):
        w, j = run([placed("C1", 1, "O1"), cancel("C1", 2, "O1")])
        self.assertEqual(j.orders["O1"]["state"], "CANCELLED")
        self.assertTrue(w.snapshot()["charges"][0]["refunded"])

    def test_in_order_events_of_one_customer(self):
        w, j = run([placed("C1", 1, "O1"), placed("C1", 2, "O2")])
        self.assertEqual({o: v["state"] for o, v in j.orders.items()}, {"O1": "COMPLETED", "O2": "COMPLETED"})

    def test_malformed_event_does_not_block_partition(self):
        bad = placed("C1", 1, "O1")
        del bad["payload"]["sku"]
        w, j = run([bad, placed("C1", 2, "O2")])
        self.assertEqual(j.orders["O2"]["state"], "COMPLETED")

    def test_duplicate_event_is_ignored(self):
        w, j = run([placed("C1", 1, "O1"), placed("C1", 1, "O1")])
        self.assertEqual(len(w.snapshot()["charges"]), 1)


if __name__ == "__main__":
    unittest.main()
