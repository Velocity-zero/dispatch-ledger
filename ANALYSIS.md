# The Dispatch Ledger — Engineering Analysis

## 1. Prioritisation & Scope Trade-offs

**What we prioritised (Tiers 1–4):**
- **Crash-safe durable state machine & `.find` read-back reconciliation (Rules 2.3, 2.4, 2.8):** Guaranteed identical external effect states across abrupt `os._exit(1)` kills, `504 AFTER` timeouts, and 10-tick payment key expirations. This is the core correctness invariant—financial double-charges and duplicate shipments are the highest-severity failure modes.
- **Strict per-customer ordering & hostile-input isolation (Rules 2.1, 2.2, 2.7):** Deterministic `seq` cursors, 5-tick gap skipping, dead-lettering without partition head-of-line blocking, strict untrusted plan validation (4 exact steps, DAG acyclicity, deterministic notification templates), and ignoring free-text tool `instructions`.
- **Legacy defect triage with TDD regression proofs (Tier 3):** Every defect in `dispatch-legacy` was proven with a failing test before fixing, ensuring no regressions.

**What we dropped & known consequence:**
- **Tier 5 stretch goals** (e.g., multi-node horizontal scaling / distributed locking / live metrics dashboards) were intentionally dropped.
- **Known consequence:** Our service is a single-writer SQLite deployment. While WAL + `busy_timeout=5000` handles concurrent HTTP requests safely within one container, it cannot be horizontally scaled across multiple replicas without migrating the journal to a shared transactional store (e.g., PostgreSQL) with partitioned ownership.

---

## 2. Two Concrete Ways This Service Can Still End in a Wrong State

1. **Process crash after `notifications.send` returns `200` on a duplicate-capable channel *if* `notifications.find` is temporarily inconsistent or returns stale data (or if `shipments.create` is retried when `shipments.find` is eventually consistent):**
   - *Mechanism:* Our reconciliation assumes `.find` endpoints provide read-after-write consistency. In real distributed systems (e.g., an async email provider or a read-replica behind a payment gateway), a `.find` call immediately after a `504 AFTER` timeout may return empty even though the write succeeded. Our engine would treat the effect as absent and issue a second `shipments.create` or `payments.charge` (if the key window expired).
   - *Customer harm:* The customer receives duplicate shipments or a double credit-card charge, requiring manual support intervention and refunds.

2. **Cancellation racing with shipment dispatch (`LABEL_CREATED` → `DISPATCHED`):**
   - *Mechanism:* Suppose `ORDER_CANCELLED` arrives, `shipments.find` returns `LABEL_CREATED`, and before `shipments.cancel` reaches the carrier, the package is scanned onto a truck (`DISPATCHED`). Worse, if a real carrier returns `200` to an asynchronous cancel request that later fails physically on the warehouse floor, our engine immediately runs `payments.refund` and `inventory.release` and marks the order `CANCELLED`.
   - *Customer harm:* Either a free shipped item (company financial loss) or an inconsistent order status where the customer is told the order was cancelled and refunded while the package still arrives.

---

## 3. The Exact Unsafe Window & How Intent-Logging + `.find` Closes It

**The unsafe window:**
Between the moment our HTTP client transmits a mutating request (`POST /tools/payments.charge`, `shipments.create`, etc.) and the moment our local SQLite transaction commits `saga_steps.status = 'SUCCEEDED'`, the external system and our local database are in **split-brain**:
- If the external system applied the mutation and then either the network dropped (`504 AFTER` timeout) or our process died (`ORCH_CRASH_AT` / `SIGKILL`), the external effect **exists** while our local DB has **no record of completion**.
- Without a read-back (`.find`), a naive retry after restart fails for two reasons in this challenge: `shipments.create` and `notifications.send` ignore idempotency keys completely (guaranteeing duplicates), and `payments.charge` expires its idempotency key after 10 world ticks (guaranteeing a double charge if recovery takes >10 ticks).

**How we close it:**
1. **Intent-before-call:** Before opening the outbound HTTP request, we durably commit `saga_steps.status = 'IN_FLIGHT'` to SQLite (`synchronous=FULL` + WAL).
2. **Mandatory `.find` reconciliation:** On any restart finding an `IN_FLIGHT` step, or on any `5xx`/`504` response, we **never** blindly retry the mutation. We first poll the domain's read-only `.find` endpoint (`inventory.find`, `payments.find`, `shipments.find`, `notifications.find`) until it returns `200`. If the effect is already present, we record `external_ref_id`, transition the step to `SUCCEEDED`, and advance—eliminating duplicate mutations across arbitrary crash points.

---

## 4. Mapping This Design to a Kafka-Based Deployment

- **Partition key & ordering guarantee:** Key the Kafka topic by `customer_id`. Kafka guarantees strict total ordering of messages within a single partition, so all events for a given customer land in the same partition and are consumed sequentially by one consumer instance at a time.
- **Consumer rebalances:** During a rebalance, partition ownership moves from Consumer A to Consumer B. If Consumer A crashes mid-saga after committing `IN_FLIGHT` to the shared DB (PostgreSQL) but before committing the Kafka offset, Consumer B receives the partition, queries the DB for in-progress orders (`PENDING`/`COMPENSATING`/`CANCELLING`) for its assigned partitions, reconciles via `.find`, and completes the saga before advancing. Fencing tokens (e.g., Kafka generation ID stored on the partition lease) prevent a zombie Consumer A from issuing stale mutations after losing the partition.
- **Kafka offset commits vs. our DB journal:** Kafka offsets only track *which log position was read*, not *which saga steps executed*. Committing offsets **before** persisting to the DB risks data loss on crash; committing offsets **after** executing external tools without a DB intent log causes duplicate side effects on replay. The correct pattern is to durably store the event + cursor update in the DB first (making `customer_events` idempotent via `UNIQUE(customer_id, seq)`), then commit the Kafka offset asynchronously (at-least-once consumption + idempotent DB ingest).
- **What changes for the gap rule:** Within a single Kafka partition, producers using `enable.idempotence=true` and `max.in.flight.requests.per.connection <= 5` preserve producer send order, so transport reordering disappears. However, *application-level* gaps (e.g., upstream services dropping or delaying a customer's `seq` across multiple producer instances) still require our `customer_cursors` table and `gap_detected_at` timer—except wall-clock/event-time watermarks replace the discrete `drain(now)` tick, and skipping a gap must be driven by a scheduled timer/rebalancer rather than an external `/v1/drain` RPC.

---

## 5. Which Numbers in Our Test Results Should Not Be Trusted

1. **Execution latency & throughput (e.g., 49 tests passing in ~71s, individual scenarios in <50ms):** All HTTP calls run over loopback (`127.0.0.1`) against an in-memory Python `ThreadingHTTPServer` with zero TLS, zero DNS, zero disk I/O on the mock side, and zero network congestion. Real-world p99 latencies and timeout distributions will be orders of magnitude slower and heavier-tailed.
2. **Fault recovery success rates (100% pass across deterministic seeds):** `tools_mock/world.py` guarantees that no fault is injected from attempt 3 onward (`a >= 3 -> None`), and `.find` calls never suffer `AFTER` timeouts or eventual-consistency lag. Production dependencies experience correlated outages lasting minutes (exhausting 3 retries simultaneously across all orders) and stale read replicas.
3. **Single-node SQLite concurrency & lock contention:** Our tests drive drains sequentially from one client. Under high concurrent write load from many workers, SQLite's single-writer lock (`SQLITE_BUSY` even with WAL) would become a throughput bottleneck that our local test suite does not expose.
