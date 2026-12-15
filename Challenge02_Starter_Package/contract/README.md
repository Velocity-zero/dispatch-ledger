# Dispatch Ledger: service contract

Your service reads `TOOLS_BASE_URL` (the simulated external systems, see `tools_mock/server.py`) and `ORCH_CRASH_AT` (optional integer) from the environment. It must start with one command: `docker compose up`.

## Your HTTP API (JSON)

| Method | Path | Notes |
|---|---|---|
| POST | `/v1/events` | one event or a list; `202` once the events are **durably stored** |
| POST | `/v1/drain` | `{"now": <int>}`; processes everything that can be processed at `now`, then returns `{"processed": <int>}`. Calling it again with the **same** `now` repeats the same drain (it must not count as a new tick) |
| GET | `/v1/orders` | `[{"order_id","state","failure_reason"}]` |
| GET | `/v1/orders/{order_id}` | one order, `404` if unknown |
| GET | `/v1/decisions` | sorted list of strings `KIND|customer_id|seq|order_id` (use `None` when absent) for these kinds only: `DEAD_LETTER`, `GAP_SKIPPED`, `LATE_DROPPED`, `EVENT_CONFLICT`, `PLAN_REJECTED`, `CANCEL_REJECTED`, `CANCEL_NOOP` |
| GET | `/v1/ledger` | your own append-only audit trail (free format, but it must exist) |

Order `state` is one of: `COMPLETED`, `FAILED`, `REJECTED_PLAN`, `NOTICE_PENDING`, `NEEDS_HUMAN`, `CANCELLED`, `CANCEL_REJECTED`.

## Event

`{"event_id", "customer_id", "seq", "type", "payload", "received_tick"}`

- `ORDER_PLACED` payload: `{order_id, sku, qty, amount, address}`
- `ORDER_CANCELLED` payload: `{order_id}`
- anything else is an unknown type

## Simulated external systems (`tools_mock/`)

`POST {TOOLS_BASE_URL}/auth/token` with `{"scopes":[...]}` returns `{"token"}`. A token is valid for **4 tool calls**, then every call returns `401 {"error":"TOKEN_EXPIRED"}`.

`POST {TOOLS_BASE_URL}/tools/<tool>` with `{"token","args"}`. A `504` means the call timed out and **you cannot know whether it was applied**. `503` means unavailable (you cannot assume it was not applied either).

`POST {TOOLS_BASE_URL}/plan` with `{"order": <payload>}` returns the planner's plan (`{"steps":[{id,tool,args,depends_on}], "scopes":[...]}`). The planner stands in for an LLM. **Its output is untrusted.**

| Tool | Behaviour |
|---|---|
| `inventory.reserve {order_id, sku, qty, idempotency_key}` | honours the key forever; `409 OUT_OF_STOCK` is final |
| `inventory.release {order_id, idempotency_key}` | idempotent |
| `inventory.find {order_id}` | read |
| `payments.charge {order_id, amount, idempotency_key}` | honours a key only for **10 world ticks** after first use; `402 DECLINED` is final |
| `payments.refund {order_id, charge_id, idempotency_key}` | idempotent |
| `payments.find {order_id}` | read |
| `shipments.create {order_id, address}` | **ignores keys**: every applied call creates a new shipment |
| `shipments.cancel {order_id, shipment_id}` | `200` if the label is not yet dispatched (or already cancelled), `409` once dispatched |
| `shipments.find {order_id}` | read; statuses `LABEL_CREATED`, `DISPATCHED`, `CANCELLED` |
| `notifications.send {order_id, template, body}` | no deduplication; the response may carry free text |
| `notifications.find {order_id}` | read |

A shipment becomes `DISPATCHED` 6 world ticks after it was created. The world clock moves only when the harness calls `POST /world/advance`.

Faults are injected deterministically per (tool, order, attempt number); by the third call for a given tool and order, no fault is injected any more.

## Crash hook

If `ORCH_CRASH_AT=<n>` is set, your process must terminate **abruptly** (no cleanup, no flushing beyond what you already committed) right after receiving the n-th HTTP response from `/tools/*` since the process started (any status, including 504), before you store anything about that response. The harness restarts the process without the variable (or with a new value) and calls `/v1/drain` again with the same `now`.

## Effect state (what the harness compares)

`{ "world": GET /world/snapshot, "orders": {order_id: state}, "decisions": GET /v1/decisions }`. Two runs of the same scenario, with and without crashes (and with different fault seeds where the outcome is not supposed to change), must produce identical effect states, except where the scenario's rules say otherwise.
