"""FastAPI application entrypoint for The Dispatch Ledger."""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException, Request, status
from pydantic import BaseModel

from app.db import get_connection, init_db
from app.engine import (
    PlanFetcher,
    drain,
    get_order,
    ingest_events,
    list_decisions,
    list_ledger,
    list_orders,
)
from app.tools_client import ToolsClient

TOOLS_BASE_URL = os.environ.get("TOOLS_BASE_URL", "http://localhost:8100")


def _parse_crash_at() -> int | None:
    raw = os.environ.get("ORCH_CRASH_AT", "").strip()
    return int(raw) if raw else None


ORCH_CRASH_AT = _parse_crash_at()


class EventIn(BaseModel):
    event_id: str | None = None
    customer_id: str
    seq: int
    type: str
    payload: Any = None
    received_tick: int = 0


class DrainIn(BaseModel):
    now: int


@asynccontextmanager
async def lifespan(application: FastAPI):
    init_db()
    if not hasattr(application.state, "tools_client") or application.state.tools_client is None:
        application.state.tools_client = ToolsClient()
    if not hasattr(application.state, "plan_fetcher"):
        application.state.plan_fetcher = None
    yield


app = FastAPI(
    title="The Dispatch Ledger",
    version="0.3.0",
    lifespan=lifespan,
)


@app.get("/health")
def health() -> dict[str, str]:
    """Liveness and database connectivity check."""
    conn = get_connection()
    try:
        conn.execute("SELECT 1").fetchone()
    finally:
        conn.close()
    return {"status": "ok", "db": "connected"}


@app.post("/v1/events", status_code=status.HTTP_202_ACCEPTED)
def post_events(body: EventIn | list[EventIn]) -> dict[str, int]:
    """Durably store one event or a list of events before returning HTTP 202."""
    items = body if isinstance(body, list) else [body]
    raw_events = [item.model_dump() for item in items]
    return ingest_events(raw_events)


@app.post("/v1/drain")
def post_drain(body: DrainIn, request: Request) -> dict[str, int]:
    """Process all eligible pending events and in-progress sagas at logical tick `now`."""
    tools_client: ToolsClient = request.app.state.tools_client
    fetcher: PlanFetcher | None = getattr(request.app.state, "plan_fetcher", None)
    processed = drain(now=body.now, plan_fetcher=fetcher, tools_client=tools_client)
    return {"processed": processed}


@app.get("/v1/orders")
def get_orders() -> list[dict[str, Any]]:
    """Return all orders in contract shape: [{order_id, state, failure_reason}]."""
    return list_orders()


@app.get("/v1/orders/{order_id}")
def get_order_by_id(order_id: str) -> dict[str, Any]:
    """Return a single order or 404 if unknown."""
    order = get_order(order_id)
    if order is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Order not found")
    return order


@app.get("/v1/decisions")
def get_decisions() -> list[str]:
    """Return sorted list of KIND|customer_id|seq|order_id strings for the 7 contract kinds."""
    return list_decisions()


@app.get("/v1/ledger")
def get_ledger() -> list[dict[str, Any]]:
    """Return the append-only audit trail."""
    return list_ledger()
