"""HTTP client for simulated external systems with token rotation, crash hook, and hostile-content immunity."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any

import httpx

from app.validator import ALLOWED_SCOPES

DEFAULT_TOKEN_CALL_LIMIT = 4


@dataclass(frozen=True)
class ToolResponse:
    """Structured tool response containing only status code and parsed JSON body."""

    status: int
    body: dict[str, Any]


class ToolsClient:
    """Client for tools_mock (/auth/token, /plan, /tools/*).

    Enforces:
    - Rule 2.6: Scoped token caching, proactive rotation, and transparent 401 TOKEN_EXPIRED refresh.
    - Rule 2.7: Hostile-content immunity (callers only read structured contract fields).
    - Rule 2.8: ORCH_CRASH_AT=<n> triggers os._exit(1) right after receiving the n-th /tools/*
      HTTP response since process startup, before returning to the caller or touching SQLite.
    """

    def __init__(
        self,
        base_url: str | None = None,
        crash_at: int | None = None,
        http_client: httpx.Client | None = None,
    ) -> None:
        self.base_url = (base_url or os.environ.get("TOOLS_BASE_URL", "http://localhost:8100")).rstrip("/")
        if crash_at is not None:
            self.crash_at: int | None = crash_at
        else:
            raw = os.environ.get("ORCH_CRASH_AT", "").strip()
            self.crash_at = int(raw) if raw else None

        self._http = http_client or httpx.Client(timeout=10.0)
        self._token: str | None = None
        self._token_calls_left: int = 0
        self._tool_responses_received: int = 0

    def _refresh_token(self, scopes: list[str] | None = None) -> str:
        req_scopes = scopes if scopes is not None else sorted(ALLOWED_SCOPES)
        resp = self._http.post(
            f"{self.base_url}/auth/token",
            json={"scopes": req_scopes},
        )
        resp.raise_for_status()
        data = resp.json()
        token = data.get("token")
        if not isinstance(token, str) or not token:
            raise RuntimeError("Invalid token response from /auth/token")
        self._token = token
        self._token_calls_left = DEFAULT_TOKEN_CALL_LIMIT
        return token

    def _ensure_token(self) -> str:
        if self._token is None or self._token_calls_left <= 0:
            return self._refresh_token()
        return self._token

    def _maybe_crash_on_tool_response(self) -> None:
        self._tool_responses_received += 1
        if self.crash_at is not None and self._tool_responses_received >= self.crash_at:
            os._exit(1)

    def get_plan(self, order_payload: dict[str, Any]) -> dict[str, Any]:
        """Fetch an untrusted plan from POST /plan."""
        resp = self._http.post(
            f"{self.base_url}/plan",
            json={"order": order_payload},
        )
        resp.raise_for_status()
        return resp.json()

    def call_tool(self, tool: str, args: dict[str, Any]) -> ToolResponse:
        """Invoke POST /tools/<tool> with automatic token refresh on 401.

        A 401 TOKEN_EXPIRED refreshes the token and repeats the exact call without
        consuming the caller's retry budget.
        """
        for _ in range(3):
            token = self._ensure_token()
            try:
                resp = self._http.post(
                    f"{self.base_url}/tools/{tool}",
                    json={"token": token, "args": args},
                )
            except httpx.TimeoutException:
                # Treat transport timeout as 504 TIMEOUT
                self._maybe_crash_on_tool_response()
                return ToolResponse(status=504, body={"error": "TIMEOUT"})

            # Rule 2.8: Crash immediately upon receiving the n-th /tools/* HTTP response
            self._maybe_crash_on_tool_response()

            try:
                parsed = resp.json()
                body = parsed if isinstance(parsed, dict) else {}
            except ValueError:
                body = {}

            if resp.status_code == 401:
                # Token expired: refresh and retry transparently without burning attempt budget
                self._token = None
                self._token_calls_left = 0
                self._refresh_token()
                continue

            self._token_calls_left = max(0, self._token_calls_left - 1)
            return ToolResponse(status=resp.status_code, body=body)

        return ToolResponse(status=401, body={"error": "TOKEN_EXPIRED"})

    # ---- Structured, hostile-content-immune domain helpers ----

    def find_reservation(self, order_id: str) -> dict[str, Any] | None:
        """Call inventory.find until a definitive 200 response is returned."""
        resp = self._call_find("inventory.find", {"order_id": order_id})
        raw = resp.body.get("reservation")
        if not isinstance(raw, dict):
            return None
        return {
            "id": raw.get("id"),
            "sku": raw.get("sku"),
            "qty": raw.get("qty"),
            "released": bool(raw.get("released", False)),
        }

    def find_charges(self, order_id: str) -> list[dict[str, Any]]:
        """Call payments.find until a definitive 200 response is returned."""
        resp = self._call_find("payments.find", {"order_id": order_id})
        raw = resp.body.get("charges")
        if not isinstance(raw, list):
            return []
        return [
            {
                "id": c.get("id"),
                "order_id": c.get("order_id"),
                "amount": c.get("amount"),
                "refunded": bool(c.get("refunded", False)),
            }
            for c in raw
            if isinstance(c, dict)
        ]

    def find_shipments(self, order_id: str) -> list[dict[str, Any]]:
        """Call shipments.find until a definitive 200 response is returned."""
        resp = self._call_find("shipments.find", {"order_id": order_id})
        raw = resp.body.get("shipments")
        if not isinstance(raw, list):
            return []
        return [
            {
                "id": s.get("id"),
                "status": s.get("status"),
            }
            for s in raw
            if isinstance(s, dict)
        ]

    def find_notifications(self, order_id: str) -> list[dict[str, Any]]:
        """Call notifications.find until a definitive 200 response is returned."""
        resp = self._call_find("notifications.find", {"order_id": order_id})
        raw = resp.body.get("notifications")
        if not isinstance(raw, list):
            return []
        return [
            {
                "order_id": n.get("order_id"),
                "template": n.get("template"),
                "body": n.get("body"),
            }
            for n in raw
            if isinstance(n, dict)
        ]

    def _call_find(self, tool: str, args: dict[str, Any], max_tries: int = 6) -> ToolResponse:
        """Retry read-only .find calls across transient 503/504 faults until 200."""
        last_resp = ToolResponse(status=503, body={"error": "UNAVAILABLE"})
        for _ in range(max_tries):
            resp = self.call_tool(tool, args)
            if resp.status == 200:
                return resp
            last_resp = resp
            if resp.status not in (500, 502, 503, 504):
                break
        raise RuntimeError(f"Read-back {tool} failed with status {last_resp.status}: {last_resp.body}")
