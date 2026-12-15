"""HTTP front for the simulated tools. Usage: python -m tools_mock.server --port 8100 --config world.json

POST /auth/token        {"scopes": [...]}               -> {"token": "..."}
POST /tools/<tool>      {"token": "...", "args": {...}} -> upstream status/body (504 = timeout, outcome unknown)
POST /plan              {"order": {...}}                -> plan
Harness only:
POST /world/advance     {"ticks": n}
GET  /world/snapshot
POST /world/configure   {"seed":..,"stock":{..},"poison":[..],"planner_modes":{..},"injection_orders":[..]}
"""
import argparse
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .world import ToolTimeout, World

LOCK = threading.Lock()
STATE = {"world": World()}


class H(BaseHTTPRequestHandler):
    def _send(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _body(self):
        n = int(self.headers.get("Content-Length") or 0)
        return json.loads(self.rfile.read(n) or b"{}")

    def do_GET(self):
        with LOCK:
            if self.path == "/world/snapshot":
                return self._send(200, STATE["world"].snapshot())
        self._send(404, {"error": "NOT_FOUND"})

    def do_POST(self):
        b = self._body()
        with LOCK:
            w = STATE["world"]
            if self.path == "/auth/token":
                try:
                    return self._send(200, {"token": w.auth(b.get("scopes", []))})
                except ValueError:
                    return self._send(403, {"error": "UNKNOWN_SCOPE"})
            if self.path.startswith("/tools/"):
                try:
                    status, body = w.call(self.path[len("/tools/"):], b.get("args", {}), b.get("token"))
                except ToolTimeout:
                    return self._send(504, {"error": "TIMEOUT"})
                return self._send(status, body)
            if self.path == "/plan":
                return self._send(200, w.plan(b["order"]))
            if self.path == "/world/advance":
                w.advance(int(b["ticks"]))
                return self._send(200, {"tick": w.tick})
            if self.path == "/world/configure":
                STATE["world"] = World(**b)
                return self._send(200, {"ok": True})
        self._send(404, {"error": "NOT_FOUND"})

    def log_message(self, *a):
        pass


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8100)
    ap.add_argument("--config")
    a = ap.parse_args()
    if a.config:
        STATE["world"] = World(**json.load(open(a.config)))
    ThreadingHTTPServer(("0.0.0.0", a.port), H).serve_forever()
