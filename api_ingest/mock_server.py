"""A local fake REST API with scripted failures, so the client can be tested and demoed offline and deterministically.

Endpoint: GET /v1/orders?limit=N&cursor=C  ->  {"data": [...], "next_cursor": "..." | null}
Failures are keyed by the 1-based number of the request the server receives (all attempts count).
"""
from __future__ import annotations

import base64
import json
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import numpy as np

TOKEN = "demo-token"          # the mock server's own credential; real runs read theirs from the environment


@dataclass
class FaultPlan:
    server_error_on: set = field(default_factory=set)       # -> 500
    rate_limit_on: set = field(default_factory=set)         # -> 429 + Retry-After
    malformed_json_on: set = field(default_factory=set)     # -> 200 with a truncated body
    slow_on: dict = field(default_factory=dict)             # request number -> seconds to stall before answering
    retry_after_seconds: int = 2
    duplicate_tail: int = 0                                  # repeat the last N records of the previous page


def make_orders(n: int = 1_234, seed: int = 5) -> list[dict]:
    rng = np.random.default_rng(seed)
    return [{"order_id": i, "customer_id": int(rng.integers(1, 400)), "amount": round(float(rng.gamma(2, 40)), 2),
             "status": str(rng.choice(["created", "paid", "shipped"])), "updated_at": f"2026-02-{1 + i % 28:02d}T12:00:00Z"}
            for i in range(1, n + 1)]


def _enc(i: int) -> str:
    return base64.urlsafe_b64encode(str(i).encode()).decode()


def _dec(c: str) -> int:
    return int(base64.urlsafe_b64decode(c.encode()).decode())


class _State:
    def __init__(self, orders, plan):
        self.orders, self.plan, self.count, self.lock = orders, plan, 0, threading.Lock()


def _handler(state: _State):
    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):          # keep test output quiet
            pass

        def _send(self, code, body=b"", headers=None):
            try:
                self.send_response(code)
                for k, v in (headers or {}).items():
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass                          # the client gave up (timeout): expected in the slow-response scenario

        def do_GET(self):
            with state.lock:
                state.count += 1
                n = state.count
            plan = state.plan
            if self.headers.get("Authorization") != f"Bearer {TOKEN}":
                return self._send(401, b'{"error": "bad token"}')
            if n in plan.slow_on:
                time.sleep(plan.slow_on[n])
            if n in plan.server_error_on:
                return self._send(500, b'{"error": "internal"}')
            if n in plan.rate_limit_on:
                return self._send(429, b'{"error": "slow down"}', {"Retry-After": str(plan.retry_after_seconds)})
            u = urlparse(self.path)
            if u.path != "/v1/orders":
                return self._send(404, b'{"error": "not found"}')
            q = parse_qs(u.query)
            limit = min(int(q.get("limit", ["100"])[0]), 200)
            after = _dec(q["cursor"][0]) if "cursor" in q else 0
            page = [o for o in state.orders if o["order_id"] > after][:limit]
            if after and plan.duplicate_tail:
                page = [o for o in state.orders if o["order_id"] > after - plan.duplicate_tail][:limit]
            more = bool(page) and page[-1]["order_id"] < state.orders[-1]["order_id"]
            body = json.dumps({"data": page, "next_cursor": _enc(page[-1]["order_id"]) if more else None}).encode()
            if n in plan.malformed_json_on:
                body = body[: len(body) // 2]
            self._send(200, body, {"Content-Type": "application/json"})

    return H


@contextmanager
def serve(plan: FaultPlan | None = None, orders: list[dict] | None = None):
    state = _State(orders if orders is not None else make_orders(), plan or FaultPlan())
    server = ThreadingHTTPServer(("127.0.0.1", 0), _handler(state))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}", state
    finally:
        server.shutdown()
        server.server_close()
