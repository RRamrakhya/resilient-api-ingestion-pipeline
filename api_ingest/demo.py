"""Run: python -m api_ingest.demo   (starts a local mock API; no network needed)"""
from __future__ import annotations

import random
import tempfile
from pathlib import Path

from .client import ApiClient, NonRetryableError, RetriesExhausted
from .ingest import ingest_orders, load_deduplicated
from .mock_server import TOKEN, FaultPlan, make_orders, serve


class Crash(Exception):
    pass


def new_client(url, token=TOKEN, **kw):
    sleeps = []
    c = ApiClient(url, token, sleep=sleeps.append, rng=random.Random(42), backoff_base=0.5, timeout=0.25, **kw)
    return c, sleeps


def show(stats, sleeps):
    print(f"  http attempts={stats.requests}  retries={stats.retries}  429s={stats.rate_limited}  5xx={stats.server_errors}  "
          f"timeouts={stats.timeouts}  bad-json={stats.malformed}  total backoff={stats.slept_seconds:.1f}s")


def main() -> None:
    orders = make_orders(1_234)
    plan = FaultPlan(server_error_on={3, 4}, rate_limit_on={8, 15}, malformed_json_on={11}, slow_on={6: 0.6},
                     retry_after_seconds=2, duplicate_tail=5)

    with tempfile.TemporaryDirectory() as tmp, serve(plan, orders) as (url, _):
        landing = Path(tmp)
        print("== 1. Pull 1,234 orders in pages of 100 from an API that fails on purpose")
        print("     request #3,#4 -> HTTP 500   #6 -> stalls past the client timeout   #8,#15 -> 429 (Retry-After: 2)")
        print("     request #11 -> truncated JSON   every page also repeats the previous page's last 5 records")
        client, sleeps = new_client(url)
        manifest = ingest_orders(client, landing, "run-1", ingested_at="2026-02-01T00:00:00Z")
        show(client.stats, sleeps)
        print(f"  pages={manifest['pages']}  raw records={manifest['records']}  (sha256 {manifest['sha256'][:12]}...)")
        print(f"  every 429 was honoured: waits of exactly 2.0s -> {sorted(s for s in sleeps if s == 2.0) == [2.0, 2.0]}")
        df = load_deduplicated(landing, "run-1")
        print(f"  after dedupe: {len(df):,} rows, unique order_id: {df['order_id'].is_unique}, matches source: {len(df) == len(orders)}")

    with tempfile.TemporaryDirectory() as tmp, serve(FaultPlan(), orders) as (url, state):
        landing = Path(tmp)
        print("\n== 2. Crash in the middle of a run, then resume")

        def die_after_5(n):
            if n == 5:
                raise Crash("process killed after page 5")

        c1, _ = new_client(url)
        try:
            ingest_orders(c1, landing, "run-2", after_page=die_after_5, ingested_at="2026-02-01T00:00:00Z")
        except Crash as exc:
            print(f"  run 2 attempt 1: {exc}; http requests so far={state.count}")
        c2, _ = new_client(url)
        manifest = ingest_orders(c2, landing, "run-2", ingested_at="2026-02-01T00:00:00Z")
        print(f"  run 2 attempt 2: resumed from page {manifest['resumed_from_page']}, made {c2.stats.requests} requests "
              f"(not {manifest['pages']}), total records={manifest['records']}")
        c3, _ = new_client(url)
        manifest_clean = ingest_orders(c3, landing, "run-3", ingested_at="2026-02-01T00:00:00Z")
        same = {p.name: p.read_text().replace("run-2", "X") for p in (landing / "orders/run_id=run-2").glob("page-*")} == \
               {p.name: p.read_text().replace("run-3", "X") for p in (landing / "orders/run_id=run-3").glob("page-*")}
        print(f"  resumed run's files identical to an uninterrupted run: {same}")
        incomplete = landing / "orders/run_id=run-4"
        incomplete.mkdir()
        try:
            load_deduplicated(landing, "run-4")
        except FileNotFoundError as exc:
            print(f"  loading a run without _SUCCESS is refused: {exc}")

    print("\n== 3. Failures that must NOT be retried, and retries that must eventually stop")
    with serve(FaultPlan(), orders) as (url, state):
        c, _ = new_client(url, token="wrong")
        try:
            c.get_json("/v1/orders")
        except NonRetryableError as exc:
            print(f"  bad token -> {exc} after {c.stats.requests} request (no pointless retries)")
    with serve(FaultPlan(server_error_on=set(range(1, 50))), orders) as (url, state):
        c, sleeps = new_client(url, max_retries=3)
        try:
            c.get_json("/v1/orders")
        except RetriesExhausted as exc:
            print(f"  permanent outage -> {exc}")
            print(f"  backoff delays (full jitter, cap grows 0.5s,1s,2s): {[round(s, 2) for s in sleeps]}")


if __name__ == "__main__":
    main()
