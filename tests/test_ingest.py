import random
from pathlib import Path

import pytest

from api_ingest import ApiClient, NonRetryableError, RetriesExhausted, ingest_orders, load_deduplicated
from api_ingest.client import backoff_delay, parse_retry_after
from api_ingest.mock_server import TOKEN, FaultPlan, make_orders, serve

ORDERS = make_orders(450)


def client(url, token=TOKEN, **kw):
    sleeps = []
    c = ApiClient(url, token, sleep=sleeps.append, rng=random.Random(1), timeout=kw.pop("timeout", 2.0), **kw)
    return c, sleeps


def test_happy_path_reads_every_page(tmp_path):
    with serve(FaultPlan(), ORDERS) as (url, _):
        c, _ = client(url)
        m = ingest_orders(c, tmp_path, "r1")
    assert (m["pages"], m["records"]) == (5, 450)
    assert c.stats.retries == 0 and c.stats.requests == 5
    assert len(load_deduplicated(tmp_path, "r1")) == 450


def test_server_errors_are_retried_with_backoff(tmp_path):
    with serve(FaultPlan(server_error_on={1, 2}), ORDERS) as (url, _):
        c, sleeps = client(url)
        ingest_orders(c, tmp_path, "r1")
    assert c.stats.server_errors == 2 and c.stats.retries == 2 and len(sleeps) == 2
    assert all(0 <= s <= 0.5 * 2 ** i for i, s in enumerate(sleeps))


def test_retry_after_is_honoured_exactly(tmp_path):
    with serve(FaultPlan(rate_limit_on={2}, retry_after_seconds=7), ORDERS) as (url, _):
        c, sleeps = client(url)
        ingest_orders(c, tmp_path, "r1")
    assert c.stats.rate_limited == 1 and sleeps == [7.0]


def test_retry_after_is_capped(tmp_path):
    with serve(FaultPlan(rate_limit_on={1}, retry_after_seconds=3600), ORDERS) as (url, _):
        c, sleeps = client(url, backoff_cap=30.0)
        ingest_orders(c, tmp_path, "r1")
    assert sleeps == [30.0]


def test_truncated_json_is_retried(tmp_path):
    with serve(FaultPlan(malformed_json_on={2}), ORDERS) as (url, _):
        c, _ = client(url)
        m = ingest_orders(c, tmp_path, "r1")
    assert c.stats.malformed == 1 and m["records"] == 450


def test_timeout_is_retried(tmp_path):
    with serve(FaultPlan(slow_on={1: 0.5}), ORDERS) as (url, _):
        c, _ = client(url, timeout=0.15)
        ingest_orders(c, tmp_path, "r1")
    assert c.stats.timeouts == 1


def test_auth_failure_is_not_retried():
    with serve(FaultPlan(), ORDERS) as (url, state):
        c, sleeps = client(url, token="nope")
        with pytest.raises(NonRetryableError) as e:
            c.get_json("/v1/orders")
    assert e.value.status == 401 and state.count == 1 and sleeps == []


def test_not_found_is_not_retried():
    with serve(FaultPlan(), ORDERS) as (url, state):
        c, _ = client(url)
        with pytest.raises(NonRetryableError):
            c.get_json("/v1/nope")
    assert state.count == 1


def test_gives_up_after_max_retries():
    with serve(FaultPlan(server_error_on=set(range(1, 100))), ORDERS) as (url, state):
        c, sleeps = client(url, max_retries=2)
        with pytest.raises(RetriesExhausted, match="3 attempts"):
            c.get_json("/v1/orders")
    assert state.count == 3 and len(sleeps) == 2


def test_connection_refused_is_retried_then_exhausted():
    c, sleeps = client("http://127.0.0.1:9", max_retries=2)
    with pytest.raises(RetriesExhausted, match="connection error"):
        c.get_json("/v1/orders")
    assert c.stats.connection_errors == 3 and len(sleeps) == 2


class Crash(Exception):
    pass


def test_resume_after_crash_matches_uninterrupted_run(tmp_path):
    def die(n):
        if n == 2:
            raise Crash

    with serve(FaultPlan(), ORDERS) as (url, state):
        c1, _ = client(url)
        with pytest.raises(Crash):
            ingest_orders(c1, tmp_path, "crashy", after_page=die, ingested_at="t")
        assert not (tmp_path / "orders/run_id=crashy/_SUCCESS").exists()
        c2, _ = client(url)
        m = ingest_orders(c2, tmp_path, "crashy", ingested_at="t")
        c3, _ = client(url)
        ingest_orders(c3, tmp_path, "clean", ingested_at="t")
    assert m["resumed_from_page"] == 2 and c2.stats.requests == 3          # pages 3, 4, 5 only
    read = lambda run: {p.name: p.read_text().replace(run, "X") for p in (tmp_path / f"orders/run_id={run}").glob("page-*")}  # noqa: E731
    assert read("crashy") == read("clean")


def test_no_temp_files_left_behind(tmp_path):
    with serve(FaultPlan(), ORDERS) as (url, _):
        ingest_orders(client(url)[0], tmp_path, "r1")
    assert not list(tmp_path.rglob("*.tmp"))


def test_incomplete_run_cannot_be_loaded(tmp_path):
    (tmp_path / "orders/run_id=r9").mkdir(parents=True)
    with pytest.raises(FileNotFoundError, match="_SUCCESS"):
        load_deduplicated(tmp_path, "r9")


def test_overlapping_pages_are_deduplicated(tmp_path):
    with serve(FaultPlan(duplicate_tail=5), ORDERS) as (url, _):
        m = ingest_orders(client(url)[0], tmp_path, "r1")
    assert m["records"] > 450
    df = load_deduplicated(tmp_path, "r1")
    assert len(df) == 450 and df["order_id"].is_unique


def test_backoff_and_retry_after_parsing():
    rng = random.Random(0)
    assert all(0 <= backoff_delay(a, 1.0, 8.0, rng) <= min(8.0, 2 ** a) for a in range(10) for _ in range(50))
    assert parse_retry_after("12") == 12.0 and parse_retry_after(None) is None and parse_retry_after("soon") is None
    import datetime as dt
    now = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
    assert parse_retry_after("Thu, 01 Jan 2026 00:00:30 GMT", now) == 30.0
