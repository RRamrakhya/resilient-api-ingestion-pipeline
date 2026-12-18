"""HTTP client that survives the failures real APIs produce.

Retried (transient):   connection errors, timeouts, HTTP 5xx, HTTP 429 (honouring Retry-After), invalid JSON bodies.
Never retried (a bug or a policy problem, retrying cannot help): other 4xx, e.g. 400, 401, 403, 404.
Backoff: exponential with *full jitter*  delay = uniform(0, min(cap, base * 2**attempt))  so that many
workers recovering from the same outage do not retry in lockstep.
"""
from __future__ import annotations

import random
import time
from dataclasses import dataclass
from email.utils import parsedate_to_datetime
from typing import Callable, Optional

import datetime as dt
import requests


class NonRetryableError(RuntimeError):
    def __init__(self, status: int, body: str):
        super().__init__(f"HTTP {status}: {body}")
        self.status = status


class RetriesExhausted(RuntimeError):
    pass


@dataclass
class Stats:
    requests: int = 0          # every HTTP attempt
    retries: int = 0
    rate_limited: int = 0      # 429 responses
    server_errors: int = 0     # 5xx responses
    timeouts: int = 0
    connection_errors: int = 0
    malformed: int = 0         # 200 responses whose body was not JSON
    slept_seconds: float = 0.0


def backoff_delay(attempt: int, base: float, cap: float, rng: random.Random) -> float:
    return rng.uniform(0, min(cap, base * (2 ** attempt)))


def parse_retry_after(value: Optional[str], now: Optional[dt.datetime] = None) -> Optional[float]:
    """Retry-After is either delta-seconds or an HTTP date."""
    if not value:
        return None
    value = value.strip()
    if value.isdigit():
        return float(value)
    try:
        when = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    now = now or dt.datetime.now(dt.timezone.utc)
    return max(0.0, (when - now).total_seconds())


class ApiClient:
    def __init__(self, base_url: str, token: str, *, max_retries: int = 5, backoff_base: float = 0.5,
                 backoff_cap: float = 30.0, timeout: float = 10.0, sleep: Callable[[float], None] = time.sleep,
                 rng: Optional[random.Random] = None, session: Optional[requests.Session] = None):
        self.base_url = base_url.rstrip("/")
        self.headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
        self.max_retries, self.backoff_base, self.backoff_cap, self.timeout = max_retries, backoff_base, backoff_cap, timeout
        self._sleep, self._rng = sleep, rng or random.Random(0)
        self.session = session or requests.Session()
        self.stats = Stats()

    def get_json(self, path: str, params: Optional[dict] = None) -> dict:
        url = f"{self.base_url}{path}"
        last = "no attempt made"
        for attempt in range(self.max_retries + 1):
            delay = backoff_delay(attempt, self.backoff_base, self.backoff_cap, self._rng)
            self.stats.requests += 1
            try:
                resp = self.session.get(url, params=params, headers=self.headers, timeout=self.timeout)
            except requests.Timeout:
                self.stats.timeouts += 1
                last = "timeout"
            except requests.ConnectionError as exc:
                self.stats.connection_errors += 1
                last = f"connection error: {type(exc).__name__}"
            else:
                code = resp.status_code
                if code == 200:
                    try:
                        return resp.json()
                    except ValueError:
                        self.stats.malformed += 1
                        last = "invalid JSON body"
                elif code == 429:
                    self.stats.rate_limited += 1
                    last = "HTTP 429"
                    advised = parse_retry_after(resp.headers.get("Retry-After"))
                    if advised is not None:
                        delay = min(advised, self.backoff_cap)     # the server told us exactly how long
                elif 500 <= code < 600:
                    self.stats.server_errors += 1
                    last = f"HTTP {code}"
                else:
                    raise NonRetryableError(code, resp.text[:200])
            if attempt == self.max_retries:
                break
            self.stats.retries += 1
            self.stats.slept_seconds += delay
            self._sleep(delay)
        raise RetriesExhausted(f"GET {path} failed after {self.max_retries + 1} attempts (last error: {last})")
