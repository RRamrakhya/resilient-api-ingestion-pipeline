"""Resilient REST ingestion: retries with backoff, rate-limit handling, cursor pagination, resumable runs."""
from .client import ApiClient, NonRetryableError, RetriesExhausted, Stats  # noqa: F401
from .ingest import ingest_orders, load_deduplicated  # noqa: F401
