# Resilient REST API Ingestion

Pull data from a flaky, rate-limited, paginated API into a raw landing zone, and make the job **survive timeouts, HTTP 429s and 5xx errors, resume after a crash, and never load half a run**.

[![CI](https://github.com/RRamrakhya/resilient-api-ingestion-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/RRamrakhya/resilient-api-ingestion-pipeline/actions/workflows/ci.yml)

**Author:** Kareena Ramrakhya · [github.com/RRamrakhya](https://github.com/RRamrakhya)

## The production problem

Most pipelines start by calling someone else's API, and the happy path is the least interesting part. Real APIs:

* return **HTTP 500/502/503** for a few seconds at a time,
* answer **HTTP 429 Too Many Requests** with a `Retry-After` header when you go too fast,
* occasionally **stall** (so you need timeouts) or return a **truncated JSON body**,
* paginate with an opaque **cursor**, and sometimes repeat records across pages.

A script that loops over pages with `requests.get` will fail at page 87 of 200 and have to start over, or worse, load pages 1 to 86 and report success. This repo is a small, fully tested reference for doing it properly.

## What is in here

```
 api_ingest/client.py       ApiClient   retries, exponential backoff + full jitter, Retry-After, timeouts, error classification
 api_ingest/ingest.py       ingest_orders() cursor pagination -> JSONL landing zone, atomic files, checkpoint/resume, _SUCCESS marker
                            load_deduplicated() refuses incomplete runs, keeps the latest version of each record
 api_ingest/mock_server.py  a local fake API with *scripted* failures, so everything runs offline and deterministically
```

### Retry policy (`ApiClient`)

| Situation | Action |
|---|---|
| connection error, timeout, HTTP 5xx, invalid JSON body | retry with backoff |
| HTTP 429 | retry, waiting exactly the server's `Retry-After` (seconds or HTTP date), capped by `backoff_cap` |
| other 4xx (401 bad token, 404, 400 …) | **raise immediately**: retrying cannot fix a bug or a permission problem |
| retries exhausted | `RetriesExhausted` with the last error, so the orchestrator can alert |

Backoff is **exponential with full jitter**: `sleep = uniform(0, min(cap, base × 2^attempt))`. Jitter matters because many workers recovering from the same outage would otherwise retry in lockstep and knock the service over again.

`sleep` and the random generator are injectable, so tests assert the *exact* waits without actually sleeping.

### Landing zone and resume (`ingest_orders`)

```
landing/orders/run_id=2026-02-01/
    page-00001.jsonl ... page-00013.jsonl     one file per page, written to a temp name then renamed (atomic)
    _checkpoint.json                           {"next_cursor": ..., "pages_done": N}, advanced only AFTER the page file exists
    _SUCCESS                                   manifest: pages, records, sha256 of all pages; written last
```

* If the process dies at any point, the next call with the same `run_id` **resumes from the checkpoint**. A crash between writing a page and advancing the checkpoint merely re-fetches that page and rewrites the *identical* file name.
* Downstream readers must check for `_SUCCESS`. `load_deduplicated` raises on a run that does not have it.
* Raw records are stored **as received**, plus lineage columns (`_run_id`, `_page`, `_ingested_at`). Cleaning happens later (raw layer vs. clean layer).

## Architecture

```mermaid
flowchart LR
  API["REST API<br/>(local mock server with injected faults)"] --> CLIENT["ApiClient<br/>retry, backoff + jitter, Retry-After, timeout"]
  CLIENT -->|"429 / 5xx / timeouts: retry<br/>4xx: fail fast"| CLIENT
  CLIENT --> PAGES["ingest_orders()<br/>page by page"]
  PAGES --> LAND[("Landing folder<br/>one file per page + manifest")]
  LAND -->|"crash? rerun resumes at next page"| PAGES
  LAND --> DEDUP["load_deduplicated()"]
  DEDUP --> OUT["Clean DataFrame"]
```

The diagram above is Mermaid, which GitHub renders directly. The same diagram is exported as an image at `docs/architecture.png` (source: `docs/architecture.mmd`).

![Architecture diagram](docs/architecture.png)

### How this maps to Azure, Snowflake, Databricks and SQL Server

| Piece in this repo | Azure / Databricks equivalent |
|---|---|
| `ApiClient` retries, backoff, `Retry-After` | ADF **Copy activity** retry settings for a REST source, or the same logic in a Databricks notebook using `requests` |
| Pagination loop | ADF REST connector pagination rules, or a notebook loop |
| Landing folder with one file per page | ADLS Gen2 landing container (raw, immutable, partitioned by run id or date) |
| Manifest / resume | ADF pipeline run id plus a control table; rerun skips pages already landed |
| `load_deduplicated()` | The bronze-to-silver step in a Databricks notebook |
| Secrets | Azure Key Vault, referenced by ADF linked services or Databricks secret scopes, never hard-coded |

Reference mapping only; this repo calls nothing but its own local mock server.

## Data

Fully **synthetic**. The mock server serves 1,234 generated orders; the failures are scripted by request number (`FaultPlan`). No network access and no real API are used. Pointing `ApiClient` at a real service only requires changing `base_url` and loading the token from an environment variable or secret manager rather than hard-coding it.

## Real output

Unedited output of `python -m api_ingest.demo` (also in `docs/demo_output.txt`):

```text
== 1. Pull 1,234 orders in pages of 100 from an API that fails on purpose
     request #3,#4 -> HTTP 500   #6 -> stalls past the client timeout   #8,#15 -> 429 (Retry-After: 2)
     request #11 -> truncated JSON   every page also repeats the previous page's last 5 records
  http attempts=19  retries=6  429s=2  5xx=2  timeouts=1  bad-json=1  total backoff=4.8s
  pages=13  raw records=1294  (sha256 52b98035462a...)
  every 429 was honoured: waits of exactly 2.0s -> True
  after dedupe: 1,234 rows, unique order_id: True, matches source: True

== 2. Crash in the middle of a run, then resume
  run 2 attempt 1: process killed after page 5; http requests so far=5
  run 2 attempt 2: resumed from page 5, made 8 requests (not 13), total records=1234
  resumed run's files identical to an uninterrupted run: True
  loading a run without _SUCCESS is refused: run run-4 has no _SUCCESS marker: it is incomplete, refusing to load it

== 3. Failures that must NOT be retried, and retries that must eventually stop
  bad token -> HTTP 401: {"error": "bad token"} after 1 request (no pointless retries)
  permanent outage -> GET /v1/orders failed after 4 attempts (last error: HTTP 500)
  backoff delays (full jitter, cap grows 0.5s,1s,2s): [0.32, 0.03, 0.55]
```

### Reading the output

* **Section 1**: 19 HTTP attempts were needed for 13 pages: two 500s, one stall that hit the client timeout, one truncated JSON body and two 429s. Each 429 was answered by waiting exactly the 2 seconds the server asked for. Because every page also repeats the last 5 records of the previous page, the raw landing holds 1,294 records; after de-duplication exactly the **1,234 source rows** remain.
* **Section 2**: killed after page 5, the second attempt resumed from page 5, made **8 requests instead of 13**, and its files are byte-identical to an uninterrupted run.
* **Section 3**: a bad token fails after **one** request; a permanent outage stops after the configured number of attempts with a clear error, and the jittered delays are visible.

## Design decisions and trade-offs

* **Never retry blindly.** The classification of "retryable" vs "not retryable" is the heart of a client; retrying a 401 only burns quota.
* **Respect `Retry-After`, but cap it.** A server asking for an hour should not freeze a nightly job for an hour; the cap turns that into a failure the scheduler can handle.
* **Idempotent pages.** Page files are named by page number, so re-running overwrites rather than duplicates.
* **Landing raw data first.** Transformations can be replayed from the landing zone without calling the API again.
* **Not covered on purpose**: authentication refresh, concurrency across pages (cursor pagination is sequential by nature), and circuit breakers (stop calling a service that has been failing for minutes).

## Tests

`python -m pytest -q` runs 15 tests against the local server: happy path, each failure type individually, exact `Retry-After` handling and capping, no retry on 401/404, give-up behaviour, connection refused, crash-and-resume equality with an uninterrupted run, no leftover temp files, refusal to read incomplete runs, and de-duplication of overlapping pages.

## Further reading (search by title)

* AWS Builders' Library: "Timeouts, retries, and backoff with jitter".
* RFC 9110 (HTTP Semantics): the `Retry-After` header.

## Run it yourself

Requires Python 3.12 or newer (CI uses 3.12). Everything runs locally and offline; no accounts, keys or downloads are needed.

```bash
git clone https://github.com/RRamrakhya/resilient-api-ingestion-pipeline.git
cd resilient-api-ingestion-pipeline
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python -m pytest -q                # 15 tests
python -m api_ingest.demo
```

## Project layout

```text
resilient-api-ingestion-pipeline/
├── .github/
│   └── workflows/
│       └── ci.yml
├── api_ingest/
│   ├── __init__.py
│   ├── client.py
│   ├── demo.py
│   ├── ingest.py
│   └── mock_server.py
├── docs/
│   ├── architecture.mmd
│   ├── architecture.png
│   └── demo_output.txt
├── tests/
│   └── test_ingest.py
├── .gitignore
├── README.md
└── requirements.txt
```

A GitHub Actions workflow (`.github/workflows/ci.yml`) installs the pinned requirements, runs the tests and the demo on every push.

