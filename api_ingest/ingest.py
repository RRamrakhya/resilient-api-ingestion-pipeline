"""Cursor-paginated extraction to a raw landing zone, resumable after a crash, plus a deduplicating load step.

Landing layout            <landing>/orders/run_id=<id>/page-00001.jsonl ... and _SUCCESS when complete
Checkpoint (atomic)       <landing>/orders/run_id=<id>/_checkpoint.json   {"next_cursor": ..., "pages_done": n}

Crash safety: a page file is written to a temp name and renamed (atomic), and only THEN is the checkpoint advanced.
A crash between the two simply re-fetches that page on resume and overwrites the identical file name, so a resumed
run produces exactly the files an uninterrupted run would.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
from pathlib import Path
from typing import Callable, Optional

import pandas as pd

from .client import ApiClient


def _atomic_write(path: Path, data: str) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(data, encoding="utf-8")
    os.replace(tmp, path)


def ingest_orders(client: ApiClient, landing: Path, run_id: str, page_size: int = 100,
                  after_page: Optional[Callable[[int], None]] = None, ingested_at: Optional[str] = None) -> dict:
    """Pull every page of /v1/orders. ``after_page(n)`` is called after page n is durable (tests use it to crash)."""
    run_dir = landing / "orders" / f"run_id={run_id}"
    run_dir.mkdir(parents=True, exist_ok=True)
    ckpt_path = run_dir / "_checkpoint.json"
    ckpt = json.loads(ckpt_path.read_text()) if ckpt_path.exists() else {"next_cursor": None, "pages_done": 0, "records": 0}
    stamp = ingested_at or dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    resumed_from = ckpt["pages_done"]

    while True:
        params = {"limit": page_size}
        if ckpt["next_cursor"]:
            params["cursor"] = ckpt["next_cursor"]
        payload = client.get_json("/v1/orders", params)
        page_no = ckpt["pages_done"] + 1
        lines = "".join(json.dumps({**rec, "_run_id": run_id, "_page": page_no, "_ingested_at": stamp}) + "\n"
                        for rec in payload["data"])
        _atomic_write(run_dir / f"page-{page_no:05d}.jsonl", lines)
        ckpt = {"next_cursor": payload["next_cursor"], "pages_done": page_no,
                "records": ckpt["records"] + len(payload["data"])}
        _atomic_write(ckpt_path, json.dumps(ckpt))
        if after_page:
            after_page(page_no)
        if not payload["next_cursor"]:
            break

    files = sorted(run_dir.glob("page-*.jsonl"))
    digest = hashlib.sha256(b"".join(f.read_bytes() for f in files)).hexdigest()
    manifest = {"run_id": run_id, "pages": len(files), "records": ckpt["records"], "sha256": digest,
                "resumed_from_page": resumed_from}
    _atomic_write(run_dir / "_SUCCESS", json.dumps(manifest))
    return manifest


def load_deduplicated(landing: Path, run_id: str) -> pd.DataFrame:
    """Read a COMPLETED run (requires _SUCCESS) and keep one row per order_id: the most recently updated version."""
    run_dir = landing / "orders" / f"run_id={run_id}"
    if not (run_dir / "_SUCCESS").exists():
        raise FileNotFoundError(f"run {run_id} has no _SUCCESS marker: it is incomplete, refusing to load it")
    frames = [pd.read_json(f, lines=True) for f in sorted(run_dir.glob("page-*.jsonl"))]
    df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    if df.empty:
        return df
    return (df.sort_values(["order_id", "updated_at", "_page"]).drop_duplicates("order_id", keep="last")
              .reset_index(drop=True))
