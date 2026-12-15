"""Coalesce Schwab quote updates and persist them to Neon in one-minute batches.

Redis remains a best-effort live cache/PubSub layer. This bounded in-process
buffer protects the current batch from Redis eviction and retries Neon writes
when the database is temporarily unavailable. A process crash can still lose
the not-yet-flushed in-memory batch (at most one normal interval).
"""
from __future__ import annotations

import logging
import os
import threading
import time
from typing import Any

from tradescanner.snapshots import SnapshotStore

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

_LOCK = threading.RLock()
_PENDING: dict[str, dict[str, Any]] = {}
_STOP = threading.Event()
_THREAD: threading.Thread | None = None


def _quote_timestamp(row: dict[str, Any]) -> float:
    value = row.get("quote_time_ms")
    try:
        return float(value) if value is not None else 0.0
    except (TypeError, ValueError):
        return 0.0


def enqueue_quote_batch(rows: list[dict[str, Any]]) -> int:
    """Keep only the newest pending quote for each symbol."""
    buffered = 0
    with _LOCK:
        for row in rows:
            if not isinstance(row, dict):
                continue
            symbol = row.get("symbol")
            if not isinstance(symbol, str) or not symbol.strip():
                continue
            key = symbol.strip().upper()
            candidate = dict(row)
            previous = _PENDING.get(key)
            if previous is None or _quote_timestamp(candidate) >= _quote_timestamp(previous):
                _PENDING[key] = candidate
            buffered += 1
    return buffered


def _flush_pending() -> int:
    with _LOCK:
        if not _PENDING:
            return 0
        rows = list(_PENDING.values())
        _PENDING.clear()

    try:
        saved = SnapshotStore().save(rows, publish_to_redis=False)
    except Exception as exc:
        # Restore failed rows without overwriting a newer quote that arrived
        # while Neon was processing the previous batch.
        with _LOCK:
            for row in rows:
                symbol = str(row.get("symbol") or "").strip().upper()
                if not symbol:
                    continue
                current = _PENDING.get(symbol)
                if current is None or _quote_timestamp(row) > _quote_timestamp(current):
                    _PENDING[symbol] = row
        logger.error(
            "Schwab quote batch Neon persistence failed; rows=%s error_type=%s; retained for retry",
            len(rows), type(exc).__name__,
        )
        return 0

    logger.info("Schwab quote batch persisted to Neon; rows=%s saved=%s", len(rows), saved)
    return saved


def _run_writer(interval_seconds: float) -> None:
    while not _STOP.wait(interval_seconds):
        _flush_pending()
    # Attempt one final write during graceful application shutdown.
    _flush_pending()


def start_quote_batch_writer() -> None:
    """Start the one-minute Neon batch writer once per application process."""
    global _THREAD
    if _THREAD is not None and _THREAD.is_alive():
        return
    try:
        interval = max(15.0, min(300.0, float(os.getenv("TRADESCANNER_QUOTE_PERSIST_INTERVAL_SECONDS", "60"))))
    except (TypeError, ValueError):
        interval = 60.0
    _STOP.clear()
    _THREAD = threading.Thread(
        target=_run_writer, args=(interval,),
        name="schwab-neon-batch-writer", daemon=True,
    )
    _THREAD.start()
    logger.info("Schwab quote Neon batch writer started; interval_seconds=%s", interval)


def stop_quote_batch_writer() -> None:
    """Stop the writer and allow a bounded final flush during shutdown."""
    _STOP.set()
    thread = _THREAD
    if thread is not None and thread.is_alive():
        thread.join(timeout=15)
    if thread is not None and thread.is_alive():
        logger.error("Schwab quote Neon batch writer did not stop within 15 seconds")
