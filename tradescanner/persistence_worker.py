"""One-shot Redis Streams consumer that persists quote batches to Neon.

Run from a Render Cron Job every minute:
    python -m tradescanner.persistence_worker

The consumer uses at-least-once delivery. Database upserts and the historical
sampling guard make retries safe if a process exits after commit but before XACK.
"""
from __future__ import annotations

import logging
import os
import socket
import uuid
from typing import Any

import orjson
import redis
from redis.exceptions import ResponseError

from tradescanner.snapshots import SnapshotStore

logger = logging.getLogger("tradescanner.persistence_worker")
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))

STREAM = "tradescanner:quotes:persist"
GROUP = "tradescanner-neon-writers"


def _field(message: dict[Any, Any], name: str) -> Any:
    return message.get(name) if name in message else message.get(name.encode())


def run_once() -> dict[str, int]:
    redis_url = os.getenv("REDIS_PERSIST_URL", "").strip()
    if not redis_url:
        raise RuntimeError("REDIS_PERSIST_URL is required for the Neon persistence worker")
    if not os.getenv("DATABASE_URL", "").strip():
        raise RuntimeError("DATABASE_URL is required for the Neon persistence worker")

    client = redis.Redis.from_url(
        redis_url,
        decode_responses=False,
        socket_connect_timeout=5,
        socket_timeout=10,
        health_check_interval=30,
    )
    client.ping()
    try:
        client.xgroup_create(STREAM, GROUP, id="0-0", mkstream=True)
    except ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise

    consumer = f"{socket.gethostname()}-{uuid.uuid4().hex[:8]}"
    max_batches = max(1, min(1000, int(os.getenv("PERSIST_WORKER_MAX_BATCHES", "200"))))
    claimed = client.xautoclaim(
        STREAM, GROUP, consumer, min_idle_time=120000, start_id="0-0",
        count=max_batches,
    )
    messages = claimed[1] if isinstance(claimed, (tuple, list)) and len(claimed) > 1 else []
    if not messages:
        response = client.xreadgroup(
            GROUP, consumer, {STREAM: ">"},
            count=max_batches, block=1000,
        )
        messages = response[0][1] if response else []

    valid: list[tuple[Any, list[dict[str, Any]]]] = []
    poison_ids: list[Any] = []
    for message_id, fields in messages:
        raw = _field(fields, "payload")
        try:
            rows = orjson.loads(raw)
            if not isinstance(rows, list) or not rows or not all(isinstance(row, dict) for row in rows):
                raise ValueError("invalid quote batch payload")
            valid.append((message_id, rows))
        except (orjson.JSONDecodeError, TypeError, ValueError):
            logger.exception("Discarding malformed persistence message id=%s", message_id)
            poison_ids.append(message_id)

    if poison_ids:
        client.xack(STREAM, GROUP, *poison_ids)
        client.xdel(STREAM, *poison_ids)

    if not valid:
        return {"messages_read": len(messages), "batches_saved": 0, "quotes_saved": 0}

    all_rows = [row for _, rows in valid for row in rows]
    # One DB transaction/batch for all rows pulled in this worker invocation.
    # Do not republish from save(): these messages already came from Redis.
    saved = SnapshotStore().save(all_rows, publish_to_redis=False)
    ids = [message_id for message_id, _ in valid]
    client.xack(STREAM, GROUP, *ids)
    client.xdel(STREAM, *ids)
    logger.info(
        "Persisted quote batches to Neon; batches=%s quotes=%s saved=%s",
        len(valid), len(all_rows), saved,
    )
    return {
        "messages_read": len(messages),
        "batches_saved": len(valid),
        "quotes_saved": saved,
    }


if __name__ == "__main__":
    result = run_once()
    logger.info("Persistence worker completed: %s", result)
