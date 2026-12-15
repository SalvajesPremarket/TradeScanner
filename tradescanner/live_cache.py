"""Optional Redis live-quote cache and Pub/Sub transport.

Neon remains the durable source of truth. Redis is a best-effort,
short-lived distribution layer: a Redis outage must never interrupt ingestion.
"""
from __future__ import annotations

import os
from collections.abc import AsyncIterator
from typing import Any

import orjson
import redis
from redis.asyncio import Redis as AsyncRedis

_QUOTE_CHANNEL = "tradescanner:quotes"
_ALERT_CHANNEL = "tradescanner:alerts"
_PERSIST_STREAM = "tradescanner:quotes:persist"
_PERSIST_GROUP = "tradescanner-neon-writers"
_client: redis.Redis | None = None
_client_url: str | None = None
_persist_client: redis.Redis | None = None
_persist_url: str | None = None


def _redis_client() -> redis.Redis | None:
    global _client, _client_url
    url = os.getenv("REDIS_URL", "").strip()
    if not url:
        return None
    if _client is None or _client_url != url:
        if _client is not None:
            try:
                _client.close()
            except Exception:
                pass
        _client = redis.Redis.from_url(
            url, decode_responses=False, socket_connect_timeout=1.0,
            socket_timeout=1.0, health_check_interval=30,
        )
        _client_url = url
    return _client


def publish_quote_batch(rows: list[dict[str, Any]]) -> bool:
    """Cache current quotes and publish the batch; false means Redis is unavailable."""
    if not rows:
        return True
    client = _redis_client()
    if client is None:
        return False
    try:
        pipe = client.pipeline(transaction=False)
        for row in rows:
            symbol = row.get("symbol")
            if isinstance(symbol, str) and symbol.strip():
                pipe.hset("tradescanner:quotes:latest", symbol.strip().upper(), orjson.dumps(row))
        pipe.expire("tradescanner:quotes:latest", 900)
        pipe.publish(_QUOTE_CHANNEL, orjson.dumps(rows))
        pipe.execute()
        return True
    except (redis.RedisError, OSError, ValueError, TypeError):
        return False


def enqueue_persistence_batch(rows: list[dict[str, Any]]) -> bool:
    """Append a quote batch to a dedicated Redis Stream for the Neon writer."""
    if not rows:
        return True
    global _persist_client, _persist_url
    url = os.getenv("REDIS_PERSIST_URL", "").strip()
    if not url:
        return False
    try:
        if _persist_client is None or _persist_url != url:
            if _persist_client is not None:
                _persist_client.close()
            _persist_client = redis.Redis.from_url(
                url, decode_responses=False, socket_connect_timeout=1.0,
                socket_timeout=1.0, health_check_interval=30,
            )
            _persist_url = url
        _persist_client.xadd(_PERSIST_STREAM, {"payload": orjson.dumps(rows)})
        return True
    except (redis.RedisError, OSError, ValueError, TypeError):
        return False


def publish_alert(payload: dict[str, Any]) -> bool:
    """Publish an alert event without making Redis a durable alert store."""
    client = _redis_client()
    if client is None:
        return False
    try:
        client.publish(_ALERT_CHANNEL, orjson.dumps(payload))
        return True
    except (redis.RedisError, OSError, ValueError, TypeError):
        return False


async def subscribe_events() -> AsyncIterator[dict[str, Any]]:
    """Yield quote and alert events from Redis Pub/Sub for authenticated clients."""
    url = os.getenv("REDIS_URL", "").strip()
    if not url:
        return
    client = AsyncRedis.from_url(
        url, decode_responses=False, socket_connect_timeout=2.0,
        socket_timeout=None, health_check_interval=30,
    )
    pubsub = client.pubsub()
    try:
        await pubsub.subscribe(_QUOTE_CHANNEL, _ALERT_CHANNEL)
        async for message in pubsub.listen():
            if message.get("type") != "message":
                continue
            try:
                payload = orjson.loads(message["data"])
            except (orjson.JSONDecodeError, TypeError):
                continue
            channel = message.get("channel")
            if channel == _QUOTE_CHANNEL and isinstance(payload, list):
                yield {"type": "quotes", "data": payload}
            elif channel == _ALERT_CHANNEL and isinstance(payload, dict):
                yield {"type": "alert", "data": payload}
    finally:
        await pubsub.unsubscribe(_QUOTE_CHANNEL, _ALERT_CHANNEL)
        await pubsub.aclose()
        await client.aclose()
