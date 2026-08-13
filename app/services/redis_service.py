"""Redis Streams integration service.

Provides a high-throughput, asynchronous interface to Redis Streams used by
the ingestion API (producer side) and the background stream worker
(consumer side). A single ``redis.asyncio`` connection pool is shared across
the application lifetime, and consumer groups guarantee exactly-once-style
delivery semantics with acknowledgement.
"""

from __future__ import annotations

import logging
from typing import Any

import redis.asyncio as aioredis

from app.core.config import Settings, get_settings
from app.core.exceptions import StreamError

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Shared connection pool (initialised lazily and reused by all consumers)
# ---------------------------------------------------------------------------
_pool: aioredis.Redis | None = None


async def get_redis(settings: Settings | None = None) -> aioredis.Redis:
    """Return the shared async Redis client, creating it on first call.

    Args:
        settings: optional explicit settings instance.
    """
    global _pool
    if _pool is None:
        cfg = settings or get_settings()
        _pool = aioredis.Redis.from_url(
            cfg.redis_url,
            decode_responses=True,
            encoding="utf-8",
            health_check_interval=15,
            socket_keepalive=True,
        )
    return _pool


async def close_redis() -> None:
    """Gracefully close the shared connection pool."""
    global _pool
    if _pool is not None:
        await _pool.aclose()
        _pool = None


# ---------------------------------------------------------------------------
# Producer helpers (used by the ingestion API)
# ---------------------------------------------------------------------------


async def produce_events(
    redis_client: aioredis.Redis,
    events: list[dict[str, str]],
    stream_name: str,
) -> list[str]:
    """Write a batch of log events onto the Redis stream.

    Args:
        redis_client: async Redis client.
        events: list of string-dict payloads (``LogEvent.to_stream_payload``).
        stream_name: target stream name.

    Returns:
        Redis stream entry IDs in the same order as ``events``.

    Raises:
        StreamError: when the stream operation fails.
    """
    try:
        pipe = redis_client.pipeline(transaction=False)
        for payload in events:
            pipe.xadd(stream_name, payload, "*")
        results = await pipe.execute()
        entry_ids: list[str] = []
        for entry in results:
            if isinstance(entry, bytes):
                entry_ids.append(entry.decode())
            else:
                entry_ids.append(str(entry))
        logger.info(
            "produced %d events onto stream '%s'",
            len(events),
            stream_name,
        )
        return entry_ids
    except Exception as exc:
        logger.exception("failed to produce events onto stream '%s'", stream_name)
        raise StreamError(f"stream write failed: {exc}") from exc


# ---------------------------------------------------------------------------
# Consumer group helpers (used by the background worker)
# ---------------------------------------------------------------------------


async def ensure_consumer_group(
    redis_client: aioredis.Redis,
    stream_name: str,
    group_name: str,
) -> None:
    """Create a consumer group on ``stream_name`` if it does not exist.

    The group starts reading from the oldest undelivered entry (``0``), so
    no backlog is lost when the worker restarts.
    """
    try:
        await redis_client.xgroup_create(stream_name, group_name, "0", mkstream=True)
        logger.info("created consumer group '%s' on '%s'", group_name, stream_name)
    except aioredis.ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise StreamError(f"consumer group creation failed: {exc}") from exc
        logger.info("consumer group '%s' already exists on '%s'", group_name, stream_name)


async def consume_batch(
    redis_client: aioredis.Redis,
    stream_name: str,
    group_name: str,
    consumer_name: str,
    block_ms: int = 1000,
    count: int = 50,
) -> list[tuple[str, str, dict[str, str]]]:
    """Read and acknowledge a batch of pending/unread entries.

    Returns:
        list of ``(stream, entry_id, payload)`` triples. An empty list means
        the stream is quiet and the caller should loop / retry.
    """
    try:
        groups = await redis_client.xreadgroup(
            groupname=group_name,
            consumername=consumer_name,
            streams={stream_name: ">"},
            count=count,
            block=block_ms,
        )
    except aioredis.ConnectionError as exc:
        raise StreamError(f"stream read failed: {exc}") from exc

    if not groups:
        return []

    results: list[tuple[str, str, dict[str, str]]] = []
    for _stream_name, entries in groups:
        for entry_id, payload in entries:
            results.append((_stream_name, entry_id, payload))
            # Acknowledge immediately to bound at-least-once redelivery.
            await redis_client.xack(stream_name, group_name, entry_id)
    return results


# ---------------------------------------------------------------------------
# Utility helpers
# ---------------------------------------------------------------------------


def parse_stream_entry(entry: dict[str, str]) -> dict[str, Any]:
    """Convert raw stream field types back to Python-native types."""
    parsed: dict[str, Any] = dict(entry)
    if "status_code" in parsed:
        try:
            parsed["status_code"] = int(parsed["status_code"])
        except ValueError:
            parsed["status_code"] = None
    if "latency_ms" in parsed:
        try:
            parsed["latency_ms"] = float(parsed["latency_ms"])
        except ValueError:
            parsed["latency_ms"] = None
    if "timestamp" in parsed:
        # Normalise ``2026-08-13T10:00:00Z`` → ``+00:00`` tzinfo.
        ts = parsed["timestamp"].replace("Z", "+00:00")
        parsed["timestamp"] = ts
    return parsed


__all__ = [
    "close_redis",
    "consume_batch",
    "ensure_consumer_group",
    "get_redis",
    "parse_stream_entry",
    "produce_events",
]
