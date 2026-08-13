"""Unit tests for the Redis Streams service layer (in-memory fake)."""

from __future__ import annotations

import pytest

from app.services.redis_service import (
    consume_batch,
    ensure_consumer_group,
    parse_stream_entry,
    produce_events,
)
from tests.conftest import FakeRedis


@pytest.fixture()
def redis() -> FakeRedis:
    return FakeRedis()


@pytest.mark.asyncio()
async def test_produce_events_returns_entry_ids(redis: FakeRedis) -> None:
    events = [
        {"service": "auth", "level": "INFO", "message": "ok", "status_code": "200"},
        {"service": "pay", "level": "ERROR", "message": "fail", "status_code": "500"},
    ]
    ids = await produce_events(redis, events, "log_stream")
    assert len(ids) == 2
    assert all(isinstance(i, str) for i in ids)


@pytest.mark.asyncio()
async def test_consume_batch_reads_and_acks(redis: FakeRedis) -> None:
    await produce_events(
        redis,
        [{"service": "s", "level": "INFO", "message": "m", "status_code": "503"}],
        "log_stream",
    )
    await ensure_consumer_group(redis, "log_stream", "log_group")
    batch = await consume_batch(redis, "log_stream", "log_group", "worker", block_ms=10, count=50)
    assert len(batch) == 1
    _stream, _entry_id, payload = batch[0]
    assert payload["status_code"] == "503"


@pytest.mark.asyncio()
async def test_consume_batch_empty_when_quiet(redis: FakeRedis) -> None:
    await ensure_consumer_group(redis, "log_stream", "log_group")
    batch = await consume_batch(redis, "log_stream", "log_group", "worker", block_ms=10, count=50)
    assert batch == []


@pytest.mark.asyncio()
async def test_consumer_group_creation_is_idempotent(redis: FakeRedis) -> None:
    await ensure_consumer_group(redis, "log_stream", "log_group")
    # Second call must not raise despite BUSYGROUP.
    await ensure_consumer_group(redis, "log_stream", "log_group")


def test_parse_stream_entry_types() -> None:
    parsed = parse_stream_entry(
        {
            "service": "auth",
            "level": "INFO",
            "message": "login",
            "status_code": "200",
            "latency_ms": "42.5",
            "timestamp": "2026-08-13T10:00:00Z",
        }
    )
    assert parsed["status_code"] == 200
    assert parsed["latency_ms"] == 42.5
    assert parsed["timestamp"].endswith("+00:00")


def test_parse_stream_entry_malformed_numbers() -> None:
    parsed = parse_stream_entry({"status_code": "oops", "latency_ms": "nan!"})
    assert parsed["status_code"] is None
    assert parsed["latency_ms"] is None
