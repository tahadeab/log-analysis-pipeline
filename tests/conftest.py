"""Shared pytest fixtures.

Provides an in-memory fake Redis implementation (``FakeRedis``) so the full
test suite runs without any external infrastructure, plus a FastAPI test
client wired against an application factory that uses those fakes.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any

import pytest

from app.core.config import Settings
from app.services import redis_service

# ---------------------------------------------------------------------------
# In-memory Redis Streams fake
# ---------------------------------------------------------------------------


class FakeRedis:
    """Minimal in-memory stand-in for ``redis.asyncio.Redis`` streams APIs."""

    def __init__(self) -> None:
        self._streams: dict[str, list[tuple[str, dict[str, str]]]] = {}
        self._groups: dict[str, dict[str, dict[str, Any]]] = {}
        self._counter = 0

    # Connection stubs ------------------------------------------------------
    async def aclose(self) -> None:
        pass

    async def ping(self) -> bool:  # type: ignore[override]
        return True

    def pipeline(self, transaction: bool = False) -> FakePipeline:  # type: ignore[override]
        return FakePipeline(self)

    # Streams API -----------------------------------------------------------
    async def xadd(self, name: str, fields: dict[str, str], id_: str = "*") -> str:  # type: ignore[override]
        self._counter += 1
        stream_id = f"{int(time.time() * 1000)}-{self._counter}"
        self._streams.setdefault(name, []).append((stream_id, dict(fields)))
        return stream_id

    async def xgroup_create(  # type: ignore[override]
        self,
        name: str,
        group: str,
        id_: str = "0",
        mkstream: bool = False,
    ) -> None:
        if name not in self._streams:
            if not mkstream:
                from redis.asyncio import ResponseError

                raise ResponseError("no such key")
            self._streams.setdefault(name, [])
        if name in self._groups and group in self._groups[name]:
            from redis.asyncio import ResponseError

            raise ResponseError("BUSYGROUP Consumer Group name already exists")
        self._groups.setdefault(name, {})[group] = {"last_id": id_, "pending": set()}

    async def xreadgroup(  # type: ignore[override]
        self,
        groupname: str,
        consumername: str,
        streams: dict[str, str],
        count: int | None = None,
        block: int | None = None,
    ) -> list[tuple[str, list[tuple[str, dict[str, str]]]]]:
        results: list[tuple[str, list[tuple[str, dict[str, str]]]]] = []
        for name, _ in streams.items():
            group = self._groups.get(name, {}).get(groupname)
            if group is None:
                continue
            entries = self._streams.get(name, [])
            acked: set[str] = group["pending"]
            pending = [(eid, payload) for eid, payload in entries if eid not in acked]
            selected = pending[-(count or 50) :]
            if selected:
                results.append((name, selected))
            elif block:
                await asyncio.sleep(0.05)
        return results

    async def xack(self, name: str, group: str, *entry_ids: str) -> int:  # type: ignore[override]
        group_state = self._groups.get(name, {}).get(group)
        if group_state is None:
            return 0
        for entry_id in entry_ids:
            group_state["pending"].add(entry_id)
        return len(entry_ids)

    async def xlen(self, name: str) -> int:  # type: ignore[override]
        return len(self._streams.get(name, []))


class FakePipeline:
    """Stand-in for a non-transactional Redis pipeline."""

    def __init__(self, fake: FakeRedis) -> None:
        self._fake = fake
        self._ops: list[tuple[str, dict[str, str], str]] = []

    def xadd(self, name: str, fields: dict[str, str], id_: str = "*") -> FakePipeline:
        self._ops.append((name, fields, id_))
        return self

    async def execute(self) -> list[str]:
        ids: list[str] = []
        for name, fields, entry_id in self._ops:
            ids.append(await self._fake.xadd(name, fields, entry_id))
        return ids


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture()
def fake_redis() -> FakeRedis:
    """Return a fresh in-memory fake Redis client."""
    return FakeRedis()


@pytest.fixture()
def settings() -> Settings:
    """Return low-threshold test settings."""
    return Settings(
        redis_host="fake",
        redis_stream="log_stream",
        redis_stream_group="log_group",
        redis_stream_consumer="test-worker",
        stream_batch_size=50,
        stream_block_ms=100,
        anomaly_error_rate_threshold=3.0,
        anomaly_latency_threshold=3.0,
        anomaly_window_size=60,
        anomaly_bucket_seconds=10,
        alert_cooldown_seconds=0,  # no cooldown in tests
        mock_events_per_second=10,
    )


@pytest.fixture(autouse=True)
def patch_redis(fake_redis: FakeRedis) -> None:
    """Inject the fake Redis client into the shared service module."""
    redis_service._pool = fake_redis


@pytest.fixture(autouse=True)
def patch_clickhouse(monkeypatch: pytest.MonkeyPatch) -> None:
    """Stub ClickHouse calls so tests run without a real server."""
    import app.services.clickhouse_service as ch

    monkeypatch.setattr(ch, "ensure_schema", lambda settings=None: None)
    monkeypatch.setattr(ch, "insert_raw_logs", lambda events: len(events))
    monkeypatch.setattr(ch, "insert_metric_buckets", lambda buckets: len(buckets))
    monkeypatch.setattr(ch, "insert_alerts", lambda alerts: len(alerts))
    monkeypatch.setattr(ch, "query_recent_buckets", lambda limit=60: [])
    monkeypatch.setattr(ch, "query_alerts", lambda limit=50: [])
