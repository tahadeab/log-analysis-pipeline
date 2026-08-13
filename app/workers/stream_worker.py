"""Background stream processing worker.

Consumes log events from the Redis stream in batches, computes time-bucketed
aggregates, runs anomaly detection over the aggregates, persists results to
ClickHouse, and pushes live health snapshots plus alerts through WebSockets
and Prometheus.

The worker is designed as a long-running asyncio task started by the FastAPI
lifespan handler, so the whole pipeline lives inside a single process while
remaining horizontally scalable (multiple worker replicas simply share the
consumer group).
"""

from __future__ import annotations

import asyncio
import logging
import statistics
import time
import uuid
from collections import defaultdict
from datetime import UTC, datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import redis.asyncio as aioredis

from app.core.config import Settings, get_settings
from app.models.logs import AnomalyAlert, MetricBucket, SystemHealth
from app.services.anomaly_detector import AnomalyDetector
from app.services.clickhouse_service import (
    insert_alerts,
    insert_metric_buckets,
    insert_raw_logs,
)
from app.services.metrics_service import (
    ACTIVE_ANOMALY_ALERTS,
    ANOMALY_ALERTS_TOTAL,
    CLICKHOUSE_INSERT_ROWS_TOTAL,
    ERRORS_DETECTED_TOTAL,
    EVENTS_PER_SECOND,
    EVENTS_PROCESSED_TOTAL,
    LATENCY_HISTOGRAM,
    STREAM_LENGTH,
    WS_CLIENTS_CONNECTED,
)
from app.services.redis_service import (
    consume_batch,
    ensure_consumer_group,
    get_redis,
    parse_stream_entry,
)
from app.services.ws_manager import ws_manager

logger = logging.getLogger(__name__)


def _bucket_key(bucket_seconds: int, ts: datetime) -> str:
    epoch = int(ts.timestamp())
    return str(epoch - (epoch % bucket_seconds))


class StreamWorker:
    """Asyncio batch consumer that drives the analytics pipeline.

    Args:
        settings: application configuration.
        redis_client: async Redis client (defaults to the shared pool).
    """

    def __init__(
        self,
        settings: Settings | None = None,
        redis_client: aioredis.Redis | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self._redis = redis_client
        self.detector = AnomalyDetector(self.settings)
        self._running = False
        self._task: asyncio.Task[None] | None = None

        # Aggregate state — reset on every flush cycle.
        self._bucket_counters: dict[str, dict[str, object]] = defaultdict(
            lambda: {
                "events": 0,
                "errors": 0,
                "latencies": [],
                "start_ts": None,
            }
        )

        # Cumulative counters for the health snapshot.
        self.total_events = 0
        self.total_errors = 0
        self._events_since_tick = 0
        self._last_tick = time.monotonic()

        # Alert state surfaced to the dashboard.
        self.active_alerts: list[AnomalyAlert] = []

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    @property
    def redis_client(self) -> aioredis.Redis:
        if self._redis is None:
            raise RuntimeError("worker started before Redis client was bound")
        return self._redis

    async def start(self) -> None:
        """Bootstrap the consumer group and launch the processing loop."""
        settings = self.settings
        self._redis = await get_redis(settings)
        await ensure_consumer_group(
            self.redis_client,
            settings.redis_stream,
            settings.redis_stream_group,
        )
        self._running = True
        self._last_tick = time.monotonic()
        self._task = asyncio.create_task(self._run(), name="stream-worker")
        logger.info(
            "stream worker started (group=%s, consumer=%s)",
            settings.redis_stream_group,
            settings.redis_stream_consumer,
        )

    async def stop(self) -> None:
        """Signal the loop to stop and await completion."""
        self._running = False
        if self._task is not None:
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        logger.info("stream worker stopped")

    # ------------------------------------------------------------------
    # Main loop
    # ------------------------------------------------------------------

    async def _run(self) -> None:
        settings = self.settings
        flush_interval = settings.anomaly_bucket_seconds * 3  # flush every 3 buckets

        while self._running:
            try:
                batch = await consume_batch(
                    self.redis_client,
                    settings.redis_stream,
                    settings.redis_stream_group,
                    settings.redis_stream_consumer,
                    block_ms=settings.stream_block_ms,
                    count=settings.stream_batch_size,
                )
            except Exception:
                logger.exception("stream consume failed, retrying in 2s")
                await asyncio.sleep(2)
                continue

            for _stream, _entry_id, payload in batch:
                self._process_entry(payload)

            now = time.monotonic()
            if now - self._last_tick >= flush_interval:
                await self._flush()
                self._last_tick = now

    # ------------------------------------------------------------------
    # Processing
    # ------------------------------------------------------------------

    def _process_entry(self, payload: dict[str, str]) -> None:
        """Accumulate one raw stream entry into the current metric bucket."""
        entry = parse_stream_entry(payload)
        service = entry.get("service", "unknown")

        EVENTS_PROCESSED_TOTAL.inc()
        self.total_events += 1
        self._events_since_tick += 1

        if entry.get("status_code") is not None and 500 <= entry["status_code"] < 600:
            self.total_errors += 1
            ERRORS_DETECTED_TOTAL.labels(service=service).inc()

        latency = entry.get("latency_ms")
        if latency is not None:
            LATENCY_HISTOGRAM.observe(latency)

        bucket_key = _bucket_key(self.settings.anomaly_bucket_seconds, datetime.now(UTC))
        bucket = self._bucket_counters[bucket_key]
        bucket["events"] += 1
        if entry.get("status_code") is not None and 500 <= entry["status_code"] < 600:
            bucket["errors"] += 1
        if latency is not None:
            bucket["latencies"].append(latency)
        if bucket["start_ts"] is None:
            bucket["start_ts"] = bucket_key

        # Persist raw logs in the background (fire-and-forget batches).
        # For high throughput, entries are batched by the caller's flush cycle;
        # here we accumulate in a small in-memory queue processed on flush.
        bucket.setdefault("entries", []).append(entry)

    async def _flush(self) -> None:
        """Persist aggregates, run anomaly detection, and broadcast health."""
        buckets_to_save: list[MetricBucket] = []
        parsed_entries: list[dict] = []
        bucket_seconds = self.settings.anomaly_bucket_seconds

        for bucket_key, state in self._bucket_counters.items():
            if state["events"] == 0:
                continue
            event_count: int = state["events"]  # type: ignore[assignment]
            error_count: int = state["errors"]  # type: ignore[assignment]
            latencies: list[float] = state["latencies"]  # type: ignore[assignment]

            bucket = MetricBucket(
                bucket_start=datetime.fromtimestamp(int(bucket_key), tz=UTC),
                bucket_seconds=bucket_seconds,
                event_count=event_count,
                error_count=error_count,
                error_rate=error_count / event_count if event_count > 0 else 0.0,
                avg_latency_ms=statistics.fmean(latencies) if latencies else 0.0,
                p95_latency_ms=(
                    sorted(latencies)[max(0, int(len(latencies) * 0.95) - 1)] if latencies else 0.0
                ),
                requests_per_second=event_count / bucket_seconds,
            )
            buckets_to_save.append(bucket)

            # Collect raw entries for ClickHouse persistence.
            parsed_entries.extend(state.get("entries", []))

            # Feed the anomaly detector.
            alerts = self.detector.observe(bucket)
            if alerts:
                self.active_alerts.extend(alerts)
                for alert in alerts:
                    ANOMALY_ALERTS_TOTAL.labels(
                        alert_type=alert.alert_type,
                        severity=alert.severity,
                    ).inc()
                # Prune alert history to the newest 100.
                self.active_alerts = self.active_alerts[-100:]
                # Broadcast alerts to WebSocket clients.
                for alert in alerts:
                    await ws_manager.broadcast_alert(alert.model_dump(mode="json"))
                # Persist alerts to ClickHouse.
                try:
                    rows = insert_alerts([a.model_dump(mode="json") for a in alerts])
                    CLICKHOUSE_INSERT_ROWS_TOTAL.labels(table="anomaly_alerts").inc(rows)
                except Exception:
                    logger.exception("alert persistence failed")

        self._bucket_counters.clear()

        # --- Persist metric buckets and raw logs to ClickHouse --------------
        try:
            if buckets_to_save:
                payload = [b.model_dump(mode="json") for b in buckets_to_save]
                rows = insert_metric_buckets(payload)
                CLICKHOUSE_INSERT_ROWS_TOTAL.labels(table="metric_buckets").inc(rows)
            if parsed_entries:
                # Assign monotonic ids for dedup-friendly inserts.
                for idx, entry in enumerate(parsed_entries):
                    entry.setdefault(
                        "id",
                        str(uuid.uuid5(uuid.NAMESPACE_URL, f"{entry.get('timestamp', '')}:{idx}")),
                    )
                rows = insert_raw_logs(parsed_entries)
                CLICKHOUSE_INSERT_ROWS_TOTAL.labels(table="raw_logs").inc(rows)
        except Exception:
            logger.exception("flush persistence failed")

        # --- Update Prometheus gauges ---------------------------------------
        now = time.monotonic()
        elapsed = max(now - self._last_tick, 0.001)
        eps = self._events_since_tick / elapsed
        EVENTS_PER_SECOND.set(eps)
        self._events_since_tick = 0
        self._last_tick = now

        # Stream backlog length (approximate).
        try:
            length = await self.redis_client.xlen(self.settings.redis_stream)
            STREAM_LENGTH.set(length)
        except Exception:
            pass

        ACTIVE_ANOMALY_ALERTS.set(len(self.active_alerts))
        WS_CLIENTS_CONNECTED.set(ws_manager.client_count)

        # --- Build and broadcast health snapshot ----------------------------
        try:
            recent_buckets = buckets_to_save[-10:]
            latest_queries = self._query_recent_state()
            health = SystemHealth(
                events_per_second=eps,
                total_events=self.total_events,
                total_errors=self.total_errors,
                active_alerts=len(self.active_alerts),
                latest_alerts=self.active_alerts[-5:],
                latest_buckets=recent_buckets + latest_queries["buckets"],
                pipeline_status=self._compute_status(eps),
            )
            await ws_manager.broadcast_health(health.model_dump(mode="json"))
        except Exception:
            logger.exception("health broadcast failed")

    def _query_recent_state(self) -> dict:
        """Fetch the freshest persisted state from ClickHouse (best effort)."""
        buckets: list[MetricBucket] = []
        try:
            from app.services.clickhouse_service import query_recent_buckets

            raw = query_recent_buckets(limit=5)
            buckets = [MetricBucket(**row) for row in raw if row]
        except Exception:
            pass
        return {"buckets": buckets}

    @staticmethod
    def _compute_status(eps: float) -> str:
        if eps <= 0.0:
            return "degraded"
        return "healthy"


__all__ = ["StreamWorker"]
