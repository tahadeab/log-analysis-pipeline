"""ClickHouse time-series storage service.

Manages schema bootstrapping, high-throughput batch inserts of raw log
events, and analytical queries over aggregated metric buckets. The schema
uses the ``LogEngine`` style ``MergeTree`` family optimised for append-heavy
time-series workloads.
"""

from __future__ import annotations

import logging
from datetime import datetime
from typing import TYPE_CHECKING, Any

from clickhouse_connect import get_client

if TYPE_CHECKING:
    from clickhouse_connect.driver.client import Client as CHClient

from app.core.config import Settings, get_settings
from app.core.exceptions import StorageError

logger = logging.getLogger(__name__)

_client: CHClient | None = None


RAW_LOGS_TABLE = "raw_logs"
METRIC_BUCKETS_TABLE = "metric_buckets"
ANOMALY_ALERTS_TABLE = "anomaly_alerts"


# ---------------------------------------------------------------------------
# DDL — schema definitions
# ---------------------------------------------------------------------------

RAW_LOGS_DDL = f"""
CREATE TABLE IF NOT EXISTS {RAW_LOGS_TABLE}
(
    id            String,
    timestamp     DateTime64(3, 'UTC'),
    service       LowCardinality(String),
    level         LowCardinality(String),
    message       String,
    status_code   Nullable(UInt16),
    latency_ms    Nullable(Float64),
    method        Nullable(LowCardinality(String)),
    path          Nullable(String),
    host          Nullable(String)
)
ENGINE = MergeTree
PARTITION BY toYYYYMMDD(timestamp)
ORDER BY (service, toStartOfTenMinutes(timestamp), timestamp)
TTL timestamp + INTERVAL 30 DAY
SETTINGS index_granularity = 8192
"""

METRIC_BUCKETS_DDL = f"""
CREATE TABLE IF NOT EXISTS {METRIC_BUCKETS_TABLE}
(
    bucket_start        DateTime64(3, 'UTC'),
    bucket_seconds      UInt32,
    event_count         UInt64,
    error_count         UInt64,
    error_rate          Float64,
    avg_latency_ms      Float64,
    p95_latency_ms      Float64,
    requests_per_second Float64
)
ENGINE = MergeTree
ORDER BY (toStartOfHour(bucket_start), bucket_start)
SETTINGS index_granularity = 8192
"""

ANOMALY_ALERTS_DDL = f"""
CREATE TABLE IF NOT EXISTS {ANOMALY_ALERTS_TABLE}
(
    id            String,
    detected_at   DateTime64(3, 'UTC'),
    alert_type    LowCardinality(String),
    severity      LowCardinality(String),
    detail        String,
    z_score       Float64,
    threshold     Float64,
    metric_value  Float64
)
ENGINE = MergeTree
ORDER BY (detected_at, alert_type)
SETTINGS index_granularity = 8192
"""


# ---------------------------------------------------------------------------
# Client lifecycle
# ---------------------------------------------------------------------------


def get_clickhouse(settings: Settings | None = None) -> CHClient:
    """Return a cached ClickHouse client, creating it on first call."""
    global _client
    if _client is None:
        cfg = settings or get_settings()
        _client = get_client(
            host=cfg.clickhouse_host,
            port=cfg.clickhouse_http_port,
            username=cfg.clickhouse_user,
            password=cfg.clickhouse_password or "",
            database=cfg.clickhouse_db,
            send_receive_timeout=30,
            connect_timeout=10,
        )
        _client.ping()
        logger.info(
            "connected to ClickHouse at %s:%s", cfg.clickhouse_host, cfg.clickhouse_http_port
        )
    return _client


async def close_clickhouse() -> None:
    """Close the ClickHouse client and release the pool."""
    global _client
    if _client is not None:
        _client.close()
        _client = None


def reset_clickhouse_client() -> None:
    """Force re-creation of the client (mainly for testing)."""
    global _client
    if _client is not None:
        _client.close()
    _client = None


# ---------------------------------------------------------------------------
# Schema bootstrapping
# ---------------------------------------------------------------------------


def ensure_schema(settings: Settings | None = None) -> None:
    """Create the database and all tables if they do not exist.

    Safe to call repeatedly; ``IF NOT EXISTS`` guards make it idempotent.
    """
    cfg = settings or get_settings()
    client = get_clickhouse(cfg)
    client.command(f"CREATE DATABASE IF NOT EXISTS {cfg.clickhouse_db}")
    client.command(RAW_LOGS_DDL)
    client.command(METRIC_BUCKETS_DDL)
    client.command(ANOMALY_ALERTS_DDL)
    logger.info("schema ensured for database '%s'", cfg.clickhouse_db)


# ---------------------------------------------------------------------------
# Writes
# ---------------------------------------------------------------------------


def insert_raw_logs(events: list[dict[str, Any]]) -> int:
    """Insert a batch of parsed log events into ``raw_logs``.

    Returns the number of rows written.
    """
    client = get_clickhouse()
    if not events:
        return 0
    rows = [
        (
            event.get("id", ""),
            datetime.fromisoformat(str(event.get("timestamp", "")).replace("Z", "+00:00")),
            str(event.get("service", "")),
            str(event.get("level", "")),
            str(event.get("message", "")),
            event.get("status_code"),
            event.get("latency_ms"),
            (event.get("method") or "").upper() if event.get("method") else None,
            event.get("path"),
            event.get("host"),
        )
        for event in events
    ]
    columns = [
        "id",
        "timestamp",
        "service",
        "level",
        "message",
        "status_code",
        "latency_ms",
        "method",
        "path",
        "host",
    ]
    try:
        client.insert(RAW_LOGS_TABLE, rows, column_names=columns)
    except Exception as exc:
        logger.exception("insert into '%s' failed", RAW_LOGS_TABLE)
        raise StorageError(f"raw log insert failed: {exc}") from exc
    logger.info("inserted %d raw log rows", len(rows))
    return len(rows)


def insert_metric_buckets(buckets: list[dict[str, Any]]) -> int:
    """Insert computed metric buckets into ``metric_buckets``."""
    client = get_clickhouse()
    if not buckets:
        return 0
    rows = [
        (
            datetime.fromisoformat(str(bucket["bucket_start"]).replace("Z", "+00:00")),
            int(bucket.get("bucket_seconds", 10)),
            int(bucket.get("event_count", 0)),
            int(bucket.get("error_count", 0)),
            float(bucket.get("error_rate", 0.0)),
            float(bucket.get("avg_latency_ms", 0.0)),
            float(bucket.get("p95_latency_ms", 0.0)),
            float(bucket.get("requests_per_second", 0.0)),
        )
        for bucket in buckets
    ]
    columns = [
        "bucket_start",
        "bucket_seconds",
        "event_count",
        "error_count",
        "error_rate",
        "avg_latency_ms",
        "p95_latency_ms",
        "requests_per_second",
    ]
    try:
        client.insert(METRIC_BUCKETS_TABLE, rows, column_names=columns)
    except Exception as exc:
        logger.exception("insert into '%s' failed", METRIC_BUCKETS_TABLE)
        raise StorageError(f"metric bucket insert failed: {exc}") from exc
    logger.info("inserted %d metric bucket rows", len(rows))
    return len(rows)


def insert_alerts(alerts: list[dict[str, Any]]) -> int:
    """Insert anomaly alerts into ``anomaly_alerts``."""
    client = get_clickhouse()
    if not alerts:
        return 0
    rows = [
        (
            str(alert.get("id", "")),
            datetime.fromisoformat(
                str(alert.get("detected_at", "")).replace("Z", "+00:00"),
            ),
            str(alert.get("alert_type", "")),
            str(alert.get("severity", "warning")),
            str(alert.get("detail", "")),
            float(alert.get("z_score", 0.0)),
            float(alert.get("threshold", 0.0)),
            float(alert.get("metric_value", 0.0)),
        )
        for alert in alerts
    ]
    columns = [
        "id",
        "detected_at",
        "alert_type",
        "severity",
        "detail",
        "z_score",
        "threshold",
        "metric_value",
    ]
    try:
        client.insert(ANOMALY_ALERTS_TABLE, rows, column_names=columns)
    except Exception as exc:
        logger.exception("insert into '%s' failed", ANOMALY_ALERTS_TABLE)
        raise StorageError(f"alert insert failed: {exc}") from exc
    logger.info("inserted %d anomaly alert rows", len(rows))
    return len(rows)


# ---------------------------------------------------------------------------
# Analytical queries
# ---------------------------------------------------------------------------


def query_recent_buckets(limit: int = 60) -> list[dict[str, Any]]:
    """Fetch the most recent metric buckets ordered chronologically."""
    client = get_clickhouse()
    query = f"""
        SELECT bucket_start, bucket_seconds, event_count, error_count,
               error_rate, avg_latency_ms, p95_latency_ms, requests_per_second
        FROM {METRIC_BUCKETS_TABLE}
        ORDER BY bucket_start DESC
        LIMIT {limit}
    """
    result = client.query(query)
    rows = result.result_rows
    columns = result.column_names
    buckets = [dict(zip(columns, row, strict=True)) for row in rows]
    buckets.reverse()
    return buckets


def query_alerts(limit: int = 50) -> list[dict[str, Any]]:
    """Fetch the most recent anomaly alerts ordered chronologically."""
    client = get_clickhouse()
    query = f"""
        SELECT id, detected_at, alert_type, severity, detail,
               z_score, threshold, metric_value
        FROM {ANOMALY_ALERTS_TABLE}
        ORDER BY detected_at DESC
        LIMIT {limit}
    """
    result = client.query(query)
    rows = result.result_rows
    columns = result.column_names
    alerts = [dict(zip(columns, row, strict=True)) for row in rows]
    alerts.reverse()
    return alerts


__all__ = [
    "ANOMALY_ALERTS_TABLE",
    "METRIC_BUCKETS_TABLE",
    "RAW_LOGS_TABLE",
    "close_clickhouse",
    "ensure_schema",
    "get_clickhouse",
    "insert_alerts",
    "insert_metric_buckets",
    "insert_raw_logs",
    "query_alerts",
    "query_recent_buckets",
    "reset_clickhouse_client",
]
