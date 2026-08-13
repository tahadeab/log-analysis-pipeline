"""Prometheus metrics registry for the pipeline.

Exposes the standard set of counters, gauges, and histograms that Grafana
visualises in the bundled dashboard, plus the ``/metrics`` HTTP endpoint.
"""

from __future__ import annotations

from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)

# A dedicated registry keeps pipeline metrics isolated from the default one
# (which FastAPI instrumentation may also write to).
REGISTRY = CollectorRegistry()

# ---------------------------------------------------------------------------
# Metrics definitions
# ---------------------------------------------------------------------------

EVENTS_INGESTED_TOTAL = Counter(
    "log_pipeline_events_ingested_total",
    "Total number of log events accepted into the stream",
    labelnames=["service", "level"],
    registry=REGISTRY,
)

EVENTS_REJECTED_TOTAL = Counter(
    "log_pipeline_events_rejected_total",
    "Total number of log events rejected during validation",
    registry=REGISTRY,
)

EVENTS_PROCESSED_TOTAL = Counter(
    "log_pipeline_events_processed_total",
    "Total number of log events consumed and processed by the worker",
    registry=REGISTRY,
)

ERRORS_DETECTED_TOTAL = Counter(
    "log_pipeline_http_5xx_total",
    "Total number of HTTP 5xx responses detected",
    labelnames=["service"],
    registry=REGISTRY,
)

EVENTS_PER_SECOND = Gauge(
    "log_pipeline_events_per_second",
    "Current ingestion throughput in events per second",
    registry=REGISTRY,
)

ACTIVE_ANOMALY_ALERTS = Gauge(
    "log_pipeline_active_anomaly_alerts",
    "Number of non-expired anomaly alerts",
    registry=REGISTRY,
)

ANOMALY_ALERTS_TOTAL = Counter(
    "log_pipeline_anomaly_alerts_total",
    "Total anomaly alerts raised",
    labelnames=["alert_type", "severity"],
    registry=REGISTRY,
)

WS_CLIENTS_CONNECTED = Gauge(
    "log_pipeline_websocket_clients",
    "Number of active WebSocket dashboard clients",
    registry=REGISTRY,
)

CLICKHOUSE_INSERT_ROWS_TOTAL = Counter(
    "log_pipeline_clickhouse_rows_inserted_total",
    "Total rows inserted into ClickHouse",
    labelnames=["table"],
    registry=REGISTRY,
)

LATENCY_HISTOGRAM = Histogram(
    "log_pipeline_event_latency_ms",
    "Distribution of ingested request latencies in milliseconds",
    buckets=(
        5,
        10,
        25,
        50,
        75,
        100,
        250,
        500,
        750,
        1000,
        2500,
        5000,
        10_000,
        float("inf"),
    ),
    registry=REGISTRY,
)

STREAM_LENGTH = Gauge(
    "log_pipeline_redis_stream_length",
    "Approximate number of entries in the Redis stream",
    registry=REGISTRY,
)


def render_metrics() -> bytes:
    """Render all pipeline metrics in Prometheus text exposition format."""
    return generate_latest(REGISTRY)


__all__ = [
    "ACTIVE_ANOMALY_ALERTS",
    "ANOMALY_ALERTS_TOTAL",
    "CLICKHOUSE_INSERT_ROWS_TOTAL",
    "ERRORS_DETECTED_TOTAL",
    "EVENTS_INGESTED_TOTAL",
    "EVENTS_PER_SECOND",
    "EVENTS_PROCESSED_TOTAL",
    "EVENTS_REJECTED_TOTAL",
    "LATENCY_HISTOGRAM",
    "REGISTRY",
    "STREAM_LENGTH",
    "WS_CLIENTS_CONNECTED",
    "render_metrics",
]
