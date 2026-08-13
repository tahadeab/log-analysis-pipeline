"""Strictly-typed domain models for log events, metrics, and alerts.

These models act as the single source of truth for the shape of data moving
through the pipeline: they validate every inbound JSON payload before it is
accepted onto the Redis stream and define the aggregate structures consumed
by the anomaly detector and the WebSocket broadcaster.
"""

from __future__ import annotations

import enum
from datetime import UTC, datetime

from pydantic import BaseModel, ConfigDict, Field, field_validator


class LogLevel(enum.StrEnum):
    """Standard application log levels."""

    DEBUG = "DEBUG"
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"


class LogEvent(BaseModel):
    """A single JSON-formatted log event emitted by an upstream service.

    Attributes:
        timestamp: ISO-8601 timestamp of the event (defaults to now).
        service: originating microservice name, e.g. ``api-gateway``.
        level: structured log level.
        message: free-text log message.
        status_code: HTTP status code if the log relates to a request.
        latency_ms: request duration in milliseconds, if available.
        method: HTTP method (``GET``, ``POST``, ...).
        path: request URI path.
        host: hostname or instance identifier that produced the log.
        metadata: arbitrary structured key/value context.
    """

    model_config = ConfigDict(populate_by_name=True)

    timestamp: datetime = Field(default_factory=lambda: datetime.now(UTC))
    service: str = Field(min_length=1, max_length=128)
    level: LogLevel = LogLevel.INFO
    message: str = Field(min_length=1, max_length=8192)
    status_code: int | None = Field(default=None, ge=100, le=599)
    latency_ms: float | None = Field(default=None, ge=0.0)
    method: str | None = Field(default=None, max_length=16)
    path: str | None = Field(default=None, max_length=2048)
    host: str | None = Field(default=None, max_length=256)
    metadata: dict[str, object] | None = Field(default=None)

    @field_validator("method")
    @classmethod
    def _normalise_method(cls, value: str | None) -> str | None:
        return value.upper() if value else value

    @property
    def is_server_error(self) -> bool:
        """Return ``True`` if the event records an HTTP 5xx response."""
        return bool(self.status_code and 500 <= self.status_code < 600)

    def to_stream_payload(self) -> dict[str, str]:
        """Serialise the event for Redis Streams (all values as strings)."""
        payload = {
            "service": self.service,
            "level": self.level.value,
            "message": self.message,
            "timestamp": self.timestamp.isoformat() + "Z",
        }
        if self.status_code is not None:
            payload["status_code"] = str(self.status_code)
        if self.latency_ms is not None:
            payload["latency_ms"] = f"{self.latency_ms:.3f}"
        if self.method:
            payload["method"] = self.method
        if self.path:
            payload["path"] = self.path
        if self.host:
            payload["host"] = self.host
        return payload


class LogEventBatch(BaseModel):
    """Batch acknowledgement returned after a successful ingestion.

    Attributes:
        accepted: number of events successfully queued onto the stream.
        rejected: number of events that failed validation and were dropped.
        accepted_ids: Redis stream entry IDs for accepted events.
    """

    accepted: int
    rejected: int
    accepted_ids: list[str] = Field(default_factory=list)


class MetricBucket(BaseModel):
    """Time-bucketed aggregate metrics computed by the stream worker.

    Attributes:
        bucket_start: ISO-8601 start of the aggregation window.
        bucket_seconds: width of the window in seconds.
        event_count: total events processed in the window.
        error_count: events with HTTP 5xx status codes.
        error_rate: fraction of 5xx events (0.0 .. 1.0).
        avg_latency_ms: mean request latency across the window.
        p95_latency_ms: 95th-percentile request latency.
        requests_per_second: observed event throughput.
    """

    bucket_start: datetime
    bucket_seconds: int
    event_count: int = 0
    error_count: int = 0
    error_rate: float = Field(default=0.0, ge=0.0, le=1.0)
    avg_latency_ms: float = 0.0
    p95_latency_ms: float = 0.0
    requests_per_second: float = 0.0


class AnomalyAlert(BaseModel):
    """Anomaly alert emitted by the detection engine.

    Attributes:
        id: unique alert identifier (ULID-style monotonic string).
        alert_type: ``error_rate_spike`` or ``latency_spike``.
        severity: ``info``, ``warning``, or ``critical``.
        detail: human-readable explanation of the anomaly.
        z_score: computed Z-score of the anomalous metric.
        threshold: configured detection threshold that was exceeded.
        metric_value: observed metric value at detection time.
        detected_at: ISO-8601 timestamp of detection.
    """

    id: str
    alert_type: str  # "error_rate_spike" | "latency_spike"
    severity: str = "warning"  # "info" | "warning" | "critical"
    detail: str
    z_score: float
    threshold: float
    metric_value: float
    detected_at: datetime = Field(default_factory=lambda: datetime.now(UTC))


class SystemHealth(BaseModel):
    """Snapshot of live system health broadcast over WebSockets.

    Attributes:
        timestamp: snapshot generation time.
        events_per_second: current ingestion throughput.
        total_events: cumulative events processed since worker start.
        total_errors: cumulative 5xx events processed.
        active_alerts: number of open (non-expired) anomaly alerts.
        latest_alerts: most recent anomaly alerts.
        latest_buckets: last observed metric buckets.
        pipeline_status: ``healthy``, ``degraded``, or ``critical``.
    """

    timestamp: datetime = Field(default_factory=lambda: datetime.now(UTC))
    events_per_second: float = 0.0
    total_events: int = 0
    total_errors: int = 0
    active_alerts: int = 0
    latest_alerts: list[AnomalyAlert] = Field(default_factory=list)
    latest_buckets: list[MetricBucket] = Field(default_factory=list)
    pipeline_status: str = "healthy"  # "healthy" | "degraded" | "critical"
