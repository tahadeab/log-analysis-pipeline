"""Unit tests for domain models."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from app.models.logs import AnomalyAlert, LogEvent, MetricBucket, SystemHealth


class TestLogEvent:
    """Validation and serialisation rules for inbound log events."""

    def test_valid_event(self) -> None:
        event = LogEvent(service="api-gateway", message="ok", status_code=200, latency_ms=42.5)
        assert event.service == "api-gateway"
        assert event.latency_ms == 42.5

    def test_missing_service_rejected(self) -> None:
        with pytest.raises(ValueError):  # pydantic validation error
            LogEvent(message="missing service")

    def test_missing_message_rejected(self) -> None:
        with pytest.raises(ValueError):
            LogEvent(service="svc", message="")

    def test_invalid_status_code_rejected(self) -> None:
        with pytest.raises(ValueError):
            LogEvent(service="svc", message="m", status_code=999)

    def test_negative_latency_rejected(self) -> None:
        with pytest.raises(ValueError):
            LogEvent(service="svc", message="m", latency_ms=-5.0)

    def test_method_normalised_uppercase(self) -> None:
        event = LogEvent(service="svc", message="m", method="get")
        assert event.method == "GET"

    def test_is_server_error(self) -> None:
        assert LogEvent(service="s", message="m", status_code=503).is_server_error
        assert LogEvent(service="s", message="m", status_code=500).is_server_error
        assert not LogEvent(service="s", message="m", status_code=404).is_server_error
        assert not LogEvent(service="s", message="m", status_code=None).is_server_error

    def test_stream_payload_serialisation(self) -> None:
        event = LogEvent(
            service="auth",
            message="login",
            level="INFO",
            status_code=200,
            latency_ms=12.3456,
            method="post",
            path="/api/v1/login",
            host="auth-1",
        )
        payload = event.to_stream_payload()
        assert payload["service"] == "auth"
        assert payload["status_code"] == "200"
        assert payload["latency_ms"] == "12.346"
        assert payload["method"] == "POST"
        assert payload["path"] == "/api/v1/login"
        assert payload["host"] == "auth-1"
        assert payload["timestamp"].endswith("Z")
        assert "status_code" not in LogEvent(service="s", message="m").to_stream_payload()

    def test_timestamp_default(self) -> None:
        event = LogEvent(service="s", message="m")
        assert event.timestamp.tzinfo is not None  # timezone-aware UTC


class TestMetricBucket:
    def test_valid_bucket(self) -> None:
        bucket = MetricBucket(
            bucket_start=datetime(2026, 8, 13, tzinfo=UTC),
            bucket_seconds=10,
            event_count=500,
            error_count=25,
            error_rate=0.05,
            avg_latency_ms=45.0,
            p95_latency_ms=210.0,
            requests_per_second=50.0,
        )
        assert bucket.error_rate == 0.05

    def test_error_rate_bounds(self) -> None:
        with pytest.raises(ValueError):
            MetricBucket(bucket_start=datetime.now(UTC), bucket_seconds=10, error_rate=1.5)


class TestAnomalyAlert:
    def test_alert_roundtrip(self) -> None:
        alert = AnomalyAlert(
            id="ALT-1",
            alert_type="error_rate_spike",
            severity="critical",
            detail="spike",
            z_score=4.2,
            threshold=3.0,
            metric_value=0.6,
        )
        dump = alert.model_dump(mode="json")
        assert dump["z_score"] == 4.2
        assert isinstance(dump["detected_at"], str)


class TestSystemHealth:
    def test_default_status(self) -> None:
        health = SystemHealth()
        assert health.pipeline_status == "healthy"
        assert health.active_alerts == 0
