"""Unit tests for the statistical anomaly detection engine."""

from __future__ import annotations

from datetime import UTC, datetime

from app.core.config import Settings
from app.models.logs import MetricBucket
from app.services.anomaly_detector import AnomalyDetector


def _bucket(
    error_rate: float = 0.0, avg_latency: float = 0.0, event_count: int = 100
) -> MetricBucket:
    return MetricBucket(
        bucket_start=datetime.now(UTC),
        bucket_seconds=10,
        event_count=event_count,
        error_count=int(error_rate * event_count),
        error_rate=error_rate,
        avg_latency_ms=avg_latency,
        p95_latency_ms=avg_latency * 1.5,
        requests_per_second=event_count / 10,
    )


def test_no_alerts_on_stable_traffic() -> None:
    detector = AnomalyDetector()
    alerts = []
    for _ in range(30):
        alerts.extend(detector.observe(_bucket(error_rate=0.02, avg_latency=50.0)))
    assert not alerts


def test_error_rate_emergency_ceiling_triggers_with_little_data() -> None:
    """Before the window fills, the hard ceiling (25% error rate) must fire."""
    detector = AnomalyDetector()
    detector.observe(_bucket(error_rate=0.02))
    detector.observe(_bucket(error_rate=0.02))
    alerts = detector.observe(_bucket(error_rate=0.40))
    assert len(alerts) == 1
    assert alerts[0].alert_type == "error_rate_spike"
    assert alerts[0].metric_value == 0.40


def test_z_score_spike_detected_after_window_warmup() -> None:
    """A sustained spike after a stable window must exceed the Z-score threshold."""
    detector = AnomalyDetector()
    # Warm up: 20 stable buckets near 2% error rate.
    for _ in range(20):
        detector.observe(_bucket(error_rate=0.02))
    alerts = detector.observe(_bucket(error_rate=0.35))
    assert any(a.alert_type == "error_rate_spike" for a in alerts)


def test_latency_spike_emergency_ceiling() -> None:
    detector = AnomalyDetector()
    alerts = detector.observe(_bucket(avg_latency=8000.0))
    assert any(a.alert_type == "latency_spike" for a in alerts)


def test_latency_z_score_detected_after_warmup() -> None:
    detector = AnomalyDetector()
    for _ in range(20):
        detector.observe(_bucket(avg_latency=50.0, event_count=100))
    alerts = detector.observe(_bucket(avg_latency=4000.0))
    assert any(a.alert_type == "latency_spike" for a in alerts)


def test_cooldown_suppresses_repeated_alerts() -> None:
    cooldowns: dict[str, float] = {}
    settings = Settings(alert_cooldown_seconds=60)
    detector = AnomalyDetector(settings=settings, cooldowns=cooldowns)

    alerts = detector.observe(_bucket(error_rate=0.40))
    assert len(alerts) == 1
    # Second observation within the cooldown window must not fire again.
    assert not detector.observe(_bucket(error_rate=0.40))
    assert "error_rate" in cooldowns


def test_window_maintains_size() -> None:
    detector = AnomalyDetector()
    for i in range(100):
        detector.observe(_bucket(error_rate=0.01 * (i % 10)))
    assert len(detector.error_rate_history) <= 60


def test_reset_clears_state() -> None:
    detector = AnomalyDetector()
    detector.observe(_bucket(error_rate=0.05))
    detector.reset()
    assert not detector.error_rate_history
    assert not detector.latency_history


def test_zero_event_bucket_does_not_break() -> None:
    detector = AnomalyDetector()
    alerts = detector.observe(_bucket(error_rate=0.0, event_count=0))
    assert not alerts
