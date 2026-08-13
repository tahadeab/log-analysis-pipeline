"""Statistical anomaly detection engine.

Implements two complementary detectors over a sliding window of metric
buckets:

1. **Error-rate spike detector** — tracks the error rate (5xx / total) per
   bucket and raises an alert when the current value deviates from the
   window mean by more than ``threshold`` standard deviations (Z-score).
2. **Latency spike detector** — tracks average request latency per bucket
   and raises an alert on statistically significant latency surges using
   the same Z-score / moving-average approach.

Both detectors gracefully bootstrap: until the window has enough samples
for a meaningful standard deviation, a hard-coded *emergency ceiling* is
used as a fallback so critical incidents are never silently ignored.
"""

from __future__ import annotations

import collections
import logging
import math
import time

from app.core.config import Settings, get_settings
from app.models.logs import AnomalyAlert, MetricBucket

logger = logging.getLogger(__name__)


def _generate_alert_id() -> str:
    """Generate a simple monotonic alert identifier."""
    return f"ALT-{int(time.time() * 1000)}"


def _z_score(value: float, mean: float, std: float) -> float | None:
    """Return the Z-score of ``value``, or ``None`` when variance is zero."""
    if std <= 0.0 or math.isnan(std):
        return None
    return (value - mean) / std


class AnomalyDetector:
    """Sliding-window anomaly detector over aggregated metric buckets.

    Args:
        settings: application settings (thresholds, window size, cooldown).
        cooldowns: optional external cooldown registry (useful for testing).
    """

    # Hard ceiling used before the window has enough samples for a
    # statistically meaningful standard deviation.
    ERROR_RATE_EMERGENCY_CEILING = 0.25  # alert if > 25% of events are 5xx
    LATENCY_EMERGENCY_CEILING_MS = 5000.0  # alert if avg latency > 5 s

    def __init__(
        self,
        settings: Settings | None = None,
        cooldowns: dict[str, float] | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self._cooldowns = cooldowns if cooldowns is not None else {}

        window = self.settings.anomaly_window_size
        self._error_rates: collections.deque[float] = collections.deque(maxlen=window)
        self._latencies: collections.deque[float] = collections.deque(maxlen=window)
        self._min_samples = min(10, window)

    # ------------------------------------------------------------------
    # Window maintenance
    # ------------------------------------------------------------------

    def observe(self, bucket: MetricBucket) -> list[AnomalyAlert]:
        """Feed a new metric bucket into the detector and return any alerts.

        The method is pure with respect to alerts: it never raises and
        returns an (often empty) list of detected anomalies.
        """
        alerts: list[AnomalyAlert] = []

        # Track error rate.
        error_rate = bucket.error_rate if bucket.event_count > 0 else 0.0
        self._error_rates.append(error_rate)

        # Track average latency (only when the bucket contains latency data).
        if bucket.avg_latency_ms > 0.0:
            self._latencies.append(bucket.avg_latency_ms)

        # --- Error-rate spike detection (moving average + Z-score) ---
        alerts.extend(self._detect_error_rate_spike(error_rate))

        # --- Latency spike detection (moving average + Z-score) ---
        alerts.extend(self._detect_latency_spike(bucket.avg_latency_ms))

        return alerts

    # ------------------------------------------------------------------
    # Detectors
    # ------------------------------------------------------------------

    def _detect_error_rate_spike(self, current_rate: float) -> list[AnomalyAlert]:
        alerts: list[AnomalyAlert] = []
        samples = list(self._error_rates)
        threshold = self.settings.anomaly_error_rate_threshold

        mean = sum(samples) / len(samples)
        variance = sum((v - mean) ** 2 for v in samples) / max(len(samples) - 1, 1)
        std = math.sqrt(variance)

        anomaly = False
        z = None
        if len(samples) >= self._min_samples:
            z = _z_score(current_rate, mean, std)
            if z is not None and z >= threshold:
                anomaly = True
        elif current_rate >= self.ERROR_RATE_EMERGENCY_CEILING:
            anomaly = True

        if anomaly and self._respect_cooldown("error_rate", threshold):
            severity = "critical" if current_rate >= 0.5 else "warning"
            z_display = f"{z:.2f}" if z is not None else "n/a"
            alerts.append(
                AnomalyAlert(
                    id=_generate_alert_id(),
                    alert_type="error_rate_spike",
                    severity=severity,
                    detail=(
                        f"HTTP 5xx error rate spiked to {current_rate:.1%} "
                        f"(window mean {mean:.1%}, Z-score {z_display})"
                    ),
                    z_score=z if z is not None else 0.0,
                    threshold=threshold,
                    metric_value=current_rate,
                ),
            )
            self._cooldowns["error_rate"] = time.monotonic()
            logger.warning(
                "ANOMALY error_rate_spike rate=%.3f z=%s",
                current_rate,
                z_display,
            )
        return alerts

    def _detect_latency_spike(self, current_latency: float) -> list[AnomalyAlert]:
        alerts: list[AnomalyAlert] = []
        samples = list(self._latencies)
        if not samples or current_latency <= 0.0:
            return alerts

        threshold = self.settings.anomaly_latency_threshold
        mean = sum(samples) / len(samples)
        variance = sum((v - mean) ** 2 for v in samples) / max(len(samples) - 1, 1)
        std = math.sqrt(variance)

        anomaly = False
        z = None
        if len(samples) >= self._min_samples:
            z = _z_score(current_latency, mean, std)
            if z is not None and z >= threshold:
                anomaly = True
        elif current_latency >= self.LATENCY_EMERGENCY_CEILING_MS:
            anomaly = True

        if anomaly and self._respect_cooldown("latency", threshold):
            severity = "critical" if current_latency >= 10_000 else "warning"
            z_display = f"{z:.2f}" if z is not None else "n/a"
            alerts.append(
                AnomalyAlert(
                    id=_generate_alert_id(),
                    alert_type="latency_spike",
                    severity=severity,
                    detail=(
                        f"Average request latency spiked to {current_latency:.0f} ms "
                        f"(window mean {mean:.0f} ms, Z-score {z_display})"
                    ),
                    z_score=z if z is not None else 0.0,
                    threshold=threshold,
                    metric_value=current_latency,
                )
            )
            self._cooldowns["latency"] = time.monotonic()
            logger.warning(
                "ANOMALY latency_spike latency=%.0fms z=%.2f",
                current_latency,
                z or 0.0,
            )
        return alerts

    # ------------------------------------------------------------------
    # Alert rate limiting
    # ------------------------------------------------------------------

    def _respect_cooldown(self, key: str, threshold: float) -> bool:
        """Return ``True`` when enough time has passed since the last alert."""
        last = self._cooldowns.get(key)
        if last is None:
            return True
        elapsed = time.monotonic() - last
        return elapsed >= self.settings.alert_cooldown_seconds

    # ------------------------------------------------------------------
    # Inspection helpers (used by tests and dashboards)
    # ------------------------------------------------------------------

    @property
    def error_rate_history(self) -> list[float]:
        return list(self._error_rates)

    @property
    def latency_history(self) -> list[float]:
        return list(self._latencies)

    def reset(self) -> None:
        """Clear all window state and cooldowns (mainly for testing)."""
        self._error_rates.clear()
        self._latencies.clear()
        self._cooldowns.clear()


__all__ = ["AnomalyDetector"]
