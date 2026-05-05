"""
consumer/processors/anomaly_detector.py
----------------------------------------
Rule-based anomaly detection engine.

Design philosophy:
  Start simple (threshold rules), then layer on ML later.
  This is a common real-world progression — get the system working
  with interpretable rules, then replace or augment with models.

In production you'd plug in:
  - Z-score / IQR statistical methods
  - Isolation Forest for multivariate anomalies
  - Time-series specific models (Prophet, LSTM)
  - Online learning (River library)
"""

from dataclasses import dataclass, field
from typing import Optional
from collections import deque
import statistics

from shared.config.settings import settings
from shared.schemas.events import (
    RawIoTEvent, ProcessedIoTEvent, AlertEvent,
    AlertSeverity, EventStatus, SensorReading, DeviceType
)
from shared.utils.logging import get_logger

logger = get_logger(__name__)


# ─────────────────────────────────────────────
# Threshold configuration
# ─────────────────────────────────────────────

THRESHOLDS = {
    "temperature_celsius": {
        "min": settings.temp_min,
        "max": settings.temp_max,
        "critical_max": 100.0,
    },
    "relative_humidity": {
        "min": settings.humidity_min,
        "max": settings.humidity_max,
    },
    "atmospheric_pressure": {
        "min": settings.pressure_min,
        "max": settings.pressure_max,
        "critical_min": 860.0,
    },
    "aqi": {
        "max": settings.air_quality_max,
        "critical_max": 300.0,
    },
    "pm2_5": {
        "max": 150.0,
        "critical_max": 250.0,
    },
    "speed_kmh": {
        "max": 200.0,
    },
}


def _determine_severity(reasons: list[str]) -> AlertSeverity:
    """
    Map the number and type of rule violations to a severity level.
    Having multiple violations simultaneously escalates severity.
    """
    critical_keywords = ["critical", "extreme"]
    if any(k in r.lower() for r in reasons for k in critical_keywords):
        return AlertSeverity.CRITICAL
    if len(reasons) >= 2:
        return AlertSeverity.HIGH
    return AlertSeverity.MEDIUM


# ─────────────────────────────────────────────
# Statistical rate-of-change detector
# ─────────────────────────────────────────────

@dataclass
class RollingStats:
    """
    Keeps a rolling window of recent values per device+metric.
    Used for rate-of-change anomaly detection — sudden spikes
    that are within absolute bounds but statistically unusual.
    """
    window_size: int = 20
    values: deque = field(default_factory=lambda: deque(maxlen=20))

    def add(self, value: float) -> None:
        self.values.append(value)

    def is_statistical_outlier(self, value: float, z_threshold: float = 3.0) -> bool:
        """Return True if value is more than z_threshold std devs from mean."""
        if len(self.values) < 5:
            return False  # Not enough history yet
        mean = statistics.mean(self.values)
        try:
            stdev = statistics.stdev(self.values)
        except statistics.StatisticsError:
            return False
        if stdev < 1e-9:
            return False  # Constant signal — no outlier possible
        z_score = abs(value - mean) / stdev
        return z_score > z_threshold


# Module-level cache of rolling stats per (device_id, metric)
_rolling_stats: dict[tuple[str, str], RollingStats] = {}


def _get_rolling_stats(device_id: str, metric: str) -> RollingStats:
    key = (device_id, metric)
    if key not in _rolling_stats:
        _rolling_stats[key] = RollingStats()
    return _rolling_stats[key]


# ─────────────────────────────────────────────
# Public API
# ─────────────────────────────────────────────

def detect_anomalies(
    event: RawIoTEvent,
    processing_latency_ms: Optional[float] = None,
) -> tuple[ProcessedIoTEvent, Optional[AlertEvent]]:
    """
    Analyse a raw IoT event and return:
      - A ProcessedIoTEvent (always returned, anomaly flag set accordingly)
      - An AlertEvent (only if anomaly detected)

    This function is pure (no side effects) making it easy to unit-test.
    """
    anomaly_reasons: list[str] = []
    affected_readings: list[SensorReading] = []

    for reading in event.readings:
        stats = _get_rolling_stats(event.device_id, reading.metric)
        thresholds = THRESHOLDS.get(reading.metric, {})
        value = reading.value

        # ── Threshold checks ──
        if "critical_max" in thresholds and value > thresholds["critical_max"]:
            reason = (f"CRITICAL: {reading.metric} = {value}{reading.unit} "
                      f"exceeds critical max {thresholds['critical_max']}")
            anomaly_reasons.append(reason)
            affected_readings.append(reading)

        elif "max" in thresholds and value > thresholds["max"]:
            reason = (f"{reading.metric} = {value}{reading.unit} "
                      f"exceeds max {thresholds['max']}")
            anomaly_reasons.append(reason)
            affected_readings.append(reading)

        if "critical_min" in thresholds and value < thresholds["critical_min"]:
            reason = (f"CRITICAL: {reading.metric} = {value}{reading.unit} "
                      f"below critical min {thresholds['critical_min']}")
            anomaly_reasons.append(reason)
            if reading not in affected_readings:
                affected_readings.append(reading)

        elif "min" in thresholds and value < thresholds["min"]:
            reason = (f"{reading.metric} = {value}{reading.unit} "
                      f"below min {thresholds['min']}")
            anomaly_reasons.append(reason)
            if reading not in affected_readings:
                affected_readings.append(reading)

        # ── Statistical outlier check ──
        if stats.is_statistical_outlier(value):
            reason = (f"Statistical outlier: {reading.metric} = {value} "
                      f"(z-score > 3.0 from rolling window)")
            anomaly_reasons.append(reason)
            if reading not in affected_readings:
                affected_readings.append(reading)

        # Always update rolling stats (after anomaly check, so outlier uses history)
        stats.add(value)

    is_anomaly = len(anomaly_reasons) > 0
    status = EventStatus.ANOMALY if is_anomaly else EventStatus.PROCESSED

    processed = ProcessedIoTEvent(
        event_id=event.event_id,
        device_id=event.device_id,
        device_type=event.device_type,
        timestamp=event.timestamp,
        readings=event.readings,
        location=event.location,
        is_anomaly=is_anomaly,
        anomaly_reasons=anomaly_reasons,
        processing_latency_ms=processing_latency_ms,
        status=status,
    )

    alert: Optional[AlertEvent] = None
    if is_anomaly:
        severity = _determine_severity(anomaly_reasons)
        alert = AlertEvent(
            source_event_id=event.event_id,
            device_id=event.device_id,
            device_type=event.device_type,
            severity=severity,
            message=f"Anomaly on {event.device_id}: {'; '.join(anomaly_reasons[:2])}",
            affected_readings=affected_readings,
        )
        logger.warning("anomaly_detected",
                       device_id=event.device_id,
                       severity=severity.value,
                       reasons=anomaly_reasons)

    return processed, alert
