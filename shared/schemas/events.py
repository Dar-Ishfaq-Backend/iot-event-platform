"""
shared/schemas/events.py
-------------------------
Pydantic models (schemas) that define the shape of every event
flowing through the platform.

Design principle: define once, import everywhere.
Any schema change is instantly propagated to producers, consumers,
and the API — no duplication, no drift.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, Optional

from pydantic import BaseModel, Field, field_validator


# ─────────────────────────────────────────────
# Enumerations
# ─────────────────────────────────────────────

class DeviceType(str, Enum):
    TEMPERATURE = "temperature"
    HUMIDITY = "humidity"
    PRESSURE = "pressure"
    GPS = "gps"
    AIR_QUALITY = "air_quality"


class AlertSeverity(str, Enum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


class EventStatus(str, Enum):
    RAW = "raw"
    PROCESSED = "processed"
    ANOMALY = "anomaly"
    ALERT_SENT = "alert_sent"


# ─────────────────────────────────────────────
# Core IoT Event (produced by devices)
# ─────────────────────────────────────────────

class SensorReading(BaseModel):
    """
    The raw reading from a single sensor.
    Each IoT device may embed one or more of these.
    """
    metric: str                          # e.g. "temperature_celsius"
    value: float
    unit: str                            # e.g. "°C", "%", "hPa", "AQI"

    class Config:
        json_schema_extra = {
            "example": {"metric": "temperature_celsius", "value": 23.5, "unit": "°C"}
        }


class GPSCoordinates(BaseModel):
    latitude: float = Field(..., ge=-90.0, le=90.0)
    longitude: float = Field(..., ge=-180.0, le=180.0)
    altitude_m: Optional[float] = None


class RawIoTEvent(BaseModel):
    """
    The canonical event emitted by an IoT device.
    This is what gets pushed onto the Kafka 'iot.raw.events' topic.
    """
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    device_id: str
    device_type: DeviceType
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    readings: list[SensorReading]
    location: Optional[GPSCoordinates] = None
    firmware_version: str = "1.0.0"
    metadata: Dict[str, Any] = Field(default_factory=dict)

    @field_validator("timestamp", mode="before")
    @classmethod
    def ensure_utc(cls, v):
        if isinstance(v, str):
            return datetime.fromisoformat(v)
        return v

    def to_kafka_value(self) -> bytes:
        """Serialize to bytes for Kafka message value."""
        return self.model_dump_json().encode("utf-8")

    class Config:
        json_schema_extra = {
            "example": {
                "device_id": "sensor-001",
                "device_type": "temperature",
                "readings": [
                    {"metric": "temperature_celsius", "value": 72.3, "unit": "°C"}
                ],
            }
        }


# ─────────────────────────────────────────────
# Processed Event (enriched by consumers)
# ─────────────────────────────────────────────

class ProcessedIoTEvent(BaseModel):
    """
    Enriched version of RawIoTEvent after passing through the
    processing pipeline. Adds anomaly flags, computed stats, etc.
    """
    event_id: str
    device_id: str
    device_type: DeviceType
    timestamp: datetime
    readings: list[SensorReading]
    location: Optional[GPSCoordinates] = None
    is_anomaly: bool = False
    anomaly_reasons: list[str] = Field(default_factory=list)
    processed_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    processing_latency_ms: Optional[float] = None
    status: EventStatus = EventStatus.PROCESSED


# ─────────────────────────────────────────────
# Alert Event
# ─────────────────────────────────────────────

class AlertEvent(BaseModel):
    """
    Generated when an anomaly breaches a threshold.
    Published to 'iot.alerts' Kafka topic and also
    broadcast via WebSocket to connected dashboards.
    """
    alert_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    source_event_id: str
    device_id: str
    device_type: DeviceType
    severity: AlertSeverity
    message: str
    affected_readings: list[SensorReading]
    triggered_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    acknowledged: bool = False


# ─────────────────────────────────────────────
# Aggregation Result (computed by workers)
# ─────────────────────────────────────────────

class AggregationWindow(str, Enum):
    MINUTE_1 = "1m"
    MINUTE_5 = "5m"
    MINUTE_15 = "15m"
    HOUR_1 = "1h"


class MetricAggregation(BaseModel):
    """
    Time-window aggregation for a single metric.
    Stored in PostgreSQL and served by the analytics API.
    """
    device_id: str
    device_type: DeviceType
    metric: str
    window: AggregationWindow
    window_start: datetime
    window_end: datetime
    count: int
    mean: float
    min_val: float
    max_val: float
    std_dev: float
    p95: float                           # 95th percentile
    anomaly_count: int = 0
    computed_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
