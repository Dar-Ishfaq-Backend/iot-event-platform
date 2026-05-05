from consumer.processors.anomaly_detector import detect_anomalies
from shared.schemas.events import DeviceType, RawIoTEvent, SensorReading


def test_temperature_spike_creates_critical_alert():
    event = RawIoTEvent(
        device_id="temperature-device-001",
        device_type=DeviceType.TEMPERATURE,
        readings=[SensorReading(metric="temperature_celsius", value=110.0, unit="C")],
    )

    processed, alert = detect_anomalies(event)

    assert processed.is_anomaly is True
    assert alert is not None
    assert alert.severity.value == "critical"


def test_normal_temperature_does_not_alert():
    event = RawIoTEvent(
        device_id="temperature-device-002",
        device_type=DeviceType.TEMPERATURE,
        readings=[SensorReading(metric="temperature_celsius", value=24.0, unit="C")],
    )

    processed, alert = detect_anomalies(event)

    assert processed.is_anomaly is False
    assert alert is None

