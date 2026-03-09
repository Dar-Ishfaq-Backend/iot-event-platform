"""
producer/device_simulator.py
-----------------------------
Simulates a fleet of heterogeneous IoT devices, each emitting
sensor readings at a configurable interval.

Architecture note:
  This represents the "edge layer" of our IoT platform.
  In production, real devices would use MQTT or HTTP to push data.
  Here we publish directly to Kafka to keep the demo self-contained.

Each simulated device runs as a concurrent asyncio task, so 20 devices
produce events simultaneously without blocking each other.
"""

import asyncio
import random
import math
from datetime import datetime, timezone
from typing import Optional

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaConnectionError

from shared.config.settings import settings
from shared.schemas.events import (
    RawIoTEvent, SensorReading, GPSCoordinates, DeviceType
)
from shared.utils.logging import configure_logging, get_logger

configure_logging("producer")
logger = get_logger(__name__)


# ─────────────────────────────────────────────
# Per-device state (simulates slow drift/trends)
# ─────────────────────────────────────────────

class DeviceState:
    """
    Maintains realistic state for each simulated device.
    Readings follow a random walk + sinusoidal drift to mimic
    real-world sensor behaviour (temperature rises during day, etc.)
    """

    def __init__(self, device_id: str, device_type: DeviceType):
        self.device_id = device_id
        self.device_type = device_type
        self.tick = 0                        # increments with each reading
        self._base_temp = random.uniform(18.0, 28.0)
        self._base_humidity = random.uniform(40.0, 60.0)
        self._base_pressure = random.uniform(1005.0, 1020.0)
        self._base_aqi = random.uniform(10.0, 80.0)
        # GPS: devices are mostly stationary with small drift
        self._lat = random.uniform(33.0, 42.0)
        self._lon = random.uniform(68.0, 78.0)
        # Inject anomalies ~5% of the time for realism
        self._anomaly_probability = 0.05

    def _should_inject_anomaly(self) -> bool:
        return random.random() < self._anomaly_probability

    def next_readings(self) -> tuple[list[SensorReading], Optional[GPSCoordinates]]:
        """Generate the next batch of readings for this device."""
        self.tick += 1
        noise = lambda scale: random.gauss(0, scale)  # Gaussian noise
        drift = math.sin(self.tick * 0.05) * 2        # slow sinusoidal drift

        readings: list[SensorReading] = []
        location: Optional[GPSCoordinates] = None

        if self.device_type == DeviceType.TEMPERATURE:
            value = self._base_temp + drift + noise(0.5)
            if self._should_inject_anomaly():
                value = random.uniform(90.0, 120.0)   # spike anomaly
            readings.append(SensorReading(
                metric="temperature_celsius", value=round(value, 2), unit="°C"
            ))

        elif self.device_type == DeviceType.HUMIDITY:
            value = self._base_humidity + noise(1.0)
            value = max(0.0, min(100.0, value))
            if self._should_inject_anomaly():
                value = random.uniform(0.0, 5.0)      # sudden drop
            readings.append(SensorReading(
                metric="relative_humidity", value=round(value, 2), unit="%"
            ))

        elif self.device_type == DeviceType.PRESSURE:
            value = self._base_pressure + drift * 0.5 + noise(0.3)
            if self._should_inject_anomaly():
                value = random.uniform(800.0, 850.0)  # dangerous drop
            readings.append(SensorReading(
                metric="atmospheric_pressure", value=round(value, 2), unit="hPa"
            ))

        elif self.device_type == DeviceType.AIR_QUALITY:
            value = self._base_aqi + abs(noise(5.0))
            if self._should_inject_anomaly():
                value = random.uniform(400.0, 600.0)  # hazardous AQI
            readings.append(SensorReading(
                metric="aqi", value=round(value, 1), unit="AQI"
            ))
            readings.append(SensorReading(
                metric="pm2_5", value=round(value * 0.35, 2), unit="µg/m³"
            ))

        elif self.device_type == DeviceType.GPS:
            # Simulate slow movement
            self._lat += noise(0.0001)
            self._lon += noise(0.0001)
            speed = abs(noise(2.0))           # km/h
            readings.append(SensorReading(
                metric="speed_kmh", value=round(speed, 2), unit="km/h"
            ))
            location = GPSCoordinates(
                latitude=round(self._lat, 6),
                longitude=round(self._lon, 6),
                altitude_m=round(random.uniform(200.0, 500.0), 1),
            )

        return readings, location


# ─────────────────────────────────────────────
# Kafka Producer
# ─────────────────────────────────────────────

async def create_kafka_producer() -> AIOKafkaProducer:
    """
    Create and start the Kafka producer.
    We retry a few times to handle Kafka startup lag in Docker.
    """
    for attempt in range(1, 6):
        try:
            producer = AIOKafkaProducer(
                bootstrap_servers=settings.kafka_bootstrap_servers,
                # JSON is human-readable; in production consider Avro/Protobuf
                value_serializer=lambda v: v,
                # Compression reduces network bandwidth by ~70%
                compression_type="gzip",
                # Wait for leader + 1 replica to ack — good balance of
                # durability vs. throughput
                acks="all",
                # Micro-batch up to 5ms to increase throughput
                linger_ms=5,
                # Retry transient errors automatically
                request_timeout_ms=30_000,
                retry_backoff_ms=200,
            )
            await producer.start()
            logger.info("kafka_producer_connected",
                        servers=settings.kafka_bootstrap_servers)
            return producer
        except KafkaConnectionError as exc:
            logger.warning("kafka_connect_retry",
                           attempt=attempt, error=str(exc))
            await asyncio.sleep(attempt * 2)

    raise RuntimeError("Could not connect to Kafka after 5 attempts")


# ─────────────────────────────────────────────
# Per-device task
# ─────────────────────────────────────────────

async def run_device(
    device_id: str,
    device_type: DeviceType,
    producer: AIOKafkaProducer,
    interval: float,
) -> None:
    """
    Infinite loop for one device. Each iteration:
      1. Generate sensor readings
      2. Build a RawIoTEvent
      3. Publish to Kafka with device_id as the partition key
         (same device always goes to same partition → ordered reads)
    """
    state = DeviceState(device_id, device_type)

    while True:
        try:
            readings, location = state.next_readings()

            event = RawIoTEvent(
                device_id=device_id,
                device_type=device_type,
                readings=readings,
                location=location,
                metadata={"firmware": "1.2.3", "signal_rssi": random.randint(-90, -40)},
            )

            await producer.send(
                topic=settings.kafka_topic_raw_events,
                key=device_id.encode("utf-8"),   # partition key
                value=event.to_kafka_value(),
            )

            logger.debug("event_produced",
                         device_id=device_id,
                         device_type=device_type.value,
                         readings=len(readings))

        except Exception as exc:
            # Log and continue — a single device failure shouldn't stop others
            logger.error("device_emit_error",
                         device_id=device_id, error=str(exc))

        # Jitter: add ±20% randomness to interval to avoid thundering-herd
        jitter = interval * 0.2 * random.uniform(-1, 1)
        await asyncio.sleep(interval + jitter)


# ─────────────────────────────────────────────
# Main entrypoint
# ─────────────────────────────────────────────

async def main() -> None:
    logger.info("producer_starting",
                num_devices=settings.num_devices,
                interval=settings.producer_interval_seconds)

    producer = await create_kafka_producer()

    try:
        # Build a list of (device_id, device_type) pairs
        device_types = settings.device_type_list
        tasks = []
        for i in range(settings.num_devices):
            dtype = DeviceType(device_types[i % len(device_types)])
            device_id = f"{dtype.value}-device-{i+1:03d}"
            task = asyncio.create_task(
                run_device(device_id, dtype, producer,
                           settings.producer_interval_seconds),
                name=f"device-{device_id}",
            )
            tasks.append(task)

        logger.info("all_devices_running", count=len(tasks))
        await asyncio.gather(*tasks)

    except asyncio.CancelledError:
        logger.info("producer_shutting_down")
    finally:
        await producer.stop()
        logger.info("kafka_producer_closed")


if __name__ == "__main__":
    asyncio.run(main())
