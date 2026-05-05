"""
consumer/workers/event_processor.py
-------------------------------------
The heart of the streaming pipeline.

This worker:
  1. Consumes raw events from Kafka topic 'iot.raw.events'
  2. Runs anomaly detection on each event
  3. Persists processed events to PostgreSQL
  4. Publishes anomaly alerts back to Kafka 'iot.alerts'
  5. Publishes processed events to Redis pub/sub for WebSocket fanout

Concurrency model:
  - One AIOKafkaConsumer (async) handles I/O without blocking
  - A semaphore limits concurrent DB writes to avoid overwhelming Postgres
  - Multiple worker processes can run simultaneously (Kafka handles
    partition assignment automatically via consumer groups)

Scaling: to handle more throughput, just add more worker containers.
Kafka will re-balance partitions across the consumer group.
"""

import asyncio
import json
import time
from datetime import datetime, timezone

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import KafkaConnectionError
import asyncpg
import redis.asyncio as aioredis

from shared.config.settings import settings
from shared.schemas.events import RawIoTEvent, ProcessedIoTEvent, AlertEvent
from shared.utils.logging import configure_logging, get_logger
from consumer.processors.anomaly_detector import detect_anomalies

configure_logging("consumer")
logger = get_logger(__name__)

# Limit concurrent DB writes — tuned based on Postgres connection pool size
_DB_SEMAPHORE = asyncio.Semaphore(10)


# ─────────────────────────────────────────────
# Database helpers
# ─────────────────────────────────────────────

async def create_db_pool() -> asyncpg.Pool:
    """
    asyncpg connection pool — much faster than SQLAlchemy for
    high-throughput writes because it speaks the Postgres wire
    protocol natively without the ORM overhead.
    """
    for attempt in range(1, 6):
        try:
            pool = await asyncpg.create_pool(
                dsn=settings.database_url.replace("+asyncpg", ""),
                min_size=5,
                max_size=20,
                command_timeout=10,
            )
            logger.info("db_pool_created")
            return pool
        except Exception as exc:
            logger.warning("db_connect_retry", attempt=attempt, error=str(exc))
            await asyncio.sleep(attempt * 2)
    raise RuntimeError("Cannot connect to PostgreSQL after 5 attempts")


async def persist_processed_event(
    pool: asyncpg.Pool,
    event: ProcessedIoTEvent,
) -> None:
    """
    Upsert a processed event into the time-series table.
    Using ON CONFLICT DO UPDATE makes this idempotent —
    safe to replay if the consumer crashes mid-batch.
    """
    async with _DB_SEMAPHORE:
        async with pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO processed_events
                    (event_id, device_id, device_type, event_timestamp,
                     readings, is_anomaly, anomaly_reasons,
                     processing_latency_ms, status, processed_at)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
                ON CONFLICT (event_id) DO UPDATE
                    SET status = EXCLUDED.status,
                        is_anomaly = EXCLUDED.is_anomaly
                """,
                event.event_id,
                event.device_id,
                event.device_type.value,
                event.timestamp,
                json.dumps([r.model_dump() for r in event.readings]),
                event.is_anomaly,
                json.dumps(event.anomaly_reasons),
                event.processing_latency_ms,
                event.status.value,
                event.processed_at,
            )


async def persist_alert(pool: asyncpg.Pool, alert: AlertEvent) -> None:
    async with _DB_SEMAPHORE:
        async with pool.acquire() as conn:
            await conn.execute(
                """
                INSERT INTO alerts
                    (alert_id, source_event_id, device_id, device_type,
                     severity, message, affected_readings, triggered_at, acknowledged)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,false)
                ON CONFLICT (alert_id) DO NOTHING
                """,
                alert.alert_id,
                alert.source_event_id,
                alert.device_id,
                alert.device_type.value,
                alert.severity.value,
                alert.message,
                json.dumps([r.model_dump() for r in alert.affected_readings]),
                alert.triggered_at,
            )


# ─────────────────────────────────────────────
# Redis pub/sub (WebSocket fanout)
# ─────────────────────────────────────────────

async def publish_to_redis(
    redis_client: aioredis.Redis,
    channel: str,
    payload: dict,
) -> None:
    """
    Publish to Redis pub/sub channel.
    The FastAPI WebSocket manager subscribes to these channels
    and fans out to connected browser clients.
    """
    try:
        await redis_client.publish(channel, json.dumps(payload))
    except Exception as exc:
        logger.error("redis_publish_error", channel=channel, error=str(exc))


# ─────────────────────────────────────────────
# Kafka setup helpers
# ─────────────────────────────────────────────

async def create_consumer() -> AIOKafkaConsumer:
    for attempt in range(1, 6):
        try:
            consumer = AIOKafkaConsumer(
                settings.kafka_topic_raw_events,
                bootstrap_servers=settings.kafka_bootstrap_servers,
                group_id=settings.kafka_consumer_group_id,
                auto_offset_reset=settings.kafka_auto_offset_reset,
                # Manual commit gives us at-least-once delivery guarantee
                enable_auto_commit=False,
                # Deserialise bytes → dict
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                # Fetch up to 50 messages per poll for micro-batching
                max_poll_records=50,
            )
            await consumer.start()
            logger.info("kafka_consumer_started",
                        group=settings.kafka_consumer_group_id)
            return consumer
        except KafkaConnectionError as exc:
            logger.warning("kafka_consumer_retry", attempt=attempt, error=str(exc))
            await asyncio.sleep(attempt * 2)
    raise RuntimeError("Cannot connect to Kafka consumer after 5 attempts")


async def create_alert_producer() -> AIOKafkaProducer:
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
    )
    await producer.start()
    return producer


# ─────────────────────────────────────────────
# Main processing loop
# ─────────────────────────────────────────────

async def process_message(
    raw_data: dict,
    db_pool: asyncpg.Pool,
    alert_producer: AIOKafkaProducer,
    redis_client: aioredis.Redis,
) -> None:
    """
    Full processing pipeline for a single Kafka message:
      parse → detect anomalies → persist → publish alerts → notify WebSocket
    """
    ingest_time = time.monotonic()

    try:
        raw_event = RawIoTEvent.model_validate(raw_data)
    except Exception as exc:
        logger.error("event_parse_error", error=str(exc), data=str(raw_data)[:200])
        return

    # ── Anomaly detection ──
    latency_ms = (time.monotonic() - ingest_time) * 1000
    processed_event, alert = detect_anomalies(raw_event, latency_ms)

    # ── Persist to PostgreSQL before committing the Kafka offset ──
    persistence_tasks = [persist_processed_event(db_pool, processed_event)]

    # ── If anomaly: alert pipeline ──
    if alert:
        persistence_tasks.append(persist_alert(db_pool, alert))

    await asyncio.gather(*persistence_tasks)

    if alert:
        # Publish alert to Kafka (for downstream alert notification services)
        await alert_producer.send(
            topic=settings.kafka_topic_alerts,
            key=alert.device_id.encode("utf-8"),
            value=alert.model_dump(mode="json"),
        )

        # Publish to Redis → WebSocket clients see alerts in real time
        await publish_to_redis(
            redis_client,
            channel="iot:alerts",
            payload=alert.model_dump(mode="json"),
        )

        logger.info("alert_published",
                    alert_id=alert.alert_id,
                    severity=alert.severity.value,
                    device=alert.device_id)

    # ── Always publish processed event to Redis for live dashboard ──
    await publish_to_redis(
        redis_client,
        channel=f"iot:device:{processed_event.device_id}",
        payload=processed_event.model_dump(mode="json"),
    )

    total_latency = (time.monotonic() - ingest_time) * 1000
    logger.debug("message_processed",
                 event_id=processed_event.event_id,
                 is_anomaly=processed_event.is_anomaly,
                 latency_ms=round(total_latency, 2))


async def main() -> None:
    logger.info("event_processor_starting")

    db_pool = await create_db_pool()
    consumer = await create_consumer()
    alert_producer = await create_alert_producer()
    redis_client = aioredis.from_url(settings.redis_url, decode_responses=True)

    # Track throughput metrics
    processed_count = 0
    last_log_time = time.monotonic()

    try:
        async for msg_batch in consumer:
            # msg_batch is a ConsumerRecord
            await process_message(
                msg_batch.value,
                db_pool,
                alert_producer,
                redis_client,
            )
            processed_count += 1

            # Commit offset after successful processing (at-least-once)
            await consumer.commit()

            # Log throughput every 60s
            now = time.monotonic()
            if now - last_log_time >= 60:
                rps = processed_count / (now - last_log_time)
                logger.info("throughput", events_per_second=round(rps, 2),
                            total_processed=processed_count)
                last_log_time = now
                processed_count = 0

    except asyncio.CancelledError:
        logger.info("consumer_shutting_down")
    finally:
        await consumer.stop()
        await alert_producer.stop()
        await redis_client.close()
        await db_pool.close()


if __name__ == "__main__":
    asyncio.run(main())
