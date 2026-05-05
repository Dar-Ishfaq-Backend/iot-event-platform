"""
api/routers/analytics.py
--------------------------
REST endpoints for querying historical IoT data and aggregations.

Design choices:
  - Cursor-based pagination (not offset) for time-series data —
    offset pagination breaks on fast-changing datasets.
  - Response caching via Redis (TTL=30s) for expensive aggregation queries.
  - All DB queries use async SQLAlchemy to avoid blocking the event loop.
"""

from datetime import datetime, timezone, timedelta
from typing import Optional, List
import json

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import Integer, select, func, desc
import redis.asyncio as aioredis

from api.models.database import (
    ProcessedEventORM, AlertORM, MetricAggregationORM, get_db_session
)
from shared.config.settings import settings
from shared.schemas.events import AggregationWindow
from shared.utils.logging import get_logger

router = APIRouter(prefix="/analytics", tags=["analytics"])
logger = get_logger(__name__)


# ─────────────────────────────────────────────
# Redis cache dependency
# ─────────────────────────────────────────────

async def get_redis():
    client = aioredis.from_url(settings.redis_url, decode_responses=True)
    try:
        yield client
    finally:
        await client.close()


def _cache_key(*parts) -> str:
    return "api:cache:" + ":".join(str(p) for p in parts)


# ─────────────────────────────────────────────
# Response schemas (inline Pydantic)
# ─────────────────────────────────────────────

from pydantic import BaseModel

class DeviceEventResponse(BaseModel):
    event_id: str
    device_id: str
    device_type: str
    event_timestamp: datetime
    readings: list
    is_anomaly: bool
    processing_latency_ms: Optional[float]
    status: str

class AlertResponse(BaseModel):
    alert_id: str
    device_id: str
    device_type: str
    severity: str
    message: str
    triggered_at: datetime
    acknowledged: bool

class AggregationResponse(BaseModel):
    device_id: str
    metric: str
    window: str
    window_start: datetime
    window_end: datetime
    count: int
    mean: float
    min_val: float
    max_val: float
    std_dev: float
    p95: float
    anomaly_count: int

class DeviceSummaryResponse(BaseModel):
    device_id: str
    device_type: str
    total_events: int
    anomaly_count: int
    anomaly_rate: float
    last_seen: Optional[datetime]

class PlatformStats(BaseModel):
    total_events: int
    total_anomalies: int
    total_alerts: int
    active_devices: int
    events_last_hour: int
    anomaly_rate_percent: float


# ─────────────────────────────────────────────
# Endpoints
# ─────────────────────────────────────────────

@router.get("/events", response_model=List[DeviceEventResponse])
async def get_events(
    device_id: Optional[str] = Query(None, description="Filter by device ID"),
    device_type: Optional[str] = Query(None),
    anomaly_only: bool = Query(False, description="Return only anomalous events"),
    start_time: Optional[datetime] = Query(None),
    end_time: Optional[datetime] = Query(None),
    limit: int = Query(100, ge=1, le=1000),
    db: AsyncSession = Depends(get_db_session),
):
    """
    Query processed events with flexible filtering.
    Default time range is the last 1 hour.
    """
    if not start_time:
        start_time = datetime.now(timezone.utc) - timedelta(hours=1)
    if not end_time:
        end_time = datetime.now(timezone.utc)

    stmt = (
        select(ProcessedEventORM)
        .where(
            ProcessedEventORM.event_timestamp.between(start_time, end_time)
        )
        .order_by(desc(ProcessedEventORM.event_timestamp))
        .limit(limit)
    )

    if device_id:
        stmt = stmt.where(ProcessedEventORM.device_id == device_id)
    if device_type:
        stmt = stmt.where(ProcessedEventORM.device_type == device_type)
    if anomaly_only:
        stmt = stmt.where(ProcessedEventORM.is_anomaly == True)

    result = await db.execute(stmt)
    events = result.scalars().all()

    return [
        DeviceEventResponse(
            event_id=e.event_id,
            device_id=e.device_id,
            device_type=e.device_type,
            event_timestamp=e.event_timestamp,
            readings=e.readings if isinstance(e.readings, list) else [],
            is_anomaly=e.is_anomaly,
            processing_latency_ms=e.processing_latency_ms,
            status=e.status,
        )
        for e in events
    ]


@router.get("/alerts", response_model=List[AlertResponse])
async def get_alerts(
    device_id: Optional[str] = Query(None),
    severity: Optional[str] = Query(None, description="low|medium|high|critical"),
    unacknowledged_only: bool = Query(False),
    hours: int = Query(24, ge=1, le=168),
    limit: int = Query(50, ge=1, le=500),
    db: AsyncSession = Depends(get_db_session),
):
    """Return recent alerts, filterable by device, severity, and ack status."""
    cutoff = datetime.now(timezone.utc) - timedelta(hours=hours)

    stmt = (
        select(AlertORM)
        .where(AlertORM.triggered_at >= cutoff)
        .order_by(desc(AlertORM.triggered_at))
        .limit(limit)
    )

    if device_id:
        stmt = stmt.where(AlertORM.device_id == device_id)
    if severity:
        stmt = stmt.where(AlertORM.severity == severity)
    if unacknowledged_only:
        stmt = stmt.where(AlertORM.acknowledged == False)

    result = await db.execute(stmt)
    alerts = result.scalars().all()

    return [
        AlertResponse(
            alert_id=a.alert_id,
            device_id=a.device_id,
            device_type=a.device_type,
            severity=a.severity,
            message=a.message,
            triggered_at=a.triggered_at,
            acknowledged=a.acknowledged,
        )
        for a in alerts
    ]


@router.post("/alerts/{alert_id}/acknowledge")
async def acknowledge_alert(
    alert_id: str,
    db: AsyncSession = Depends(get_db_session),
):
    """Mark an alert as acknowledged."""
    result = await db.execute(
        select(AlertORM).where(AlertORM.alert_id == alert_id)
    )
    alert = result.scalar_one_or_none()
    if not alert:
        raise HTTPException(status_code=404, detail="Alert not found")

    alert.acknowledged = True
    alert.acknowledged_at = datetime.now(timezone.utc)
    await db.flush()
    return {"status": "acknowledged", "alert_id": alert_id}


@router.get("/aggregations", response_model=List[AggregationResponse])
async def get_aggregations(
    device_id: Optional[str] = Query(None),
    metric: Optional[str] = Query(None),
    window: AggregationWindow = Query(AggregationWindow.MINUTE_5),
    limit: int = Query(100, ge=1, le=1000),
    db: AsyncSession = Depends(get_db_session),
    redis: aioredis.Redis = Depends(get_redis),
):
    """
    Return pre-computed time-window aggregations.
    Results are cached in Redis for 30 seconds to handle dashboard polling.
    """
    cache_key = _cache_key("aggregations", device_id, metric, window.value, limit)

    # Try cache first
    cached = await redis.get(cache_key)
    if cached:
        return json.loads(cached)

    stmt = (
        select(MetricAggregationORM)
        .where(MetricAggregationORM.time_window == window.value)
        .order_by(desc(MetricAggregationORM.window_start))
        .limit(limit)
    )

    if device_id:
        stmt = stmt.where(MetricAggregationORM.device_id == device_id)
    if metric:
        stmt = stmt.where(MetricAggregationORM.metric == metric)

    result = await db.execute(stmt)
    rows = result.scalars().all()

    data = [
        AggregationResponse(
            device_id=r.device_id,
            metric=r.metric,
            window=r.time_window,
            window_start=r.window_start,
            window_end=r.window_end,
            count=r.count,
            mean=r.mean,
            min_val=r.min_val,
            max_val=r.max_val,
            std_dev=r.std_dev,
            p95=r.p95,
            anomaly_count=r.anomaly_count,
        )
        for r in rows
    ]

    # Cache for 30 seconds
    await redis.setex(cache_key, 30, json.dumps(
        [d.model_dump(mode="json") for d in data]
    ))

    return data


@router.get("/devices/summary", response_model=List[DeviceSummaryResponse])
async def get_devices_summary(
    hours: int = Query(24, ge=1, le=168),
    db: AsyncSession = Depends(get_db_session),
):
    """
    Per-device stats: event count, anomaly rate, last seen.
    Useful for fleet health monitoring.
    """
    cutoff = datetime.now(timezone.utc) - timedelta(hours=hours)

    result = await db.execute(
        select(
            ProcessedEventORM.device_id,
            ProcessedEventORM.device_type,
            func.count().label("total_events"),
            func.sum(
                func.cast(ProcessedEventORM.is_anomaly, Integer)
            ).label("anomaly_count"),
            func.max(ProcessedEventORM.event_timestamp).label("last_seen"),
        )
        .where(ProcessedEventORM.event_timestamp >= cutoff)
        .group_by(ProcessedEventORM.device_id, ProcessedEventORM.device_type)
        .order_by(desc("last_seen"))
    )
    rows = result.all()

    summaries = []
    for row in rows:
        total = row.total_events or 0
        anomalies = int(row.anomaly_count or 0)
        summaries.append(DeviceSummaryResponse(
            device_id=row.device_id,
            device_type=row.device_type,
            total_events=total,
            anomaly_count=anomalies,
            anomaly_rate=round((anomalies / total * 100) if total > 0 else 0.0, 2),
            last_seen=row.last_seen,
        ))

    return summaries


@router.get("/stats", response_model=PlatformStats)
async def get_platform_stats(
    db: AsyncSession = Depends(get_db_session),
    redis: aioredis.Redis = Depends(get_redis),
):
    """High-level platform health metrics. Cached for 10 seconds."""
    cache_key = _cache_key("platform_stats")
    cached = await redis.get(cache_key)
    if cached:
        return json.loads(cached)

    now = datetime.now(timezone.utc)
    one_hour_ago = now - timedelta(hours=1)

    total_events_result = await db.execute(
        select(func.count()).select_from(ProcessedEventORM)
    )
    total_events = total_events_result.scalar() or 0

    total_anomalies_result = await db.execute(
        select(func.count()).where(ProcessedEventORM.is_anomaly == True)
    )
    total_anomalies = total_anomalies_result.scalar() or 0

    total_alerts_result = await db.execute(
        select(func.count()).select_from(AlertORM)
    )
    total_alerts = total_alerts_result.scalar() or 0

    active_devices_result = await db.execute(
        select(func.count(func.distinct(ProcessedEventORM.device_id)))
        .where(ProcessedEventORM.event_timestamp >= one_hour_ago)
    )
    active_devices = active_devices_result.scalar() or 0

    events_last_hour_result = await db.execute(
        select(func.count())
        .where(ProcessedEventORM.event_timestamp >= one_hour_ago)
    )
    events_last_hour = events_last_hour_result.scalar() or 0

    stats = PlatformStats(
        total_events=total_events,
        total_anomalies=total_anomalies,
        total_alerts=total_alerts,
        active_devices=active_devices,
        events_last_hour=events_last_hour,
        anomaly_rate_percent=round(
            (total_anomalies / total_events * 100) if total_events > 0 else 0.0, 2
        ),
    )

    await redis.setex(cache_key, 10, stats.model_dump_json())
    return stats
