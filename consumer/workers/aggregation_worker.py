import asyncio
from datetime import datetime, timezone

import asyncpg

from shared.config.settings import settings
from shared.utils.logging import configure_logging, get_logger

configure_logging("aggregator")
logger = get_logger(__name__)

WINDOWS = {
    "1m": "1 minute",
    "5m": "5 minutes",
    "15m": "15 minutes",
    "1h": "1 hour",
}


async def create_db_pool() -> asyncpg.Pool:
    return await asyncpg.create_pool(
        dsn=settings.database_url.replace("+asyncpg", ""),
        min_size=1,
        max_size=5,
        command_timeout=30,
    )


async def compute_window(pool: asyncpg.Pool, window_name: str, interval_sql: str) -> int:
    async with pool.acquire() as conn:
        result = await conn.execute(
            f"""
            INSERT INTO metric_aggregations
                (device_id, device_type, metric, time_window, window_start, window_end,
                 count, mean, min_val, max_val, std_dev, p95, anomaly_count, computed_at)
            SELECT
                pe.device_id,
                pe.device_type,
                reading->>'metric' AS metric,
                $1 AS time_window,
                date_bin(INTERVAL '{interval_sql}', pe.event_timestamp, TIMESTAMPTZ '1970-01-01') AS window_start,
                date_bin(INTERVAL '{interval_sql}', pe.event_timestamp, TIMESTAMPTZ '1970-01-01') + INTERVAL '{interval_sql}' AS window_end,
                COUNT(*)::int AS count,
                AVG((reading->>'value')::double precision) AS mean,
                MIN((reading->>'value')::double precision) AS min_val,
                MAX((reading->>'value')::double precision) AS max_val,
                COALESCE(STDDEV_POP((reading->>'value')::double precision), 0) AS std_dev,
                percentile_cont(0.95) WITHIN GROUP (ORDER BY (reading->>'value')::double precision) AS p95,
                SUM(CASE WHEN pe.is_anomaly THEN 1 ELSE 0 END)::int AS anomaly_count,
                $2 AS computed_at
            FROM processed_events pe
            CROSS JOIN LATERAL jsonb_array_elements(pe.readings) AS reading
            WHERE pe.event_timestamp >= $2 - INTERVAL '2 hours'
            GROUP BY pe.device_id, pe.device_type, metric, window_start
            ON CONFLICT (device_id, metric, time_window, window_start) DO UPDATE SET
                count = EXCLUDED.count,
                mean = EXCLUDED.mean,
                min_val = EXCLUDED.min_val,
                max_val = EXCLUDED.max_val,
                std_dev = EXCLUDED.std_dev,
                p95 = EXCLUDED.p95,
                anomaly_count = EXCLUDED.anomaly_count,
                computed_at = EXCLUDED.computed_at
            """,
            window_name,
            datetime.now(timezone.utc),
        )
        return int(result.split()[-1])


async def main() -> None:
    logger.info("aggregation_worker_starting")
    pool = await create_db_pool()
    try:
        while True:
            for name, interval_sql in WINDOWS.items():
                rows = await compute_window(pool, name, interval_sql)
                logger.info("aggregation_window_computed", window=name, rows=rows)
            await asyncio.sleep(30)
    except asyncio.CancelledError:
        logger.info("aggregation_worker_stopping")
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
