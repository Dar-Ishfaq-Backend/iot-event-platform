"""
api/main.py
------------
FastAPI application entrypoint.

Startup sequence:
  1. Configure logging
  2. Initialise database schema
  3. Start Redis → WebSocket relay background task
  4. Register all routers

The app is served by Uvicorn (ASGI) with multiple worker processes
in production (gunicorn + uvicorn workers).
"""

import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from api.models.database import init_db
from api.routers import analytics
from api.routers import websocket as ws_router
from api.websocket.manager import ws_manager
from shared.config.settings import settings
from shared.utils.logging import configure_logging, get_logger

configure_logging("api")
logger = get_logger(__name__)


# ─────────────────────────────────────────────
# Lifespan (startup / shutdown)
# ─────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    Modern FastAPI lifespan context manager.
    Replaces the deprecated @app.on_event("startup") pattern.
    """
    logger.info("api_starting", env=settings.app_env)

    # Initialise DB schema (idempotent)
    try:
        await init_db()
        logger.info("database_schema_ready")
    except Exception as exc:
        logger.error("database_init_failed", error=str(exc))

    # Start WebSocket ↔ Redis relay
    ws_manager.start_background_listener()
    logger.info("ws_redis_relay_started")

    yield  # Application is running

    # Cleanup
    await ws_manager.stop()
    logger.info("api_shutdown_complete")


# ─────────────────────────────────────────────
# Application instance
# ─────────────────────────────────────────────

app = FastAPI(
    title="IoT Event Platform API",
    description="""
## Scalable Event-Driven Architecture for Real-Time IoT Data Processing

### Features
- 🔴 **Real-time streaming** via WebSocket
- 📊 **Analytics API** for time-series queries and aggregations  
- 🚨 **Alert management** with severity levels
- 📡 **Fleet monitoring** across multiple device types
- ⚡ **Sub-100ms processing latency** from device to dashboard

### Architecture
```
IoT Devices → Kafka → Consumer Workers → PostgreSQL
                              ↓
                         Redis Pub/Sub → WebSocket → Dashboard
```
    """,
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc",
    lifespan=lifespan,
)


# ─────────────────────────────────────────────
# Middleware
# ─────────────────────────────────────────────

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"] if not settings.is_production else ["https://yourdomain.com"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def request_timing_middleware(request: Request, call_next):
    """Log request duration for every HTTP call."""
    start = time.monotonic()
    response = await call_next(request)
    duration_ms = (time.monotonic() - start) * 1000
    response.headers["X-Process-Time-Ms"] = str(round(duration_ms, 2))
    logger.debug("http_request",
                 method=request.method,
                 path=request.url.path,
                 status=response.status_code,
                 duration_ms=round(duration_ms, 2))
    return response


# ─────────────────────────────────────────────
# Routes
# ─────────────────────────────────────────────

app.include_router(analytics.router, prefix="/api/v1")
app.include_router(ws_router.router)


@app.get("/health", tags=["ops"])
async def health_check():
    """Liveness probe for Kubernetes / load balancer health checks."""
    return {"status": "healthy", "service": settings.app_name, "env": settings.app_env}


@app.get("/ready", tags=["ops"])
async def readiness_check():
    """
    Readiness probe — checks that downstream dependencies are reachable.
    Returns 503 if any dependency is down.
    """
    import asyncpg
    import redis.asyncio as aioredis

    checks = {}

    # Check PostgreSQL
    try:
        conn = await asyncpg.connect(
            dsn=settings.database_url.replace("+asyncpg", ""),
            timeout=3,
        )
        await conn.execute("SELECT 1")
        await conn.close()
        checks["postgres"] = "ok"
    except Exception as exc:
        checks["postgres"] = f"error: {exc}"

    # Check Redis
    try:
        r = aioredis.from_url(settings.redis_url)
        await r.ping()
        await r.close()
        checks["redis"] = "ok"
    except Exception as exc:
        checks["redis"] = f"error: {exc}"

    all_ok = all(v == "ok" for v in checks.values())
    status_code = 200 if all_ok else 503

    return JSONResponse(
        status_code=status_code,
        content={"status": "ready" if all_ok else "degraded", "checks": checks}
    )


@app.get("/", tags=["ops"])
async def root():
    return {
        "service": "IoT Event Platform",
        "docs": "/docs",
        "health": "/health",
        "websocket": "ws://localhost:8000/ws/stream?channels=all",
    }

from fastapi.middleware.cors import CORSMiddleware

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)