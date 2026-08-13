"""FastAPI application factory.

Assembles routers, wires the Redis client, bootstraps the ClickHouse schema,
and starts the background stream worker through the application lifespan.
"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.health import router as health_router
from app.api.ingestion import router as ingestion_router
from app.api.metrics import router as metrics_router
from app.api.ws import router as ws_router
from app.core.config import get_settings
from app.core.logging import configure_logging
from app.services.clickhouse_service import close_clickhouse, ensure_schema
from app.services.redis_service import close_redis, get_redis
from app.workers.stream_worker import StreamWorker

logger = logging.getLogger(__name__)

_worker: StreamWorker | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):  # type: ignore[no-untyped-def]
    """Application lifecycle: startup bootstrap -> shutdown cleanup."""
    configure_logging()
    settings = get_settings()
    logger.info("starting %s (%s)", settings.app_name, settings.app_env)

    # 1. Connect to Redis and ensure the consumer group exists.
    redis_client = await get_redis(settings)
    logger.info("connected to Redis at %s", settings.redis_url)

    # 2. Bootstrap ClickHouse schema (idempotent).
    try:
        ensure_schema(settings)
    except Exception:
        logger.exception("ClickHouse schema bootstrap failed; persistence will be unavailable")

    # 3. Start the background stream processing worker.
    global _worker
    _worker = StreamWorker(settings=settings, redis_client=redis_client)
    try:
        await _worker.start()
    except Exception:
        logger.exception("stream worker failed to start")

    yield

    # --- Shutdown ------------------------------------------------------------
    logger.info("shutting down %s", settings.app_name)
    if _worker is not None:
        await _worker.stop()
    await close_redis()
    await close_clickhouse()


def create_app() -> FastAPI:
    """Build and configure the FastAPI application."""
    settings = get_settings()
    app = FastAPI(
        title="Log Analysis Pipeline API",
        description=(
            "Real-time distributed log analysis pipeline — high-throughput "
            "ingestion, stream processing, anomaly detection, and live "
            "metric broadcasting."
        ),
        version="1.0.0",
        docs_url="/docs",
        redoc_url="/redoc",
        lifespan=lifespan,
        debug=settings.debug,
    )

    app.include_router(health_router)
    app.include_router(ingestion_router)
    app.include_router(metrics_router)
    app.include_router(ws_router)

    return app


app = create_app()

__all__ = ["app", "create_app"]
