"""Log ingestion router.

The single most performance-critical surface of the pipeline: an asynchronous
endpoint that accepts large JSON batches of log events, validates them
strictly, queues valid events onto the Redis stream in a single pipeline
round-trip, and returns a precise acceptance report.
"""

from __future__ import annotations

import logging
from typing import Any

import orjson
from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import Response

from app.core.config import get_settings
from app.core.exceptions import IngestionError
from app.models.logs import LogEvent, LogEventBatch
from app.services.metrics_service import (
    EVENTS_INGESTED_TOTAL,
    EVENTS_REJECTED_TOTAL,
)
from app.services.redis_service import get_redis, produce_events

router = APIRouter(tags=["ingestion"])
logger = logging.getLogger(__name__)


MAX_BATCH_SIZE = 10_000


@router.post(
    "/ingest",
    response_model=LogEventBatch,
    status_code=201,
    summary="Ingest a batch of JSON log events",
    description=(
        "Accepts a JSON array of log events, validates each one, and queues "
        "valid events onto the Redis stream. Invalid events are counted in "
        "``rejected`` and dropped."
    ),
)
async def ingest_logs(request: Request) -> Response:
    """Asynchronously ingest a batch of JSON-formatted log events.

    Raises:
        HTTPException: 413 when the batch exceeds ``MAX_BATCH_SIZE``;
        422 when the body is not a JSON array; 400 on other payload errors.
    """
    settings = get_settings()
    body: Any = await request.json()

    if not isinstance(body, list):
        raise HTTPException(status_code=422, detail="payload must be a JSON array of log events")
    if len(body) > MAX_BATCH_SIZE:
        raise HTTPException(
            status_code=413,
            detail=f"batch exceeds the maximum size of {MAX_BATCH_SIZE} events",
        )

    accepted: list[LogEvent] = []
    rejected = 0
    for idx, item in enumerate(body):
        if not isinstance(item, dict):
            rejected += 1
            continue
        try:
            accepted.append(LogEvent(**item))
        except Exception:
            rejected += 1
            logger.debug("rejected malformed event at index %d", idx)

    if not accepted:
        EVENTS_REJECTED_TOTAL.inc(rejected)
        return Response(
            content=orjson.dumps({"accepted": 0, "rejected": rejected, "accepted_ids": []}),
            media_type="application/json",
            status_code=201,
        )

    redis_client = await get_redis(settings)
    try:
        entry_ids = await produce_events(
            redis_client,
            [event.to_stream_payload() for event in accepted],
            settings.redis_stream,
        )
    except IngestionError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc

    # Record per-service / per-level counters for Prometheus.
    for event in accepted:
        EVENTS_INGESTED_TOTAL.labels(service=event.service, level=event.level.value).inc()

    batch = LogEventBatch(accepted=len(accepted), rejected=rejected, accepted_ids=entry_ids)
    logger.info("ingested %d events (%d rejected)", batch.accepted, batch.rejected)
    return Response(
        content=orjson.dumps(batch.model_dump()),
        media_type="application/json",
        status_code=201,
    )


@router.post(
    "/ingest/single",
    response_model=LogEvent,
    status_code=201,
    summary="Ingest a single log event",
)
async def ingest_single(event: LogEvent) -> LogEvent:
    """Convenience endpoint for single-event ingestion."""
    settings = get_settings()
    redis_client = await get_redis(settings)
    try:
        await produce_events(redis_client, [event.to_stream_payload()], settings.redis_stream)
    except IngestionError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc

    EVENTS_INGESTED_TOTAL.labels(service=event.service, level=event.level.value).inc()
    return event
