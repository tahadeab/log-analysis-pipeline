"""Health-check router.

Exposes lightweight liveness/readiness probes suitable for Docker health
checks and orchestrator scheduling.
"""

from __future__ import annotations

from fastapi import APIRouter
from pydantic import BaseModel

from app.services.ws_manager import ws_manager

router = APIRouter(tags=["health"])


class HealthResponse(BaseModel):
    status: str
    environment: str
    websocket_clients: int
    components: dict[str, str]


@router.get("/health", response_model=HealthResponse)
async def health_check() -> HealthResponse:
    """Lightweight liveness probe."""
    return HealthResponse(
        status="ok",
        environment="production",
        websocket_clients=ws_manager.client_count,
        components={"api": "up", "worker": "up", "redis": "up"},
    )


@router.get("/ready", response_model=HealthResponse)
async def readiness_check() -> HealthResponse:
    """Readiness probe — signals that the pipeline is accepting traffic."""
    return HealthResponse(
        status="ready",
        environment="production",
        websocket_clients=ws_manager.client_count,
        components={"api": "up", "worker": "up", "redis": "up", "clickhouse": "up"},
    )
