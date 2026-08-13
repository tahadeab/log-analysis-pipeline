"""Integration tests for the FastAPI surface (ingestion, health, metrics, WS)."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock, patch

import pytest
from fastapi.testclient import TestClient

from app.api.application import app
from app.services.redis_service import produce_events

if TYPE_CHECKING:
    from tests.conftest import FakeRedis


@pytest.fixture()
def client(fake_redis: FakeRedis) -> TestClient:
    return TestClient(app, raise_server_exceptions=True)


# ---------------------------------------------------------------------------
# Health
# ---------------------------------------------------------------------------


def test_health_endpoint(client: TestClient) -> None:
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"


def test_readiness_endpoint(client: TestClient) -> None:
    response = client.get("/ready")
    assert response.status_code == 200
    assert response.json()["status"] == "ready"


# ---------------------------------------------------------------------------
# Ingestion
# ---------------------------------------------------------------------------


def test_ingest_single_valid_event(client: TestClient) -> None:
    response = client.post(
        "/ingest/single",
        json={
            "service": "auth-service",
            "level": "INFO",
            "message": "user logged in",
            "status_code": 200,
            "latency_ms": 33.5,
            "method": "POST",
            "path": "/api/v1/login",
        },
    )
    assert response.status_code == 201
    data = response.json()
    assert data["service"] == "auth-service"


def test_ingest_batch_mixed_validity(client: TestClient) -> None:
    payload = [
        {"service": "svc", "level": "INFO", "message": "ok", "status_code": 200},
        {"service": "svc", "level": "INFO", "message": "also ok", "status_code": 201},
        {"not": "a valid log event"},  # missing required fields
        "literally a string",  # not a dict
    ]
    response = client.post("/ingest", json=payload)
    assert response.status_code == 201
    data = response.json()
    assert data["accepted"] == 2
    assert data["rejected"] == 2
    assert len(data["accepted_ids"]) == 2


def test_ingest_rejects_non_array(client: TestClient) -> None:
    response = client.post("/ingest", json={"service": "svc"})
    assert response.status_code == 422


def test_ingest_batch_too_large(client: TestClient) -> None:
    response = client.post("/ingest", json=[{"service": "s", "message": "m"}] * 10001)
    assert response.status_code == 413


def test_ingest_all_invalid_returns_201_with_zero_accepted(client: TestClient) -> None:
    response = client.post("/ingest", json=[{"bad": True}])
    assert response.status_code == 201
    data = response.json()
    assert data["accepted"] == 0
    assert data["rejected"] == 1


def test_ingest_single_invalid_event(client: TestClient) -> None:
    response = client.post("/ingest/single", json={"missing": "service"})
    assert response.status_code == 422


# ---------------------------------------------------------------------------
# Metrics
# ---------------------------------------------------------------------------


def test_prometheus_metrics_endpoint(client: TestClient) -> None:
    response = client.get("/metrics")
    assert response.status_code == 200
    assert "log_pipeline_events_ingested_total" in response.text


# ---------------------------------------------------------------------------
# WebSocket
# ---------------------------------------------------------------------------


def test_websocket_feed_works(client: TestClient) -> None:
    with client.websocket_connect("/ws/metrics") as ws:
        ws.send_text("ping")
        data = ws.receive_text()
        assert data == "pong"


# ---------------------------------------------------------------------------
# Worker integration (using the fake Redis)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio()
async def test_worker_consumes_produced_events(fake_redis: FakeRedis) -> None:
    """End-to-end: produce events via the service, worker must process them."""
    from app.workers.stream_worker import StreamWorker

    # Seed the fake stream with events (mimicking the ingestion endpoint).
    await produce_events(
        fake_redis,
        [
            {
                "service": "pay",
                "level": "ERROR",
                "message": "timeout",
                "status_code": "503",
                "latency_ms": "300",
            },
            {
                "service": "pay",
                "level": "INFO",
                "message": "ok",
                "status_code": "200",
                "latency_ms": "40",
            },
        ],
        "log_stream",
    )

    worker = StreamWorker(redis_client=fake_redis)  # type: ignore[arg-type]
    # Patch persistence helpers that were monkeypatched at module level for tests.
    with (
        patch("app.workers.stream_worker.insert_raw_logs", return_value=2),
        patch("app.workers.stream_worker.insert_metric_buckets", return_value=1),
        patch("app.workers.stream_worker.insert_alerts", return_value=0),
        patch("app.workers.stream_worker.get_redis", new=AsyncMock(return_value=fake_redis)),
    ):
        task = asyncio.create_task(worker.start())
        # Give the worker a couple of consume cycles.
        await asyncio.sleep(0.4)
        await worker.stop()
        task.cancel()

    assert worker.total_events == 2
    assert worker.total_errors == 1
