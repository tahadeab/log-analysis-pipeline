"""End-to-end integration test against a real Redis instance.

Verifies the complete ingestion -> stream -> worker -> analytics path without
requiring ClickHouse (persistence is mocked). Drives the real FastAPI server
over HTTP and WebSocket, seeds the stream through the ingestion endpoint,
runs the StreamWorker against live Redis, and asserts that events flow
through the pipeline correctly and alerts are raised under injected spikes.
"""

from __future__ import annotations

import asyncio
import sys
from unittest.mock import patch

import redis.asyncio as aioredis
from fastapi.testclient import TestClient

from app.api.application import app
from app.models.logs import MetricBucket


async def run_e2e() -> int:
    redis_client = aioredis.Redis.from_url("redis://localhost:6379/0", decode_responses=True)

    # Bind the application lifespan to the same live Redis client so the
    # worker started by the app reads from the stream the endpoint writes to.
    with (
        TestClient(app, base_url="http://testserver") as client,
        patch("app.api.application.get_redis", return_value=redis_client),
        patch("app.workers.stream_worker.get_redis", return_value=redis_client),
        patch("app.workers.stream_worker.insert_raw_logs", return_value=2),
        patch("app.workers.stream_worker.insert_metric_buckets", return_value=1),
        patch("app.workers.stream_worker.insert_alerts", return_value=0),
    ):
        http = client
        resp = http.get("/health")
        assert resp.status_code == 200, f"health failed: {resp.status_code}"
        from app.api.application import _worker

        # 2. Ingest a mixed batch through the real endpoint.
        batch = [
            {
                "service": "e2e-svc",
                "level": "INFO",
                "message": "ok",
                "status_code": 200,
                "latency_ms": 30,
            },
            {
                "service": "e2e-svc",
                "level": "ERROR",
                "message": "boom",
                "status_code": 503,
                "latency_ms": 450,
            },
            {"not": "valid"},
        ]
        resp = http.post("/ingest", json=batch)
        assert resp.status_code == 201
        data = resp.json()
        assert data["accepted"] == 2, data
        assert data["rejected"] == 1, data
        print("[PASS] ingestion endpoint (batch validation + stream queueing)")

        # 3. Verify entries actually landed on the Redis stream.
        length = await redis_client.xlen("log_stream")
        assert length >= 2, f"stream length too small: {length}"
        print(f"[PASS] entries present on Redis stream (xlen={length})")

        # 4. Let the lifespan worker consume the seeded events (with flush).
        await asyncio.sleep(3.0)
        worker = _worker
        assert worker is not None, "lifespan worker never started"
        assert worker.total_events >= 2, f"worker saw {worker.total_events} events"
        assert worker.total_errors >= 1, f"worker saw {worker.total_errors} errors"
        print("[PASS] stream worker consumed and aggregated live events")

        # 5. Anomaly detector raises under an injected 50% error-rate spike.
        worker.detector.reset()
        from datetime import UTC, datetime

        bucket = MetricBucket(
            bucket_start=datetime.now(UTC),
            bucket_seconds=10,
            event_count=100,
            error_count=50,
            error_rate=0.5,
        )
        alerts = worker.detector.observe(bucket)
        assert alerts and alerts[0].alert_type == "error_rate_spike", alerts
        print("[PASS] anomaly detector flags error-rate spike (Z-score / emergency ceiling)")

        # 6. WebSocket feed responds to keep-alive.
        with client.websocket_connect("/ws/metrics") as ws:
            ws.send_text("ping")
            assert ws.receive_text() == "pong"
        print("[PASS] websocket feed keep-alive")

        # 7. Prometheus endpoint exposes pipeline metrics.
        resp = http.get("/metrics")
        assert "log_pipeline_events_ingested_total" in resp.text
        print("[PASS] prometheus /metrics endpoint")

        await worker.stop()
        await redis_client.aclose()

    print("\nAll end-to-end checks PASSED.")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(run_e2e()))
