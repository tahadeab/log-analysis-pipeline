"""Mock high-throughput log event producer.

Generates realistic log traffic that exercises every corner of the pipeline:

* normal ``INFO``/``DEBUG`` request logs across several microservices,
* occasional ``WARNING``/``ERROR`` entries,
* a configurable baseline rate of HTTP 5xx errors,
* periodic **error-rate spikes** (simulating a failing deployment), and
* periodic **latency spikes** (simulating a saturated downstream service).

The producer posts events directly to the ingestion endpoint in batches,
which mirrors how upstream services would feed the pipeline.

Usage::

    python -m scripts.mock_producer
    APP_MOCK_EVENTS_PER_SECOND=200 python -m scripts.mock_producer
"""

from __future__ import annotations

import asyncio
import logging
import math
import random
import sys
from datetime import UTC, datetime

import httpx

from app.core.config import get_settings

logger = logging.getLogger("mock-producer")

SERVICES = [
    "api-gateway",
    "auth-service",
    "payment-service",
    "search-service",
    "notification-service",
]
METHODS = ["GET", "POST", "PUT", "DELETE"]
PATHS = ["/api/v1/users", "/api/v1/orders", "/api/v1/payments", "/api/v1/search", "/api/v1/health"]
NORMAL_MESSAGES = [
    "request processed successfully",
    "cache hit for resource",
    "authenticated user session",
    "response sent to client",
    "background task enqueued",
]
ERROR_MESSAGES = [
    "upstream timeout after 30s",
    "database connection pool exhausted",
    "null pointer in request handler",
    "circuit breaker open for downstream",
    "out of memory in worker thread",
]


def generate_event() -> dict:
    """Build a single realistic log event."""
    settings = get_settings()
    service = random.choice(SERVICES)
    now = datetime.now(UTC)

    spike_mode = False
    if settings.mock_spawn_spikes and random.random() < 0.012:
        spike_mode = True  # ~1.2% of events fall inside an error burst

    if spike_mode:
        status = random.choice([500, 502, 503, 503, 503])
        level = "ERROR"
        message = random.choice(ERROR_MESSAGES)
    elif random.random() < settings.mock_error_rate:
        status = random.choice([500, 502, 503])
        level = "ERROR"
        message = random.choice(ERROR_MESSAGES)
    elif random.random() < 0.05:
        status = random.choice([400, 401, 403, 404])
        level = "WARNING"
        message = "client error received"
    else:
        status = random.choice([200, 200, 200, 201, 204])
        level = random.choice(["INFO", "INFO", "INFO", "DEBUG"])
        message = random.choice(NORMAL_MESSAGES)

    # Latency model: mostly fast, occasionally slow, huge during latency spikes.
    base_latency = random.lognormvariate(mu=math.log(45), sigma=0.8)
    if settings.mock_spawn_latency_spikes and random.random() < 0.008:
        latency = base_latency * random.uniform(40.0, 120.0)
    else:
        latency = base_latency

    return {
        "timestamp": now.isoformat(timespec="milliseconds") + "Z",
        "service": service,
        "level": level,
        "message": message,
        "status_code": status,
        "latency_ms": round(latency, 2),
        "method": random.choice(METHODS),
        "path": random.choice(PATHS),
        "host": f"{service}-{random.randint(1, 8)}",
    }


async def run_producer() -> None:
    """Post batches of generated events to the ingestion endpoint forever."""
    settings = get_settings()
    base_url = (
        f"http://api:{settings.port}"
        if len(sys.argv) > 1 and sys.argv[1] == "docker"
        else "http://localhost:8000"
    )
    interval = 1.0 / settings.mock_events_per_second
    batch_size = max(1, settings.mock_events_per_second // 10)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-8s | mock-producer | %(message)s",
    )
    logger.info(
        "starting mock producer: %.1f events/s against %s/ingest",
        settings.mock_events_per_second,
        base_url,
    )

    async with httpx.AsyncClient(timeout=30.0) as client:
        sent = 0
        while True:
            batch = [generate_event() for _ in range(batch_size)]
            try:
                response = await client.post(f"{base_url}/ingest", json=batch)
                if response.status_code == 201:
                    data = response.json()
                    sent += data.get("accepted", 0)
                else:
                    logger.warning(
                        "ingest returned %d: %s", response.status_code, response.text[:200]
                    )
            except httpx.HTTPError as exc:
                logger.warning("ingest request failed: %s", exc)
                await asyncio.sleep(1.0)
                continue

            # Report progress every ~5000 events.
            if sent > 0 and sent % 5000 < batch_size:
                logger.info("produced %d events total", sent)

            await asyncio.sleep(interval * batch_size)


if __name__ == "__main__":
    asyncio.run(run_producer())
