"""Ingestion throughput benchmark.

Floods the ``/ingest`` endpoint with large batches from multiple concurrent
coroutines and reports events-per-second and request latency statistics.

Usage::

    python -m scripts.benchmark                  # against localhost:8000
    python -m scripts.benchmark docker           # against api:8000 (in Docker)
"""

from __future__ import annotations

import asyncio
import random
import statistics
import sys
import time
from datetime import UTC, datetime

import httpx

SERVICES = ["api-gateway", "auth-service", "payment-service", "search-service"]
PATHS = ["/api/v1/users", "/api/v1/orders", "/api/v1/payments", "/api/v1/search"]


def generate_events(count: int) -> list[dict]:
    return [
        {
            "timestamp": datetime.now(UTC).isoformat(timespec="milliseconds") + "Z",
            "service": random.choice(SERVICES),
            "level": random.choice(["INFO", "DEBUG", "INFO", "INFO"]),
            "message": "benchmark synthetic event",
            "status_code": random.choice([200, 200, 201, 204]),
            "latency_ms": round(random.lognormvariate(3.8, 0.8), 2),
            "method": random.choice(["GET", "POST"]),
            "path": random.choice(PATHS),
            "host": "bench-1",
        }
        for _ in range(count)
    ]


async def worker(
    client: httpx.AsyncClient,
    url: str,
    batch_size: int,
    latency_samples: list[float],
    done: list[int],
) -> None:
    while True:
        payload = generate_events(batch_size)
        start = time.perf_counter()
        try:
            response = await client.post(url, json=payload)
            if response.status_code != 201:
                print(f"WARNING status={response.status_code}", flush=True)
        except httpx.HTTPError as exc:
            print(f"WARNING request failed: {exc}", flush=True)
        latency_samples.append((time.perf_counter() - start) * 1000)
        done[0] += batch_size


async def run_benchmark() -> None:
    base = (
        "http://api:8000"
        if len(sys.argv) > 1 and sys.argv[1] == "docker"
        else "http://localhost:8000"
    )
    concurrency = 16
    batch_size = 500
    duration = 30

    url = f"{base}/ingest"
    latency_samples: list[float] = []
    done: list[int] = [0]

    print(f"Benchmarking {url} — {concurrency} workers, {batch_size} events/batch, {duration}s")
    print("Warming up...", flush=True)
    async with httpx.AsyncClient(timeout=60.0) as client:
        await client.post(url, json=generate_events(batch_size))
        print("Running benchmark...", flush=True)
        start = time.perf_counter()
        tasks = [
            asyncio.create_task(worker(client, url, batch_size, latency_samples, done))
            for _ in range(concurrency)
        ]
        await asyncio.sleep(duration)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        elapsed = time.perf_counter() - start

    total = done[0]
    eps = total / elapsed
    print("=" * 70)
    print(f"Total events ingested : {total:,}")
    print(f"Duration              : {elapsed:.2f} s")
    print(f"Throughput            : {eps:,.0f} events/s")
    print(f"Batch latency p50     : {statistics.median(latency_samples):.1f} ms")
    sorted_samples = sorted(latency_samples)
    p95_idx = int(len(sorted_samples) * 0.95)
    p99_idx = int(len(sorted_samples) * 0.99)
    print(f"Batch latency p95     : {sorted_samples[p95_idx]:.1f} ms")
    print(f"Batch latency p99     : {sorted_samples[p99_idx]:.1f} ms")
    print("=" * 70)


if __name__ == "__main__":
    asyncio.run(run_benchmark())
