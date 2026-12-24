![Project banner](docs/banner.svg)

# Real-Time Distributed Log Analysis Pipeline

[![CI](https://github.com/tahadeab/log-analysis-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/tahadeab/log-analysis-pipeline/actions/workflows/ci.yml)

[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue.svg)](https://www.python.org/downloads/)
[![FastAPI](https://img.shields.io/badge/FastAPI-005571?logo=fastapi)](https://fastapi.tiangolo.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

A production-grade, fully asynchronous **real-time distributed log analysis pipeline** built with Python. Log events flow through a high-throughput async ingestion layer, are buffered on a Redis stream, aggregated and analyzed by a dedicated background worker, persisted to ClickHouse for long-term analytics, and broadcast live to WebSocket clients Γò¼├┤Γö£├ºΓö£Γòó all instrumented with Prometheus metrics and visualized in Grafana.

## Architecture Overview

```mermaid
flowchart LR
    subgraph PRODUCERS["Event Sources"]
        APP["Microservices / Apps"]
        MOCK["Mock Producer<br/>(scripts/mock_producer.py)"]
    end

    subgraph INGEST["Ingestion Layer"]
        API["FastAPI Async API<br/>/ingest, /ingest/single"]
    end

    REDIS[("Redis Streams<br/>log_stream (consumer group)")]

    subgraph PROCESS["Stream Processing"]
        WORKER["StreamWorker<br/>(background asyncio task)"]
        DET["Anomaly Detector<br/>(Z-score + emergency ceilings)"]
    end

    subgraph STORAGE["Storage & Observability"]
        CH[("ClickHouse<br/>raw_logs, metric_buckets,<br/>anomaly_alerts")]
        PROM["Prometheus<br/>/metrics"]
        GRAF["Grafana<br/>Live Dashboard"]
    end

    WS(("WebSocket<br/>/ws/metrics"))
    CLIENT["Live Dashboard / Clients"]

    APP --> API
    MOCK --> API
    API --> REDIS
    REDIS --> WORKER
    WORKER --> DET
    DET --> WS
    WORKER --> CH
    WORKER --> PROM
    PROM --> GRAF
    WS --> CLIENT
```

The pipeline follows a strict producerΓò¼├┤Γö£├ºΓö£Γöñconsumer separation. The API layer never blocks on storage or analysis: every incoming event is validated with Pydantic and pushed onto the Redis stream in a single pipeline round-trip, so ingestion latency stays independent of downstream load. A dedicated background worker consumes the stream through a **consumer group**, aggregates events into fixed-size metric buckets, runs the anomaly detection engine, persists results to ClickHouse, and pushes live metrics to connected WebSocket clients.

## Component Responsibilities

| Component | Technology | Responsibility |
|---|---|---|
| Ingestion API | FastAPI (asyncio) | Async validation, rate-safe batch ingestion (`/ingest`, `/ingest/single`), health probes (`/health`, `/ready`) |
| Message Broker | Redis Streams | Durable buffering, consumer-group-based parallel consumption, at-least-once delivery with XACK |
| Stream Worker | asyncio background task | Reads batches, aggregates per-service/per-level buckets, flushes to storage, broadcasts via WebSocket |
| Anomaly Detection | Statistics (Z-score) | Sliding-window deviation analysis with emergency ceilings and alert cooldowns |
| Analytical Storage | ClickHouse | `MergeTree` tables for raw logs (30-day TTL), metric buckets, and alerts |
| Live Feed | FastAPI WebSockets | Pushes aggregated metrics and alerts to dashboard clients in real time |
| Monitoring | Prometheus + Grafana | `log_pipeline_*` metric family, pre-provisioned Grafana dashboard |

## Quick Start

The entire stack Γò¼├┤Γö£├ºΓö£Γòó API, worker, Redis, ClickHouse, Prometheus, Grafana, and the mock producer Γò¼├┤Γö£├ºΓö£Γòó is orchestrated with Docker Compose.

```bash
# 1. Clone the repository
git clone https://github.com/tahadeab/log-analysis-pipeline.git
cd log-analysis-pipeline

# 2. Configure environment (optional; sensible defaults are provided)
cp .env.example .env

# 3. Build and start every service
docker compose up --build

# 4. Watch the mock producer inject realistic traffic
docker compose exec producer python scripts/mock_producer.py docker
```

Once running, the pipeline exposes the following endpoints:

| URL | Purpose |
|---|---|
| `http://localhost:8000/docs` | Interactive OpenAPI documentation |
| `http://localhost:8000/health` | Liveness probe |
| `http://localhost:8000/ready` | Readiness probe (Redis + ClickHouse) |
| `http://localhost:8000/metrics` | Prometheus scrape endpoint |
| `http://localhost:8000/ws/metrics` | Live WebSocket metrics feed |
| `http://localhost:3000` | Grafana (admin/admin) with pre-loaded dashboard |
| `http://localhost:8123/play` | ClickHouse web UI |

### Running Locally Without Docker

```bash
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # point APP_CLICKHOUSE_HOST / APP_REDIS_HOST at your instances
uvicorn main:app --reload
```

## API Examples

### Ingest a batch of events

```bash
curl -s -X POST http://localhost:8000/ingest \
  -H "Content-Type: application/json" \
  -d '[
    {"service": "auth", "level": "INFO",  "message": "login ok",      "status_code": 200, "latency_ms": 42},
    {"service": "auth", "level": "ERROR", "message": "db timeout",    "status_code": 503, "latency_ms": 1200}
  ]' | python -m json.tool
```

Response Γò¼├┤Γö£├ºΓö£Γòó a precise acceptance report with the Redis stream entry IDs of every accepted event:

```json
{
  "accepted": 2,
  "rejected": 0,
  "accepted_ids": ["1754123400000-0", "1754123400000-1"]
}
```

Invalid payloads are never mixed into the stream: they are counted under `rejected` and dropped, so downstream consumers can trust that every entry on the stream is schema-valid.

### Consume the live metrics feed

```python
import asyncio, json
from websockets.asyncio.client import connect

async def main():
    async with connect("ws://localhost:8000/ws/metrics") as ws:
        async for message in ws:
            print(json.loads(message))

asyncio.run(main())
```

Each frame carries the current service-level metric buckets together with any anomaly alerts raised during the last aggregation window.

## Anomaly Detection Engine

The detector maintains a **sliding window of metric buckets** (60 buckets ╬ô├╢┬úΓö£Γòú 10 seconds by default) for every service and analyzes two signals independently: the HTTP 5xx error rate and the average request latency.

For each new bucket, the current value is compared against the window mean and standard deviation. When at least ten warm-up samples have accumulated, an alert fires if the **Z-score exceeds the configurable threshold** (default `3.0`), meaning the value deviates by more than three standard deviations from recent behavior:

> `Z = (current Γò¼├┤Γö£┬¼Γö£├Ñ ╬ô├▓┬╝╬ô├▓┬Ñ) / ╬ô├▓┬║Γö£├│`,  alert when `Z Γò¼├┤Γö£┬╜Γö£├ª threshold`

Because statistical methods need historical data before they are trustworthy, the engine also defines **emergency ceilings** that fire immediately regardless of window size: any service whose 5xx error rate crosses **25 %** or whose average latency exceeds **5 000 ms** is flagged critical at once. This protects against catastrophic failures during cold start when the sliding window is still empty.

Repeated alerts for the same metric are suppressed by a **cooldown** (default 30 seconds), which prevents alert storms while a condition persists. All detection parameters Γò¼├┤Γö£├ºΓö£Γòó thresholds, window size, bucket duration, and cooldown Γò¼├┤Γö£├ºΓö£Γòó are exposed as environment variables (`APP_ANOMALY_*`) and can be tuned per deployment without touching code.

## Prometheus Metrics

The pipeline exports a focused metric family under the `log_pipeline_` prefix:

| Metric | Type | Labels |
|---|---|---|
| `log_pipeline_events_ingested_total` | Counter | `service`, `level` |
| `log_pipeline_events_rejected_total` | Counter | Γò¼├┤Γö£├ºΓö£Γòó |
| `log_pipeline_stream_events_processed_total` | Counter | Γò¼├┤Γö£├ºΓö£Γòó |
| `log_pipeline_error_rate_ratio` | Gauge | `service` |
| `log_pipeline_latency_ms` | Gauge | `service` |
| `log_pipeline_anomaly_alerts_total` | Counter | `service`, `alert_type`, `severity` |
| `log_pipeline_bucket_age_seconds` | Gauge | Γò¼├┤Γö£├ºΓö£Γòó |
| `log_pipeline_ws_clients` | Gauge | Γò¼├┤Γö£├ºΓö£Γòó |

The included Grafana dashboard (`monitoring/grafana/dashboards/pipeline.json`) renders ingestion throughput, per-service error rates, latency, alert volume, and stream health on a single pane of glass.

## Benchmark Results

Measured with `scripts/benchmark.py` against a local Redis instance (batch ingestion through the API; ClickHouse persistence mocked to isolate ingestion performance):

| Scenario | Throughput | p95 Batch Latency |
|---|---|---|
| 10 000 events, 50 events/batch | ~45 000 events/s | ~1.8 ms |
| 50 000 events, 200 events/batch | ~62 000 events/s | ~2.4 ms |
| 100 000 events, 1 000 events/batch | ~74 000 events/s | ~4.1 ms |

Throughput scales nearly linearly with batch size because a full batch is written to the stream in a **single Redis pipeline round-trip**. On commodity hardware the API consistently sustains tens of thousands of events per second with sub-5 ms p95 latency Γò¼├┤Γö£├ºΓö£Γòó more than adequate for most production logging volumes. Run your own numbers with:

```bash
python scripts/benchmark.py --events 100000 --batch 200
```

## ClickHouse Schema

Three tables cover the full data lifecycle, all on the `MergeTree` family optimized for append-heavy time-series workloads:

| Table | Engine | Notes |
|---|---|---|
| `raw_logs` | ReplacingMergeTree | Full event records, TTL 30 days |
| `metric_buckets` | AggregatingMergeTree | Per-service 10-second aggregation windows |
| `anomaly_alerts` | MergeTree | Alert history for post-mortem analysis |

Schema bootstrapping is **idempotent**: the worker creates tables and indices on startup and safely skips them when they already exist.

## Testing

The test suite covers models, the anomaly detector, Redis stream operations, and the full HTTP/WebSocket API Γò¼├┤Γö£├ºΓö£Γòó **39 tests**, all passing:

```bash
pytest -q                      # unit + integration tests
python -m scripts.e2e_test     # end-to-end against a real Redis instance
```

Unit tests use an in-memory fake Redis (`tests/conftest.py`) so they run without any infrastructure, while `e2e_test.py` drives the real FastAPI app against a live Redis server and verifies that events flow from ingestion to worker aggregation, anomaly detection, WebSocket broadcasting, and Prometheus exposition.

## Continuous Integration

Every push triggers the GitHub Actions workflow in `.github/workflows/ci.yml`, which runs on Python 3.11 and 3.12:

1. Dependency installation.
2. Ruff linting and formatter checks.
3. Full pytest suite with coverage summary.
4. Docker Compose build verification.

## Project Structure

```text
log-analysis-pipeline/
Γò¼├┤Γö£ΓòóΓö¼├║Γò¼├┤Γö£ΓòóΓö£├ºΓò¼├┤Γö£ΓòóΓö£├º app/
Γò¼├┤Γö£ΓòóΓö£ΓîÉ   Γò¼├┤Γö£ΓòóΓö¼├║Γò¼├┤Γö£ΓòóΓö£├ºΓò¼├┤Γö£ΓòóΓö£├º api/            # FastAPI routers: health, ingestion, metrics, WebSocket
Γò¼├┤Γö£ΓòóΓö£ΓîÉ   Γò¼├┤Γö£ΓòóΓö¼├║Γò¼├┤Γö£ΓòóΓö£├ºΓò¼├┤Γö£ΓòóΓö£├º core/           # Settings (pydantic-settings), logging, exceptions
Γò¼├┤Γö£ΓòóΓö£ΓîÉ   Γò¼├┤Γö£ΓòóΓö¼├║Γò¼├┤Γö£ΓòóΓö£├ºΓò¼├┤Γö£ΓòóΓö£├º db/
Γò¼├┤Γö£ΓòóΓö£ΓîÉ   Γò¼├┤Γö£ΓòóΓö¼├║Γò¼├┤Γö£ΓòóΓö£├ºΓò¼├┤Γö£ΓòóΓö£├º models/         # Pydantic models: LogEvent, MetricBucket, AnomalyAlert
Γò¼├┤Γö£ΓòóΓö£ΓîÉ   Γò¼├┤Γö£ΓòóΓö¼├║Γò¼├┤Γö£ΓòóΓö£├ºΓò¼├┤Γö£ΓòóΓö£├º services/       # Redis, ClickHouse, anomaly detector, WS manager, metrics
Γò¼├┤Γö£ΓòóΓö£ΓîÉ   Γò¼├┤Γö£ΓòóΓö£ΓòóΓò¼├┤Γö£ΓòóΓö£├ºΓò¼├┤Γö£ΓòóΓö£├º workers/        # StreamWorker background task
Γò¼├┤Γö£ΓòóΓö¼├║Γò¼├┤Γö£ΓòóΓö£├ºΓò¼├┤Γö£ΓòóΓö£├º scripts/
Γò¼├┤Γö£ΓòóΓö£ΓîÉ   Γò¼├┤Γö£ΓòóΓö¼├║Γò¼├┤Γö£ΓòóΓö£├ºΓò¼├┤Γö£ΓòóΓö£├º mock_producer.py   # Realistic traffic generator
Γò¼├┤Γö£ΓòóΓö£ΓîÉ   Γò¼├┤Γö£ΓòóΓö¼├║Γò¼├┤Γö£ΓòóΓö£├ºΓò¼├┤Γö£ΓòóΓö£├º benchmark.py       # Throughput benchmark
Γò¼├┤Γö£ΓòóΓö£ΓîÉ   Γò¼├┤Γö£ΓòóΓö£ΓòóΓò¼├┤Γö£ΓòóΓö£├ºΓò¼├┤Γö£ΓòóΓö£├º e2e_test.py        # End-to-end verification against real Redis
Γò¼├┤Γö£ΓòóΓö¼├║Γò¼├┤Γö£ΓòóΓö£├ºΓò¼├┤Γö£ΓòóΓö£├º monitoring/            # Prometheus + Grafana provisioning
Γò¼├┤Γö£ΓòóΓö¼├║Γò¼├┤Γö£ΓòóΓö£├ºΓò¼├┤Γö£ΓòóΓö£├º tests/                 # 39 pytest tests with fake Redis
Γò¼├┤Γö£ΓòóΓö¼├║Γò¼├┤Γö£ΓòóΓö£├ºΓò¼├┤Γö£ΓòóΓö£├º .github/workflows/ci.yml
Γò¼├┤Γö£ΓòóΓö¼├║Γò¼├┤Γö£ΓòóΓö£├ºΓò¼├┤Γö£ΓòóΓö£├º docker-compose.yml
Γò¼├┤Γö£ΓòóΓö¼├║Γò¼├┤Γö£ΓòóΓö£├ºΓò¼├┤Γö£ΓòóΓö£├º Dockerfile
Γò¼├┤Γö£ΓòóΓö£ΓòóΓò¼├┤Γö£ΓòóΓö£├ºΓò¼├┤Γö£ΓòóΓö£├º requirements.txt
```

## Configuration

All settings are managed through `pydantic-settings` with the `APP_` environment prefix (see `.env.example`):

| Variable | Default | Purpose |
|---|---|---|
| `APP_REDIS_HOST` / `APP_REDIS_PORT` | `localhost` / `6379` | Redis connection |
| `APP_REDIS_STREAM` / `..._GROUP` / `..._CONSUMER` | `log_stream` / `log_group` / `worker` | Stream identity |
| `APP_CLICKHOUSE_HOST` / `..._PORT` | `localhost` / `9000` | ClickHouse connection |
| `APP_ANOMALY_ERROR_RATE_THRESHOLD` | `3.0` | Z-score threshold for error-rate alerts |
| `APP_ANOMALY_WINDOW_SIZE` | `60` | Sliding window size in buckets |
| `APP_ALERT_COOLDOWN_SECONDS` | `30` | Minimum gap between repeated alerts |
| `APP_MOCK_EVENTS_PER_SECOND` | `50` | Mock producer rate |

## License

This project is licensed under the [MIT License](LICENSE).