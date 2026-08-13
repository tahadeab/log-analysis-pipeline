"""Prometheus metrics endpoint router.

Serves ``/metrics`` in the Prometheus text exposition format so the bundled
Prometheus instance can scrape pipeline telemetry for Grafana dashboards.
"""

from __future__ import annotations

from fastapi import APIRouter, Response

from app.services.metrics_service import render_metrics

router = APIRouter(tags=["metrics"])


@router.get("/metrics")
async def prometheus_metrics() -> Response:
    """Expose pipeline metrics for Prometheus scraping."""
    return Response(
        content=render_metrics().decode(),
        media_type="text/plain; version=0.0.4; charset=utf-8",
    )
