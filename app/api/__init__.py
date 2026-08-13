"""API layer — FastAPI routers and application factory."""

from app.api.application import create_app

__all__ = ["create_app"]
