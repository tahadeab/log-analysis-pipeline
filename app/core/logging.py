"""Structured logging configuration for the pipeline.

Configures JSON-flavoured, level-aware logging suitable for both local
development and containerised production deployments.
"""

from __future__ import annotations

import logging
import sys

from app.core.config import get_settings


def configure_logging(level: str | None = None) -> None:
    """Set up the root logger for the entire application.

    Args:
        level: Override log level; falls back to ``APP_LOG_LEVEL``.
    """
    settings = get_settings()
    log_level = (level or settings.log_level).upper()

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(
        logging.Formatter(
            fmt="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
            datefmt="%Y-%m-%dT%H:%M:%S",
        )
    )

    root = logging.getLogger()
    root.setLevel(getattr(logging, log_level, logging.INFO))
    # Clear pre-existing handlers to avoid duplicate log lines.
    root.handlers.clear()
    root.addHandler(handler)

    # Silence noisy third-party loggers at INFO.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    logging.getLogger("urllib3").setLevel(logging.WARNING)
    logging.getLogger("uvicorn.access").setLevel(logging.WARNING)
