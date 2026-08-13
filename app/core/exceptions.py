"""Domain-specific exceptions for the pipeline.

Provides a small hierarchy of typed exceptions so each layer (ingestion,
streaming, storage, analytics) can signal failures precisely and the API
layer can translate them into meaningful HTTP responses.
"""

from __future__ import annotations


class PipelineError(Exception):
    """Base exception for all pipeline failures."""


class IngestionError(PipelineError):
    """Raised when a log payload cannot be accepted or queued."""


class StreamError(PipelineError):
    """Raised when Redis Streams operations fail."""


class StorageError(PipelineError):
    """Raised when ClickHouse operations fail."""


class ConfigurationError(PipelineError):
    """Raised when required configuration is missing or invalid."""
