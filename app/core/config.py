"""Centralized application configuration powered by pydantic-settings.

All settings are loaded from environment variables (optionally backed by a
``.env`` file placed next to this module). Every field is strictly typed and
validated on instantiation, which guarantees that the application fails fast
with a clear error message if a required configuration value is missing or
malformed instead of surfacing obscure runtime failures.
"""

from __future__ import annotations

from functools import lru_cache
from typing import Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Global application settings.

    Values are read from environment variables with the ``APP_`` prefix,
    so ``APP_REDIS_HOST`` maps to :attr:`redis_host`.
    """

    model_config = SettingsConfigDict(
        env_prefix="APP_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # -- Application -----------------------------------------------------------------
    app_name: str = "log-analysis-pipeline"
    app_env: Literal["development", "staging", "production"] = "development"
    log_level: str = "INFO"
    host: str = "0.0.0.0"
    port: int = 8000
    debug: bool = False

    # -- Redis -----------------------------------------------------------------------
    redis_host: str = "localhost"
    redis_port: int = 6379
    redis_db: int = 0
    redis_stream: str = "log_stream"
    redis_stream_group: str = "log_group"
    redis_stream_consumer: str = "worker"
    stream_batch_size: int = Field(default=50, ge=1, le=10_000)
    stream_block_ms: int = Field(default=1000, ge=50, le=30_000)

    @field_validator("redis_port", "redis_db")
    @classmethod
    def _validate_port_range(cls, value: int) -> int:
        if not 0 <= value <= 65535:
            raise ValueError("port values must be between 0 and 65535")
        return value

    # -- ClickHouse ------------------------------------------------------------------
    clickhouse_host: str = "localhost"
    clickhouse_port: int = 9000
    clickhouse_http_port: int = 8123
    clickhouse_db: str = "logs"
    clickhouse_user: str = "default"
    clickhouse_password: str = ""

    # -- Anomaly detection -----------------------------------------------------------
    anomaly_error_rate_threshold: float = Field(default=3.0, gt=0.0)
    anomaly_latency_threshold: float = Field(default=3.0, gt=0.0)
    anomaly_window_size: int = Field(default=60, ge=2)
    anomaly_bucket_seconds: int = Field(default=10, ge=1)
    alert_cooldown_seconds: int = Field(default=30, ge=1)

    # -- Mock event producer ---------------------------------------------------------
    mock_events_per_second: int = Field(default=50, ge=1, le=50_000)
    mock_error_rate: float = Field(default=0.05, ge=0.0, le=1.0)
    mock_spawn_spikes: bool = True
    mock_spawn_latency_spikes: bool = True

    @property
    def redis_url(self) -> str:
        return f"redis://{self.redis_host}:{self.redis_port}/{self.redis_db}"

    @property
    def clickhouse_dsn(self) -> str:
        if self.clickhouse_password:
            return (
                f"clickhouse://{self.clickhouse_user}:{self.clickhouse_password}"
                f"@{self.clickhouse_host}:{self.clickhouse_port}"
                f"/{self.clickhouse_db}"
            )
        return f"clickhouse://{self.clickhouse_user}@{self.clickhouse_host}:{self.clickhouse_port}/{self.clickhouse_db}"


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return a singleton, cached settings instance.

    Caching avoids re-reading ``.env`` files on every import and keeps
    configuration semantics consistent across the whole process.
    """
    return Settings()
