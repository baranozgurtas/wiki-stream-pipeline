"""Shared configuration, loaded once from the environment.

Both the producer and the consumer import ``settings`` from here, so topic names,
the consumer group, the broker address, the Postgres connection, and tunables are
defined in exactly one place. Values come from environment variables (supplied by
docker-compose in containers) or from a local ``.env`` file when running on the
host; environment variables take precedence and a missing ``.env`` is ignored.
"""

from __future__ import annotations

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict

from .schema import SCHEMA_VERSION


class Settings(BaseSettings):
    """Pipeline configuration. Field names map to upper-case env vars."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # ---- Kafka / Redpanda ----
    kafka_bootstrap_servers: str = "redpanda:9092"
    topic_recent_changes: str = "recent-changes"
    topic_dlq: str = "recent-changes.dlq"
    consumer_group: str = "recent-changes-consumer"

    # ---- Wikipedia source ----
    wiki_sse_url: str = "https://stream.wikimedia.org/v2/stream/recentchange"

    # ---- Postgres ----
    postgres_host: str = "postgres"
    postgres_port: int = 5432
    postgres_db: str = "wikistream"
    postgres_user: str = "wikistream"
    postgres_password: str = "wikistream"

    # ---- Consumer tunables ----
    # Max messages drained per poll loop before a single write + offset commit.
    consumer_batch_size: int = 500
    consumer_poll_timeout_seconds: float = 1.0
    # Per-message processing retries (transient failures) before routing to DLQ.
    consumer_max_retries: int = 3
    consumer_retry_backoff_seconds: float = 1.0

    # ---- Producer tunables ----
    producer_flush_timeout_seconds: float = 10.0
    sse_reconnect_max_backoff_seconds: float = 30.0

    # ---- Schema ----
    schema_version: str = SCHEMA_VERSION

    @property
    def postgres_dsn(self) -> str:
        """libpq / SQLAlchemy-style connection string for the application database."""
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


@lru_cache
def get_settings() -> Settings:
    """Return the process-wide settings singleton."""
    return Settings()


settings = get_settings()
