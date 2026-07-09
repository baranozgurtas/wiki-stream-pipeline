"""Dagster resources: database and Kafka access for the batch assets.

Configured from environment variables so the same code runs in any deployment. The
Postgres resource points at the application database (recent_changes + rollups); the
Kafka resource provides a consumer for draining the DLQ topic.
"""

from __future__ import annotations

import psycopg2
from confluent_kafka import Consumer
from dagster import ConfigurableResource


class PostgresResource(ConfigurableResource):
    """Application-database connection factory (psycopg2)."""

    host: str
    database: str
    user: str
    password: str
    port: int = 5432

    def get_connection(self):
        return psycopg2.connect(
            host=self.host,
            port=self.port,
            dbname=self.database,
            user=self.user,
            password=self.password,
        )


class KafkaResource(ConfigurableResource):
    """Kafka consumer factory for the DLQ loader.

    A dedicated consumer group tracks how far the loader has drained the DLQ topic,
    independently of the main pipeline consumer.
    """

    bootstrap_servers: str
    dlq_topic: str
    loader_group: str = "dlq-loader"

    def make_consumer(self) -> Consumer:
        return Consumer(
            {
                "bootstrap.servers": self.bootstrap_servers,
                "group.id": self.loader_group,
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
            }
        )
