"""Thin wrapper around the confluent-kafka Producer.

Encapsulates the durability configuration, backpressure-aware ``produce``,
delivery-report accounting, and a ``flush`` used on graceful shutdown so no
buffered message is lost when the container stops.
"""

from __future__ import annotations

import logging
from typing import Callable, Optional

from confluent_kafka import KafkaError, Message, Producer


class KafkaEventProducer:
    """Durable, idempotent producer with delivery reporting and backpressure handling."""

    def __init__(
        self,
        bootstrap_servers: str,
        *,
        logger: logging.Logger,
        should_stop: Callable[[], bool],
        client_id: str = "wiki-sse-producer",
    ) -> None:
        self._log = logger
        self._should_stop = should_stop
        # acks=all + enable.idempotence: the idempotent producer dedupes retries
        # within a producer session (a broker-acked-but-ack-lost message is not
        # written twice). Idempotence also implies acks=all, retries>0, and
        # max.in.flight<=5; acks is set explicitly for clarity.
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "client.id": client_id,
                "acks": "all",
                "enable.idempotence": True,
                "linger.ms": 50,            # small batching window for throughput
                "compression.type": "lz4",  # bundled with librdkafka; cheap, fast
            }
        )
        self.delivered = 0
        self.delivery_errors = 0

    def _on_delivery(self, err: Optional[KafkaError], msg: Message) -> None:
        if err is not None:
            self.delivery_errors += 1
            self._log.error(
                "delivery failed",
                extra={"fields": {"topic": msg.topic(), "error": str(err)}},
            )
        else:
            self.delivered += 1

    def produce(self, topic: str, value: bytes | str, key: Optional[str] = None) -> None:
        """Enqueue a message, handling local-queue backpressure.

        ``produce`` is asynchronous; a full local queue raises ``BufferError``. We
        then serve delivery callbacks (which frees queue space) and retry -- this
        is the producer-side backpressure path.
        """
        payload = value.encode("utf-8") if isinstance(value, str) else value
        key_bytes = key.encode("utf-8") if isinstance(key, str) else key
        while True:
            try:
                self._producer.produce(
                    topic, value=payload, key=key_bytes, on_delivery=self._on_delivery
                )
                return
            except BufferError:
                # Local queue full: drain delivery reports, then retry.
                self._producer.poll(0.5)
                if self._should_stop():
                    raise

    def poll(self, timeout: float = 0.0) -> None:
        """Serve delivery callbacks for already-produced messages."""
        self._producer.poll(timeout)

    def flush(self, timeout: float) -> int:
        """Block until all messages are delivered or ``timeout`` elapses.

        Returns the number of messages still undelivered (0 means fully drained).
        """
        return self._producer.flush(timeout)
