"""Producer entrypoint: Wikipedia SSE -> validation gate -> Redpanda.

Wires the SSE client to the pure validation gate and the Kafka producer. Valid
events go to ``recent-changes`` (keyed by domain); malformed/invalid events go to
``recent-changes.dlq`` with a producer-stage envelope. SIGTERM/SIGINT trigger a
graceful shutdown that flushes the producer so nothing buffered is lost.
"""

from __future__ import annotations

import signal
import threading

from common.config import settings
from common.dlq import envelope_to_bytes
from common.logging_setup import configure_logging, get_logger
from producer.gate import DeadLetter, Publish, classify_and_route
from common.kafka_producer import KafkaEventProducer
from producer.sse import WikiSSEClient

_STATS_EVERY = 1000


def main() -> None:
    configure_logging()
    log = get_logger("producer")

    stop = threading.Event()

    def _handle_signal(signum, _frame) -> None:
        log.info("shutdown signal received", extra={"fields": {"signal": signum}})
        stop.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    producer = KafkaEventProducer(
        settings.kafka_bootstrap_servers, logger=log, should_stop=stop.is_set
    )
    sse = WikiSSEClient(
        settings.wiki_sse_url,
        should_stop=stop.is_set,
        logger=log,
        max_backoff_seconds=settings.sse_reconnect_max_backoff_seconds,
    )

    published = 0
    dead_lettered = 0

    log.info(
        "producer starting",
        extra={
            "fields": {
                "bootstrap_servers": settings.kafka_bootstrap_servers,
                "topic": settings.topic_recent_changes,
                "dlq": settings.topic_dlq,
                "schema_version": settings.schema_version,
            }
        },
    )

    try:
        for data in sse.events():
            if stop.is_set():
                break

            decision = classify_and_route(data, schema_version=settings.schema_version)

            if isinstance(decision, Publish):
                producer.produce(
                    settings.topic_recent_changes, value=decision.value, key=decision.key
                )
                published += 1
            else:  # DeadLetter
                producer.produce(
                    settings.topic_dlq, value=envelope_to_bytes(decision.envelope)
                )
                dead_lettered += 1
                log.warning(
                    "event dead-lettered",
                    extra={"fields": {"reason": decision.envelope["error"]["reason"]}},
                )

            # Serve delivery callbacks (non-blocking).
            producer.poll(0)

            total = published + dead_lettered
            if total % _STATS_EVERY == 0:
                log.info(
                    "producer stats",
                    extra={
                        "fields": {
                            "published": published,
                            "dead_lettered": dead_lettered,
                            "delivered": producer.delivered,
                            "delivery_errors": producer.delivery_errors,
                        }
                    },
                )
    finally:
        log.info("flushing producer before exit")
        remaining = producer.flush(settings.producer_flush_timeout_seconds)
        if remaining:
            log.error(
                "messages undelivered after flush timeout",
                extra={"fields": {"remaining": remaining}},
            )
        log.info(
            "producer stopped",
            extra={
                "fields": {
                    "published": published,
                    "dead_lettered": dead_lettered,
                    "delivered": producer.delivered,
                    "delivery_errors": producer.delivery_errors,
                }
            },
        )


if __name__ == "__main__":
    main()
