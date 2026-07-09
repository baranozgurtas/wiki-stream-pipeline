"""Consumer entrypoint: Redpanda -> Postgres.

This is the correctness crux of the pipeline. Delivery is at-least-once, made
effectively-once at rest by the idempotent sink.

Per-batch ordering (never reordered)::

    1. read up to N messages
    2. parse; deterministic parse failures are dead-lettered immediately
    3. write the good records to Postgres in ONE transaction, and commit it
    4. flush the DLQ producer so all dead letters are durable
    5. ONLY THEN commit the batch's offsets (computed as max(offset)+1 per partition)

Crash-safety invariant: offsets are committed strictly after the Postgres
transaction is durable and the dead letters are flushed. If the process crashes
between the write and the commit, the whole batch is re-read on restart; the
upserts are ON CONFLICT (event_id) DO NOTHING, so they no-op, and re-produced dead
letters are deduplicated downstream by dedup_key. Nothing is lost or duplicated at
rest. The same property makes rebalances safe: a partition revoked mid-batch was
never committed, so its new owner re-reads and idempotency absorbs the overlap.

Failure taxonomy: transient DB errors (connection/operational) are retried and
never dead-lettered; permanent, record-specific errors (overflow, constraint
violation) are isolated per-record and dead-lettered as processing_failed. If the
database stays down past the retry budget, the consumer stalls (logs CRITICAL and
exits WITHOUT committing) so the batch is safely re-read on restart.
"""

from __future__ import annotations

import signal
import threading
import time
from typing import Sequence

from confluent_kafka import Consumer, KafkaError, Message, TopicPartition

from common.config import settings
from common.dlq import REASON_PROCESSING_FAILED, envelope_to_bytes
from common.kafka_producer import KafkaEventProducer
from common.logging_setup import configure_logging, get_logger
from consumer.processor import ParseFailure, build_consumer_dlq_envelope, parse_message
from consumer.sink import PermanentError, PostgresSink, TransientError

_STATS_INTERVAL_SECONDS = 15.0
_DLQ_FLUSH_TIMEOUT_SECONDS = 10.0


class _Stall(Exception):
    """Raised when the database is persistently unavailable; triggers safe exit."""


def _interruptible_sleep(seconds: float, stop: threading.Event) -> None:
    slept = 0.0
    while slept < seconds and not stop.is_set():
        step = min(0.25, seconds - slept)
        time.sleep(step)
        slept += step


def _commit_offsets(consumer: Consumer, msgs: Sequence[Message]) -> None:
    """Commit max(offset)+1 per partition, synchronously, AFTER durable write."""
    highest: dict[tuple[str, int], int] = {}
    for m in msgs:
        key = (m.topic(), m.partition())
        highest[key] = max(highest.get(key, -1), m.offset())
    offsets = [TopicPartition(t, p, off + 1) for (t, p), off in highest.items()]
    consumer.commit(offsets=offsets, asynchronous=False)


class BatchOutcome:
    __slots__ = ("persisted", "dead_lettered")

    def __init__(self, persisted: int, dead_lettered: int) -> None:
        self.persisted = persisted
        self.dead_lettered = dead_lettered


def _write_batch_with_retries(
    sink: PostgresSink,
    records: list,
    record_msgs: list,
    dlq: KafkaEventProducer,
    log,
    stop: threading.Event,
) -> int:
    """Persist records; return the number dead-lettered (poison rows).

    Fast path: the whole batch in one transaction. On a permanent error the batch
    holds a poison row, so fall back to per-record writes to isolate it. Transient
    errors are retried; if exhausted, raise _Stall.
    """
    max_retries = settings.consumer_max_retries
    backoff = settings.consumer_retry_backoff_seconds

    # Fast path: single-transaction batch upsert, retrying transient failures.
    attempt = 0
    while True:
        try:
            sink.upsert_batch(records)
            return 0
        except TransientError as exc:
            attempt += 1
            if attempt > max_retries or stop.is_set():
                raise _Stall(f"batch upsert failed transiently: {exc}")
            log.warning(
                "transient DB error on batch; retrying",
                extra={"fields": {"attempt": attempt, "error": str(exc)}},
            )
            _interruptible_sleep(backoff * attempt, stop)
        except PermanentError:
            break  # poison row in the batch -> isolate per-record below

    # Isolation path: write each record in its own transaction.
    dead = 0
    for record, msg in zip(records, record_msgs):
        attempt = 0
        while True:
            try:
                sink.upsert_one(record)
                break
            except TransientError as exc:
                attempt += 1
                if attempt > max_retries or stop.is_set():
                    raise _Stall(f"per-record upsert failed transiently: {exc}")
                _interruptible_sleep(backoff * attempt, stop)
            except PermanentError as exc:
                envelope = build_consumer_dlq_envelope(
                    raw=msg.value().decode("utf-8", errors="replace"),
                    reason=REASON_PROCESSING_FAILED,
                    detail=str(exc),
                    source_topic=msg.topic(),
                    partition=msg.partition(),
                    offset=msg.offset(),
                    schema_version=settings.schema_version,
                    retry_count=attempt,
                )
                dlq.produce(settings.topic_dlq, value=envelope_to_bytes(envelope))
                dead += 1
                log.warning(
                    "record dead-lettered (processing_failed)",
                    extra={"fields": {"partition": msg.partition(), "offset": msg.offset()}},
                )
                break
    return dead


def _handle_batch(
    msgs: Sequence[Message],
    sink: PostgresSink,
    dlq: KafkaEventProducer,
    log,
    stop: threading.Event,
) -> BatchOutcome:
    """Parse, persist, and dead-letter one batch. Does NOT commit offsets."""
    records: list = []
    record_msgs: list = []
    dead = 0

    # 2) parse; deterministic parse failures -> immediate consumer-stage DLQ.
    for msg in msgs:
        result = parse_message(msg.value())
        if isinstance(result, ParseFailure):
            envelope = build_consumer_dlq_envelope(
                raw=msg.value().decode("utf-8", errors="replace"),
                reason=result.reason,
                detail=result.detail,
                source_topic=msg.topic(),
                partition=msg.partition(),
                offset=msg.offset(),
                schema_version=settings.schema_version,
            )
            dlq.produce(settings.topic_dlq, value=envelope_to_bytes(envelope))
            dead += 1
            log.warning(
                "message dead-lettered on parse",
                extra={"fields": {"reason": result.reason, "offset": msg.offset()}},
            )
        else:
            records.append(result)
            record_msgs.append(msg)

    # 3) write good records (single transaction; per-record isolation on poison).
    if records:
        dead += _write_batch_with_retries(sink, records, record_msgs, dlq, log, stop)

    # 4) flush the DLQ so dead letters are durable BEFORE the caller commits offsets.
    remaining = dlq.flush(_DLQ_FLUSH_TIMEOUT_SECONDS)
    if remaining:
        # Dead letters not durable -> do not advance offsets; re-read on restart.
        raise _Stall(f"DLQ flush incomplete: {remaining} messages undelivered")

    return BatchOutcome(persisted=len(records) - dead + 0, dead_lettered=dead)


def _log_stats_and_lag(consumer: Consumer, log, processed: int, dead: int) -> None:
    total_lag = 0
    assigned = consumer.assignment()
    for tp in assigned:
        try:
            _low, high = consumer.get_watermark_offsets(tp, timeout=2.0, cached=False)
            pos = consumer.position([tp])[0].offset
            if high is not None and pos is not None and pos >= 0:
                total_lag += max(0, high - pos)
        except Exception:
            continue
    log.info(
        "consumer stats",
        extra={
            "fields": {
                "processed": processed,
                "dead_lettered": dead,
                "consumer_lag": total_lag,
                "assigned_partitions": len(assigned),
            }
        },
    )


def main() -> None:
    configure_logging()
    log = get_logger("consumer")

    stop = threading.Event()

    def _handle_signal(signum, _frame) -> None:
        log.info("shutdown signal received", extra={"fields": {"signal": signum}})
        stop.set()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    sink = PostgresSink(settings.postgres_dsn, log)
    sink.connect()
    dlq = KafkaEventProducer(
        settings.kafka_bootstrap_servers,
        logger=log,
        should_stop=stop.is_set,
        client_id="wiki-dlq-producer",
    )
    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": settings.consumer_group,
            "enable.auto.commit": False,        # manual commit -- the crux
            "enable.auto.offset.store": False,  # we commit exactly the offsets we persist
            "auto.offset.reset": "earliest",
            "partition.assignment.strategy": "cooperative-sticky",
        }
    )

    def on_assign(c: Consumer, partitions) -> None:
        log.info(
            "partitions assigned",
            extra={"fields": {"partitions": [f"{p.topic}[{p.partition}]" for p in partitions]}},
        )
        c.incremental_assign(partitions)

    def on_revoke(c: Consumer, partitions) -> None:
        # Do not commit a partial batch here: uncommitted in-flight work is safely
        # re-read by the new owner and absorbed by the idempotent upsert.
        log.info(
            "partitions revoked; in-flight uncommitted work will be re-read (idempotent)",
            extra={"fields": {"partitions": [f"{p.topic}[{p.partition}]" for p in partitions]}},
        )
        c.incremental_unassign(partitions)

    consumer.subscribe([settings.topic_recent_changes], on_assign=on_assign, on_revoke=on_revoke)

    processed = 0
    dead = 0
    last_stats = time.monotonic()

    log.info(
        "consumer starting",
        extra={
            "fields": {
                "group_id": settings.consumer_group,
                "topic": settings.topic_recent_changes,
                "batch_size": settings.consumer_batch_size,
            }
        },
    )

    try:
        while not stop.is_set():
            msgs = consumer.consume(
                num_messages=settings.consumer_batch_size,
                timeout=settings.consumer_poll_timeout_seconds,
            )

            # Separate real payloads from Kafka error frames.
            good: list[Message] = []
            for m in msgs:
                err = m.error()
                if err is None:
                    good.append(m)
                elif err.code() == KafkaError._PARTITION_EOF:
                    continue
                else:
                    log.error("consume error frame", extra={"fields": {"error": str(err)}})

            if good:
                outcome = _handle_batch(good, sink, dlq, log, stop)  # write + flush DLQ
                _commit_offsets(consumer, good)                      # 5) commit AFTER durable
                processed += outcome.persisted
                dead += outcome.dead_lettered

            now = time.monotonic()
            if now - last_stats >= _STATS_INTERVAL_SECONDS:
                _log_stats_and_lag(consumer, log, processed, dead)
                last_stats = now

    except _Stall as exc:
        log.critical(
            "processing stalled; exiting WITHOUT committing for safe re-read",
            extra={"fields": {"reason": str(exc)}},
        )
    finally:
        # Graceful shutdown: the current batch (if any) has already been committed
        # above; leave the group cleanly and flush any residual dead letters.
        log.info("shutting down consumer")
        try:
            consumer.close()
        except Exception as exc:
            log.warning("error closing consumer", extra={"fields": {"error": str(exc)}})
        dlq.flush(_DLQ_FLUSH_TIMEOUT_SECONDS)
        sink.close()
        log.info(
            "consumer stopped",
            extra={"fields": {"processed": processed, "dead_lettered": dead}},
        )


if __name__ == "__main__":
    main()
