"""Dagster assets for the batch layer.

Boundary (important): Dagster ONLY reads the landed ``recent_changes`` table and
writes the rollup / dead-letter tables. It never runs the producer or the consumer
-- those are always-on services outside Dagster. ``recent_changes`` is therefore
modelled as an *external* asset that Dagster depends on but does not materialize.
"""


import json

from confluent_kafka import KafkaError
from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetSpec,
    MaterializeResult,
    MetadataValue,
    asset,
)

from dagster_pipeline import sql
from dagster_pipeline.resources import KafkaResource, PostgresResource

RECENT_CHANGES_KEY = AssetKey("recent_changes")

# External source: written by the streaming consumer, read-only for Dagster.
recent_changes = AssetSpec(
    key=RECENT_CHANGES_KEY,
    description=(
        "Landing table of validated recent-changes events. Populated by the "
        "always-on streaming consumer OUTSIDE Dagster; Dagster only reads it and "
        "never runs the producer or consumer."
    ),
    metadata={"dagster_role": "read-only external source"},
    group_name="streaming_source",
)


@asset(
    deps=[RECENT_CHANGES_KEY],
    group_name="rollups",
    description="Per-domain, per-minute change count and byte-delta throughput.",
)
def domain_activity_1m(
    context: AssetExecutionContext, postgres: PostgresResource
) -> MaterializeResult:
    conn = postgres.get_connection()
    try:
        with conn:  # transaction: commit on success, rollback on error
            with conn.cursor() as cur:
                cur.execute(sql.ACTIVITY_UPSERT_SQL, {"lookback": sql.LOOKBACK_MINUTES})
                affected = cur.rowcount
    finally:
        conn.close()
    context.log.info("domain_activity_1m upserted %s buckets", affected)
    return MaterializeResult(
        metadata={
            "buckets_upserted": affected,
            "lookback_minutes": sql.LOOKBACK_MINUTES,
        }
    )


@asset(
    deps=[RECENT_CHANGES_KEY],
    group_name="rollups",
    description="Per-domain, per-minute bot-vs-human counts (ratio is a generated column).",
)
def domain_bot_ratio_1m(
    context: AssetExecutionContext, postgres: PostgresResource
) -> MaterializeResult:
    conn = postgres.get_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                # Only stored columns are written; human_count / bot_ratio are generated.
                cur.execute(sql.BOT_RATIO_UPSERT_SQL, {"lookback": sql.LOOKBACK_MINUTES})
                affected = cur.rowcount
    finally:
        conn.close()
    context.log.info("domain_bot_ratio_1m upserted %s buckets", affected)
    return MaterializeResult(
        metadata={
            "buckets_upserted": affected,
            "lookback_minutes": sql.LOOKBACK_MINUTES,
        }
    )


@asset(
    group_name="dlq",
    description="Drains the DLQ topic into dead_letter_events (idempotent via dedup_key).",
)
def dead_letter_events(
    context: AssetExecutionContext,
    postgres: PostgresResource,
    kafka: KafkaResource,
) -> MaterializeResult:
    consumer = kafka.make_consumer()
    consumer.subscribe([kafka.dlq_topic])
    conn = postgres.get_connection()
    loaded = 0
    unparseable = 0
    try:
        while loaded < sql.DLQ_MAX_MESSAGES_PER_RUN:
            msgs = consumer.consume(num_messages=500, timeout=2.0)
            if not msgs:
                break  # topic drained for now

            good = []
            for m in msgs:
                err = m.error()
                if err is None:
                    good.append(m)
                elif err.code() == KafkaError._PARTITION_EOF:
                    continue
                else:
                    context.log.error("DLQ consume error: %s", err)

            rows = []
            for m in good:
                try:
                    envelope = json.loads(m.value())
                    rows.append(sql.envelope_to_row(envelope))
                except (json.JSONDecodeError, ValueError):
                    # A non-envelope message on the DLQ topic; skip but count it.
                    unparseable += 1

            if rows:
                with conn:
                    with conn.cursor() as cur:
                        cur.executemany(sql.DLQ_INSERT_SQL, rows)
                consumer.commit(asynchronous=False)  # idempotent load -> safe to commit
                loaded += len(rows)

            if len(msgs) < 500:
                break  # partial batch -> nothing more waiting
    finally:
        consumer.close()
        conn.close()

    context.log.info("dead_letter_events loaded %s rows (%s unparseable)", loaded, unparseable)
    return MaterializeResult(
        metadata={
            "rows_loaded": loaded,
            "unparseable_messages": unparseable,
        }
    )
