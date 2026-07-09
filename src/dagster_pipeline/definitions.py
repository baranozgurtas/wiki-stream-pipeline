"""Dagster code location for the batch layer.

Dagster orchestrates only the periodic batch work over already-landed data:
the two rollups, the DLQ loader, and the data-quality checks. It never runs the
streaming producer or consumer -- those are always-on services. The streaming side
writes ``recent_changes``; this code location reads it.
"""

from __future__ import annotations

from dagster import (
    AssetSelection,
    Definitions,
    EnvVar,
    ScheduleDefinition,
    define_asset_job,
)

from dagster_pipeline.assets import (
    dead_letter_events,
    domain_activity_1m,
    domain_bot_ratio_1m,
    recent_changes,
)
from dagster_pipeline.checks import (
    bot_ratio_in_bounds,
    recent_changes_freshness,
    recent_changes_row_quality,
)
from dagster_pipeline.resources import KafkaResource, PostgresResource

_assets = [recent_changes, domain_activity_1m, domain_bot_ratio_1m, dead_letter_events]
_checks = [recent_changes_row_quality, recent_changes_freshness, bot_ratio_in_bounds]

# Materialize the rollups + DLQ loader and run every data-quality check.
batch_rollups_job = define_asset_job(
    name="batch_rollups_job",
    selection=(
        AssetSelection.assets(domain_activity_1m, domain_bot_ratio_1m, dead_letter_events)
        | AssetSelection.checks(*_checks)
    ),
)

# Every-minute cadence keeps the rollups current and makes the freshness alarm
# responsive. Dagster only reads landed data here; it does not run the stream.
batch_schedule = ScheduleDefinition(
    name="batch_rollups_every_minute",
    job=batch_rollups_job,
    cron_schedule="* * * * *",
)

defs = Definitions(
    assets=_assets,
    asset_checks=_checks,
    jobs=[batch_rollups_job],
    schedules=[batch_schedule],
    resources={
        "postgres": PostgresResource(
            host=EnvVar("POSTGRES_HOST"),
            database=EnvVar("POSTGRES_DB"),
            user=EnvVar("POSTGRES_USER"),
            password=EnvVar("POSTGRES_PASSWORD"),
        ),
        "kafka": KafkaResource(
            bootstrap_servers=EnvVar("KAFKA_BOOTSTRAP_SERVERS"),
            dlq_topic=EnvVar("TOPIC_DLQ"),
        ),
    },
)
