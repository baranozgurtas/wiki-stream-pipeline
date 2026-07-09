"""SQL statements and pure helpers for the batch layer.

Intentionally free of any Dagster import so the SQL and the DLQ helpers can be
unit-tested against a real database without standing up Dagster. The ``@asset`` and
``@asset_check`` wrappers in ``assets.py`` / ``checks.py`` import from here.

All statements read the landing table ``recent_changes`` (written by the streaming
consumer, never by Dagster) and write only the rollup / dead-letter tables.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any, Optional

# --- Tunables -----------------------------------------------------------------
# Trailing window recomputed on each run. Overlapping recomputation is safe because
# the rollup upserts overwrite (ON CONFLICT DO UPDATE), so the current partial
# minute and any late-arriving rows converge to the correct value.
LOOKBACK_MINUTES = 15
# Freshness / stalled-consumer alarm threshold.
FRESHNESS_MINUTES = 5
# Window pulled into pandas for row-level (Pandera) data-quality checks.
DQ_WINDOW_MINUTES = 15
# Safety cap on how many DLQ messages one loader run drains.
DLQ_MAX_MESSAGES_PER_RUN = 5000

# --- Aggregation 1: per-domain, per-minute activity + byte-delta throughput ---
# change_count at the minute grain is edits-per-minute. Overwrites on re-run.
ACTIVITY_UPSERT_SQL = """
INSERT INTO domain_activity_1m (
    domain, minute_bucket, change_count, byte_delta_sum, byte_delta_abs_sum, updated_at
)
SELECT
    domain,
    date_trunc('minute', event_time)      AS minute_bucket,
    count(*)                              AS change_count,
    coalesce(sum(byte_delta), 0)         AS byte_delta_sum,
    coalesce(sum(abs(byte_delta)), 0)    AS byte_delta_abs_sum,
    now()                                AS updated_at
FROM recent_changes
WHERE event_time >= now() - make_interval(mins => %(lookback)s)
GROUP BY domain, date_trunc('minute', event_time)
ON CONFLICT (domain, minute_bucket) DO UPDATE SET
    change_count       = EXCLUDED.change_count,
    byte_delta_sum     = EXCLUDED.byte_delta_sum,
    byte_delta_abs_sum = EXCLUDED.byte_delta_abs_sum,
    updated_at         = EXCLUDED.updated_at
"""

# --- Aggregation 2: per-domain, per-minute bot vs human -----------------------
# IMPORTANT: only the STORED columns are listed. human_count and bot_ratio are
# generated columns and MUST be omitted (writing them raises in Postgres).
BOT_RATIO_UPSERT_SQL = """
INSERT INTO domain_bot_ratio_1m (
    domain, minute_bucket, total_count, bot_count, updated_at
)
SELECT
    domain,
    date_trunc('minute', event_time)         AS minute_bucket,
    count(*)                                 AS total_count,
    count(*) FILTER (WHERE is_bot)           AS bot_count,
    now()                                    AS updated_at
FROM recent_changes
WHERE event_time >= now() - make_interval(mins => %(lookback)s)
GROUP BY domain, date_trunc('minute', event_time)
ON CONFLICT (domain, minute_bucket) DO UPDATE SET
    total_count = EXCLUDED.total_count,
    bot_count   = EXCLUDED.bot_count,
    updated_at  = EXCLUDED.updated_at
"""

# --- Data-quality queries -----------------------------------------------------
# Row-level window for Pandera (null/unique event_id, event_time not in future).
DQ_WINDOW_SELECT_SQL = """
SELECT event_id, event_time
FROM recent_changes
WHERE event_time >= now() - make_interval(mins => %(window)s)
"""

# Freshness / liveness: staleness of the newest landed row. Doubles as the
# stalled-consumer alarm.
FRESHNESS_SQL = """
SELECT
    count(*)                                              AS row_count,
    extract(epoch FROM (now() - max(ingested_at)))       AS staleness_seconds
FROM recent_changes
"""

# Bot-ratio sanity on the aggregate output (must be within [0, 1]).
BOT_RATIO_BOUNDS_SQL = """
SELECT count(*) AS out_of_bounds
FROM domain_bot_ratio_1m
WHERE bot_ratio < 0 OR bot_ratio > 1
"""

# --- DLQ topic -> dead_letter_events loader -----------------------------------
DLQ_INSERT_SQL = """
INSERT INTO dead_letter_events (
    dedup_key, stage, reason, error_detail, event_id,
    source_topic, source_partition, source_offset, retry_count,
    schema_version, raw_payload, payload_json, failed_at
) VALUES (
    %(dedup_key)s, %(stage)s, %(reason)s, %(error_detail)s, %(event_id)s,
    %(source_topic)s, %(source_partition)s, %(source_offset)s, %(retry_count)s,
    %(schema_version)s, %(raw_payload)s, %(payload_json)s::jsonb, %(failed_at)s
)
ON CONFLICT (dedup_key) DO NOTHING
"""


def dedup_key(envelope: dict[str, Any]) -> str:
    """Deterministic per-dead-letter key.

    Consumer-stage failures carry source coordinates -> topic:partition:offset.
    Producer-stage failures have null coordinates -> sha256 of the raw payload. Both
    make DLQ-topic -> table loads idempotent under ON CONFLICT (dedup_key).
    """
    ctx = envelope.get("context") or {}
    topic, partition, offset = ctx.get("source_topic"), ctx.get("partition"), ctx.get("offset")
    if topic is not None and partition is not None and offset is not None:
        return f"{topic}:{partition}:{offset}"
    raw = envelope.get("raw", "") or ""
    return "sha256:" + hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _extract_event_id(raw: str) -> tuple[Optional[str], Optional[str]]:
    """Best-effort (event_id, payload_json) from the raw payload.

    payload_json is the raw text only when it is valid JSON (so it can be cast to
    jsonb); malformed payloads keep payload_json NULL and survive as raw_payload.
    """
    try:
        parsed = json.loads(raw)
    except (json.JSONDecodeError, ValueError, TypeError):
        return None, None
    event_id = None
    if isinstance(parsed, dict):
        meta = parsed.get("meta")
        if isinstance(meta, dict):
            mid = meta.get("id")
            event_id = mid if isinstance(mid, str) else None
    return event_id, raw


def envelope_to_row(envelope: dict[str, Any]) -> dict[str, Any]:
    """Flatten a DLQ envelope into parameters for DLQ_INSERT_SQL."""
    err = envelope.get("error") or {}
    ctx = envelope.get("context") or {}
    raw = envelope.get("raw", "") or ""
    event_id, payload_json = _extract_event_id(raw)
    return {
        "dedup_key": dedup_key(envelope),
        "stage": err.get("stage"),
        "reason": err.get("reason"),
        "error_detail": err.get("detail"),
        "event_id": event_id,
        "source_topic": ctx.get("source_topic"),
        "source_partition": ctx.get("partition"),
        "source_offset": ctx.get("offset"),
        "retry_count": ctx.get("retry_count") or 0,
        "schema_version": ctx.get("schema_version"),
        "raw_payload": raw,
        "payload_json": payload_json,
        "failed_at": ctx.get("failed_at"),
    }
