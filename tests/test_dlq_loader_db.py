"""DLQ-loader envelope->row transform and idempotent insert (dedup_key)."""
import json
from datetime import datetime, timezone

import pytest

from dagster_pipeline import sql

pytestmark = pytest.mark.db


def _consumer_envelope():
    return {
        "raw": json.dumps({"meta": {"id": "evt-9"}, "type": "edit"}),
        "error": {"stage": "consumer", "reason": "processing_failed", "detail": "overflow"},
        "context": {"source_topic": "recent-changes", "partition": 2, "offset": 84213,
                    "failed_at": datetime.now(timezone.utc).isoformat(),
                    "retry_count": 3, "schema_version": "1.0.0"},
    }


def test_consumer_stage_dedup_key_and_idempotent_insert(pg_conn):
    row = sql.envelope_to_row(_consumer_envelope())
    assert row["dedup_key"] == "recent-changes:2:84213"
    assert row["event_id"] == "evt-9"
    assert row["payload_json"] is not None
    with pg_conn.cursor() as cur:
        cur.execute(sql.DLQ_INSERT_SQL, row)
        cur.execute(sql.DLQ_INSERT_SQL, row)  # duplicate -> ON CONFLICT DO NOTHING
        cur.execute("SELECT count(*) FROM dead_letter_events WHERE dedup_key=%s", (row["dedup_key"],))
        assert cur.fetchone()[0] == 1


def test_producer_stage_hash_key_and_malformed_payload(pg_conn):
    envelope = {
        "raw": "{not json",
        "error": {"stage": "producer", "reason": "json_decode_error", "detail": "x"},
        "context": {"source_topic": None, "partition": None, "offset": None,
                    "failed_at": datetime.now(timezone.utc).isoformat(),
                    "retry_count": 0, "schema_version": "1.0.0"},
    }
    row = sql.envelope_to_row(envelope)
    assert row["dedup_key"].startswith("sha256:")
    assert row["payload_json"] is None
    with pg_conn.cursor() as cur:
        cur.execute(sql.DLQ_INSERT_SQL, row)
        cur.execute("SELECT raw_payload, payload_json FROM dead_letter_events WHERE dedup_key=%s",
                    (row["dedup_key"],))
        raw_stored, payload_json = cur.fetchone()
        assert raw_stored == "{not json"   # malformed payload preserved losslessly
        assert payload_json is None
