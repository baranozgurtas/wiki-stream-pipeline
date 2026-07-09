"""Consumer message parsing/normalization and consumer-stage DLQ envelope (pure)."""
import json
import time

from common.schema import WikiChangeRecord
from consumer.processor import ParseFailure, build_consumer_dlq_envelope, parse_message

NOW = int(time.time())


def test_valid_message_normalizes_byte_delta():
    value = json.dumps({"meta": {"id": "m", "domain": "d"}, "type": "edit", "title": "X",
                        "timestamp": NOW, "length": {"old": 10, "new": 30}}).encode()
    rec = parse_message(value)
    assert isinstance(rec, WikiChangeRecord)
    assert rec.byte_delta == 20


def test_malformed_json_is_parsefailure():
    result = parse_message(b"{bad json")
    assert isinstance(result, ParseFailure)
    assert result.reason == "json_decode_error"


def test_schema_invalid_is_parsefailure():
    value = json.dumps({"meta": {"id": "x", "domain": "d"}, "type": "edit", "timestamp": NOW}).encode()
    result = parse_message(value)
    assert isinstance(result, ParseFailure)
    assert result.reason == "schema_validation_failed"


def test_consumer_dlq_envelope_carries_source_coordinates():
    env = build_consumer_dlq_envelope(raw="{x", reason="json_decode_error", detail="d",
                                      source_topic="recent-changes", partition=2, offset=99,
                                      schema_version="1.0.0")
    assert env["error"]["stage"] == "consumer"
    assert env["context"]["source_topic"] == "recent-changes"
    assert env["context"]["partition"] == 2
    assert env["context"]["offset"] == 99
