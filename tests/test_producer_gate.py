"""Producer validation gate: publish vs dead-letter routing (pure)."""
import json
import time

from producer.gate import DeadLetter, Publish, classify_and_route

NOW = int(time.time())


def test_valid_event_publishes_source_faithful():
    raw = json.dumps({"meta": {"id": "a", "domain": "en.wikipedia.org"},
                      "type": "edit", "title": "X", "timestamp": NOW})
    decision = classify_and_route(raw, schema_version="1.0.0")
    assert isinstance(decision, Publish)
    assert decision.key == "en.wikipedia.org"
    assert decision.value == raw  # unmodified original payload


def test_malformed_json_dead_letters():
    decision = classify_and_route("{not json", schema_version="1.0.0")
    assert isinstance(decision, DeadLetter)
    assert decision.envelope["error"]["reason"] == "json_decode_error"
    assert decision.envelope["error"]["stage"] == "producer"
    assert decision.envelope["raw"] == "{not json"
    assert decision.envelope["context"]["source_topic"] is None
    assert decision.envelope["context"]["offset"] is None


def test_schema_invalid_dead_letters():
    raw = json.dumps({"meta": {"id": "a", "domain": "d"}, "type": "edit", "timestamp": NOW})
    decision = classify_and_route(raw, schema_version="1.0.0")
    assert isinstance(decision, DeadLetter)
    assert decision.envelope["error"]["reason"] == "schema_validation_failed"
    assert "title" in (decision.envelope["error"]["detail"] or "")


def test_log_without_title_publishes():
    raw = json.dumps({"meta": {"id": "a", "domain": "commons.wikimedia.org"},
                      "type": "log", "timestamp": NOW})
    assert isinstance(classify_and_route(raw, schema_version="1.0.0"), Publish)
