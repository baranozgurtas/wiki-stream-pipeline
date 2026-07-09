"""WikiEvent validation rules and normalization (pure)."""
import time

import pytest
from pydantic import ValidationError

from common.schema import WikiChangeRecord, WikiEvent, parse_event

NOW = int(time.time())


def _evt(**over):
    base = {
        "meta": {"id": "id-1", "domain": "en.wikipedia.org"},
        "type": "edit",
        "title": "Foo",
        "timestamp": NOW,
    }
    base.update(over)
    return base


def test_valid_edit_parses_and_normalizes():
    ev = parse_event(_evt(length={"old": 100, "new": 130}))
    assert isinstance(ev, WikiEvent)
    assert ev.event_id == "id-1"
    rec = ev.to_record()
    assert isinstance(rec, WikiChangeRecord)
    assert rec.byte_delta == 30
    assert rec.event_time.tzinfo is not None
    assert rec.event_time.utcoffset().total_seconds() == 0


def test_missing_meta_id_rejected():
    with pytest.raises(ValidationError):
        parse_event({"meta": {"domain": "d"}, "type": "edit", "title": "Foo", "timestamp": NOW})


def test_missing_domain_rejected():
    with pytest.raises(ValidationError):
        parse_event({"meta": {"id": "x"}, "type": "edit", "title": "Foo", "timestamp": NOW})


def test_edit_without_title_rejected():
    with pytest.raises(ValidationError):
        parse_event({"meta": {"id": "x", "domain": "d"}, "type": "edit", "timestamp": NOW})


def test_new_with_blank_title_rejected():
    with pytest.raises(ValidationError):
        parse_event({"meta": {"id": "x", "domain": "d"}, "type": "new", "title": "   ", "timestamp": NOW})


def test_log_without_title_ok():
    ev = parse_event({"meta": {"id": "x", "domain": "d"}, "type": "log", "timestamp": NOW})
    assert ev.type == "log"
    assert ev.title is None


def test_timestamp_pre_2001_rejected():
    with pytest.raises(ValidationError):
        parse_event(_evt(timestamp=100))


def test_timestamp_far_future_milliseconds_rejected():
    # a millisecond timestamp lands ~50,000 years in the future
    with pytest.raises(ValidationError):
        parse_event(_evt(timestamp=NOW * 1000))


def test_missing_timestamp_rejected():
    with pytest.raises(ValidationError):
        parse_event({"meta": {"id": "x", "domain": "d"}, "type": "log"})


def test_bot_minor_null_coerced_to_false():
    ev = parse_event({"meta": {"id": "x", "domain": "d"}, "type": "log", "timestamp": NOW,
                      "bot": None, "minor": None})
    assert ev.bot is False
    assert ev.minor is False


def test_byte_delta_none_when_length_missing():
    assert parse_event(_evt()).to_record().byte_delta is None


def test_unknown_fields_ignored():
    ev = parse_event(_evt(server_name="x", parsedcomment="y", title_url="z"))
    assert not hasattr(ev, "server_name")
