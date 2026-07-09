"""SSE frame parser (pure)."""
from producer.sse import parse_sse_lines


def test_basic_event_with_id():
    assert list(parse_sse_lines(["id: OFF-1", 'data: {"a":1}', ""])) == [("OFF-1", '{"a":1}')]


def test_multiline_data_joined_with_newline():
    assert list(parse_sse_lines(["data: a", "data: b", ""])) == [(None, "a\nb")]


def test_event_without_id():
    assert list(parse_sse_lines(["data: x", ""])) == [(None, "x")]


def test_keepalive_comment_ignored():
    assert list(parse_sse_lines([":ok", "data: x", ""])) == [(None, "x")]


def test_comment_only_block_dispatches_nothing():
    assert list(parse_sse_lines([":ok", ""])) == []


def test_single_leading_space_stripped():
    assert list(parse_sse_lines(["data:  two", ""])) == [(None, " two")]


def test_event_field_ignored_id_and_data_kept():
    assert list(parse_sse_lines(["event: message", "id: 5", "data: hi", ""])) == [("5", "hi")]


def test_multiple_events_sequential():
    lines = ["id: 1", "data: one", "", "id: 2", "data: two", ""]
    assert list(parse_sse_lines(lines)) == [("1", "one"), ("2", "two")]
