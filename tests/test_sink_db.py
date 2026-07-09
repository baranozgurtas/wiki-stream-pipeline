"""Sink behavior against a real database: idempotency, poison isolation, atomicity."""
import logging
from datetime import datetime, timezone

import pytest

from common.schema import WikiChangeRecord
from consumer.sink import PermanentError, PostgresSink

pytestmark = pytest.mark.db


def _rec(event_id, **over):
    base = dict(event_id=event_id, domain="en.wikipedia.org", change_type="edit",
                event_time=datetime.now(timezone.utc), is_bot=False, is_minor=False)
    base.update(over)
    return WikiChangeRecord(**base)


@pytest.fixture
def sink(pg_conn, _schema_ready):
    s = PostgresSink(_schema_ready, logging.getLogger("test-sink"))
    s.connect()
    yield s
    s.close()


def _count(pg_conn):
    with pg_conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM recent_changes")
        return cur.fetchone()[0]


def test_batch_upsert_is_idempotent(sink, pg_conn):
    batch = [_rec(f"b{i}") for i in range(3)]
    sink.upsert_batch(batch)
    sink.upsert_batch(batch)  # replay
    sink.upsert_batch(batch)  # replay again
    assert _count(pg_conn) == 3


def test_permanent_error_on_overflow(sink, pg_conn):
    with pytest.raises(PermanentError):
        sink.upsert_one(_rec("poison", new_length=5_000_000_000))  # exceeds INT4
    assert _count(pg_conn) == 0


def test_batch_with_poison_is_atomic(sink, pg_conn):
    with pytest.raises(PermanentError):
        sink.upsert_batch([_rec("ok1"), _rec("poison", new_length=5_000_000_000), _rec("ok2")])
    assert _count(pg_conn) == 0  # whole transaction rolled back, no partial rows


def test_per_record_isolation_persists_good_rows(sink, pg_conn):
    # emulate the consumer's fallback: after a poison batch, write records individually
    sink.upsert_one(_rec("ok1"))
    sink.upsert_one(_rec("ok2"))
    with pytest.raises(PermanentError):
        sink.upsert_one(_rec("poison", new_length=5_000_000_000))
    assert _count(pg_conn) == 2
