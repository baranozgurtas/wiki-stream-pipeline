"""Aggregation SQL against a real database: idempotent overwrite + generated columns."""
import pytest

from dagster_pipeline import sql

pytestmark = pytest.mark.db


def _seed(pg_conn, rows):
    with pg_conn.cursor() as cur:
        for event_id, domain, is_bot, byte_delta in rows:
            cur.execute(
                """INSERT INTO recent_changes
                   (event_id, domain, change_type, is_bot, is_minor, byte_delta, event_time, ingested_at)
                   VALUES (%s, %s, 'edit', %s, false, %s, now(), now())""",
                (event_id, domain, is_bot, byte_delta),
            )


def test_activity_aggregation_and_idempotent_overwrite(pg_conn):
    _seed(pg_conn, [("e1", "en.wikipedia.org", False, 100),
                    ("e2", "en.wikipedia.org", False, -40),
                    ("e3", "en.wikipedia.org", True, 10)])
    with pg_conn.cursor() as cur:
        cur.execute(sql.ACTIVITY_UPSERT_SQL, {"lookback": sql.LOOKBACK_MINUTES})
        cur.execute("SELECT change_count, byte_delta_sum, byte_delta_abs_sum "
                    "FROM domain_activity_1m WHERE domain='en.wikipedia.org'")
        assert cur.fetchone() == (3, 70, 150)

    _seed(pg_conn, [("e4", "en.wikipedia.org", False, 20)])
    with pg_conn.cursor() as cur:
        cur.execute(sql.ACTIVITY_UPSERT_SQL, {"lookback": sql.LOOKBACK_MINUTES})
        cur.execute("SELECT count(*), max(change_count) "
                    "FROM domain_activity_1m WHERE domain='en.wikipedia.org'")
        row_count, change_count = cur.fetchone()
        assert row_count == 1        # overwrite, not a new row
        assert change_count == 4     # recomputed


def test_bot_ratio_generated_columns(pg_conn):
    _seed(pg_conn, [("e1", "en.wikipedia.org", True, 0),
                    ("e2", "en.wikipedia.org", False, 0),
                    ("e3", "en.wikipedia.org", False, 0),
                    ("e4", "en.wikipedia.org", False, 0)])
    with pg_conn.cursor() as cur:
        cur.execute(sql.BOT_RATIO_UPSERT_SQL, {"lookback": sql.LOOKBACK_MINUTES})
        cur.execute("SELECT total_count, bot_count, human_count, bot_ratio "
                    "FROM domain_bot_ratio_1m WHERE domain='en.wikipedia.org'")
        total, bot, human, ratio = cur.fetchone()
        assert (total, bot, human) == (4, 1, 3)   # human_count is generated
        assert str(ratio) == "0.2500"             # bot_ratio is generated


def test_freshness_and_bounds_queries(pg_conn):
    _seed(pg_conn, [("e1", "en.wikipedia.org", True, 0), ("e2", "en.wikipedia.org", False, 0)])
    with pg_conn.cursor() as cur:
        cur.execute(sql.FRESHNESS_SQL)
        row_count, staleness = cur.fetchone()
        assert row_count == 2
        assert staleness is not None and staleness < 60

        cur.execute(sql.BOT_RATIO_UPSERT_SQL, {"lookback": sql.LOOKBACK_MINUTES})
        cur.execute(sql.BOT_RATIO_BOUNDS_SQL)
        assert cur.fetchone()[0] == 0
