"""Shared pytest fixtures.

The pure suite runs under a plain ``pytest`` with no database. Database-touching
tests depend on the ``pg_conn`` fixture, whose chain skips when ``TEST_DATABASE_URL``
is unset or unreachable -- so they are automatically excluded offline. They are also
tagged with the ``db`` marker for explicit selection/deselection.
"""

import os
from pathlib import Path

import pytest

_SCHEMA_SQL = Path(__file__).resolve().parent.parent / "postgres" / "init" / "01-schema.sql"
_APP_TABLES = "recent_changes, domain_activity_1m, domain_bot_ratio_1m, dead_letter_events"


def _split_statements(sql_text: str) -> list[str]:
    """Split a SQL script into statements, respecting single-quoted strings and
    ``--`` line comments (both of which may legitimately contain semicolons)."""
    statements: list[str] = []
    buf: list[str] = []
    in_string = False
    in_line_comment = False
    i, n = 0, len(sql_text)
    while i < n:
        ch = sql_text[i]
        nxt = sql_text[i + 1] if i + 1 < n else ""
        if in_line_comment:
            buf.append(ch)
            if ch == "\n":
                in_line_comment = False
            i += 1
            continue
        if in_string:
            buf.append(ch)
            if ch == "'":
                if nxt == "'":  # escaped quote inside string
                    buf.append(nxt)
                    i += 2
                    continue
                in_string = False
            i += 1
            continue
        if ch == "-" and nxt == "-":
            in_line_comment = True
            buf.append(ch)
            i += 1
            continue
        if ch == "'":
            in_string = True
            buf.append(ch)
            i += 1
            continue
        if ch == ";":
            statements.append("".join(buf))
            buf = []
            i += 1
            continue
        buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        statements.append(tail)
    return [s.strip() for s in statements if s.strip()]


@pytest.fixture(scope="session")
def _db_dsn() -> str:
    dsn = os.getenv("TEST_DATABASE_URL")
    if not dsn:
        pytest.skip("TEST_DATABASE_URL not set; database tests skipped")
    return dsn


@pytest.fixture(scope="session")
def _schema_ready(_db_dsn: str) -> str:
    """Ensure the schema exists in the test database (idempotent)."""
    psycopg = pytest.importorskip("psycopg")
    try:
        conn = psycopg.connect(_db_dsn, connect_timeout=3, autocommit=True)
    except Exception as exc:  # noqa: BLE001 - surface as skip, not error
        pytest.skip(f"cannot connect to TEST_DATABASE_URL: {exc}")
    try:
        with conn.cursor() as cur:
            for statement in _split_statements(_SCHEMA_SQL.read_text()):
                cur.execute(statement)
    finally:
        conn.close()
    return _db_dsn


@pytest.fixture
def pg_conn(_schema_ready: str):
    """A clean (truncated) autocommit connection to the test database."""
    import psycopg

    conn = psycopg.connect(_schema_ready, autocommit=True)
    with conn.cursor() as cur:
        cur.execute(f"TRUNCATE {_APP_TABLES} RESTART IDENTITY")
    yield conn
    conn.close()
