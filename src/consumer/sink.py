"""Postgres sink for the consumer.

Owns the connection and the idempotent upsert into ``recent_changes``. The upsert
is ``INSERT ... ON CONFLICT (event_id) DO NOTHING`` -- ``event_id`` is the primary
key, so re-processing (at-least-once redelivery, replay, rebalance re-reads) is a
no-op and never produces duplicate rows.

Failures are classified into two families so the caller can react correctly:

* :class:`TransientError` -- connection/operational problems (DB restarting, network
  blip). The right response is to retry; never dead-letter, because the data is
  fine. Wraps psycopg ``OperationalError`` / ``InterfaceError``.
* :class:`PermanentError` -- the row itself is unprocessable (integer overflow, a
  constraint violation, a type error). Retrying cannot help, so the caller isolates
  and dead-letters it. Wraps psycopg ``DataError`` / ``IntegrityError`` /
  ``ProgrammingError``.
"""

from __future__ import annotations

import logging
from typing import Sequence

import psycopg

from common.schema import WikiChangeRecord

_UPSERT_SQL = """
INSERT INTO recent_changes (
    event_id, domain, wiki, change_type, namespace, title, comment, username,
    is_bot, is_minor, rc_id, old_length, new_length, byte_delta,
    old_revision, new_revision, event_time
) VALUES (
    %(event_id)s, %(domain)s, %(wiki)s, %(change_type)s, %(namespace)s, %(title)s,
    %(comment)s, %(username)s, %(is_bot)s, %(is_minor)s, %(rc_id)s, %(old_length)s,
    %(new_length)s, %(byte_delta)s, %(old_revision)s, %(new_revision)s, %(event_time)s
)
ON CONFLICT (event_id) DO NOTHING
"""


class TransientError(Exception):
    """Retryable failure (connection/operational). Never dead-lettered."""


class PermanentError(Exception):
    """Non-retryable, record-specific failure. Dead-lettered as processing_failed."""


def _classify(exc: psycopg.Error) -> Exception:
    """Map a psycopg error into the transient/permanent taxonomy."""
    if isinstance(exc, (psycopg.OperationalError, psycopg.InterfaceError)):
        return TransientError(str(exc))
    if isinstance(exc, (psycopg.DataError, psycopg.IntegrityError, psycopg.ProgrammingError)):
        return PermanentError(str(exc))
    # Unknown DB error: treat conservatively as transient so we retry / re-read
    # rather than silently dropping data to the DLQ.
    return TransientError(str(exc))


class PostgresSink:
    """Manages one connection and performs idempotent upserts into recent_changes."""

    def __init__(self, dsn: str, logger: logging.Logger) -> None:
        self._dsn = dsn
        self._log = logger
        self._conn: psycopg.Connection | None = None

    def connect(self) -> None:
        self._conn = psycopg.connect(self._dsn, autocommit=False)
        self._log.info("postgres connected")

    def _ensure(self) -> psycopg.Connection:
        if self._conn is None or self._conn.closed:
            self.connect()
        assert self._conn is not None
        return self._conn

    def _reset(self) -> None:
        # Drop a broken connection so the next call reconnects cleanly.
        try:
            if self._conn is not None:
                self._conn.close()
        except Exception:
            pass
        self._conn = None

    def upsert_batch(self, records: Sequence[WikiChangeRecord]) -> None:
        """Upsert a whole batch in a SINGLE transaction.

        Raises TransientError (retry the batch) or PermanentError (batch contains a
        poison row; caller falls back to per-record isolation).
        """
        rows = [r.model_dump() for r in records]
        try:
            conn = self._ensure()  # inside try: connect-time failures are transient
            with conn.transaction():
                with conn.cursor() as cur:
                    cur.executemany(_UPSERT_SQL, rows)
        except (psycopg.OperationalError, psycopg.InterfaceError) as exc:
            self._reset()
            raise _classify(exc)
        except psycopg.Error as exc:
            raise _classify(exc)

    def upsert_one(self, record: WikiChangeRecord) -> None:
        """Upsert a single record in its own transaction (used to isolate poison rows)."""
        try:
            conn = self._ensure()  # inside try: connect-time failures are transient
            with conn.transaction():
                with conn.cursor() as cur:
                    cur.execute(_UPSERT_SQL, record.model_dump())
        except (psycopg.OperationalError, psycopg.InterfaceError) as exc:
            self._reset()
            raise _classify(exc)
        except psycopg.Error as exc:
            raise _classify(exc)

    def close(self) -> None:
        self._reset()
