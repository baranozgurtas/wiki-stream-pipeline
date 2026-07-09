"""Sink failure taxonomy: transient vs permanent classification (pure).

Feeds real psycopg exception instances to _classify; no database connection needed.
"""
import pytest

pytest.importorskip("psycopg")
import psycopg  # noqa: E402

from consumer.sink import PermanentError, TransientError, _classify  # noqa: E402


@pytest.mark.parametrize("exc_cls", [psycopg.OperationalError, psycopg.InterfaceError])
def test_connection_errors_are_transient(exc_cls):
    assert isinstance(_classify(exc_cls("boom")), TransientError)


@pytest.mark.parametrize("exc_cls", [psycopg.DataError, psycopg.IntegrityError, psycopg.ProgrammingError])
def test_data_errors_are_permanent(exc_cls):
    assert isinstance(_classify(exc_cls("boom")), PermanentError)


def test_unknown_db_error_defaults_transient():
    class Weird(psycopg.Error):
        pass

    # Unknown DB errors are treated conservatively as transient (retry, not drop).
    assert isinstance(_classify(Weird("boom")), TransientError)
