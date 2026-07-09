"""Pandera row-quality validation (pure; skipped if pandas/pandera absent)."""
from datetime import datetime, timedelta, timezone

import pytest

pytest.importorskip("pandas")
pytest.importorskip("pandera")
import pandas as pd  # noqa: E402

from dagster_pipeline.quality import validate_recent_changes  # noqa: E402


def test_clean_window_passes():
    now = datetime.now(timezone.utc)
    df = pd.DataFrame({"event_id": ["a", "b"], "event_time": [now, now]})
    assert validate_recent_changes(df) == []


def test_empty_window_passes():
    df = pd.DataFrame({"event_id": [], "event_time": []})
    assert validate_recent_changes(df) == []


def test_duplicate_null_and_future_all_fail():
    now = datetime.now(timezone.utc)
    df = pd.DataFrame({
        "event_id": ["a", "a", None],
        "event_time": [now, now, now + timedelta(hours=1)],
    })
    failures = validate_recent_changes(df)
    assert any("uniqueness" in f for f in failures)
    assert any("not_nullable" in f for f in failures)
    assert any("future" in f for f in failures)
