"""Pandera row-level data-quality validation for recent_changes.

Dagster-free so it can be unit-tested directly. Validates a window of landed rows
for: non-null event_id, unique event_id (primary-key integrity, checked as a guard),
and event_time not in the future. Freshness and bot-ratio bounds are aggregate-level
and handled with plain SQL in the checks module.
"""

from __future__ import annotations

import pandas as pd
import pandera.pandas as pa
from pandera.errors import SchemaErrors

_FUTURE_TOLERANCE_SECONDS = 60


def _not_in_future(series: pd.Series) -> pd.Series:
    cutoff = pd.Timestamp.now(tz="UTC") + pd.Timedelta(seconds=_FUTURE_TOLERANCE_SECONDS)
    # Compare only where present; nulls are handled by the nullable=False rule.
    return series.isna() | (series <= cutoff)


def build_schema() -> pa.DataFrameSchema:
    return pa.DataFrameSchema(
        {
            "event_id": pa.Column(pa.String, nullable=False, unique=True),
            "event_time": pa.Column(
                nullable=False,
                checks=pa.Check(_not_in_future, error="event_time_in_future"),
            ),
        },
        strict=False,
        coerce=False,
    )


def validate_recent_changes(df: pd.DataFrame) -> list[str]:
    """Return a list of failure summaries; empty list means the window passed.

    An empty DataFrame passes here (emptiness is the freshness check's concern).
    """
    if df.empty:
        return []
    try:
        build_schema().validate(df, lazy=True)
        return []
    except SchemaErrors as exc:
        return _summarize(exc)


def _summarize(exc: SchemaErrors) -> list[str]:
    try:
        cases = exc.failure_cases
        grouped = cases.groupby(["column", "check"], dropna=False).size()
        return [f"{col}:{chk}={int(n)}" for (col, chk), n in grouped.items()]
    except Exception:
        return [str(exc)[:500]]
