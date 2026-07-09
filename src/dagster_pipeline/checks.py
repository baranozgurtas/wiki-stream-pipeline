"""Data-quality asset checks (Dagster-native + Pandera/SQL).

* recent_changes_row_quality -- Pandera over a window: non-null + unique event_id,
  event_time not in the future.
* recent_changes_freshness -- SQL: fails when no rows landed within the threshold.
  This doubles as the stalled-consumer alarm.
* bot_ratio_in_bounds -- SQL: the generated bot_ratio must stay within [0, 1].
"""


import pandas as pd
from dagster import (
    AssetCheckExecutionContext,
    AssetCheckResult,
    AssetCheckSeverity,
    AssetKey,
    MetadataValue,
    asset_check,
)

from dagster_pipeline import quality, sql
from dagster_pipeline.assets import RECENT_CHANGES_KEY
from dagster_pipeline.resources import PostgresResource


@asset_check(asset=RECENT_CHANGES_KEY, name="row_quality", blocking=False)
def recent_changes_row_quality(
    context: AssetCheckExecutionContext, postgres: PostgresResource
) -> AssetCheckResult:
    conn = postgres.get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(sql.DQ_WINDOW_SELECT_SQL, {"window": sql.DQ_WINDOW_MINUTES})
            rows = cur.fetchall()
            columns = [d[0] for d in cur.description]
    finally:
        conn.close()

    df = pd.DataFrame(rows, columns=columns)
    failures = quality.validate_recent_changes(df)
    return AssetCheckResult(
        passed=len(failures) == 0,
        severity=AssetCheckSeverity.ERROR,
        metadata={
            "window_minutes": sql.DQ_WINDOW_MINUTES,
            "rows_checked": len(df),
            "failures": MetadataValue.json(failures),
        },
    )


@asset_check(asset=RECENT_CHANGES_KEY, name="freshness", blocking=False)
def recent_changes_freshness(
    context: AssetCheckExecutionContext, postgres: PostgresResource
) -> AssetCheckResult:
    conn = postgres.get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(sql.FRESHNESS_SQL)
            row_count, staleness_seconds = cur.fetchone()
    finally:
        conn.close()

    threshold = sql.FRESHNESS_MINUTES * 60
    staleness = float(staleness_seconds) if staleness_seconds is not None else None
    passed = row_count > 0 and staleness is not None and staleness <= threshold
    return AssetCheckResult(
        passed=passed,
        severity=AssetCheckSeverity.ERROR,  # stalled-consumer alarm
        metadata={
            "row_count": int(row_count),
            "staleness_seconds": staleness if staleness is not None else -1,
            "threshold_seconds": threshold,
        },
    )


@asset_check(asset=AssetKey("domain_bot_ratio_1m"), name="bot_ratio_in_bounds", blocking=False)
def bot_ratio_in_bounds(
    context: AssetCheckExecutionContext, postgres: PostgresResource
) -> AssetCheckResult:
    conn = postgres.get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(sql.BOT_RATIO_BOUNDS_SQL)
            (out_of_bounds,) = cur.fetchone()
    finally:
        conn.close()

    return AssetCheckResult(
        passed=out_of_bounds == 0,
        severity=AssetCheckSeverity.ERROR,
        metadata={"out_of_bounds_rows": int(out_of_bounds)},
    )
