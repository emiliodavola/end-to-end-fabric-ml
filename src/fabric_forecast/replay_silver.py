"""Silver slice write contract for the August replay (D20).

A replay slot writes trip-grain rows: the affected pickup range of the service is
deleted and the canonical rows are appended, so processing the same slot twice
leaves the same rows. This module owns the shared idempotency key, counting rule
and canonical column list used by the replay notebook and the compatibility
script.
"""

from __future__ import annotations

from datetime import datetime

from fabric_forecast.replay_gold import DEFAULT_D_MAX_HOURS
from fabric_forecast.replay_split import DEFAULT_SLICE_MINUTES, slice_bounds
from fabric_forecast.timegrid import YEAR_MONTH_PATTERN
from fabric_forecast.validation import validate_service, validate_table_name

D_MAX_SECONDS: int = DEFAULT_D_MAX_HOURS * 60 * 60
CANONICAL_COLUMNS: list[str] = [
    "service",
    "year_month",
    "pickup_ts",
    "dropoff_ts",
    "request_ts",
    "on_scene_ts",
    "pu_zone",
    "do_zone",
    "trip_miles",
    "duration_seconds",
    "fare_amount",
    "tip_amount",
    "total_amount",
    "payment_type",
    "airport_fee",
    "cbd_fee",
    "vendor_id",
    "ratecode_id",
    "trip_type",
    "hvfhs_license_num",
    "sr_flag",
    "valid_for_count",
    "rejection_reasons",
    "_source_url",
    "_etag",
    "_ingested_at",
    "_batch_id",
]

__all__: list[str] = [
    "CANONICAL_COLUMNS",
    "D_MAX_SECONDS",
    "YEAR_MONTH_PATTERN",
    "is_valid_for_count",
    "silver_delete_sql",
]


def is_valid_for_count(duration_seconds: float | None) -> bool:
    """Return whether a trip duration counts toward demand (D3/D25).

    Args:
        duration_seconds: Trip duration in seconds, or ``None`` when a timestamp
            is missing.

    Returns:
        ``True`` only when ``0 < duration <= D_max``.
    """
    if duration_seconds is None:
        return False
    return 0.0 < float(duration_seconds) <= D_MAX_SECONDS


def _sql_literal(value: str) -> str:
    """Render a value as a single-quoted SQL string literal.

    Args:
        value: Literal text to escape.

    Returns:
        The quoted literal with embedded single quotes doubled.
    """
    escaped: str = str(value).replace("'", "''")
    return f"'{escaped}'"


def silver_delete_sql(
    table: str,
    service: str,
    label: str,
    year_months: list[str],
    *,
    slice_minutes: int = DEFAULT_SLICE_MINUTES,
) -> str:
    """Return the DELETE that clears one slot's trip range before the insert.

    The delete is scoped to the ``year_month`` values the slice re-inserts, so a
    cross-file stray owned by another month (for example a June-file row with a
    July pickup) is never deleted by a July replay run (#72).

    Args:
        table: Target Delta table.
        service: Channel name.
        label: Slot label.
        year_months: The ``YYYY-MM`` partitions the slice will append.
        slice_minutes: Slot width in minutes.

    Returns:
        The SQL text with half-open ``pickup_ts`` bounds and a scoped
        ``year_month IN (...)`` predicate.

    Raises:
        ValueError: If the table or service identifier is invalid, the label is
            invalid, the list is empty, or a month is not ``YYYY-MM``.
    """
    table_name: str = validate_table_name(table)
    name: str = validate_service(service)
    months: list[str] = sorted({str(month).strip() for month in year_months})
    if not months:
        raise ValueError("year_months must not be empty")
    invalid: list[str] = [month for month in months if not YEAR_MONTH_PATTERN.match(month)]
    if invalid:
        raise ValueError(f"invalid year_month: {invalid}")
    start: datetime
    end: datetime
    start, end = slice_bounds(label, slice_minutes=slice_minutes)
    start_sql: str = start.strftime("%Y-%m-%d %H:%M:%S")
    end_sql: str = end.strftime("%Y-%m-%d %H:%M:%S")
    literals: str = ", ".join(_sql_literal(month) for month in months)
    return (
        f"DELETE FROM {table_name} WHERE service = {_sql_literal(name)} "
        f"AND year_month IN ({literals}) "
        f"AND pickup_ts >= TIMESTAMP '{start_sql}' "
        f"AND pickup_ts < TIMESTAMP '{end_sql}'"
    )
