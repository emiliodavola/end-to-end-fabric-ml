"""Silver slice write contract for the August replay (D20).

A replay slot writes trip-grain rows: the affected pickup range of the service is
deleted and the canonical rows are appended, so processing the same slot twice
leaves the same rows. The canonicalization itself mirrors ``Build_Silver`` in the
replay notebook; the tests here pin the idempotency key and the counting rule.
"""

from __future__ import annotations

import re
from typing import Any

from replay_split import DEFAULT_SLICE_MINUTES, slice_bounds

D_MAX_SECONDS: int = 2 * 60 * 60
YEAR_MONTH_PATTERN: re.Pattern[str] = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")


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
        ValueError: If the service is empty, the label is invalid, the list is
            empty, or a month is not ``YYYY-MM``.
    """
    name: str = str(service).strip()
    if not name:
        raise ValueError("service must not be empty")
    months: list[str] = sorted({str(month).strip() for month in year_months})
    if not months:
        raise ValueError("year_months must not be empty")
    invalid: list[str] = [month for month in months if not YEAR_MONTH_PATTERN.match(month)]
    if invalid:
        raise ValueError(f"invalid year_month: {invalid}")
    start: Any
    end: Any
    start, end = slice_bounds(label, slice_minutes=slice_minutes)
    start_sql: str = start.strftime("%Y-%m-%d %H:%M:%S")
    end_sql: str = end.strftime("%Y-%m-%d %H:%M:%S")
    literals: str = ", ".join(f"'{month}'" for month in months)
    return (
        f"DELETE FROM {table} WHERE service = '{name}' "
        f"AND year_month IN ({literals}) "
        f"AND pickup_ts >= TIMESTAMP '{start_sql}' "
        f"AND pickup_ts < TIMESTAMP '{end_sql}'"
    )
