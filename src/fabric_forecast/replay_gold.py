"""Gold slice writes for the 15-minute replay (D20/D25).

The replay cannot reuse the bulk ``Build_Gold`` hourly builder: that builder
overwrites the whole dense month grid and zero-fills future hours, so serving
would advance on incomplete data. This module owns the pure contract of a slice
write:

- an hour is final only at ``h + 1 h + D_max`` (D25); only finalized hours are
  written, so a partial hour never reaches ``gold_demand_hourly``;
- a finalized hour with no trips is a real zero and is written as such; a future
  hour is never written;
- the upsert is a MERGE on ``(service, pickup_hour)`` (D20/S10), so processing the
  same slice twice leaves the same row.

The DST fold flag uses the caller's IANA timezone (``America/New_York`` by
default), matching the original replay contract.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from fabric_forecast.timegrid import DEFAULT_D_MAX_HOURS
from fabric_forecast.validation import validate_identifier, validate_table_name

DEFAULT_TIMEZONE: str = "America/New_York"
GOLD_HOURLY_TABLE: str = "gold_demand_hourly"
GOLD_HOURLY_COLUMNS: tuple[str, ...] = (
    "service",
    "pickup_hour",
    "trips",
    "year_month",
    "hour_of_day",
    "weekday_iso",
    "iso_year",
    "iso_week",
    "is_dst_fold",
)
GOLD_COLUMNS: list[str] = list(GOLD_HOURLY_COLUMNS)

__all__: list[str] = [
    "DEFAULT_D_MAX_HOURS",
    "DEFAULT_TIMEZONE",
    "GOLD_COLUMNS",
    "GOLD_HOURLY_COLUMNS",
    "GOLD_HOURLY_TABLE",
    "finalized_hour",
    "finalized_hours_between",
    "gold_hour_row",
    "gold_rows",
    "hourly_merge_sql",
    "hours_from_watermark",
    "hours_to_write",
]


def finalized_hour(slice_id: datetime, *, d_max_hours: int = DEFAULT_D_MAX_HOURS) -> datetime:
    """Return the last hour whose count is final at a replay slot.

    D25: the count for hour ``h`` is final at ``h + 1 h + D_max``, because a trip
    that starts in the last minute of the hour can last up to ``D_max``.

    Args:
        slice_id: Simulated slot start in UTC.
        d_max_hours: Maximum accepted trip duration in hours.

    Returns:
        The finalized hour, truncated to the hour.

    Raises:
        ValueError: If the slot is naive or ``d_max_hours`` is negative.
    """
    if slice_id.tzinfo is None:
        raise ValueError("slice_id must be timezone-aware")
    if d_max_hours < 0:
        raise ValueError("d_max_hours must be non-negative")
    return (slice_id - timedelta(hours=d_max_hours + 1)).replace(minute=0, second=0, microsecond=0)


def finalized_hours_between(
    start: datetime,
    end: datetime,
    *,
    d_max_hours: int = DEFAULT_D_MAX_HOURS,
) -> list[datetime]:
    """Return every finalized hour between two slots, oldest first.

    Args:
        start: First slot, inclusive.
        end: Last slot, inclusive.
        d_max_hours: Maximum accepted trip duration in hours.

    Returns:
        The finalized hours from ``start`` through ``end``.

    Raises:
        ValueError: If a slot is naive or ``end`` is before ``start``.
    """
    if start.tzinfo is None or end.tzinfo is None:
        raise ValueError("slots must be timezone-aware")
    if end < start:
        raise ValueError("end must not be before start")
    first: datetime = finalized_hour(start, d_max_hours=d_max_hours)
    last: datetime = finalized_hour(end, d_max_hours=d_max_hours)
    count: int = int((last - first).total_seconds() // 3600) + 1
    return [first + timedelta(hours=index) for index in range(count)]


def hours_to_write(
    previous_slice: datetime | None,
    slice_id: datetime,
    *,
    d_max_hours: int = DEFAULT_D_MAX_HOURS,
) -> list[datetime]:
    """Return the hours that a slot newly finalizes and must write.

    Args:
        previous_slice: Last processed slot, or ``None`` on the first tick.
        slice_id: Slot being processed.
        d_max_hours: Maximum accepted trip duration in hours.

    Returns:
        The finalized hours not written by the previous slot. A 15-minute tick
        returns at most one hour; an accelerated gap returns every skipped hour.

    Raises:
        ValueError: If ``slice_id`` is naive or before ``previous_slice``.
    """
    if previous_slice is None:
        return [finalized_hour(slice_id, d_max_hours=d_max_hours)]
    if slice_id < previous_slice:
        raise ValueError("slice_id must not be before previous_slice")
    previous_hour: datetime = finalized_hour(previous_slice, d_max_hours=d_max_hours)
    return [
        hour
        for hour in finalized_hours_between(previous_slice, slice_id, d_max_hours=d_max_hours)
        if hour > previous_hour
    ]


def hours_from_watermark(
    watermark: datetime | None,
    finalized: datetime,
    *,
    not_before: datetime | None = None,
    not_after: datetime | None = None,
) -> list[datetime]:
    """Return the finalized hours still missing after a gold watermark.

    Gold writes are watermark-driven, not slot-driven: a leading run of
    quarantined or skipped slots must not drop the hours that were finalized
    meanwhile, and an accelerated pass writes every skipped hour.

    Args:
        watermark: Last finalized hour already written, or ``None``.
        finalized: Last hour finalized by the current slot.
        not_before: Optional lower bound (the replay month start).
        not_after: Optional upper bound (the replay month's last hour).

    Returns:
        The missing hours, oldest first.

    Raises:
        ValueError: If a timestamp is timezone-aware, a bound is not an exact
            hour, or ``watermark`` is after ``finalized``.
    """
    for value in (watermark, finalized, not_before, not_after):
        if value is None:
            continue
        if value.tzinfo is not None:
            raise ValueError("hours must be naive local wall time")
        if value.minute or value.second or value.microsecond:
            raise ValueError("hours must be truncated to the hour")
    if watermark is not None and watermark > finalized:
        return []
    first: datetime = finalized if watermark is None else watermark + timedelta(hours=1)
    if watermark is None and not_before is not None:
        first = not_before
    elif not_before is not None:
        first = max(first, not_before)
    last: datetime = finalized if not_after is None else min(finalized, not_after)
    if last < first:
        return []
    count: int = int((last - first).total_seconds() // 3600) + 1
    return [first + timedelta(hours=index) for index in range(count)]


def gold_hour_row(
    service: str,
    pickup_hour: datetime,
    trips: int,
    *,
    timezone: str = DEFAULT_TIMEZONE,
) -> dict[str, object]:
    """Build one ``gold_demand_hourly`` row for a finalized local hour.

    Args:
        service: Channel name.
        pickup_hour: Naive New York local wall-time hour.
        trips: Final trip count for the hour; zero is a real value.
        timezone: IANA timezone for the local calendar features.

    Returns:
        The row with the documented ``gold_demand_hourly`` columns.

    Raises:
        ValueError: If the service is empty, the hour is not a naive exact hour or
            the trip count is negative.
    """
    if not str(service).strip():
        raise ValueError("service must not be empty")
    if pickup_hour.tzinfo is not None:
        raise ValueError("pickup_hour must be naive New York local wall time")
    if pickup_hour.minute or pickup_hour.second or pickup_hour.microsecond:
        raise ValueError("pickup_hour must be truncated to the hour")
    count: int = int(trips)
    if count < 0:
        raise ValueError("trips must be non-negative")
    zone: ZoneInfo = ZoneInfo(timezone)
    first: datetime = pickup_hour.replace(tzinfo=zone)
    second: datetime = pickup_hour.replace(tzinfo=zone, fold=1)
    iso: Any = pickup_hour.isocalendar()
    return {
        "service": str(service),
        "pickup_hour": pickup_hour,
        "trips": count,
        "year_month": pickup_hour.strftime("%Y-%m"),
        "hour_of_day": pickup_hour.hour,
        "weekday_iso": iso.weekday,
        "iso_year": iso.year,
        "iso_week": iso.week,
        "is_dst_fold": first.utcoffset() != second.utcoffset(),
    }


def gold_rows(
    service: str,
    hours: list[datetime],
    trips_by_hour: Mapping[datetime, int],
    *,
    timezone: str = DEFAULT_TIMEZONE,
) -> list[dict[str, object]]:
    """Build the complete-hour rows for a set of finalized hours.

    A finalized hour without a count is a real zero; it is written, not omitted,
    so the dense hourly contract of D6 holds for the hours already finalized.

    Args:
        service: Channel name.
        hours: Finalized local hours, oldest first.
        trips_by_hour: Count per hour; missing hours are written as zero.
        timezone: IANA timezone for the local calendar features.

    Returns:
        One row per hour, in the given order.
    """
    return [
        gold_hour_row(
            service,
            hour,
            int(trips_by_hour.get(hour, 0)),
            timezone=timezone,
        )
        for hour in hours
    ]


def hourly_merge_sql(
    table: str = GOLD_HOURLY_TABLE,
    view: str = "_replay_hourly",
) -> str:
    """Return the MERGE that upserts finalized hours by their key.

    Args:
        table: Target Delta table.
        view: Temporary view that holds the staged rows.

    Returns:
        The SQL text.

    Raises:
        ValueError: If the table name or view identifier is invalid.
    """
    table_name: str = validate_table_name(table)
    view_name: str = validate_identifier(view, kind="view")
    return (
        f"MERGE INTO {table_name} AS target USING {view_name} AS source "
        "ON target.service = source.service "
        "AND target.pickup_hour = source.pickup_hour "
        "WHEN MATCHED THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *"
    )
