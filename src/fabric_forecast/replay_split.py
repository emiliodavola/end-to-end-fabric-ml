"""Per-slot split, slot labels and replay-month bounds for the August replay (D9).

The pre-split turns the August monthly files into day-batched parquet folders
partitioned by the 15-minute slot label, so a replay cycle reads only its chunk
instead of scanning the month. Labels are naive New York local wall time
(matching the gold hour keys) in a path-safe format without colons; the finality
arithmetic is timezone-aware.

Calendar-month and DST helpers are re-exported from ``fabric_forecast.timegrid``
so the replay shares one calendar contract with the rest of the data platform.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from fabric_forecast.replay import DEFAULT_SLICE_MINUTES, as_utc
from fabric_forecast.replay_gold import (
    DEFAULT_D_MAX_HOURS,
    DEFAULT_TIMEZONE,
    finalized_hour,
    hours_to_write,
)
from fabric_forecast.timegrid import month_bounds, month_range_bounds, previous_month
from fabric_forecast.validation import validate_slice_label

REPLAY_ROOT: str = "Files/_replay"
LABEL_FORMAT: str = "%Y-%m-%dT%H%M"
PICKUP_COLUMNS: dict[str, str] = {
    "yellow": "tpep_pickup_datetime",
    "green": "lpep_pickup_datetime",
    "fhv": "pickup_datetime",
    "fhvhv": "pickup_datetime",
}

__all__: list[str] = [
    "DEFAULT_D_MAX_HOURS",
    "DEFAULT_SLICE_MINUTES",
    "DEFAULT_TIMEZONE",
    "LABEL_FORMAT",
    "PICKUP_COLUMNS",
    "REPLAY_ROOT",
    "chunk_path",
    "finalized_local_hour",
    "finalized_local_hours",
    "is_clock_only",
    "local_label",
    "month_bounds",
    "previous_month",
    "replay_month_bounds",
    "slice_bounds",
    "slot_aware",
    "slot_from_label",
    "slot_label",
    "slot_to_aware",
]


def slot_label(value: datetime, *, slice_minutes: int = DEFAULT_SLICE_MINUTES) -> str:
    """Return the path-safe label of the slot that contains a local timestamp.

    Args:
        value: Naive New York local wall time.
        slice_minutes: Slot width in minutes.

    Returns:
        The slot label, for example ``2026-08-01T0015``.

    Raises:
        ValueError: If the value is timezone-aware or the width is not positive.
    """
    if value.tzinfo is not None:
        raise ValueError("value must be naive New York local wall time")
    if slice_minutes <= 0:
        raise ValueError("slice_minutes must be positive")
    start: datetime = value.replace(
        minute=(value.minute // slice_minutes) * slice_minutes,
        second=0,
        microsecond=0,
    )
    return start.strftime(LABEL_FORMAT)


def slot_from_label(label: str) -> datetime:
    """Parse a slot label to a naive local datetime.

    Args:
        label: Slot label in ``LABEL_FORMAT``.

    Returns:
        The naive local slot start.

    Raises:
        ValueError: If the label does not use the expected format.
    """
    try:
        text: str = validate_slice_label(label)
        value: datetime = datetime.strptime(text, LABEL_FORMAT)
    except ValueError as error:
        raise ValueError(f"invalid slot label {label!r}") from error
    return value


def slice_bounds(
    label: str,
    *,
    slice_minutes: int = DEFAULT_SLICE_MINUTES,
) -> tuple[datetime, datetime]:
    """Return the half-open local range of one slot.

    Args:
        label: Slot label.
        slice_minutes: Slot width in minutes.

    Returns:
        ``(start, end)`` with ``end`` exclusive.

    Raises:
        ValueError: If the width is not positive.
    """
    if slice_minutes <= 0:
        raise ValueError("slice_minutes must be positive")
    start: datetime = slot_from_label(label)
    return start, start + timedelta(minutes=slice_minutes)


def chunk_path(
    service: str,
    label: str,
    *,
    root: str = REPLAY_ROOT,
) -> str:
    """Return the lakehouse-relative folder of one service's slot chunk.

    Args:
        service: Channel name.
        label: Slot label.
        root: Replay root under ``Files``.

    Returns:
        The chunk folder, for example ``Files/_replay/yellow/slice_label=...``.

    Raises:
        ValueError: If the service is empty or the label is invalid.
    """
    name: str = str(service).strip()
    if not name:
        raise ValueError("service must not be empty")
    slot_from_label(label)
    return f"{root}/{name}/slice_label={label}"


def slot_to_aware(label: str, *, timezone: str = DEFAULT_TIMEZONE) -> datetime:
    """Attach the New York timezone to a local slot label.

    Args:
        label: Slot label.
        timezone: IANA timezone.

    Returns:
        The timezone-aware slot start.
    """
    return slot_from_label(label).replace(tzinfo=ZoneInfo(timezone))


def slot_aware(label: str, *, timezone: str = DEFAULT_TIMEZONE) -> datetime:
    """Attach the New York timezone to a local slot label.

    Args:
        label: Slot label.
        timezone: IANA timezone.

    Returns:
        The timezone-aware slot start.
    """
    return slot_to_aware(label, timezone=timezone)


def local_label(value: datetime, *, timezone: str = DEFAULT_TIMEZONE) -> str:
    """Return the local slot label of a simulated slot.

    Args:
        value: Simulated slot start, naive or aware.
        timezone: IANA timezone of the replay slots.

    Returns:
        The path-safe local slot label.
    """
    return as_utc(value).astimezone(ZoneInfo(timezone)).strftime(LABEL_FORMAT)


def finalized_local_hour(
    label: str,
    *,
    timezone: str = DEFAULT_TIMEZONE,
    d_max_hours: int = DEFAULT_D_MAX_HOURS,
) -> datetime:
    """Return the naive local hour finalized by one slot (D25).

    Args:
        label: Slot label.
        timezone: IANA timezone of the replay slots.
        d_max_hours: Maximum accepted trip duration in hours.

    Returns:
        The finalized local hour as naive wall time.
    """
    aware: datetime = finalized_hour(
        slot_to_aware(label, timezone=timezone), d_max_hours=d_max_hours
    )
    return aware.astimezone(ZoneInfo(timezone)).replace(tzinfo=None)


def finalized_local_hours(
    previous_label: str | None,
    current_label: str,
    *,
    timezone: str = DEFAULT_TIMEZONE,
    d_max_hours: int = DEFAULT_D_MAX_HOURS,
    not_before: datetime | None = None,
) -> list[datetime]:
    """Return the local hours that a slot newly finalizes.

    Args:
        previous_label: Last processed slot label, or ``None`` on the first tick.
        current_label: Slot being processed.
        timezone: IANA timezone of the replay slots.
        d_max_hours: Maximum accepted trip duration in hours.
        not_before: Optional local lower bound; earlier hours are dropped (the
            bulk month already owns them).

    Returns:
        The finalized local hours, oldest first.

    Raises:
        ValueError: If the current label is before the previous one.
    """
    current: datetime = slot_to_aware(current_label, timezone=timezone)
    previous: datetime | None = (
        slot_to_aware(previous_label, timezone=timezone) if previous_label else None
    )
    hours: list[datetime] = hours_to_write(previous, current, d_max_hours=d_max_hours)
    local: list[datetime] = [
        hour.astimezone(ZoneInfo(timezone)).replace(tzinfo=None) for hour in hours
    ]
    if not_before is not None:
        local = [hour for hour in local if hour >= not_before]
    return local


def replay_month_bounds(start_label: str) -> tuple[datetime, datetime]:
    """Return the first and last local hour of the replay month.

    Args:
        start_label: First configured slot label of the replay.

    Returns:
        ``(first_hour, last_hour)``; the last hour is 23:00 of the month's last
        day, so clock-only next-month slots cannot write next-month rows.
    """
    start: datetime = slot_from_label(start_label)
    month: str = f"{start.year:04d}-{start.month:02d}"
    return month_range_bounds(month, month)


def is_clock_only(label: str, *, start_label: str) -> bool:
    """Return whether a slot only advances the clock past the source month.

    The last hours of the replay month are finalized after midnight on the first
    of the next month; those slots have no source chunk and must not write
    silver, but they still write the gold hours they finalize.

    Args:
        label: Slot label.
        start_label: First configured slot label of the replay.

    Returns:
        ``True`` when the slot belongs to a later month than the replay start.
    """
    start: datetime = slot_from_label(start_label)
    return slot_from_label(label).strftime("%Y-%m") > start.strftime("%Y-%m")
