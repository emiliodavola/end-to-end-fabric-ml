"""Per-slot split and slot labels for the August replay (D9).

The pre-split turns the four August monthly files into one parquet folder per
15-minute slot, so a replay cycle reads only its chunk instead of scanning the
month. Labels are naive New York local wall time (matching the gold hour keys)
in a path-safe format without colons; the finality arithmetic is timezone-aware.

The replay notebook mirrors these small functions because the dataplatform
workspace has no Environment wheel; the tests here are the contract.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from replay_gold import DEFAULT_D_MAX_HOURS, DEFAULT_TIMEZONE, hours_to_write

DEFAULT_SLICE_MINUTES: int = 15
REPLAY_ROOT: str = "Files/_replay"
LABEL_FORMAT: str = "%Y-%m-%dT%H%M"
PICKUP_COLUMNS: dict[str, str] = {
    "yellow": "tpep_pickup_datetime",
    "green": "lpep_pickup_datetime",
    "fhv": "pickup_datetime",
    "fhvhv": "pickup_datetime",
}


def previous_month(month: str) -> str:
    """Return the calendar month before ``month``.

    Args:
        month: ``YYYY-MM`` month.

    Returns:
        The previous ``YYYY-MM`` month, rolling the year when needed.

    Raises:
        ValueError: If the month is not ``YYYY-MM``.
    """
    parts: list[str] = str(month).split("-")
    if (
        len(parts) != 2
        or len(parts[0]) != 4
        or len(parts[1]) != 2
        or not parts[0].isdigit()
        or not parts[1].isdigit()
    ):
        raise ValueError(f"month must be YYYY-MM: {month!r}")
    year: int = int(parts[0])
    number: int = int(parts[1])
    if not 1 <= number <= 12:
        raise ValueError(f"month out of range: {month!r}")
    if number == 1:
        return f"{year - 1:04d}-12"
    return f"{year:04d}-{number - 1:02d}"


def month_bounds(month: str) -> tuple[datetime, datetime]:
    """Return the half-open local timestamp range of one month.

    Args:
        month: ``YYYY-MM`` month.

    Returns:
        ``(first_day_00:00, next_month_first_day_00:00)`` with the end exclusive.

    Raises:
        ValueError: If the month is not ``YYYY-MM``.
    """
    parts: list[str] = str(month).split("-")
    if (
        len(parts) != 2
        or len(parts[0]) != 4
        or len(parts[1]) != 2
        or not parts[0].isdigit()
        or not parts[1].isdigit()
    ):
        raise ValueError(f"month must be YYYY-MM: {month!r}")
    year: int = int(parts[0])
    number: int = int(parts[1])
    if not 1 <= number <= 12:
        raise ValueError(f"month out of range: {month!r}")
    start: datetime = datetime(year, number, 1)
    if number == 12:
        end: datetime = datetime(year + 1, 1, 1)
    else:
        end = datetime(year, number + 1, 1)
    return start, end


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
        value: datetime = datetime.strptime(label, LABEL_FORMAT)
    except ValueError as error:
        raise ValueError(f"invalid slot label {label!r}; expected {LABEL_FORMAT}") from error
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
