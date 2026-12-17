"""Pure helpers for the gold layer configuration, time grid and DST rules.

The Fabric notebook cannot import repository modules, so it carries an inline
copy of the small DST and month helpers. This module is the canonical, testable
version of that logic and is exercised by ``tests/test_gold_helpers.py``.

Timestamps in the NYC TLC data are New York local wall time with no UTC offset.
The gold layer keeps them as naive labels (a fixed UTC Spark session time zone)
and flags daylight-saving folds with the US rule below; it never converts them
to another time zone.
"""

from __future__ import annotations

import re
from calendar import monthrange
from collections.abc import Mapping
from datetime import date, datetime, timedelta
from typing import Any

VALID_SERVICES: tuple[str, ...] = ("yellow", "green", "fhv", "fhvhv")
DEFAULT_HORIZON_HOURS: int = 168
DEFAULT_D_MAX_HOURS: int = 2
IDENTIFIER_PATTERN: re.Pattern[str] = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
TABLE_NAME_PATTERN: re.Pattern[str] = re.compile(
    r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){0,3}$"
)
TABLE_SUFFIX_PATTERN: re.Pattern[str] = re.compile(r"^(?:_[A-Za-z0-9_]+)?$")
SLICE_LABEL_PATTERN: re.Pattern[str] = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{4}$")
YEAR_MONTH_PATTERN: re.Pattern[str] = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
PATH_COMPONENT_PATTERN: re.Pattern[str] = re.compile(r"^[A-Za-z0-9._-]+$")
RESET_TABLE_PATTERN: re.Pattern[str] = re.compile(
    r"^(?:bronze_(?:yellow|green|fhv|fhvhv)(?:_\d{4}_\d{2})?|bronze_ingest_log)$"
)


def validate_identifier(value: str, *, kind: str = "identifier") -> str:
    """Validate a plain SQL identifier against a strict allowlist pattern.

    Args:
        value: Candidate identifier.
        kind: Human-readable identifier kind for error messages.

    Returns:
        The unchanged identifier.

    Raises:
        ValueError: If the identifier contains unsafe characters.
    """
    text: str = str(value).strip()
    if not IDENTIFIER_PATTERN.fullmatch(text):
        raise ValueError(f"invalid {kind}: {value!r}")
    return text


def validate_table_name(value: str) -> str:
    """Validate a table reference (plain or schema-qualified identifier).

    Args:
        value: Candidate table name.

    Returns:
        The unchanged table name.

    Raises:
        ValueError: If the table name contains unsafe characters.
    """
    text: str = str(value).strip()
    if not TABLE_NAME_PATTERN.fullmatch(text):
        raise ValueError(f"invalid table name: {value!r}")
    return text


def validate_table_suffix(value: str) -> str:
    """Validate a replay table suffix (empty or underscore-prefixed identifier).

    Args:
        value: Candidate suffix.

    Returns:
        The unchanged suffix.

    Raises:
        ValueError: If the suffix contains unsafe characters.
    """
    text: str = str(value).strip()
    if not TABLE_SUFFIX_PATTERN.fullmatch(text):
        raise ValueError(f"invalid table suffix: {value!r}")
    return text


def validate_service(value: str) -> str:
    """Validate a service/channel name against the known allowlist.

    Args:
        value: Candidate service name.

    Returns:
        The lower-cased service name.

    Raises:
        ValueError: If the service is not one of the four channels.
    """
    text: str = str(value).strip().lower()
    if text not in VALID_SERVICES:
        raise ValueError(f"invalid service: {value!r}")
    return text


def validate_slice_label(value: str) -> str:
    """Validate a replay slot label (``YYYY-MM-DDTHHMM``).

    Args:
        value: Candidate label.

    Returns:
        The unchanged label.

    Raises:
        ValueError: If the label is malformed.
    """
    text: str = str(value).strip()
    if not SLICE_LABEL_PATTERN.fullmatch(text):
        raise ValueError(f"invalid slice label: {value!r}")
    return text


def validate_path_component(value: str) -> str:
    """Validate one relative lakehouse path component (no traversal/separators).

    Args:
        value: Candidate component such as a service or slot label.

    Returns:
        The unchanged component.

    Raises:
        ValueError: If the component is empty, traverses or contains separators.
    """
    text: str = str(value).strip()
    if text in ("", ".", "..") or not PATH_COMPONENT_PATTERN.fullmatch(text):
        raise ValueError(f"invalid path component: {value!r}")
    return text


def validate_relative_path(value: str) -> str:
    """Validate a relative lakehouse path with safe components.

    Args:
        value: Candidate relative path such as ``Files/_replay``.

    Returns:
        The unchanged relative path.

    Raises:
        ValueError: If the path is absolute, contains traversal or unsafe characters.
    """
    text: str = str(value).strip()
    if not text or text.startswith(("/", "\\")) or "\\" in text or ":" in text:
        raise ValueError(f"invalid relative path: {value!r}")
    parts: list[str] = text.split("/")
    for part in parts:
        validate_path_component(part)
    return text


def validate_reset_table(value: str) -> str:
    """Validate a table name allowed in ``reset_tables``.

    Args:
        value: Candidate bronze/log table name.

    Returns:
        The unchanged table name.

    Raises:
        ValueError: If the table is not an allowed bronze/log reset target.
    """
    text: str = str(value).strip()
    if not RESET_TABLE_PATTERN.fullmatch(text):
        raise ValueError(f"invalid reset table: {value!r}")
    return text


def month_range(start: str, end: str) -> list[str]:
    """Return every inclusive ``YYYY-MM`` month from ``start`` to ``end``.

    Args:
        start: First month, as ``YYYY-MM``.
        end: Last month, as ``YYYY-MM``.

    Returns:
        The ordered month list.

    Raises:
        ValueError: If either month is malformed or ``start`` is after ``end``.
    """
    start_year: int
    start_number: int
    end_year: int
    end_number: int
    start_year, start_number = parse_month(start)
    end_year, end_number = parse_month(end)
    if (start_year, start_number) > (end_year, end_number):
        raise ValueError(f"start month {start!r} is after end month {end!r}")
    months: list[str] = []
    year: int = start_year
    month: int = start_number
    while (year, month) <= (end_year, end_number):
        months.append(f"{year:04d}-{month:02d}")
        month += 1
        if month > 12:
            year, month = year + 1, 1
    return months


def parse_month(value: str) -> tuple[int, int]:
    """Parse a ``YYYY-MM`` string into ``(year, month)``.

    Args:
        value: Month string to parse.

    Returns:
        The year and month numbers.

    Raises:
        ValueError: If the string is not a valid ``YYYY-MM`` month.
    """
    parts: list[str] = value.split("-")
    if len(parts) != 2:
        raise ValueError(f"month must be YYYY-MM: {value!r}")
    try:
        year: int = int(parts[0])
        month: int = int(parts[1])
    except ValueError as exc:
        raise ValueError(f"month must be YYYY-MM: {value!r}") from exc
    if not 1 <= month <= 12:
        raise ValueError(f"month out of range in {value!r}")
    return year, month


def month_bounds(start_month: str, end_month: str) -> tuple[datetime, datetime]:
    """Return the first hour of ``start_month`` and the last hour of ``end_month``.

    Args:
        start_month: First month, as ``YYYY-MM``.
        end_month: Last month, as ``YYYY-MM``.

    Returns:
        ``(first_hour, last_hour)`` as naive local wall-time datetimes.
    """
    start_year: int
    start_number: int
    end_year: int
    end_number: int
    start_year, start_number = parse_month(start_month)
    end_year, end_number = parse_month(end_month)
    first: datetime = datetime(start_year, start_number, 1)
    last_day: int = monthrange(end_year, end_number)[1]
    last: datetime = datetime(end_year, end_number, last_day, 23)
    return first, last


def nth_sunday(year: int, month: int, number: int) -> date:
    """Return the ``number``-th Sunday of a month.

    Args:
        year: Calendar year.
        month: Calendar month (1-12).
        number: Which Sunday (1-based).

    Returns:
        The requested date.
    """
    first: date = date(year, month, 1)
    offset: int = (6 - first.weekday()) % 7
    return first + timedelta(days=offset + 7 * (number - 1))


def us_dst_transition_dates(year: int) -> tuple[date, date]:
    """Return the US spring-forward and fall-back dates for a year.

    Since 2007 the US rule is the second Sunday of March at 02:00 local and the
    first Sunday of November at 02:00 local.

    Args:
        year: Calendar year.

    Returns:
        ``(spring_forward_date, fall_back_date)``.
    """
    return nth_sunday(year, 3, 2), nth_sunday(year, 11, 1)


def dst_hours(start_year: int, end_year: int, fold: bool) -> set[datetime]:
    """Return the nonexistent or duplicated local hours across a year range.

    Args:
        start_year: First year, inclusive.
        end_year: Last year, inclusive.
        fold: When true, return the duplicated fall-back 01:00 hours; otherwise
            the nonexistent spring-forward 02:00 hours.

    Returns:
        The set of affected naive local datetimes.
    """
    hours: set[datetime] = set()
    for year in range(start_year, end_year + 1):
        spring: date
        fall: date
        spring, fall = us_dst_transition_dates(year)
        if fold:
            hours.add(datetime(fall.year, fall.month, fall.day, 1))
        else:
            hours.add(datetime(spring.year, spring.month, spring.day, 2))
    return hours


def is_dst_fold(moment: datetime) -> bool:
    """Return whether a local wall-time hour is the duplicated fall-back hour.

    Args:
        moment: Naive local datetime.

    Returns:
        True when the datetime is 01:00 on a US fall-back date.
    """
    if moment.hour != 1:
        return False
    fall: date
    _spring: date
    _spring, fall = us_dst_transition_dates(moment.year)
    return moment.date() == fall


def is_dst_skip(moment: datetime) -> bool:
    """Return whether a local wall-time hour does not exist (spring forward).

    Args:
        moment: Naive local datetime.

    Returns:
        True when the datetime is 02:00 on a US spring-forward date.
    """
    if moment.hour != 2:
        return False
    spring: date
    _fall: date
    spring, _fall = us_dst_transition_dates(moment.year)
    return moment.date() == spring


def origin_bounds(
    grid_start: datetime,
    grid_end: datetime,
    horizon_hours: int = DEFAULT_HORIZON_HOURS,
    d_max_hours: int = DEFAULT_D_MAX_HOURS,
) -> tuple[datetime, datetime]:
    """Return the first and last forecast origins for a demand grid.

    The first origin is the first local midnight with ``horizon_hours`` of
    history before ``f = origin - D_max - 1 h``; the last origin is the latest
    midnight whose ``origin + horizon_hours - 1`` hour still falls inside the
    grid.

    Args:
        grid_start: First hour of the demand grid.
        grid_end: Last hour of the demand grid.
        horizon_hours: Forecast horizon length (168).
        d_max_hours: Counting bound ``D_max`` in hours (2).

    Returns:
        ``(first_origin, last_origin)`` as naive local datetimes at midnight.

    Raises:
        ValueError: If the grid is too short for one forecast origin.
    """
    warmup_hours: int = horizon_hours + d_max_hours + 1
    candidate: datetime = grid_start + timedelta(hours=warmup_hours)
    first: datetime = candidate.replace(hour=0, minute=0, second=0, microsecond=0)
    if first < candidate:
        first += timedelta(days=1)
    latest: datetime = grid_end - timedelta(hours=horizon_hours - 1)
    last: datetime = latest.replace(hour=0, minute=0, second=0, microsecond=0)
    if first > last:
        raise ValueError(
            f"grid {grid_start.isoformat()}..{grid_end.isoformat()} is too short "
            f"for a {horizon_hours}-hour origin"
        )
    return first, last


def validate_gold_config(config: Mapping[str, Any]) -> dict[str, Any]:
    """Validate and normalise the gold builder configuration.

    Args:
        config: Parsed ``conf/gold.json`` mapping.

    Returns:
        A normalised mapping with a concrete service list, validated months and
        integer horizon/``D_max`` values.

    Raises:
        ValueError: If a service, month, horizon or ``D_max`` is invalid.
    """
    raw_services: Any = config.get("services") or []
    services: list[str] = []
    for service in raw_services:
        name: str = str(service).strip()
        if not name:
            continue
        if name not in VALID_SERVICES:
            raise ValueError(f"unknown service: {name!r}")
        if name not in services:
            services.append(name)
    if not services:
        services = list(VALID_SERVICES)

    start_month: str = str(config.get("start_month", "2019-02"))
    end_month: str = str(config.get("end_month", "2026-07"))
    month_range(start_month, end_month)

    horizon_hours: int = int(config.get("horizon_hours", DEFAULT_HORIZON_HOURS))
    d_max_hours: int = int(config.get("d_max_hours", DEFAULT_D_MAX_HOURS))
    if horizon_hours <= 0:
        raise ValueError("horizon_hours must be positive")
    if d_max_hours < 0:
        raise ValueError("d_max_hours must be non-negative")

    return {
        "services": services,
        "start_month": start_month,
        "end_month": end_month,
        "horizon_hours": horizon_hours,
        "d_max_hours": d_max_hours,
        "reset_tables": bool(config.get("reset_tables", False)),
    }
