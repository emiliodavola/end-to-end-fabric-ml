"""Shared strict ``YYYY-MM`` month parsing and range helpers.

The manifest, gold helpers and replay slot planner all consume the same
calendar-month contract. Keeping it here prevents their validators and
year-rollover behavior from drifting.
"""

from __future__ import annotations

import re
from datetime import datetime

MONTH_PATTERN: re.Pattern[str] = re.compile(r"^(\d{4})-(0[1-9]|1[0-2])$")


def parse_month(value: str) -> tuple[int, int]:
    """Parse a strict ``YYYY-MM`` month into ``(year, month)``.

    Args:
        value: Month string.

    Returns:
        The year and month numbers.

    Raises:
        ValueError: If the value is not a valid ``YYYY-MM`` month.
    """
    text: str = str(value)
    match: re.Match[str] | None = MONTH_PATTERN.fullmatch(text)
    if match is None:
        raise ValueError(f"invalid month {value!r}, expected YYYY-MM")
    return int(match.group(1)), int(match.group(2))


def format_month(year: int, month: int) -> str:
    """Format a year and month number as ``YYYY-MM``.

    Args:
        year: Four-digit calendar year.
        month: Month number in 1-12.

    Returns:
        The formatted month string.
    """
    return f"{year:04d}-{month:02d}"


def month_range(start: str, end: str) -> list[str]:
    """Return every inclusive ``YYYY-MM`` month from ``start`` to ``end``.

    Args:
        start: First month, as ``YYYY-MM``.
        end: Last month, as ``YYYY-MM``.

    Returns:
        The ordered list of months.

    Raises:
        ValueError: If a month is malformed or ``start`` is after ``end``.
    """
    start_year: int
    start_month: int
    end_year: int
    end_month: int
    start_year, start_month = parse_month(start)
    end_year, end_month = parse_month(end)
    if (start_year, start_month) > (end_year, end_month):
        raise ValueError(f"start {start!r} is after end {end!r}")
    months: list[str] = []
    year: int = start_year
    month: int = start_month
    while (year, month) <= (end_year, end_month):
        months.append(format_month(year, month))
        month += 1
        if month > 12:
            year, month = year + 1, 1
    return months


def previous_month(month: str) -> str:
    """Return the calendar month before ``month``.

    Args:
        month: ``YYYY-MM`` month.

    Returns:
        The previous ``YYYY-MM`` month, rolling the year when needed.

    Raises:
        ValueError: If the month is not ``YYYY-MM``.
    """
    year: int
    number: int
    year, number = parse_month(month)
    if number == 1:
        return format_month(year - 1, 12)
    return format_month(year, number - 1)


def month_bounds(month: str) -> tuple[datetime, datetime]:
    """Return the half-open local timestamp range of one month.

    Args:
        month: ``YYYY-MM`` month.

    Returns:
        ``(first_day_00:00, next_month_first_day_00:00)`` with the end exclusive.

    Raises:
        ValueError: If the month is not ``YYYY-MM``.
    """
    year: int
    number: int
    year, number = parse_month(month)
    start: datetime = datetime(year, number, 1)
    if number == 12:
        end: datetime = datetime(year + 1, 1, 1)
    else:
        end = datetime(year, number + 1, 1)
    return start, end
