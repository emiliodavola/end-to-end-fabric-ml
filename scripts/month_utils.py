"""Backward-compatible re-exports for the shared month helpers.

The canonical implementation lives in ``fabric_forecast.timegrid`` so the
dataplatform scripts and notebooks share one calendar-month contract.
"""

from __future__ import annotations

from fabric_forecast.timegrid import (
    MONTH_PATTERN,
    format_month,
    month_bounds,
    month_range,
    parse_month,
    previous_month,
)

__all__: list[str] = [
    "MONTH_PATTERN",
    "format_month",
    "month_bounds",
    "month_range",
    "parse_month",
    "previous_month",
]
