"""Backward-compatible re-exports for the shared replay gold slice contract.

The canonical implementation lives in ``fabric_forecast.replay_gold`` so the
replay notebook, scripts and tests share one watermark and MERGE contract.
"""

from __future__ import annotations

from fabric_forecast.replay_gold import (
    DEFAULT_D_MAX_HOURS,
    DEFAULT_TIMEZONE,
    GOLD_COLUMNS,
    GOLD_HOURLY_COLUMNS,
    GOLD_HOURLY_TABLE,
    finalized_hour,
    finalized_hours_between,
    gold_hour_row,
    gold_rows,
    hourly_merge_sql,
    hours_from_watermark,
    hours_to_write,
)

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
