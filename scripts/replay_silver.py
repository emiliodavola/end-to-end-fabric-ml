"""Backward-compatible re-exports for the shared replay silver slice contract.

The canonical implementation lives in ``fabric_forecast.replay_silver`` so the
replay notebook, scripts and tests share one counting rule and scoped DELETE.
"""

from __future__ import annotations

from fabric_forecast.replay_silver import (
    CANONICAL_COLUMNS,
    D_MAX_SECONDS,
    YEAR_MONTH_PATTERN,
    is_valid_for_count,
    silver_delete_sql,
)

__all__: list[str] = [
    "CANONICAL_COLUMNS",
    "D_MAX_SECONDS",
    "YEAR_MONTH_PATTERN",
    "is_valid_for_count",
    "silver_delete_sql",
]
