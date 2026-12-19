"""Backward-compatible re-exports for the shared replay slot split helpers.

The canonical implementation lives in ``fabric_forecast.replay_split`` so the
replay notebook, scripts and tests share one slot-label, split and month contract.
"""

from __future__ import annotations

from fabric_forecast.replay_split import (
    DEFAULT_D_MAX_HOURS,
    DEFAULT_SLICE_MINUTES,
    DEFAULT_TIMEZONE,
    LABEL_FORMAT,
    PICKUP_COLUMNS,
    REPLAY_ROOT,
    chunk_path,
    finalized_local_hour,
    finalized_local_hours,
    is_clock_only,
    local_label,
    month_bounds,
    previous_month,
    replay_month_bounds,
    slice_bounds,
    slot_aware,
    slot_from_label,
    slot_label,
    slot_to_aware,
)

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
