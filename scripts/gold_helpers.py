"""Backward-compatible gold-layer helpers backed by shared pure modules.

The validation, calendar-month and US daylight-saving rules live in
``fabric_forecast.validation`` and ``fabric_forecast.timegrid`` so the
dataplatform scripts and notebooks share one implementation. This module keeps
the existing gold-helper imports working, including loading the canonical
ingestion window from ``conf/window.json`` when no window is supplied.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import window_config

from fabric_forecast.timegrid import (
    DEFAULT_D_MAX_HOURS,
    DEFAULT_HORIZON_HOURS,
    YEAR_MONTH_PATTERN,
    dst_hours,
    is_dst_fold,
    is_dst_skip,
    month_range,
    nth_sunday,
    origin_bounds,
    parse_month,
    us_dst_transition_dates,
)
from fabric_forecast.timegrid import month_range_bounds as month_bounds
from fabric_forecast.validation import (
    IDENTIFIER_PATTERN,
    PATH_COMPONENT_PATTERN,
    RESET_TABLE_PATTERN,
    SLICE_LABEL_PATTERN,
    TABLE_NAME_PATTERN,
    TABLE_SUFFIX_PATTERN,
    VALID_SERVICES,
    validate_identifier,
    validate_path_component,
    validate_relative_path,
    validate_reset_table,
    validate_service,
    validate_slice_label,
    validate_table_name,
    validate_table_suffix,
)
from fabric_forecast.validation import validate_gold_config as _shared_validate_gold_config

__all__: list[str] = [
    "DEFAULT_D_MAX_HOURS",
    "DEFAULT_HORIZON_HOURS",
    "IDENTIFIER_PATTERN",
    "PATH_COMPONENT_PATTERN",
    "RESET_TABLE_PATTERN",
    "SLICE_LABEL_PATTERN",
    "TABLE_NAME_PATTERN",
    "TABLE_SUFFIX_PATTERN",
    "VALID_SERVICES",
    "YEAR_MONTH_PATTERN",
    "dst_hours",
    "is_dst_fold",
    "is_dst_skip",
    "month_bounds",
    "month_range",
    "nth_sunday",
    "origin_bounds",
    "parse_month",
    "us_dst_transition_dates",
    "validate_gold_config",
    "validate_identifier",
    "validate_path_component",
    "validate_relative_path",
    "validate_reset_table",
    "validate_service",
    "validate_slice_label",
    "validate_table_name",
    "validate_table_suffix",
]


def validate_gold_config(
    config: Mapping[str, Any],
    window: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Validate and normalise the gold builder configuration.

    Args:
        config: Parsed ``conf/gold.json`` mapping.
        window: Optional window mapping; defaults to ``conf/window.json``.

    Returns:
        A normalised mapping with a concrete service list, validated months and
        integer horizon/``D_max`` values.

    Raises:
        ValueError: If a service, month, horizon or ``D_max`` is invalid.
    """
    resolved_window: Mapping[str, Any]
    if window is None:
        loaded: window_config.IngestionWindow = window_config.load_window()
        resolved_window = {
            "start_month": loaded.start_month,
            "end_month": loaded.end_month,
        }
    else:
        resolved_window = window
    return _shared_validate_gold_config(config, resolved_window)
