"""Backward-compatible Delta maintenance helpers backed by the shared module.

Identifier validation, retention floors, SQL builders and replay slice labels
live in ``fabric_forecast.maintenance`` so the Maintenance notebook and this
script share one implementation.
"""

from __future__ import annotations

from fabric_forecast.maintenance import (
    DEFAULT_MAINTENANCE_TABLES,
    DEFAULT_RETENTION_HOURS,
    SLICE_LABEL_PATTERN,
    TABLE_NAME_PATTERN,
    maintenance_plan,
    optimize_sql,
    parse_tables,
    replay_slice_day,
    vacuum_sql,
    validate_retention_hours,
    validate_table_name,
)

__all__: list[str] = [
    "DEFAULT_MAINTENANCE_TABLES",
    "DEFAULT_RETENTION_HOURS",
    "SLICE_LABEL_PATTERN",
    "TABLE_NAME_PATTERN",
    "maintenance_plan",
    "optimize_sql",
    "parse_tables",
    "replay_slice_day",
    "vacuum_sql",
    "validate_retention_hours",
    "validate_table_name",
]
