"""Backward-compatible bronze ingest log helpers backed by the shared module.

The audit row shapes and run-level merge keys live in
``fabric_forecast.ingest`` so the Ingest_Bronze notebook and this script share
one implementation.
"""

from __future__ import annotations

from fabric_forecast.ingest import (
    LOG_COLUMNS,
    LOG_SCHEMA,
    failure_log_row,
    keys_replaced_by,
    row_as_dict,
    success_log_row,
)

__all__: list[str] = [
    "LOG_COLUMNS",
    "LOG_SCHEMA",
    "failure_log_row",
    "keys_replaced_by",
    "row_as_dict",
    "success_log_row",
]
