"""Pure helpers for Delta maintenance and replay write layout."""

from __future__ import annotations

import re
from collections.abc import Sequence

DEFAULT_RETENTION_HOURS: int = 168
TABLE_NAME_PATTERN: re.Pattern[str] = re.compile(
    r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){0,3}$"
)
SLICE_LABEL_PATTERN: re.Pattern[str] = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{4}$")
DEFAULT_MAINTENANCE_TABLES: tuple[str, ...] = (
    "ws_dataplatform_dev.lh_silver.dbo.silver_trips",
    "ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly",
    "ws_dataplatform_dev.lh_gold.dbo.gold_replay_ledger",
    "ws_dataplatform_dev.lh_gold.dbo.gold_replay_watermark",
    "ws_dataplatform_dev.lh_gold.dbo.gold_replay_clock",
)


def validate_table_name(value: str) -> str:
    """Validate a plain or schema-qualified Delta table name.

    Args:
        value: Candidate table name.

    Returns:
        The trimmed table name.

    Raises:
        ValueError: If the name contains unsafe characters.
    """
    text: str = str(value).strip()
    if not TABLE_NAME_PATTERN.fullmatch(text):
        raise ValueError(f"invalid table name: {value!r}")
    return text


def parse_tables(value: str) -> list[str]:
    """Split and validate a comma-separated maintenance table list.

    Args:
        value: Comma-separated table names.

    Returns:
        Ordered unique validated table names.

    Raises:
        ValueError: If the list is empty or any table name is invalid.
    """
    names: list[str] = []
    for part in str(value).split(","):
        name: str = part.strip()
        if not name:
            continue
        validated: str = validate_table_name(name)
        if validated not in names:
            names.append(validated)
    if not names:
        raise ValueError("at least one maintenance table is required")
    return names


def validate_retention_hours(value: int) -> int:
    """Validate the explicit Delta VACUUM retention window.

    Args:
        value: Retention hours.

    Returns:
        The validated integer retention hours.

    Raises:
        ValueError: If the retention is below Delta's 168-hour safety floor.
    """
    hours: int = int(value)
    if hours < DEFAULT_RETENTION_HOURS:
        raise ValueError(
            f"retention hours must be >= {DEFAULT_RETENTION_HOURS} "
            f"(Delta safety floor), got {hours}"
        )
    return hours


def optimize_sql(table: str) -> str:
    """Build the Delta ``OPTIMIZE`` statement for a table.

    Args:
        table: Validated table name.

    Returns:
        The SQL statement.
    """
    return f"OPTIMIZE {validate_table_name(table)}"


def vacuum_sql(table: str, retention_hours: int = DEFAULT_RETENTION_HOURS) -> str:
    """Build the Delta ``VACUUM`` statement with explicit retention.

    Args:
        table: Validated table name.
        retention_hours: Explicit retention window (>= 168 hours).

    Returns:
        The SQL statement.
    """
    hours: int = validate_retention_hours(retention_hours)
    return f"VACUUM {validate_table_name(table)} RETAIN {hours} HOURS"


def replay_slice_day(label: str) -> str:
    """Return the ``YYYY-MM-DD`` batch partition for a replay slot label.

    Args:
        label: Replay slot label (``YYYY-MM-DDTHHMM``).

    Returns:
        The date prefix used for batched replay writes.

    Raises:
        ValueError: If the label is not a valid replay slot label.
    """
    text: str = str(label).strip()
    if not SLICE_LABEL_PATTERN.fullmatch(text):
        raise ValueError(f"invalid slice label: {label!r}")
    return text[:10]


def maintenance_plan(
    tables: Sequence[str],
    retention_hours: int = DEFAULT_RETENTION_HOURS,
    *,
    run_vacuum: bool = True,
) -> list[tuple[str, list[str]]]:
    """Build the ordered per-table maintenance SQL plan.

    Args:
        tables: Table names to maintain.
        retention_hours: Explicit VACUUM retention window.
        run_vacuum: Whether VACUUM follows OPTIMIZE.

    Returns:
        Pairs of table name and SQL statements in execution order.
    """
    hours: int = validate_retention_hours(retention_hours)
    plan: list[tuple[str, list[str]]] = []
    for raw in tables:
        table: str = validate_table_name(raw)
        statements: list[str] = [optimize_sql(table)]
        if run_vacuum:
            statements.append(vacuum_sql(table, hours))
        plan.append((table, statements))
    return plan
