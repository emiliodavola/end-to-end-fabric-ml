"""Spark adapter that runs Delta OPTIMIZE/VACUUM maintenance per table.

The Maintenance notebook keeps the parameter cell and top-level call; this
module owns the per-table Spark sequence, the summary schema and the JSON file
written under ``Files/_maintenance_log``.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

from fabric_forecast.maintenance import (
    DEFAULT_RETENTION_HOURS,
    optimize_sql,
    parse_tables,
    vacuum_sql,
    validate_retention_hours,
)


def run_maintenance(
    spark: Any,
    tables: str,
    retention_hours: int = DEFAULT_RETENTION_HOURS,
    *,
    run_vacuum: bool = True,
    dry_run: bool = False,
    result_dir: str,
) -> dict[str, Any]:
    """Run OPTIMIZE and explicit-retention VACUUM for each configured table.

    Args:
        spark: Active Spark session.
        tables: Comma-separated table names.
        retention_hours: Explicit VACUUM retention window.
        run_vacuum: Whether VACUUM follows OPTIMIZE.
        dry_run: When true, only inspect and plan without executing DDL.
        result_dir: Lakehouse directory for ``summary.json``.

    Returns:
        The maintenance summary written to ``summary.json``.

    Raises:
        ValueError: If the table list or retention floor is invalid.
    """
    hours: int = validate_retention_hours(retention_hours)
    table_names: list[str] = parse_tables(tables)
    summary: dict[str, Any] = {
        "started_at": datetime.now(UTC).isoformat(),
        "retention_hours": hours,
        "run_vacuum": bool(run_vacuum),
        "dry_run": bool(dry_run),
        "tables": [],
    }
    for table_name in table_names:
        detail: Any = spark.sql(f"DESCRIBE DETAIL {table_name}").first()
        before: dict[str, int] = {
            "numFiles": int(detail["numFiles"] or 0),
            "sizeInBytes": int(detail["sizeInBytes"] or 0),
        }
        optimize_statement: str = optimize_sql(table_name)
        vacuum_statement: str = vacuum_sql(table_name, hours)
        statements: list[str] = [optimize_statement]
        if bool(run_vacuum):
            statements.append(vacuum_statement)
        if not bool(dry_run):
            spark.sql(optimize_statement)
            if bool(run_vacuum):
                spark.sql(vacuum_statement)
        after_detail: Any = spark.sql(f"DESCRIBE DETAIL {table_name}").first()
        after: dict[str, int] = {
            "numFiles": int(after_detail["numFiles"] or 0),
            "sizeInBytes": int(after_detail["sizeInBytes"] or 0),
        }
        summary["tables"].append(
            {
                "table": table_name,
                "statements": statements,
                "before": before,
                "after": after,
            }
        )
        print(json.dumps(summary["tables"][-1], default=str))
    summary["finished_at"] = datetime.now(UTC).isoformat()
    with open(f"{result_dir}/summary.json", "w", encoding="utf-8") as handle:
        json.dump(summary, handle, indent=2, default=str)
    return summary
