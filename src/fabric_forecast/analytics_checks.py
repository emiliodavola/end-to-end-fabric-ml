"""Shared analytics smoke and validation checks.

The analytics tier reads gold tables from the data-platform workspace and writes
only the boundary-check artifacts into ``lh_analytics``. This module owns the
deterministic check logic and the notebook runners. PySpark is imported lazily
only when the real ``pyspark.sql.functions`` module is needed, so the module is
importable locally without a Fabric runtime.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

from fabric_forecast.orchestration import write_summary_json

__all__: list[str] = [
    "build_smoke",
    "build_smoke_failure_summary",
    "build_smoke_summary",
    "check",
    "per_service_counts",
    "run_analytics_smoke",
    "run_validate_analytics",
    "write_result",
]


def _spark_functions() -> Any:
    """Import and return ``pyspark.sql.functions`` lazily.

    Returns:
        The PySpark SQL functions module.
    """
    from pyspark.sql import functions

    return functions


def build_smoke(features: Any, hourly: Any, *, functions: Any | None = None) -> Any:
    """Aggregate gold row counts per service into the smoke table.

    Args:
        features: ``gold_features`` frame.
        hourly: ``gold_demand_hourly`` frame.
        functions: Optional ``pyspark.sql.functions`` module override for tests.

    Returns:
        One row per service with the feature/hourly counts and the origin range.
    """
    sql_functions: Any = functions if functions is not None else _spark_functions()
    feature_counts: Any = features.groupBy("service").agg(
        sql_functions.count(sql_functions.lit(1)).cast("long").alias("gold_features_rows"),
        sql_functions.min("origin").alias("min_origin"),
        sql_functions.max("origin").alias("max_origin"),
    )
    hourly_counts: Any = hourly.groupBy("service").agg(
        sql_functions.count(sql_functions.lit(1)).cast("long").alias("gold_demand_hourly_rows")
    )
    return feature_counts.join(hourly_counts, ["service"], "inner")


def build_smoke_summary(
    *,
    source_workspace: str,
    gold_lakehouse: str,
    features_table: str,
    hourly_table: str,
    rows: Sequence[Mapping[str, Any]],
    feature_rows: int,
    hourly_rows: int,
    finished_at: datetime,
) -> dict[str, Any]:
    """Build the analytics smoke success summary.

    Args:
        source_workspace: Source data-platform workspace name.
        gold_lakehouse: Source gold lakehouse name.
        features_table: Fully qualified ``gold_features`` table.
        hourly_table: Fully qualified ``gold_demand_hourly`` table.
        rows: Per-service aggregation rows.
        feature_rows: Total ``gold_features`` row count.
        hourly_rows: Total ``gold_demand_hourly`` row count.
        finished_at: Run finish timestamp.

    Returns:
        The smoke summary mapping.
    """
    return {
        "status": "ok",
        "source": {
            "workspace": source_workspace,
            "lakehouse": gold_lakehouse,
            "features_table": features_table,
            "hourly_table": hourly_table,
        },
        "rows": {"gold_features": feature_rows, "gold_demand_hourly": hourly_rows},
        "services": list(rows),
        "finished_at": finished_at.isoformat(),
    }


def build_smoke_failure_summary(
    *,
    source_workspace: str,
    gold_lakehouse: str,
    error: Exception,
    finished_at: datetime,
) -> dict[str, Any]:
    """Build the analytics smoke failure summary.

    Args:
        source_workspace: Source data-platform workspace name.
        gold_lakehouse: Source gold lakehouse name.
        error: Raised failure.
        finished_at: Run finish timestamp.

    Returns:
        The smoke failure summary mapping.
    """
    return {
        "status": "failed",
        "source": {"workspace": source_workspace, "lakehouse": gold_lakehouse},
        "error": str(error),
        "finished_at": finished_at.isoformat(),
    }


def run_analytics_smoke(
    spark: Any,
    *,
    source_workspace: str,
    gold_lakehouse: str,
    features_table: str,
    hourly_table: str,
    smoke_table: str,
    result_dir: str,
    required_columns: Sequence[str],
    functions: Any | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Run the analytics smoke notebook end to end.

    Args:
        spark: Spark session.
        source_workspace: Source data-platform workspace name.
        gold_lakehouse: Source gold lakehouse name.
        features_table: Fully qualified ``gold_features`` table.
        hourly_table: Fully qualified ``gold_demand_hourly`` table.
        smoke_table: Target smoke table name.
        result_dir: Directory for ``summary.json``.
        required_columns: Columns that ``gold_features`` must expose.
        functions: Optional SQL functions override for tests.
        now: Optional finish timestamp override for tests.

    Returns:
        The smoke summary mapping.

    Raises:
        Exception: Re-raises the failure after persisting the failure summary.
    """
    summary_path: str = f"{result_dir}/summary.json"
    try:
        features: Any = spark.read.table(features_table)
        hourly: Any = spark.read.table(hourly_table)
        missing: list[str] = [name for name in required_columns if name not in features.columns]
        if missing:
            raise ValueError(f"gold_features is missing columns: {', '.join(missing)}")
        feature_rows: int = features.count()
        hourly_rows: int = hourly.count()
        if feature_rows == 0 or hourly_rows == 0:
            raise ValueError("gold tables are empty")
        smoke: Any = build_smoke(features, hourly, functions=functions)
        smoke.write.mode("overwrite").format("delta").saveAsTable(smoke_table)
        rows: list[dict[str, Any]] = [row.asDict() for row in smoke.orderBy("service").collect()]
        finished_at: datetime = now if now is not None else datetime.now(UTC)
        summary: dict[str, Any] = build_smoke_summary(
            source_workspace=source_workspace,
            gold_lakehouse=gold_lakehouse,
            features_table=features_table,
            hourly_table=hourly_table,
            rows=rows,
            feature_rows=feature_rows,
            hourly_rows=hourly_rows,
            finished_at=finished_at,
        )
        write_summary_json(summary_path, summary)
        print(json.dumps(summary, indent=2, default=str))
        return summary
    except Exception as exc:
        failed_at: datetime = now if now is not None else datetime.now(UTC)
        failure: dict[str, Any] = build_smoke_failure_summary(
            source_workspace=source_workspace,
            gold_lakehouse=gold_lakehouse,
            error=exc,
            finished_at=failed_at,
        )
        write_summary_json(summary_path, failure)
        print(json.dumps(failure, indent=2, default=str))
        raise


def write_result(payload: Mapping[str, Any], *, result_dir: str) -> None:
    """Write the analytics validation result JSON.

    Args:
        payload: Validation result payload.
        result_dir: Directory for ``analytics_validation.json``.
    """
    write_summary_json(f"{result_dir}/analytics_validation.json", payload)


def per_service_counts(frame: Any, column: str, *, functions: Any | None = None) -> dict[str, int]:
    """Return the row count per service for a frame.

    Args:
        frame: Source frame with a ``service`` column.
        column: Output count column name.
        functions: Optional SQL functions override for tests.

    Returns:
        A mapping from service to row count.
    """
    sql_functions: Any = functions if functions is not None else _spark_functions()
    rows: list[dict[str, Any]] = [
        row.asDict()
        for row in frame.groupBy("service")
        .agg(sql_functions.count(sql_functions.lit(1)).cast("long").alias(column))
        .collect()
    ]
    return {str(row["service"]): int(row[column]) for row in rows}


def check(
    smoke: Any,
    features: Any,
    hourly: Any,
    *,
    functions: Any | None = None,
) -> dict[str, Any]:
    """Compare the smoke table with the live gold tables.

    Args:
        smoke: ``analytics_smoke`` frame.
        features: ``gold_features`` frame.
        hourly: ``gold_demand_hourly`` frame.
        functions: Optional SQL functions override for tests.

    Returns:
        A check payload with per-service and total comparisons.
    """
    smoke_rows: list[dict[str, Any]] = [row.asDict() for row in smoke.orderBy("service").collect()]
    smoke_features: dict[str, int] = {
        str(row["service"]): int(row["gold_features_rows"]) for row in smoke_rows
    }
    smoke_hourly: dict[str, int] = {
        str(row["service"]): int(row["gold_demand_hourly_rows"]) for row in smoke_rows
    }
    actual_features: dict[str, int] = per_service_counts(features, "rows", functions=functions)
    actual_hourly: dict[str, int] = per_service_counts(hourly, "rows", functions=functions)
    services_match: bool = set(smoke_features) == set(actual_features)
    features_match: bool = smoke_features == actual_features
    hourly_match: bool = smoke_hourly == actual_hourly
    feature_total: int = sum(actual_features.values())
    smoke_total: int = sum(smoke_features.values())
    total_match: bool = feature_total == smoke_total and feature_total > 0
    return {
        "ok": services_match and features_match and hourly_match and total_match,
        "services_match": services_match,
        "features_match": features_match,
        "hourly_match": hourly_match,
        "total_match": total_match,
        "smoke_total": smoke_total,
        "actual_total": feature_total,
        "services": sorted(actual_features),
    }


def run_validate_analytics(
    spark: Any,
    *,
    features_table: str,
    hourly_table: str,
    smoke_table: str,
    result_dir: str,
    functions: Any | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Run the analytics validation notebook end to end.

    Args:
        spark: Spark session.
        features_table: Fully qualified ``gold_features`` table.
        hourly_table: Fully qualified ``gold_demand_hourly`` table.
        smoke_table: Smoke table written by ``Analytics_Smoke``.
        result_dir: Directory for ``analytics_validation.json``.
        functions: Optional SQL functions override for tests.
        now: Optional check timestamp override for tests.

    Returns:
        The validation payload when the check passes.

    Raises:
        Exception: Re-raises the failure after persisting the failure payload.
    """
    try:
        if not spark.catalog.tableExists(smoke_table):
            raise RuntimeError(f"missing {smoke_table}; run Analytics_Smoke first")
        smoke: Any = spark.table(smoke_table)
        features: Any = spark.read.table(features_table)
        hourly: Any = spark.read.table(hourly_table)
        result: dict[str, Any] = check(smoke, features, hourly, functions=functions)
        status: str = "passed" if result["ok"] else "failed"
        checked_at: datetime = now if now is not None else datetime.now(UTC)
        payload: dict[str, Any] = {
            "status": status,
            "checked_at": checked_at.isoformat(),
            "checks": result,
        }
        write_result(payload, result_dir=result_dir)
        print(json.dumps(payload, indent=2, default=str))
        if status != "passed":
            raise RuntimeError(f"analytics validation failed: {result}")
        return payload
    except Exception as exc:
        failed_at: datetime = now if now is not None else datetime.now(UTC)
        failure: dict[str, Any] = {
            "status": "failed",
            "checked_at": failed_at.isoformat(),
            "error": str(exc),
        }
        write_result(failure, result_dir=result_dir)
        print(json.dumps(failure, indent=2, default=str))
        raise
