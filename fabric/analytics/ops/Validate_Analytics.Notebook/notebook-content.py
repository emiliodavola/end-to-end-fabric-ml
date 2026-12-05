# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "00000000-0000-0000-0000-000000000000",
# META       "default_lakehouse_name": "lh_analytics",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# CELL ********************

# Analytics validation: check the smoke table against the live gold tables.
import json
import os
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

SOURCE_WORKSPACE: str = "ws_dataplatform_dev"
GOLD_LAKEHOUSE: str = "lh_gold"
FEATURES_TABLE: str = f"{SOURCE_WORKSPACE}.{GOLD_LAKEHOUSE}.dbo.gold_features"
HOURLY_TABLE: str = f"{SOURCE_WORKSPACE}.{GOLD_LAKEHOUSE}.dbo.gold_demand_hourly"
SMOKE_TABLE: str = "analytics_smoke"
RESULT_DIR: str = "/lakehouse/default/Files/_validation"

spark.conf.set("spark.sql.session.timeZone", "UTC")
os.makedirs(RESULT_DIR, exist_ok=True)


def write_result(payload: dict[str, Any]) -> None:
    """Write the validation result JSON to the analytics lakehouse Files area.

    Args:
        payload: Validation result payload.
    """
    with open(f"{RESULT_DIR}/analytics_validation.json", "w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, default=str)


def per_service_counts(frame: DataFrame, column: str) -> dict[str, int]:
    """Return the row count per service for a frame.

    Args:
        frame: Source frame with a ``service`` column.
        column: Output count column name.

    Returns:
        A mapping from service to row count.
    """
    rows: list[dict[str, Any]] = [
        row.asDict()
        for row in frame.groupBy("service")
        .agg(F.count(F.lit(1)).cast("long").alias(column))
        .collect()
    ]
    return {str(row["service"]): int(row[column]) for row in rows}


def check(smoke: DataFrame, features: DataFrame, hourly: DataFrame) -> dict[str, Any]:
    """Compare the smoke table with the live gold tables.

    Args:
        smoke: ``analytics_smoke`` frame.
        features: ``gold_features`` frame.
        hourly: ``gold_demand_hourly`` frame.

    Returns:
        A check payload with per-service and total comparisons.
    """
    smoke_rows: list[dict[str, Any]] = [
        row.asDict() for row in smoke.orderBy("service").collect()
    ]
    smoke_features: dict[str, int] = {
        str(row["service"]): int(row["gold_features_rows"]) for row in smoke_rows
    }
    smoke_hourly: dict[str, int] = {
        str(row["service"]): int(row["gold_demand_hourly_rows"]) for row in smoke_rows
    }
    actual_features: dict[str, int] = per_service_counts(features, "rows")
    actual_hourly: dict[str, int] = per_service_counts(hourly, "rows")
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


try:
    if not spark.catalog.tableExists(SMOKE_TABLE):
        raise RuntimeError(f"missing {SMOKE_TABLE}; run Analytics_Smoke first")
    smoke: DataFrame = spark.table(SMOKE_TABLE)
    features: DataFrame = spark.read.table(FEATURES_TABLE)
    hourly: DataFrame = spark.read.table(HOURLY_TABLE)
    result: dict[str, Any] = check(smoke, features, hourly)
    status: str = "passed" if result["ok"] else "failed"
    payload: dict[str, Any] = {
        "status": status,
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "checks": result,
    }
    write_result(payload)
    print(json.dumps(payload, indent=2, default=str))
    if status != "passed":
        raise RuntimeError(f"analytics validation failed: {result}")
except Exception as exc:
    failure: dict[str, Any] = {
        "status": "failed",
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "error": str(exc),
    }
    write_result(failure)
    print(json.dumps(failure, indent=2, default=str))
    raise


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
