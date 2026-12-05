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

# Analytics smoke: read gold from the dataplatform workspace and write a tiny
# boundary-check table to lh_analytics.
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
RESULT_DIR: str = "/lakehouse/default/Files/_analytics_log"
REQUIRED_COLUMNS: tuple[str, ...] = (
    "origin",
    "service",
    "h",
    "target_hour",
    "lag7_baseline",
)

spark.conf.set("spark.sql.session.timeZone", "UTC")
os.makedirs(RESULT_DIR, exist_ok=True)


def write_summary(payload: dict[str, Any]) -> None:
    """Write the smoke summary JSON to the analytics lakehouse Files area.

    Args:
        payload: Summary payload.
    """
    with open(f"{RESULT_DIR}/summary.json", "w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, default=str)


def build_smoke(features: DataFrame, hourly: DataFrame) -> DataFrame:
    """Aggregate gold row counts per service into the smoke table.

    Args:
        features: ``gold_features`` frame.
        hourly: ``gold_demand_hourly`` frame.

    Returns:
        One row per service with the feature/hourly counts and the origin range.
    """
    feature_counts: DataFrame = features.groupBy("service").agg(
        F.count(F.lit(1)).cast("long").alias("gold_features_rows"),
        F.min("origin").alias("min_origin"),
        F.max("origin").alias("max_origin"),
    )
    hourly_counts: DataFrame = hourly.groupBy("service").agg(
        F.count(F.lit(1)).cast("long").alias("gold_demand_hourly_rows")
    )
    return feature_counts.join(hourly_counts, ["service"], "inner")


try:
    features: DataFrame = spark.read.table(FEATURES_TABLE)
    hourly: DataFrame = spark.read.table(HOURLY_TABLE)
    missing: list[str] = [name for name in REQUIRED_COLUMNS if name not in features.columns]
    if missing:
        raise ValueError(f"gold_features is missing columns: {', '.join(missing)}")
    feature_rows: int = features.count()
    hourly_rows: int = hourly.count()
    if feature_rows == 0 or hourly_rows == 0:
        raise ValueError("gold tables are empty")
    smoke: DataFrame = build_smoke(features, hourly)
    smoke.write.mode("overwrite").format("delta").saveAsTable(SMOKE_TABLE)
    rows: list[dict[str, Any]] = [row.asDict() for row in smoke.orderBy("service").collect()]
    summary: dict[str, Any] = {
        "status": "ok",
        "source": {
            "workspace": SOURCE_WORKSPACE,
            "lakehouse": GOLD_LAKEHOUSE,
            "features_table": FEATURES_TABLE,
            "hourly_table": HOURLY_TABLE,
        },
        "rows": {"gold_features": feature_rows, "gold_demand_hourly": hourly_rows},
        "services": rows,
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }
    write_summary(summary)
    print(json.dumps(summary, indent=2, default=str))
except Exception as exc:
    failure: dict[str, Any] = {
        "status": "failed",
        "source": {"workspace": SOURCE_WORKSPACE, "lakehouse": GOLD_LAKEHOUSE},
        "error": str(exc),
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }
    write_summary(failure)
    print(json.dumps(failure, indent=2, default=str))
    raise


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
