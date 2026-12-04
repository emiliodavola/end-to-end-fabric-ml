# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "e1f95674-32bb-4f65-9245-226ba086599a",
# META       "default_lakehouse_name": "lh_silver",
# META       "default_lakehouse_workspace_id": "a0d89c17-b828-455b-9ecc-efd5a056129a"
# META     }
# META   }
# META }

# CELL ********************

# Silver validation: reconciliation, quality gates and the fhvhv total formula.
import json
import os
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

CONFIG_PATH: str = "/lakehouse/default/Files/_config/silver.json"
RESULT_DIR: str = "/lakehouse/default/Files/_validation"
BRONZE_PREFIX: str = "ws_dataplatform_dev.lh_bronze.dbo"
FH_HV_MONTH: str = "2026-07"
DUPLICATE_SERVICE: str = "green"
D_MAX_SECONDS: int = 2 * 60 * 60
FH_HV_TOTAL_TOLERANCE: float = 1.0

EXPECTED_COLUMNS: set[str] = {
    "service",
    "year_month",
    "pickup_ts",
    "dropoff_ts",
    "request_ts",
    "on_scene_ts",
    "pu_zone",
    "do_zone",
    "trip_miles",
    "duration_seconds",
    "fare_amount",
    "tip_amount",
    "total_amount",
    "payment_type",
    "airport_fee",
    "cbd_fee",
    "vendor_id",
    "ratecode_id",
    "trip_type",
    "hvfhs_license_num",
    "sr_flag",
    "valid_for_count",
    "rejection_reasons",
    "_source_url",
    "_etag",
    "_ingested_at",
    "_batch_id",
}

os.makedirs(RESULT_DIR, exist_ok=True)

with open(CONFIG_PATH, encoding="utf-8") as config_handle:
    config: dict[str, Any] = json.load(config_handle)

target_table: str = str(config.get("target_table", "silver_trips"))
services: list[str] = [str(s).strip() for s in (config.get("services") or []) if str(s).strip()]
if not services:
    services = ["yellow", "green", "fhv", "fhvhv"]


def fhvhv_total_expression() -> Column:
    """Return the documented fhvhv passenger-total expression.

    Returns:
        The sum of the passenger-charge components, with nulls coalesced to zero.
    """
    return (
        F.coalesce(F.col("base_passenger_fare"), F.lit(0.0))
        + F.coalesce(F.col("tolls"), F.lit(0.0))
        + F.coalesce(F.col("bcf"), F.lit(0.0))
        + F.coalesce(F.col("sales_tax"), F.lit(0.0))
        + F.coalesce(F.col("congestion_surcharge"), F.lit(0.0))
        + F.coalesce(F.col("airport_fee"), F.lit(0.0))
        + F.coalesce(F.col("tips"), F.lit(0.0))
        + F.coalesce(F.col("cbd_congestion_fee"), F.lit(0.0))
    )


def write_result(result: dict[str, Any]) -> None:
    """Write the validation result JSON to the lakehouse Files area.

    Args:
        result: Validation result payload.
    """
    with open(f"{RESULT_DIR}/silver_validation.json", "w", encoding="utf-8") as handle:
        json.dump(result, handle, indent=2, default=str)


if not spark.catalog.tableExists(target_table):
    missing_result: dict[str, Any] = {
        "status": "failed",
        "error": f"{target_table} does not exist",
        "checked_at": datetime.now(timezone.utc).isoformat(),
    }
    write_result(missing_result)
    print(json.dumps(missing_result, indent=2))
    raise RuntimeError(f"{target_table} does not exist; run Build_Silver first")

silver: DataFrame = spark.table(target_table)
actual_columns: set[str] = set(silver.columns)
schema_missing: list[str] = sorted(EXPECTED_COLUMNS - actual_columns)
schema_extra: list[str] = sorted(actual_columns - EXPECTED_COLUMNS)
schema_ok: bool = not schema_missing and not schema_extra

bronze_counts: DataFrame | None = None
for service in services:
    table_name: str = f"{BRONZE_PREFIX}.bronze_{service}"
    counts: DataFrame = (
        spark.read.table(table_name)
        .groupBy("year_month")
        .count()
        .withColumn("service", F.lit(service))
        .withColumnRenamed("count", "bronze_count")
        .select("service", "year_month", "bronze_count")
    )
    bronze_counts = counts if bronze_counts is None else bronze_counts.unionByName(counts)

silver_counts: DataFrame = (
    silver.groupBy("service", "year_month")
    .count()
    .withColumnRenamed("count", "silver_count")
)
joined: DataFrame = bronze_counts.join(  # type: ignore[union-attr]
    silver_counts, ["service", "year_month"], "full_outer"
).fillna(0)
mismatches: DataFrame = joined.where(F.col("bronze_count") != F.col("silver_count"))
mismatch_count: int = mismatches.count()
mismatch_rows: list[dict[str, Any]] = [
    row.asDict() for row in mismatches.limit(100).collect()
]
row_counts_ok: bool = mismatch_count == 0

validity: DataFrame = silver.groupBy("service").agg(
    F.count("*").alias("rows"),
    F.sum(F.col("valid_for_count").cast("int")).alias("valid_for_count"),
)
validity_rows: list[dict[str, Any]] = [row.asDict() for row in validity.collect()]

reason_distribution: DataFrame = (
    silver.select("service", F.explode_outer("rejection_reasons").alias("reason"))
    .where(F.col("reason").isNotNull())
    .groupBy("service", "reason")
    .count()
    .orderBy("service", "reason")
)
reason_rows: list[dict[str, Any]] = [
    row.asDict() for row in reason_distribution.collect()
]

zone_quality: DataFrame = silver.groupBy("service").agg(
    F.avg(
        F.when(
            F.col("pu_zone").isNull() | F.col("pu_zone").isin(264, 265), 1.0
        ).otherwise(0.0)
    ).alias("pu_zone_unknown_rate"),
    F.avg(
        F.when(
            F.col("do_zone").isNull() | F.col("do_zone").isin(264, 265), 1.0
        ).otherwise(0.0)
    ).alias("do_zone_unknown_rate"),
)
zone_rows: list[dict[str, Any]] = [row.asDict() for row in zone_quality.collect()]

duplicate_sample: DataFrame = silver.where(
    (F.col("service") == DUPLICATE_SERVICE) & (F.col("year_month") == FH_HV_MONTH)
)
duplicate_rows: int = duplicate_sample.count()
distinct_rows: int = duplicate_sample.distinct().count()
duplicate_rate: float = (
    (duplicate_rows - distinct_rows) / duplicate_rows if duplicate_rows else 0.0
)

bronze_fhvhv: DataFrame = spark.read.table(f"{BRONZE_PREFIX}.bronze_fhvhv").where(
    F.col("year_month") == FH_HV_MONTH
)
expected_total: float = float(
    bronze_fhvhv.agg(F.sum(fhvhv_total_expression()).alias("expected_total")).first()[
        "expected_total"
    ]
    or 0.0
)
actual_total: float = float(
    silver.where(
        (F.col("service") == "fhvhv") & (F.col("year_month") == FH_HV_MONTH)
    )
    .agg(F.sum("total_amount").alias("actual_total"))
    .first()["actual_total"]
    or 0.0
)
total_difference: float = abs(expected_total - actual_total)
fhvhv_total_ok: bool = total_difference <= FH_HV_TOTAL_TOLERANCE

properties: list[Any] = spark.sql(f"SHOW TBLPROPERTIES {target_table}").collect()
cdf_enabled: bool = any(
    row["key"] == "delta.enableChangeDataFeed" and str(row["value"]).lower() == "true"
    for row in properties
)

checks: dict[str, bool] = {
    "table_exists": True,
    "schema_ok": schema_ok,
    "row_counts_match": row_counts_ok,
    "cdf_enabled": cdf_enabled,
    "fhvhv_total_formula_ok": fhvhv_total_ok,
}
status: str = "passed" if all(checks.values()) else "failed"

result: dict[str, Any] = {
    "status": status,
    "target_table": target_table,
    "checked_at": datetime.now(timezone.utc).isoformat(),
    "checks": checks,
    "schema": {"missing": schema_missing, "extra": schema_extra},
    "row_counts": {
        "mismatch_count": mismatch_count,
        "sample": mismatch_rows,
    },
    "validity": validity_rows,
    "rejections": reason_rows,
    "zone_quality": zone_rows,
    "duplicates": {
        "service": DUPLICATE_SERVICE,
        "year_month": FH_HV_MONTH,
        "rows": duplicate_rows,
        "distinct_rows": distinct_rows,
        "duplicate_rate": duplicate_rate,
    },
    "fhvhv_total": {
        "year_month": FH_HV_MONTH,
        "expected_total": expected_total,
        "actual_total": actual_total,
        "difference": total_difference,
        "tolerance": FH_HV_TOTAL_TOLERANCE,
    },
}
write_result(result)
print(json.dumps(result, indent=2, default=str))

if status != "passed":
    raise RuntimeError(f"silver validation failed: {checks}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
