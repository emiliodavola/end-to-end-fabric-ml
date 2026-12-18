# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "00000000-0000-0000-0000-000000000000",
# META       "default_lakehouse_name": "lh_silver",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# CELL ********************

# Silver validation: reconciliation, quality gates and the fhvhv total formula.
import json
import os
import re
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

CONFIG_PATH: str = "/lakehouse/default/Files/_config/silver.json"
WINDOW_PATH: str = "/lakehouse/default/Files/_config/window.json"
RESULT_DIR: str = "/lakehouse/default/Files/_validation"
BRONZE_PREFIX: str = "ws_dataplatform_dev.lh_bronze.dbo"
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

if not os.path.exists(WINDOW_PATH):
    raise FileNotFoundError(
        f"missing {WINDOW_PATH}; upload conf/window.json to lh_silver/Files/_config"
    )
with open(WINDOW_PATH, encoding="utf-8") as window_handle:
    window: dict[str, Any] = json.load(window_handle)

TABLE_NAME_PATTERN: re.Pattern[str] = re.compile(
    r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){0,3}$"
)
YEAR_MONTH_PATTERN: re.Pattern[str] = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")


def validate_table_name(value: str) -> str:
    """Validate a plain or schema-qualified SQL table name.

    Args:
        value: Candidate table name.

    Returns:
        The unchanged table name.

    Raises:
        ValueError: If the name contains unsafe characters.
    """
    text: str = str(value).strip()
    if not TABLE_NAME_PATTERN.fullmatch(text):
        raise ValueError(f"invalid table name: {value!r}")
    return text


def expected_months(start: str, end: str) -> list[str]:
    """Return every inclusive ``YYYY-MM`` month between the bounds.

    Args:
        start: First month.
        end: Last month.

    Returns:
        The ordered month list.
    """
    for value in (start, end):
        if not YEAR_MONTH_PATTERN.fullmatch(value):
            raise ValueError(f"invalid month: {value!r}")
    first_year, first_month = (int(part) for part in start.split("-"))
    last_year, last_month = (int(part) for part in end.split("-"))
    months: list[str] = []
    year, month = first_year, first_month
    while (year, month) <= (last_year, last_month):
        months.append(f"{year:04d}-{month:02d}")
        month += 1
        if month > 12:
            year, month = year + 1, 1
    return months


validation_raw: object = config.get("validation")
if not isinstance(validation_raw, dict):
    raise ValueError("silver.json requires a validation object")
validation: dict[str, Any] = dict(validation_raw)
sample_month: str = str(validation.get("sample_month", "")).strip()
duplicate_service: str = str(validation.get("duplicate_service", "")).strip()
if not sample_month or not YEAR_MONTH_PATTERN.fullmatch(sample_month):
    raise ValueError("silver.json validation requires a valid sample_month (YYYY-MM)")
if not duplicate_service:
    raise ValueError("silver.json validation requires duplicate_service")
thresholds_raw: object = validation.get("thresholds")
if not isinstance(thresholds_raw, dict):
    raise ValueError("silver.json validation requires thresholds")
thresholds: dict[str, Any] = dict(thresholds_raw)
for threshold_name in ("min_valid_rate", "max_unknown_zone_rate", "max_duplicate_rate"):
    if threshold_name not in thresholds:
        raise ValueError(f"silver.json validation thresholds require {threshold_name}")
min_valid_rate: float = float(str(thresholds["min_valid_rate"]))
max_unknown_zone_rate: float = float(str(thresholds["max_unknown_zone_rate"]))
max_duplicate_rate: float = float(str(thresholds["max_duplicate_rate"]))
for threshold_name, threshold_value in (
    ("min_valid_rate", min_valid_rate),
    ("max_unknown_zone_rate", max_unknown_zone_rate),
    ("max_duplicate_rate", max_duplicate_rate),
):
    if not 0.0 <= threshold_value <= 1.0:
        raise ValueError(f"{threshold_name} must be between 0 and 1")

target_table: str = validate_table_name(str(config.get("target_table", "silver_trips")))
services: list[str] = [
    str(s).strip().lower() for s in (config.get("services") or []) if str(s).strip()
]
if not services:
    services = ["yellow", "green", "fhv", "fhvhv"]
known_services: set[str] = {"yellow", "green", "fhv", "fhvhv"}
unknown_services: list[str] = [name for name in services if name not in known_services]
if unknown_services:
    raise ValueError(f"unknown services: {unknown_services}")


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

silver_counts_all: DataFrame = (
    silver.groupBy("service", "year_month")
    .count()
    .withColumnRenamed("count", "silver_count")
)
bronze_months: DataFrame = bronze_counts.select("service", "year_month").distinct()  # type: ignore[union-attr]
silver_counts: DataFrame = silver_counts_all.join(
    bronze_months, ["service", "year_month"], "left_semi"
)
joined: DataFrame = bronze_counts.join(  # type: ignore[union-attr]
    silver_counts, ["service", "year_month"], "full_outer"
).fillna(0)
mismatches: DataFrame = joined.where(F.col("bronze_count") != F.col("silver_count"))
mismatch_count: int = mismatches.count()
mismatch_rows: list[dict[str, Any]] = [
    row.asDict() for row in mismatches.limit(100).collect()
]
expected_start: str = str(window.get("start_month", "")).strip()
expected_end: str = str(window.get("end_month", "")).strip()
if not expected_start or not expected_end:
    raise ValueError("window.json requires start_month and end_month")
expected_month_list: list[str] = expected_months(expected_start, expected_end)
expected_pairs_df: DataFrame = spark.createDataFrame(
    [(service, month) for service in services for month in expected_month_list],
    "service string, year_month string",
)
expected_pairs_df = expected_pairs_df.select("service", "year_month").distinct()
missing_bronze: int = expected_pairs_df.join(
    bronze_months, ["service", "year_month"], "left_anti"
).count()
missing_silver: int = expected_pairs_df.join(
    silver_counts_all.select("service", "year_month").distinct(),
    ["service", "year_month"],
    "left_anti",
).count()
expected_coverage_ok: bool = missing_bronze == 0 and missing_silver == 0
row_counts_ok: bool = mismatch_count == 0 and expected_coverage_ok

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
    (F.col("service") == duplicate_service) & (F.col("year_month") == sample_month)
)
duplicate_rows: int = duplicate_sample.count()
distinct_rows: int = duplicate_sample.distinct().count()
duplicate_rate: float = (
    (duplicate_rows - distinct_rows) / duplicate_rows if duplicate_rows else 0.0
)

bronze_fhvhv: DataFrame = spark.read.table(f"{BRONZE_PREFIX}.bronze_fhvhv").where(
    F.col("year_month") == sample_month
)
expected_total: float = float(
    bronze_fhvhv.agg(F.sum(fhvhv_total_expression()).alias("expected_total")).first()[
        "expected_total"
    ]
    or 0.0
)
actual_total: float = float(
    silver.where(
        (F.col("service") == "fhvhv") & (F.col("year_month") == sample_month)
    )
    .agg(F.sum("total_amount").alias("actual_total"))
    .first()["actual_total"]
    or 0.0
)
total_difference: float = abs(expected_total - actual_total)
fhvhv_total_ok: bool = total_difference <= FH_HV_TOTAL_TOLERANCE

validity_ok: bool = bool(validity_rows) and all(
    (int(row["rows"] or 0) > 0)
    and (int(row["valid_for_count"] or 0) / int(row["rows"]) >= min_valid_rate)
    for row in validity_rows
)
zone_quality_ok: bool = bool(zone_rows) and all(
    float(row.get("pu_zone_unknown_rate") or 0.0) <= max_unknown_zone_rate
    and float(row.get("do_zone_unknown_rate") or 0.0) <= max_unknown_zone_rate
    for row in zone_rows
)
duplicates_ok: bool = duplicate_rate <= max_duplicate_rate

properties: list[Any] = spark.sql(f"SHOW TBLPROPERTIES {target_table}").collect()
cdf_enabled: bool = any(
    row["key"] == "delta.enableChangeDataFeed" and str(row["value"]).lower() == "true"
    for row in properties
)

checks: dict[str, bool] = {
    "table_exists": True,
    "schema_ok": schema_ok,
    "row_counts_match": row_counts_ok,
    "expected_coverage_ok": expected_coverage_ok,
    "validity_ok": validity_ok,
    "zone_quality_ok": zone_quality_ok,
    "duplicates_ok": duplicates_ok,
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
        "expected_bronze_missing": missing_bronze,
        "expected_silver_missing": missing_silver,
        "sample": mismatch_rows,
    },
    "validity": validity_rows,
    "rejections": reason_rows,
    "zone_quality": zone_rows,
    "thresholds": {
        "min_valid_rate": min_valid_rate,
        "max_unknown_zone_rate": max_unknown_zone_rate,
        "max_duplicate_rate": max_duplicate_rate,
    },
    "duplicates": {
        "service": duplicate_service,
        "year_month": sample_month,
        "rows": duplicate_rows,
        "distinct_rows": distinct_rows,
        "duplicate_rate": duplicate_rate,
    },
    "fhvhv_total": {
        "year_month": sample_month,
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
