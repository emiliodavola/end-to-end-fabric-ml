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

# Canonical silver builder: bronze_<service> -> silver_trips, idempotent per (service, month).
import json
import os
import re
from datetime import datetime, timezone
from functools import reduce
from typing import Any

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

CONFIG_PATH: str = "/lakehouse/default/Files/_config/silver.json"
WINDOW_PATH: str = "/lakehouse/default/Files/_config/window.json"
RESULT_DIR: str = "/lakehouse/default/Files/_silver_log"
BRONZE_PREFIX: str = "ws_dataplatform_dev.lh_bronze.dbo"
D_MAX_SECONDS: int = 2 * 60 * 60

os.makedirs(RESULT_DIR, exist_ok=True)

if not os.path.exists(CONFIG_PATH):
    raise FileNotFoundError(
        f"missing {CONFIG_PATH}; upload conf/silver.json to lh_silver/Files/_config "
        "(runbook setup step 11)"
    )

TABLE_NAME_PATTERN: re.Pattern[str] = re.compile(
    r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){0,3}$"
)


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


with open(CONFIG_PATH, encoding="utf-8") as config_handle:
    config: dict[str, Any] = json.load(config_handle)

if not os.path.exists(WINDOW_PATH):
    raise FileNotFoundError(
        f"missing {WINDOW_PATH}; upload conf/window.json to lh_silver/Files/_config"
    )
with open(WINDOW_PATH, encoding="utf-8") as window_handle:
    window: dict[str, Any] = json.load(window_handle)

services: list[str] = [
    str(s).strip().lower() for s in (config.get("services") or []) if str(s).strip()
]
if not services:
    services = ["yellow", "green", "fhv", "fhvhv"]
known_services: set[str] = {"yellow", "green", "fhv", "fhvhv"}
unknown_services: list[str] = [name for name in services if name not in known_services]
if unknown_services:
    raise ValueError(f"unknown services: {unknown_services}")

missing_tables: list[str] = []
for service in services:
    table_name: str = f"{BRONZE_PREFIX}.bronze_{service}"
    try:
        spark.sql(f"DESCRIBE TABLE {table_name}")
    except Exception:
        missing_tables.append(table_name)
if missing_tables:
    raise RuntimeError("missing or unreadable bronze tables: " + ", ".join(missing_tables))

start_month: str = str(window.get("start_month", "")).strip()
end_month: str = str(window.get("end_month", "")).strip()
if not start_month or not end_month:
    raise ValueError("window.json requires start_month and end_month")
validation_raw: object = config.get("validation")
if not isinstance(validation_raw, dict):
    raise ValueError("silver.json requires a validation object")
thresholds_raw: object = validation_raw.get("thresholds")
if not isinstance(thresholds_raw, dict):
    raise ValueError("silver.json validation requires thresholds")
thresholds: dict[str, object] = dict(thresholds_raw)
for threshold_name in ("min_valid_rate", "max_unknown_zone_rate", "max_duplicate_rate"):
    if threshold_name not in thresholds:
        raise ValueError(f"silver.json validation thresholds require {threshold_name}")
min_valid_rate: float = float(str(thresholds["min_valid_rate"]))
max_unknown_zone_rate: float = float(str(thresholds["max_unknown_zone_rate"]))
for threshold_name, threshold_value in (
    ("min_valid_rate", min_valid_rate),
    ("max_unknown_zone_rate", max_unknown_zone_rate),
):
    if not 0.0 <= threshold_value <= 1.0:
        raise ValueError(f"{threshold_name} must be between 0 and 1")
target_table: str = validate_table_name(str(config.get("target_table", "silver_trips")))
reset_table: bool = bool(config.get("reset_table", False))

if reset_table:
    spark.sql(f"DROP TABLE IF EXISTS {target_table}")

spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

CANONICAL_COLUMNS: list[str] = [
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
]


def month_range(start: str, end: str) -> list[str]:
    """Return every inclusive YYYY-MM month from start to end.

    Args:
        start: First month, as ``YYYY-MM``.
        end: Last month, as ``YYYY-MM``.

    Returns:
        The ordered month list.
    """
    start_year: int
    start_month_number: int
    end_year: int
    end_month_number: int
    start_year, start_month_number = (int(part) for part in start.split("-"))
    end_year, end_month_number = (int(part) for part in end.split("-"))
    months: list[str] = []
    year: int = start_year
    month: int = start_month_number
    while (year, month) <= (end_year, end_month_number):
        months.append(f"{year:04d}-{month:02d}")
        month += 1
        if month > 12:
            year, month = year + 1, 1
    return months


def column_or_null(df: DataFrame, names: list[str], data_type: str) -> Column:
    """Return the first existing column cast to a type, or a typed null.

    Args:
        df: Source DataFrame.
        names: Candidate column names, in priority order.
        data_type: Spark SQL type to cast to.

    Returns:
        A column expression with the requested type.
    """
    for name in names:
        if name in df.columns:
            return F.col(name).cast(data_type)
    return F.lit(None).cast(data_type)


def canonical_frame(df: DataFrame, service: str) -> DataFrame:
    """Map one bronze service table to the canonical silver schema.

    Args:
        df: Bronze rows for one service and month.
        service: Service name (yellow, green, fhv, fhvhv).

    Returns:
        The canonical silver frame for that service.
    """
    if service == "yellow":
        pickup = F.col("tpep_pickup_datetime")
        dropoff = F.col("tpep_dropoff_datetime")
        request = F.lit(None).cast("timestamp")
        on_scene = F.lit(None).cast("timestamp")
        pu_zone = column_or_null(df, ["PULocationID"], "int")
        do_zone = column_or_null(df, ["DOLocationID"], "int")
        trip_miles = column_or_null(df, ["trip_distance"], "double")
        fare = column_or_null(df, ["fare_amount"], "double")
        tip = column_or_null(df, ["tip_amount"], "double")
        total = column_or_null(df, ["total_amount"], "double")
        payment = column_or_null(df, ["payment_type"], "int")
        airport = column_or_null(df, ["Airport_fee", "airport_fee"], "double")
        cbd = column_or_null(df, ["cbd_congestion_fee"], "double")
        vendor = column_or_null(df, ["VendorID"], "int")
        ratecode = column_or_null(df, ["RatecodeID"], "int")
        trip_type = F.lit(None).cast("int")
        license_num = F.lit(None).cast("string")
        sr_flag = F.lit(None).cast("int")
    elif service == "green":
        pickup = F.col("lpep_pickup_datetime")
        dropoff = F.col("lpep_dropoff_datetime")
        request = F.lit(None).cast("timestamp")
        on_scene = F.lit(None).cast("timestamp")
        pu_zone = column_or_null(df, ["PULocationID"], "int")
        do_zone = column_or_null(df, ["DOLocationID"], "int")
        trip_miles = column_or_null(df, ["trip_distance"], "double")
        fare = column_or_null(df, ["fare_amount"], "double")
        tip = column_or_null(df, ["tip_amount"], "double")
        total = column_or_null(df, ["total_amount"], "double")
        payment = column_or_null(df, ["payment_type"], "int")
        airport = F.lit(None).cast("double")
        cbd = column_or_null(df, ["cbd_congestion_fee"], "double")
        vendor = column_or_null(df, ["VendorID"], "int")
        ratecode = column_or_null(df, ["RatecodeID"], "int")
        trip_type = column_or_null(df, ["trip_type"], "int")
        license_num = F.lit(None).cast("string")
        sr_flag = F.lit(None).cast("int")
    elif service == "fhv":
        pickup = F.col("pickup_datetime")
        dropoff = F.col("dropOff_datetime")
        request = F.lit(None).cast("timestamp")
        on_scene = F.lit(None).cast("timestamp")
        pu_zone = column_or_null(df, ["PUlocationID"], "int")
        do_zone = column_or_null(df, ["DOlocationID"], "int")
        trip_miles = F.lit(None).cast("double")
        fare = F.lit(None).cast("double")
        tip = F.lit(None).cast("double")
        total = F.lit(None).cast("double")
        payment = F.lit(None).cast("int")
        airport = F.lit(None).cast("double")
        cbd = F.lit(None).cast("double")
        vendor = F.lit(None).cast("int")
        ratecode = F.lit(None).cast("int")
        trip_type = F.lit(None).cast("int")
        license_num = F.lit(None).cast("string")
        sr_flag = column_or_null(df, ["SR_Flag"], "int")
    elif service == "fhvhv":
        pickup = F.col("pickup_datetime")
        dropoff = F.col("dropoff_datetime")
        request = column_or_null(df, ["request_datetime"], "timestamp")
        on_scene = column_or_null(df, ["on_scene_datetime"], "timestamp")
        pu_zone = column_or_null(df, ["PULocationID"], "int")
        do_zone = column_or_null(df, ["DOLocationID"], "int")
        trip_miles = column_or_null(df, ["trip_miles"], "double")
        fare = column_or_null(df, ["base_passenger_fare"], "double")
        tip = column_or_null(df, ["tips"], "double")
        # Derived passenger total: base + tolls + bcf + sales tax + congestion +
        # airport + tips + cbd fee. driver_pay is not a passenger charge.
        total = (
            F.coalesce(column_or_null(df, ["base_passenger_fare"], "double"), F.lit(0.0))
            + F.coalesce(column_or_null(df, ["tolls"], "double"), F.lit(0.0))
            + F.coalesce(column_or_null(df, ["bcf"], "double"), F.lit(0.0))
            + F.coalesce(column_or_null(df, ["sales_tax"], "double"), F.lit(0.0))
            + F.coalesce(column_or_null(df, ["congestion_surcharge"], "double"), F.lit(0.0))
            + F.coalesce(column_or_null(df, ["airport_fee"], "double"), F.lit(0.0))
            + F.coalesce(column_or_null(df, ["tips"], "double"), F.lit(0.0))
            + F.coalesce(column_or_null(df, ["cbd_congestion_fee"], "double"), F.lit(0.0))
        )
        payment = F.lit(None).cast("int")
        airport = column_or_null(df, ["airport_fee"], "double")
        cbd = column_or_null(df, ["cbd_congestion_fee"], "double")
        vendor = F.lit(None).cast("int")
        ratecode = F.lit(None).cast("int")
        trip_type = F.lit(None).cast("int")
        license_num = column_or_null(df, ["hvfhs_license_num"], "string")
        sr_flag = F.lit(None).cast("int")
    else:
        raise ValueError(f"unknown service: {service}")

    duration = F.unix_timestamp(dropoff) - F.unix_timestamp(pickup)
    reasons = F.array(
        F.when(pickup.isNull() | dropoff.isNull(), F.lit("missing_timestamp")),
        F.when(duration.isNotNull() & (duration <= 0), F.lit("duration<=0")),
        F.when(duration > D_MAX_SECONDS, F.lit("duration>D_max")),
    )
    valid = F.coalesce((duration > 0) & (duration <= D_MAX_SECONDS), F.lit(False))
    mapped = df.select(
        F.lit(service).alias("service"),
        F.col("year_month"),
        pickup.alias("pickup_ts"),
        dropoff.alias("dropoff_ts"),
        request.alias("request_ts"),
        on_scene.alias("on_scene_ts"),
        pu_zone.alias("pu_zone"),
        do_zone.alias("do_zone"),
        trip_miles.alias("trip_miles"),
        duration.alias("duration_seconds"),
        fare.alias("fare_amount"),
        tip.alias("tip_amount"),
        total.alias("total_amount"),
        payment.alias("payment_type"),
        airport.alias("airport_fee"),
        cbd.alias("cbd_fee"),
        vendor.alias("vendor_id"),
        ratecode.alias("ratecode_id"),
        trip_type.alias("trip_type"),
        license_num.alias("hvfhs_license_num"),
        sr_flag.alias("sr_flag"),
        valid.alias("valid_for_count"),
        F.filter(reasons, lambda reason: reason.isNotNull()).alias("rejection_reasons"),
        F.col("_source_url"),
        F.col("_etag"),
        F.col("_ingested_at"),
        F.col("_batch_id"),
    )
    return mapped.select(*CANONICAL_COLUMNS)


def ensure_cdf(table: str) -> None:
    """Enable Delta change data feed on a table once.

    Args:
        table: Target table name.
    """
    if spark.catalog.tableExists(table):
        spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")


def write_progress(current: str) -> None:
    """Persist a progress snapshot for the CLI.

    Args:
        current: Short label of the month being processed.
    """
    payload: dict[str, object] = {
        "processed": processed,
        "skipped": skipped,
        "failed": len(failed),
        "last_error": failed[-1] if failed else None,
        "current": current,
        "total_months": len(months),
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    with open(f"{RESULT_DIR}/progress.json", "w", encoding="utf-8") as handle:
        json.dump(payload, handle)


def write_errors() -> None:
    """Persist the current failure list for the CLI."""
    with open(f"{RESULT_DIR}/errors.json", "w", encoding="utf-8") as handle:
        json.dump(failed, handle, indent=2)


months: list[str] = month_range(start_month, end_month)
processed: int = 0
skipped: int = 0
failed: list[dict[str, str]] = []

for month in months:
    write_progress(month)
    try:
        frames: list[DataFrame] = []
        missing_service_months: list[str] = []
        for service in services:
            table_name: str = f"{BRONZE_PREFIX}.bronze_{service}"
            frame: DataFrame = spark.read.table(table_name).where(F.col("year_month") == month)
            if frame.limit(1).count() == 0:
                missing_service_months.append(service)
            frames.append(canonical_frame(frame, service))
        if missing_service_months:
            raise ValueError(
                f"missing bronze rows for {month}: services={missing_service_months}"
            )
        union_df: DataFrame = reduce(lambda left, right: left.unionByName(right), frames)
        quality_rows: list[dict[str, Any]] = [
            row.asDict()
            for row in union_df.groupBy("service")
            .agg(
                F.count("*").alias("rows"),
                F.coalesce(F.sum(F.col("valid_for_count").cast("long")), F.lit(0)).alias(
                    "valid_rows"
                ),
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
            .collect()
        ]
        violations: list[str] = []
        for quality_row in quality_rows:
            service_name: str = str(quality_row["service"])
            row_count: int = int(quality_row["rows"] or 0)
            valid_rate: float = (
                int(quality_row["valid_rows"] or 0) / row_count if row_count else 0.0
            )
            pu_unknown: float = float(quality_row.get("pu_zone_unknown_rate") or 0.0)
            do_unknown: float = float(quality_row.get("do_zone_unknown_rate") or 0.0)
            if row_count == 0 or valid_rate < min_valid_rate:
                violations.append(
                    f"{service_name} validity {valid_rate:.4f} < {min_valid_rate}"
                )
            if pu_unknown > max_unknown_zone_rate:
                violations.append(
                    f"{service_name} pu_zone_unknown_rate {pu_unknown:.4f} "
                    f"> {max_unknown_zone_rate}"
                )
            if do_unknown > max_unknown_zone_rate:
                violations.append(
                    f"{service_name} do_zone_unknown_rate {do_unknown:.4f} "
                    f"> {max_unknown_zone_rate}"
                )
        if violations:
            raise ValueError(
                f"silver quality gate failed for {month}: " + "; ".join(violations)
            )
        (
            union_df.write.mode("overwrite")
            .partitionBy("service", "year_month")
            .format("delta")
            .saveAsTable(target_table)
        )
        ensure_cdf(target_table)
        processed += 1
        print(f"OK {month} services={services}")
    except Exception as exc:
        failed.append({"month": month, "error": str(exc)})
        write_errors()
        print(f"FAIL {month}: {exc}")

summary: dict[str, object] = {
    "months": len(months),
    "processed": processed,
    "skipped": skipped,
    "failed": failed,
    "target_table": target_table,
    "config": config,
    "finished_at": datetime.now(timezone.utc).isoformat(),
}
with open(f"{RESULT_DIR}/summary.json", "w", encoding="utf-8") as handle:
    json.dump(summary, handle, indent=2)
write_errors()
write_progress("done")
print(json.dumps(summary, indent=2))

if failed:
    raise RuntimeError(f"{len(failed)} months failed; see {RESULT_DIR}/errors.json")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
