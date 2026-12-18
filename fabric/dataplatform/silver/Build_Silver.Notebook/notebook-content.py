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
ledger_raw: object = config.get("ledger", {})
if not isinstance(ledger_raw, dict):
    raise ValueError("silver.json ledger must be an object")
ledger_config: dict[str, Any] = dict(ledger_raw)
ledger_table: str = validate_table_name(str(ledger_config.get("table", "silver_build_ledger")))
skip_unchanged: bool = bool(ledger_config.get("skip_unchanged", True))
reset_months_raw: object = config.get("reset_months", [])
if not isinstance(reset_months_raw, list):
    raise ValueError("silver.json reset_months must be a list")
reset_months: set[str] = set()
for reset_value in reset_months_raw:
    reset_month: str = str(reset_value).strip()
    if not YEAR_MONTH_PATTERN.fullmatch(reset_month):
        raise ValueError(f"invalid reset_months value: {reset_value!r}")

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


LEDGER_COLUMNS: list[str] = [
    "service",
    "year_month",
    "source_fingerprint",
    "row_count",
    "status",
    "updated_at",
]
ledger_entries: dict[tuple[str, str], dict[str, object]] = {}
if spark.catalog.tableExists(ledger_table):
    for ledger_row in spark.table(ledger_table).collect():
        entry_data: dict[str, object] = ledger_row.asDict()
        ledger_entries[
            (str(entry_data.get("service", "")), str(entry_data.get("year_month", "")))
        ] = entry_data
ledger_dirty: bool = False


def source_fingerprint(row_count: int, etag: str) -> str:
    """Build the deterministic bronze source fingerprint.

    Args:
        row_count: Bronze row count for the service-month.
        etag: Source ETag stored in bronze rows.

    Returns:
        The fingerprint string.
    """
    if row_count < 0:
        raise ValueError("row_count must be non-negative")
    return f"{row_count}:{etag.strip()}"


def ledger_can_skip(
    service: str, month: str, fingerprint: str, silver_row_count: int
) -> bool:
    """Return whether a service-month may be skipped using the ledger.

    Args:
        service: Service/channel name.
        month: Month key, ``YYYY-MM``.
        fingerprint: Current bronze source fingerprint.
        silver_row_count: Existing silver rows for the service-month.

    Returns:
        True only for an unchanged done entry with existing silver rows.
    """
    if month in reset_months or silver_row_count <= 0:
        return False
    entry: dict[str, object] | None = ledger_entries.get((service, month))
    return (
        entry is not None
        and str(entry.get("status", "")) == "done"
        and str(entry.get("source_fingerprint", "")) == fingerprint
    )


def persist_ledger() -> None:
    """Persist the accumulated ledger entries once per run."""
    if not ledger_dirty:
        return
    ledger_rows: list[tuple[object, ...]] = [
        (
            service,
            month,
            str(entry.get("source_fingerprint", "")),
            int(entry.get("row_count", 0) or 0),
            str(entry.get("status", "")),
            str(entry.get("updated_at", "")),
        )
        for (service, month), entry in sorted(ledger_entries.items())
    ]
    schema: str = (
        "service string, year_month string, source_fingerprint string, "
        "row_count long, status string, updated_at string"
    )
    new_ledger: DataFrame = spark.createDataFrame(ledger_rows, schema=schema)
    if spark.catalog.tableExists(ledger_table):
        existing_ledger: DataFrame = spark.table(ledger_table)
        for column_name in LEDGER_COLUMNS:
            if column_name not in existing_ledger.columns:
                existing_ledger = existing_ledger.withColumn(column_name, F.lit(""))
        keys: DataFrame = new_ledger.select("service", "year_month")
        merged_ledger: DataFrame = existing_ledger.select(*LEDGER_COLUMNS).join(
            keys, ["service", "year_month"], "left_anti"
        ).unionByName(new_ledger.select(*LEDGER_COLUMNS))
    else:
        merged_ledger = new_ledger
    merged_ledger.write.mode("overwrite").format("delta").saveAsTable(ledger_table)


months: list[str] = month_range(start_month, end_month)
processed: int = 0
skipped: int = 0
failed: list[dict[str, str]] = []

for month in months:
    write_progress(month)
    month_fingerprints: dict[str, str] = {}
    try:
        bronze_month_counts: dict[str, int] = {}
        for service in services:
            stats_row: Any = (
                spark.read.table(f"{BRONZE_PREFIX}.bronze_{service}")
                .where(F.col("year_month") == month)
                .agg(F.count("*").alias("row_count"), F.max(F.col("_etag")).alias("etag"))
                .first()
            )
            source_count: int = int(stats_row["row_count"] or 0)
            bronze_month_counts[service] = source_count
            month_fingerprints[service] = source_fingerprint(
                source_count, str(stats_row["etag"] or "")
            )
        missing_bronze_services: list[str] = [
            service for service, count in bronze_month_counts.items() if count <= 0
        ]
        if missing_bronze_services:
            raise ValueError(
                f"missing bronze rows for {month}: services={missing_bronze_services}"
            )
        silver_month_counts: dict[str, int] = {}
        if spark.catalog.tableExists(target_table):
            for count_row in (
                spark.table(target_table)
                .where(F.col("year_month") == month)
                .groupBy("service")
                .count()
                .collect()
            ):
                silver_month_counts[str(count_row["service"])] = int(count_row["count"] or 0)
        if skip_unchanged and all(
            ledger_can_skip(
                service,
                month,
                month_fingerprints.get(service, ""),
                silver_month_counts.get(service, 0),
            )
            for service in services
        ):
            skipped += 1
            print(f"SKIP {month} (ledger fingerprint unchanged)")
            continue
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
        ledger_updated_at: str = datetime.now(timezone.utc).isoformat()
        silver_by_service: dict[str, int] = {
            str(row["service"]): int(row["rows"] or 0) for row in quality_rows
        }
        for service in services:
            ledger_entries[(service, month)] = {
                "service": service,
                "year_month": month,
                "source_fingerprint": month_fingerprints.get(service, ""),
                "row_count": silver_by_service.get(service, 0),
                "status": "done",
                "updated_at": ledger_updated_at,
            }
        ledger_dirty = True
        processed += 1
        print(f"OK {month} services={services}")
    except Exception as exc:
        failed.append({"month": month, "error": str(exc)})
        failed_updated_at: str = datetime.now(timezone.utc).isoformat()
        for service in services:
            ledger_entries[(service, month)] = {
                "service": service,
                "year_month": month,
                "source_fingerprint": month_fingerprints.get(service, ""),
                "row_count": 0,
                "status": "failed",
                "updated_at": failed_updated_at,
            }
        ledger_dirty = True
        write_errors()
        print(f"FAIL {month}: {exc}")

persist_ledger()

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
