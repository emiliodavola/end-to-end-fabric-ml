# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "00000000-0000-0000-0000-000000000000",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

SERVICE: str = ""
SLICE_LABEL: str = ""
PREVIOUS_SLICE: str = ""
SLICE_MINUTES: int = 15

# CELL ********************

# Replay data path for one (service, slot): chunk -> silver -> finalized gold hours.
import json
import os
from datetime import datetime, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

SILVER_TABLE: str = "ws_dataplatform_dev.lh_silver.dbo.silver_trips"
GOLD_TABLE: str = "ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly"
RESULT_DIR: str = "/lakehouse/default/Files/_replay_log"
TIMEZONE: str = "America/New_York"
LABEL_FORMAT: str = "%Y-%m-%dT%H%M"
D_MAX_HOURS: int = 2
D_MAX_SECONDS: int = 2 * 60 * 60
GOLD_COLUMNS: list[str] = [
    "service",
    "pickup_hour",
    "trips",
    "year_month",
    "hour_of_day",
    "weekday_iso",
    "iso_year",
    "iso_week",
    "is_dst_fold",
]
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

spark.conf.set("spark.sql.session.timeZone", "UTC")
os.makedirs(RESULT_DIR, exist_ok=True)


def slot_from_label(label: str) -> datetime:
    """Parse a slot label to a naive local datetime.

    Args:
        label: Slot label in ``LABEL_FORMAT``.

    Returns:
        The naive local slot start.

    Raises:
        ValueError: If the label is malformed.
    """
    try:
        return datetime.strptime(label, LABEL_FORMAT)
    except ValueError as error:
        raise ValueError(f"invalid slot label {label!r}") from error


def slot_aware(label: str) -> datetime:
    """Attach the New York timezone to a local slot label.

    Args:
        label: Slot label.

    Returns:
        The timezone-aware slot start.
    """
    return slot_from_label(label).replace(tzinfo=ZoneInfo(TIMEZONE))


def finalized_hour(slice_id: datetime) -> datetime:
    """Return the last hour whose count is final at a slot (D25).

    Args:
        slice_id: Timezone-aware slot start.

    Returns:
        The finalized hour.
    """
    return (slice_id - timedelta(hours=D_MAX_HOURS + 1)).replace(
        minute=0, second=0, microsecond=0
    )


def hours_to_write(previous_label: str | None, current_label: str) -> list[datetime]:
    """Return the local hours a slot newly finalizes.

    Args:
        previous_label: Last processed slot label, or ``None``.
        current_label: Slot being processed.

    Returns:
        The finalized local hours not written by the previous slot, oldest first.

    Raises:
        ValueError: If the current label is before the previous one.
    """
    current: datetime = slot_aware(current_label)
    if previous_label is None:
        hours: list[datetime] = [finalized_hour(current)]
    else:
        previous: datetime = slot_aware(previous_label)
        if current < previous:
            raise ValueError("SLICE_LABEL must not be before PREVIOUS_SLICE")
        first: datetime = finalized_hour(previous)
        last: datetime = finalized_hour(current)
        count: int = int((last - first).total_seconds() // 3600) + 1
        hours = [
            first + timedelta(hours=index)
            for index in range(count)
            if first + timedelta(hours=index) > first
        ]
    return [hour.astimezone(ZoneInfo(TIMEZONE)).replace(tzinfo=None) for hour in hours]


def is_dst_fold(hour: datetime) -> bool:
    """Return whether a local hour is the duplicated fall-back hour.

    Args:
        hour: Naive local hour.

    Returns:
        ``True`` for the ambiguous hour.
    """
    zone: ZoneInfo = ZoneInfo(TIMEZONE)
    return hour.replace(tzinfo=zone).utcoffset() != hour.replace(
        tzinfo=zone, fold=1
    ).utcoffset()


def silver_delete_sql(service: str, label: str) -> str:
    """Return the DELETE that clears one slot's trip range.

    Args:
        service: Channel name.
        label: Slot label.

    Returns:
        The SQL text with half-open ``pickup_ts`` bounds.
    """
    start: datetime = slot_from_label(label)
    end: datetime = start + timedelta(minutes=SLICE_MINUTES)
    start_sql: str = start.strftime("%Y-%m-%d %H:%M:%S")
    end_sql: str = end.strftime("%Y-%m-%d %H:%M:%S")
    return (
        f"DELETE FROM {SILVER_TABLE} WHERE service = '{service}' "
        f"AND pickup_ts >= TIMESTAMP '{start_sql}' "
        f"AND pickup_ts < TIMESTAMP '{end_sql}'"
    )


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
    """Map one replay chunk to the canonical silver schema.

    This mirrors ``Build_Silver.canonical_frame``; the equivalence test (T4)
    proves the two produce the same rows.

    Args:
        df: Raw chunk rows for one service.
        service: Channel name.

    Returns:
        The canonical silver frame.

    Raises:
        ValueError: If the service is unknown.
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
        total = (
            F.coalesce(column_or_null(df, ["base_passenger_fare"], "double"), F.lit(0.0))
            + F.coalesce(column_or_null(df, ["tolls"], "double"), F.lit(0.0))
            + F.coalesce(column_or_null(df, ["bcf"], "double"), F.lit(0.0))
            + F.coalesce(column_or_null(df, ["sales_tax"], "double"), F.lit(0.0))
            + F.coalesce(
                column_or_null(df, ["congestion_surcharge"], "double"), F.lit(0.0)
            )
            + F.coalesce(column_or_null(df, ["airport_fee"], "double"), F.lit(0.0))
            + F.coalesce(column_or_null(df, ["tips"], "double"), F.lit(0.0))
            + F.coalesce(
                column_or_null(df, ["cbd_congestion_fee"], "double"), F.lit(0.0)
            )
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


def read_slice(service: str, label: str) -> DataFrame:
    """Read one service's pre-split slot chunk.

    Args:
        service: Channel name.
        label: Slot label.

    Returns:
        The raw chunk rows.

    Raises:
        FileNotFoundError: If the chunk folder does not exist.
    """
    mount: str = f"/lakehouse/default/Files/_replay/{service}/slice_label={label}"
    if not os.path.exists(mount):
        raise FileNotFoundError(
            f"missing chunk {mount}; run Prepare_Replay for {service} first"
        )
    return spark.read.parquet(f"Files/_replay/{service}/slice_label={label}")


def write_silver(service: str, label: str, frame: DataFrame) -> int:
    """Delete and reinsert one slot's canonical silver rows.

    Args:
        service: Channel name.
        label: Slot label.
        frame: Raw chunk rows.

    Returns:
        The number of canonical rows written.
    """
    canonical: DataFrame = canonical_frame(frame, service)
    count: int = canonical.count()
    spark.sql(silver_delete_sql(service, label))
    canonical.write.mode("append").format("delta").saveAsTable(SILVER_TABLE)
    return count


def write_gold(service: str, hours: list[datetime]) -> int:
    """MERGE the finalized hours of one service into ``gold_demand_hourly``.

    Args:
        service: Channel name.
        hours: Finalized local hours.

    Returns:
        The number of hour rows merged.
    """
    if not hours:
        return 0
    hours_frame: DataFrame = spark.createDataFrame(
        [(hour,) for hour in hours], "pickup_hour timestamp"
    )
    window_start: datetime = hours[0]
    window_end: datetime = hours[-1] + timedelta(hours=1)
    silver: DataFrame = (
        spark.read.table(SILVER_TABLE)
        .where(F.col("service") == service)
        .where(F.col("valid_for_count"))
        .where(F.col("pickup_ts") >= F.lit(window_start))
        .where(F.col("pickup_ts") < F.lit(window_end))
    )
    counts: DataFrame = (
        silver.withColumn("pickup_hour", F.date_trunc("hour", F.col("pickup_ts")))
        .groupBy("pickup_hour")
        .agg(F.count(F.lit(1)).cast("long").alias("trips"))
    )
    grid: DataFrame = hours_frame.join(counts, "pickup_hour", "left").fillna(
        0, subset=["trips"]
    )
    weekday = ((F.dayofweek("pickup_hour") + 5) % 7) + 1
    fold_hours: list[datetime] = [hour for hour in hours if is_dst_fold(hour)]
    fold_column: Column = (
        F.col("pickup_hour").isin(fold_hours) if fold_hours else F.lit(False)
    )
    gold: DataFrame = (
        grid.withColumn("service", F.lit(service))
        .withColumn("year_month", F.date_format("pickup_hour", "yyyy-MM"))
        .withColumn("hour_of_day", F.hour("pickup_hour").cast("int"))
        .withColumn("weekday_iso", weekday.cast("int"))
        .withColumn(
            "iso_year",
            F.year(F.date_add("pickup_hour", F.lit(4) - weekday)).cast("int"),
        )
        .withColumn("iso_week", F.weekofyear("pickup_hour").cast("int"))
        .withColumn("is_dst_fold", fold_column)
        .select(*GOLD_COLUMNS)
    )
    gold.createOrReplaceTempView("_replay_hourly")
    spark.sql(
        f"MERGE INTO {GOLD_TABLE} AS target USING _replay_hourly AS source "
        "ON target.service = source.service "
        "AND target.pickup_hour = source.pickup_hour "
        "WHEN MATCHED THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *"
    )
    return len(hours)


def main() -> dict[str, Any]:
    """Run the data path for one service and slot.

    Returns:
        The slice summary.

    Raises:
        ValueError: If the parameters are missing or invalid.
    """
    service: str = SERVICE.strip().lower()
    label: str = SLICE_LABEL.strip()
    if not service or not label:
        raise ValueError("set SERVICE and SLICE_LABEL")
    current: datetime = slot_from_label(label)
    not_before: datetime = datetime(current.year, current.month, 1)
    previous: str | None = PREVIOUS_SLICE.strip() or None
    frame: DataFrame = read_slice(service, label)
    silver_rows: int = write_silver(service, label, frame)
    hours: list[datetime] = [
        hour
        for hour in hours_to_write(previous, label)
        if hour >= not_before
    ]
    gold_rows: int = write_gold(service, hours)
    summary: dict[str, Any] = {
        "status": "ok",
        "stage": "slice-data-path",
        "service": service,
        "slice_label": label,
        "previous_slice": previous,
        "slice_minutes": SLICE_MINUTES,
        "silver_rows": silver_rows,
        "gold_hours": [hour.isoformat() for hour in hours],
        "gold_rows": gold_rows,
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }
    with open(f"{RESULT_DIR}/slice_{service}_{label}.json", "w", encoding="utf-8") as handle:
        json.dump(summary, handle, indent=2, default=str)
    with open(f"{RESULT_DIR}/summary.json", "w", encoding="utf-8") as handle:
        json.dump(summary, handle, indent=2, default=str)
    return summary


try:
    result = main()
    print(json.dumps(result, indent=2, default=str))
except Exception as exc:
    failure: dict[str, Any] = {
        "status": "failed",
        "service": SERVICE,
        "slice_label": SLICE_LABEL,
        "error": str(exc),
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }
    with open(f"{RESULT_DIR}/summary.json", "w", encoding="utf-8") as handle:
        json.dump(failure, handle, indent=2, default=str)
    print(json.dumps(failure, indent=2, default=str))
    raise


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
