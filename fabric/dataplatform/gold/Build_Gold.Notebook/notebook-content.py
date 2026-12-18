# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "00000000-0000-0000-0000-000000000000",
# META       "default_lakehouse_name": "lh_gold",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# CELL ********************

# Gold builder: silver_trips + reference data -> dimensions, demand and features.
import json
import os
from calendar import monthrange
from datetime import date, datetime, timedelta, timezone
from typing import Any

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.window import WindowSpec

CONFIG_PATH: str = "/lakehouse/default/Files/_config/gold.json"
WINDOW_PATH: str = "/lakehouse/default/Files/_config/window.json"
REFERENCE_DIR: str = "Files/reference"
RESULT_DIR: str = "/lakehouse/default/Files/_gold_log"
SILVER_TABLE: str = "ws_dataplatform_dev.lh_silver.dbo.silver_trips"
VALID_SERVICES: tuple[str, ...] = ("yellow", "green", "fhv", "fhvhv")
HOUR_SECONDS: int = 3600
FEATURE_COLUMNS: list[str] = [
    "origin",
    "service",
    "h",
    "target_hour",
    "target_trips",
    "lag7_baseline",
    "last_finalized_hour",
    "y_f",
    "lag_1",
    "lag_2",
    "lag_3",
    "lag_24",
    "lag_168",
    "rolling_mean_24",
    "rolling_mean_168",
    "target_hour_of_day",
    "target_weekday_iso",
    "target_month",
    "target_iso_year",
    "target_iso_week",
    "target_is_weekend",
    "target_is_dst_fold",
]

# Timestamps are New York local wall time stored as naive values. A fixed UTC
# session time zone stops Spark from re-converting them; DST folds are flagged
# with the US rule below, never with a time zone conversion.
spark.conf.set("spark.sql.session.timeZone", "UTC")

os.makedirs(RESULT_DIR, exist_ok=True)


def load_config() -> dict[str, Any]:
    """Load the gold builder configuration from the lakehouse Files area.

    Returns:
        The parsed configuration mapping.

    Raises:
        FileNotFoundError: If ``conf/gold.json`` was not uploaded to the lakehouse.
    """
    if not os.path.exists(CONFIG_PATH):
        raise FileNotFoundError(
            f"missing {CONFIG_PATH}; upload conf/gold.json to lh_gold/Files/_config"
        )
    with open(CONFIG_PATH, encoding="utf-8") as handle:
        return json.load(handle)


def load_window() -> dict[str, Any]:
    """Load the canonical ingestion window from the lakehouse Files area.

    Returns:
        The parsed window mapping with ``start_month`` and ``end_month``.

    Raises:
        FileNotFoundError: If ``conf/window.json`` was not uploaded to the lakehouse.
    """
    if not os.path.exists(WINDOW_PATH):
        raise FileNotFoundError(
            f"missing {WINDOW_PATH}; upload conf/window.json to lh_gold/Files/_config"
        )
    with open(WINDOW_PATH, encoding="utf-8") as handle:
        raw: dict[str, Any] = json.load(handle)
    if not str(raw.get("start_month", "")).strip() or not str(raw.get("end_month", "")).strip():
        raise ValueError("window.json requires start_month and end_month")
    return raw


def parse_month(value: str) -> tuple[int, int]:
    """Parse a ``YYYY-MM`` string into ``(year, month)``.

    Args:
        value: Month string.

    Returns:
        The year and month numbers.

    Raises:
        ValueError: If the value is not a valid month.
    """
    parts: list[str] = value.split("-")
    if len(parts) != 2:
        raise ValueError(f"month must be YYYY-MM: {value!r}")
    year: int = int(parts[0])
    month: int = int(parts[1])
    if not 1 <= month <= 12:
        raise ValueError(f"month out of range: {value!r}")
    return year, month


def month_bounds(start_month: str, end_month: str) -> tuple[datetime, datetime]:
    """Return the first hour of the start month and the last hour of the end month.

    Args:
        start_month: First month, as ``YYYY-MM``.
        end_month: Last month, as ``YYYY-MM``.

    Returns:
        The grid start and end as naive local datetimes.
    """
    start_year: int
    start_number: int
    end_year: int
    end_number: int
    start_year, start_number = parse_month(start_month)
    end_year, end_number = parse_month(end_month)
    first: datetime = datetime(start_year, start_number, 1)
    last_day: int = monthrange(end_year, end_number)[1]
    last: datetime = datetime(end_year, end_number, last_day, 23)
    return first, last


def normalize_config(config: dict[str, Any], window: dict[str, Any]) -> dict[str, Any]:
    """Validate and normalise the gold builder configuration.

    Args:
        config: Raw configuration mapping.
        window: Canonical ingestion window mapping.

    Returns:
        A normalised mapping with the resolved service list and integers.

    Raises:
        ValueError: If a service, month or numeric value is invalid.
    """
    raw_services: list[Any] = config.get("services") or []
    services: list[str] = []
    for raw in raw_services:
        name: str = str(raw).strip()
        if not name:
            continue
        if name not in VALID_SERVICES:
            raise ValueError(f"unknown service: {name!r}")
        if name not in services:
            services.append(name)
    if not services:
        services = list(VALID_SERVICES)
    start_month: str = str(window.get("start_month", "")).strip()
    end_month: str = str(window.get("end_month", "")).strip()
    if not start_month or not end_month:
        raise ValueError("window.json requires start_month and end_month")
    month_bounds(start_month, end_month)
    horizon_hours: int = int(config.get("horizon_hours", 168))
    d_max_hours: int = int(config.get("d_max_hours", 2))
    if horizon_hours <= 0:
        raise ValueError("horizon_hours must be positive")
    if d_max_hours < 0:
        raise ValueError("d_max_hours must be non-negative")
    return {
        "services": services,
        "start_month": start_month,
        "end_month": end_month,
        "horizon_hours": horizon_hours,
        "d_max_hours": d_max_hours,
        "reset_tables": bool(config.get("reset_tables", False)),
    }


def nth_sunday(year: int, month: int, number: int) -> date:
    """Return the ``number``-th Sunday of a month.

    Args:
        year: Calendar year.
        month: Calendar month (1-12).
        number: Which Sunday, 1-based.

    Returns:
        The requested date.
    """
    first: date = date(year, month, 1)
    offset: int = (6 - first.weekday()) % 7
    return first + timedelta(days=offset + 7 * (number - 1))


def us_dst_transition_dates(year: int) -> tuple[date, date]:
    """Return the US spring-forward and fall-back dates for a year.

    Args:
        year: Calendar year.

    Returns:
        ``(spring_forward_date, fall_back_date)``.
    """
    return nth_sunday(year, 3, 2), nth_sunday(year, 11, 1)


def dst_hours(start_year: int, end_year: int, fold: bool) -> set[datetime]:
    """Return the nonexistent or duplicated local hours across a year range.

    Args:
        start_year: First year, inclusive.
        end_year: Last year, inclusive.
        fold: True for the duplicated fall-back 01:00 hours, else the spring gap.

    Returns:
        The affected naive local datetimes.
    """
    hours: set[datetime] = set()
    for year in range(start_year, end_year + 1):
        spring: date
        fall: date
        spring, fall = us_dst_transition_dates(year)
        if fold:
            hours.add(datetime(fall.year, fall.month, fall.day, 1))
        else:
            hours.add(datetime(spring.year, spring.month, spring.day, 2))
    return hours


def shift_hours(column: Column, hours: int | Column) -> Column:
    """Shift a naive local timestamp by hours without a time zone conversion.

    Args:
        column: Timestamp column holding a naive local wall-time label.
        hours: Integer or column of hours to add.

    Returns:
        The shifted timestamp column.
    """
    amount: Column = F.lit(hours) if isinstance(hours, int) else hours
    return F.to_timestamp(F.from_unixtime(F.unix_timestamp(column) + amount * HOUR_SECONDS))


def iso_weekday(column: Column) -> Column:
    """Return the ISO weekday (Monday=1 .. Sunday=7) for a date/timestamp column.

    Args:
        column: Date or timestamp column.

    Returns:
        The ISO weekday number column.
    """
    return ((F.dayofweek(column) + 5) % 7) + 1


def iso_year(column: Column) -> Column:
    """Return the ISO-8601 week-numbering year for a date/timestamp column.

    Args:
        column: Date or timestamp column.

    Returns:
        The ISO year column.
    """
    return F.year(F.date_add(column, F.lit(4) - iso_weekday(column)))


def build_dimensions() -> dict[str, int]:
    """Load the committed reference CSVs into the gold dimension tables.

    Returns:
        The row count of each dimension table.
    """
    codes_path: str = f"{REFERENCE_DIR}/tlc_codes.csv"
    zones_path: str = f"{REFERENCE_DIR}/taxi_zone_lookup.csv"
    codes: DataFrame = spark.read.option("header", True).option("inferSchema", False).csv(
        codes_path
    )
    codes.write.mode("overwrite").format("delta").saveAsTable("gold_code_lookup")
    zones: DataFrame = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .csv(zones_path)
        .withColumn("LocationID", F.col("LocationID").cast("int"))
    )
    zones.write.mode("overwrite").format("delta").saveAsTable("gold_taxi_zone")
    return {
        "gold_code_lookup": spark.table("gold_code_lookup").count(),
        "gold_taxi_zone": spark.table("gold_taxi_zone").count(),
    }


def build_hourly(
    services: list[str], grid_start: datetime, grid_end: datetime
) -> dict[str, int]:
    """Build ``gold_demand_hourly`` for the configured services and grid.

    Args:
        services: Channel names in scope.
        grid_start: First local hour of the target grid.
        grid_end: Last local hour of the target grid.

    Returns:
        The row count of ``gold_demand_hourly``.
    """
    start_month: str = grid_start.strftime("%Y-%m")
    end_month: str = grid_end.strftime("%Y-%m")
    silver: DataFrame = (
        spark.table(SILVER_TABLE)
        .select("service", "year_month", "pickup_ts", "valid_for_count")
        .where(F.col("service").isin(services))
        .where(F.col("year_month").between(F.lit(start_month), F.lit(end_month)))
        .where(F.col("valid_for_count"))
        .where(F.col("pickup_ts").isNotNull())
    )
    counts: DataFrame = (
        silver.withColumn("pickup_hour", F.date_trunc("hour", F.col("pickup_ts")))
        .where(F.col("pickup_hour").between(F.lit(grid_start), F.lit(grid_end)))
        .groupBy("service", "pickup_hour")
        .agg(F.count(F.lit(1)).cast("long").alias("trips"))
    )
    start_literal: str = grid_start.strftime("%Y-%m-%d %H:%M:%S")
    end_literal: str = grid_end.strftime("%Y-%m-%d %H:%M:%S")
    grid: DataFrame = spark.sql(
        "SELECT explode(sequence(to_timestamp("
        f"'{start_literal}'), to_timestamp('{end_literal}'), interval 1 hour)) AS pickup_hour"
    )
    skip: set[datetime] = dst_hours(grid_start.year, grid_end.year, fold=False)
    if skip:
        grid = grid.where(~F.col("pickup_hour").isin(sorted(skip)))
    services_frame: DataFrame = spark.createDataFrame([(name,) for name in services], ["service"])
    grid = services_frame.crossJoin(grid)
    fold: set[datetime] = dst_hours(grid_start.year, grid_end.year, fold=True)
    hourly: DataFrame = (
        grid.join(counts, ["service", "pickup_hour"], "left")
        .fillna(0, subset=["trips"])
        .withColumn("trips", F.col("trips").cast("long"))
        .withColumn("is_dst_fold", F.col("pickup_hour").isin(sorted(fold)))
        .withColumn("year_month", F.date_format("pickup_hour", "yyyy-MM"))
        .withColumn("hour_of_day", F.hour("pickup_hour"))
        .withColumn("weekday_iso", iso_weekday(F.col("pickup_hour")))
        .withColumn("iso_year", iso_year(F.col("pickup_hour")))
        .withColumn("iso_week", F.weekofyear(F.col("pickup_hour")).cast("int"))
    )
    hourly.write.mode("overwrite").format("delta").saveAsTable("gold_demand_hourly")
    return {"gold_demand_hourly": spark.table("gold_demand_hourly").count()}


def build_daily() -> dict[str, int]:
    """Build ``gold_demand_daily`` from ``gold_demand_hourly``.

    Returns:
        The row count of ``gold_demand_daily``.
    """
    hourly: DataFrame = spark.table("gold_demand_hourly")
    daily: DataFrame = (
        hourly.withColumn("date", F.to_date("pickup_hour"))
        .groupBy("service", "date")
        .agg(
            F.sum("trips").cast("long").alias("trips"),
            F.count(F.lit(1)).cast("int").alias("hour_slots"),
            F.max(F.col("is_dst_fold").cast("int")).cast("boolean").alias("has_dst_fold"),
        )
        .withColumn("year_month", F.date_format("date", "yyyy-MM"))
        .withColumn("weekday_iso", iso_weekday(F.col("date")))
        .withColumn("iso_year", iso_year(F.col("date")))
        .withColumn("iso_week", F.weekofyear(F.col("date")).cast("int"))
    )
    daily.write.mode("overwrite").format("delta").saveAsTable("gold_demand_daily")
    return {"gold_demand_daily": spark.table("gold_demand_daily").count()}


def build_anchor(demand: DataFrame) -> DataFrame:
    """Build the backward-looking feature row for every service and finalized hour.

    Every feature is a lag or a rolling mean ending at ``pickup_hour``; nothing
    looks forward, so the same row is valid for every horizon of an origin.

    Args:
        demand: Dense ``(service, pickup_hour, trips)`` demand frame.

    Returns:
        One anchor row per service and hour.
    """
    order: Column = F.col("pickup_hour").cast("long")
    window: WindowSpec = Window.partitionBy("service").orderBy(order)
    anchor: DataFrame = (
        demand.select("service", "pickup_hour", "trips")
        .withColumn("y_f", F.col("trips").cast("long"))
        .withColumn(
            "lag_1",
            F.max("trips").over(window.rangeBetween(-HOUR_SECONDS, -HOUR_SECONDS)),
        )
        .withColumn(
            "lag_2",
            F.max("trips").over(window.rangeBetween(-2 * HOUR_SECONDS, -2 * HOUR_SECONDS)),
        )
        .withColumn(
            "lag_3",
            F.max("trips").over(window.rangeBetween(-3 * HOUR_SECONDS, -3 * HOUR_SECONDS)),
        )
        .withColumn(
            "lag_24",
            F.max("trips").over(window.rangeBetween(-24 * HOUR_SECONDS, -24 * HOUR_SECONDS)),
        )
        .withColumn(
            "lag_168",
            F.max("trips").over(window.rangeBetween(-168 * HOUR_SECONDS, -168 * HOUR_SECONDS)),
        )
        .withColumn(
            "rolling_mean_24",
            F.avg("trips").over(window.rangeBetween(-23 * HOUR_SECONDS, 0)),
        )
        .withColumn(
            "rolling_mean_168",
            F.avg("trips").over(window.rangeBetween(-167 * HOUR_SECONDS, 0)),
        )
    )
    return anchor.select(
        "service",
        "pickup_hour",
        "y_f",
        "lag_1",
        "lag_2",
        "lag_3",
        "lag_24",
        "lag_168",
        "rolling_mean_24",
        "rolling_mean_168",
    )


def origin_bounds(
    grid_start: datetime,
    grid_end: datetime,
    horizon_hours: int,
    d_max_hours: int,
) -> tuple[datetime, datetime]:
    """Return the first and last forecast origins for the demand grid.

    Args:
        grid_start: First local hour of the demand grid.
        grid_end: Last local hour of the demand grid.
        horizon_hours: Forecast horizon length.
        d_max_hours: Counting bound ``D_max`` in hours.

    Returns:
        The first and last origin as naive local midnights.

    Raises:
        ValueError: If the grid is too short for one origin.
    """
    warmup_hours: int = horizon_hours + d_max_hours + 1
    candidate: datetime = grid_start + timedelta(hours=warmup_hours)
    first: datetime = candidate.replace(hour=0, minute=0, second=0, microsecond=0)
    if first < candidate:
        first += timedelta(days=1)
    latest: datetime = grid_end - timedelta(hours=horizon_hours - 1)
    last: datetime = latest.replace(hour=0, minute=0, second=0, microsecond=0)
    if first > last:
        raise ValueError("demand grid is too short for one forecast origin")
    return first, last


def build_features(
    services: list[str],
    first_origin: datetime,
    last_origin: datetime,
    horizon_hours: int,
    d_max_hours: int,
) -> dict[str, int]:
    """Build ``gold_features`` for every origin, service and horizon.

    Args:
        services: Channel names in scope.
        first_origin: First forecast origin (local midnight).
        last_origin: Last forecast origin (local midnight).
        horizon_hours: Forecast horizon length.
        d_max_hours: Counting bound ``D_max`` in hours.

    Returns:
        The row count of ``gold_features``.
    """
    demand: DataFrame = spark.table("gold_demand_hourly").select(
        "service", "pickup_hour", "trips"
    )
    anchor: DataFrame = build_anchor(demand).withColumnRenamed(
        "pickup_hour", "last_finalized_hour"
    )
    first_literal: str = first_origin.strftime("%Y-%m-%d %H:%M:%S")
    last_literal: str = last_origin.strftime("%Y-%m-%d %H:%M:%S")
    origins: DataFrame = spark.sql(
        "SELECT explode(sequence(to_timestamp("
        f"'{first_literal}'), to_timestamp('{last_literal}'), interval 1 day)) AS origin"
    )
    services_frame: DataFrame = spark.createDataFrame([(name,) for name in services], ["service"])
    horizons: DataFrame = spark.range(0, horizon_hours).select(
        F.col("id").cast("int").alias("h")
    )
    base: DataFrame = (
        origins.crossJoin(services_frame)
        .crossJoin(horizons)
        .withColumn("target_hour", shift_hours(F.col("origin"), F.col("h")))
        .withColumn(
            "last_finalized_hour",
            shift_hours(F.col("origin"), -(d_max_hours + 1)),
        )
    )
    target: DataFrame = demand.select(
        "service",
        F.col("pickup_hour").alias("target_hour"),
        F.col("trips").cast("long").alias("target_trips"),
    )
    baseline: DataFrame = demand.select(
        "service",
        shift_hours(F.col("pickup_hour"), horizon_hours).alias("target_hour"),
        F.col("trips").cast("long").alias("lag7_baseline"),
    )
    fold: set[datetime] = dst_hours(first_origin.year, last_origin.year, fold=True)
    features: DataFrame = (
        base.join(anchor, ["service", "last_finalized_hour"], "left")
        .join(target, ["service", "target_hour"], "left")
        .join(baseline, ["service", "target_hour"], "left")
        .withColumn("target_hour_of_day", F.hour("target_hour"))
        .withColumn("target_weekday_iso", iso_weekday(F.col("target_hour")))
        .withColumn("target_month", F.month("target_hour"))
        .withColumn("target_iso_year", iso_year(F.col("target_hour")))
        .withColumn("target_iso_week", F.weekofyear(F.col("target_hour")).cast("int"))
        .withColumn("target_is_weekend", iso_weekday(F.col("target_hour")) >= 6)
        .withColumn("target_is_dst_fold", F.col("target_hour").isin(sorted(fold)))
    )
    features.select(*FEATURE_COLUMNS).write.mode("overwrite").format("delta").partitionBy(
        "service"
    ).saveAsTable("gold_features")
    return {"gold_features": spark.table("gold_features").count()}


def write_summary(payload: dict[str, Any]) -> None:
    """Write the build summary JSON to the lakehouse Files area.

    Args:
        payload: Summary payload.
    """
    with open(f"{RESULT_DIR}/summary.json", "w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, default=str)


config: dict[str, Any] = normalize_config(load_config(), load_window())
services: list[str] = config["services"]
def month_list(start_month: str, end_month: str) -> list[str]:
    """Return every inclusive ``YYYY-MM`` month between the bounds.

    Args:
        start_month: First month.
        end_month: Last month.

    Returns:
        The ordered month list.
    """
    start_year, start_number = parse_month(start_month)
    end_year, end_number = parse_month(end_month)
    months: list[str] = []
    year, month = start_year, start_number
    while (year, month) <= (end_year, end_number):
        months.append(f"{year:04d}-{month:02d}")
        month += 1
        if month > 12:
            year, month = year + 1, 1
    return months


def assert_silver_coverage(
    services: list[str], start_month: str, effective_end_month: str
) -> None:
    """Fail when any expected service-month is missing from silver.

    Args:
        services: Channels in scope.
        start_month: First expected month.
        effective_end_month: Last expected month (including replay months).

    Raises:
        RuntimeError: If any expected service-month has no silver rows.
    """
    silver_pairs: DataFrame = (
        spark.table(SILVER_TABLE)
        .where(F.col("service").isin(services))
        .select("service", "year_month")
        .distinct()
    )
    expected: list[tuple[str, str]] = [
        (service, month)
        for service in services
        for month in month_list(start_month, effective_end_month)
    ]
    expected_df: DataFrame = spark.createDataFrame(
        expected, "service string, year_month string"
    )
    missing: list[dict[str, Any]] = [
        row.asDict()
        for row in expected_df.join(silver_pairs, ["service", "year_month"], "left_anti")
        .orderBy("year_month", "service")
        .limit(50)
        .collect()
    ]
    if missing:
        raise RuntimeError(f"silver coverage is incomplete for gold: {missing}")


grid_start: datetime
grid_end: datetime
silver_latest: Any = (
    spark.table(SILVER_TABLE)
    .where(F.col("service").isin(services))
    .agg(F.max("year_month").alias("latest"))
    .first()["latest"]
)
effective_end_month: str = (
    str(silver_latest) if silver_latest and str(silver_latest) > config["end_month"]
    else str(config["end_month"])
)
assert_silver_coverage(services, str(config["start_month"]), effective_end_month)
grid_start, grid_end = month_bounds(str(config["start_month"]), effective_end_month)
config["end_month"] = effective_end_month
horizon_hours: int = config["horizon_hours"]
d_max_hours: int = config["d_max_hours"]

if config["reset_tables"]:
    for table_name in (
        "gold_code_lookup",
        "gold_taxi_zone",
        "gold_demand_hourly",
        "gold_demand_daily",
        "gold_features",
    ):
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")

try:
    counts: dict[str, int] = {}
    counts.update(build_dimensions())
    counts.update(build_hourly(services, grid_start, grid_end))
    counts.update(build_daily())
    first_origin: datetime
    last_origin: datetime
    first_origin, last_origin = origin_bounds(
        grid_start, grid_end, horizon_hours, d_max_hours
    )
    counts.update(
        build_features(services, first_origin, last_origin, horizon_hours, d_max_hours)
    )
    summary: dict[str, Any] = {
        "status": "ok",
        "config": config,
        "grid": {"start": grid_start.isoformat(), "end": grid_end.isoformat()},
        "effective_end_month": effective_end_month,
        "origins": {"first": first_origin.isoformat(), "last": last_origin.isoformat()},
        "tables": counts,
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }
    write_summary(summary)
    print(json.dumps(summary, indent=2, default=str))
except Exception as exc:
    failure: dict[str, Any] = {
        "status": "failed",
        "config": config,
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
