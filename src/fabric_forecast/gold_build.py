"""Shared Build_Gold workflow for the Fabric gold notebook.

The notebook owns only Fabric parameters (lakehouse paths, silver table name and
Spark session setup); this module owns configuration resolution, the silver
coverage gate, the Delta Gold dimension/demand/feature builders, summary
writing and the failure-summary contract. PySpark is imported lazily inside the
Spark functions so the module imports in the local test environment.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from fabric_forecast.gold_common import (
    GOLD_TABLES,
    latest_silver_month,
    load_gold_config,
    load_ingestion_window,
    resolve_effective_end_month,
    write_json,
)
from fabric_forecast.gold_features import (
    FEATURE_COLUMNS,
    build_anchor,
    iso_weekday,
    iso_year,
    shift_hours,
)
from fabric_forecast.timegrid import dst_hours, month_range, month_range_bounds, origin_bounds
from fabric_forecast.validation import validate_gold_config

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

__all__: list[str] = [
    "assert_silver_coverage",
    "build_daily",
    "build_dimensions",
    "build_failure_summary",
    "build_features",
    "build_hourly",
    "build_success_summary",
    "expected_month_hours",
    "expected_service_months",
    "find_missing_silver_coverage",
    "reset_gold_tables",
    "run_gold_build",
]

REPLAY_WATERMARK_TABLE: str = "gold_replay_watermark"


def expected_month_hours(month: str) -> list[datetime]:
    """Return every expected local hour of one calendar month.

    The local hour grid omits the nonexistent spring-forward 02:00 hour, matching
    the dense ``gold_demand_hourly`` grid built by :func:`build_hourly`.

    Args:
        month: Calendar month, as ``YYYY-MM``.

    Returns:
        The expected naive local hours, oldest first.
    """
    first_hour: datetime
    last_hour: datetime
    first_hour, last_hour = month_range_bounds(month, month)
    skipped: set[datetime] = dst_hours(first_hour.year, last_hour.year, fold=False)
    hours: list[datetime] = []
    cursor: datetime = first_hour
    while cursor <= last_hour:
        if cursor not in skipped:
            hours.append(cursor)
        cursor += timedelta(hours=1)
    return hours


def expected_service_months(
    services: list[str], start_month: str, end_month: str
) -> list[tuple[str, str]]:
    """Return every expected service-month pair for gold coverage.

    Args:
        services: Channel names in scope.
        start_month: First expected month, as ``YYYY-MM``.
        end_month: Last expected month, as ``YYYY-MM``.

    Returns:
        Service-month pairs ordered by service and then month.
    """
    months: list[str] = month_range(start_month, end_month)
    return [(service, month) for service in services for month in months]


def _extension_months(configured_end_month: str | None, effective_end_month: str) -> list[str]:
    """Return the months after the configured window end that silver extends into.

    Args:
        configured_end_month: Configured last month, or ``None`` when unknown.
        effective_end_month: Resolved last month including replay months.

    Returns:
        The extension months in ascending order; empty when the configured end is
        unknown or there is no extension.
    """
    if not configured_end_month:
        return []
    if effective_end_month <= configured_end_month:
        return []
    months: list[str] = month_range(configured_end_month, effective_end_month)
    return months[1:]


def _silver_covered_hours(
    spark: Any,
    silver_table: str,
    services: list[str],
    months: list[str],
) -> dict[tuple[str, str], set[datetime]]:
    """Return distinct silver pickup hours per service and extension month.

    Args:
        spark: Spark session injected by the Fabric notebook runtime.
        silver_table: Fully qualified silver trips table name.
        services: Channel names in scope.
        months: Extension months requiring hour coverage.

    Returns:
        Mapping of ``(service, year_month)`` to covered naive local pickup hours.
    """
    from pyspark.sql import functions as F

    rows: Any = (
        spark.table(silver_table)
        .where(F.col("service").isin(services))
        .where(F.col("year_month").isin(months))
        .where(F.col("pickup_ts").isNotNull())
        .select(
            "service",
            "year_month",
            F.date_trunc("hour", F.col("pickup_ts")).alias("pickup_hour"),
        )
        .distinct()
        .collect()
    )
    covered: dict[tuple[str, str], set[datetime]] = {}
    for row in rows:
        service: str = str(row["service"])
        month: str = str(row["year_month"])
        pickup_hour: Any = row["pickup_hour"]
        if isinstance(pickup_hour, datetime):
            covered.setdefault((service, month), set()).add(pickup_hour.replace(tzinfo=None))
    return covered


def _replay_watermarks(spark: Any) -> dict[str, datetime]:
    """Return the persisted replay gold watermark per service when available.

    Args:
        spark: Spark session injected by the Fabric notebook runtime.

    Returns:
        Mapping of service name to its last finalized naive local hour, or an
        empty mapping when the replay watermark table is absent or empty.
    """
    catalog: Any = getattr(spark, "catalog", None)
    table_exists: Any = getattr(catalog, "tableExists", None)
    if table_exists is None or not table_exists(REPLAY_WATERMARK_TABLE):
        return {}
    watermarks: dict[str, datetime] = {}
    rows: Any = spark.table(REPLAY_WATERMARK_TABLE).select("service", "last_hour").collect()
    for row in rows:
        last_hour: Any = row["last_hour"]
        if isinstance(last_hour, datetime):
            watermarks[str(row["service"])] = last_hour.replace(tzinfo=None)
    return watermarks


def find_missing_silver_coverage(
    spark: Any,
    silver_table: str,
    services: list[str],
    start_month: str,
    effective_end_month: str,
    configured_end_month: str | None = None,
) -> list[dict[str, Any]]:
    """Return expected service-months that are missing or only partially covered.

    Months after ``configured_end_month`` are replay-extension months. Each
    extension service-month must be complete before the builder extends the gold
    grid into it: the replay watermark must reach month end, or, when no
    watermark exists, silver must cover the full expected local hour grid. A
    missing service-month row is already reported by the pair query.

    Args:
        spark: Spark session injected by the Fabric notebook runtime.
        silver_table: Fully qualified silver trips table name.
        services: Channel names in scope.
        start_month: First expected month, as ``YYYY-MM``.
        effective_end_month: Last expected month, as ``YYYY-MM``.
        configured_end_month: Configured window end month, as ``YYYY-MM``, used
            to identify replay-extension months; ``None`` skips that check.

    Returns:
        Missing or incomplete service-month mappings ordered by month and
        service, capped at 50 rows.
    """
    from pyspark.sql import functions as F

    silver_pairs: DataFrame = (
        spark.table(silver_table)
        .where(F.col("service").isin(services))
        .select("service", "year_month")
        .distinct()
    )
    expected: list[tuple[str, str]] = expected_service_months(
        services, start_month, effective_end_month
    )
    expected_df: DataFrame = spark.createDataFrame(expected, "service string, year_month string")
    missing: list[dict[str, Any]] = [
        row.asDict()
        for row in expected_df.join(silver_pairs, ["service", "year_month"], "left_anti")
        .orderBy("year_month", "service")
        .limit(50)
        .collect()
    ]
    extension_months: list[str] = _extension_months(configured_end_month, effective_end_month)
    if extension_months:
        missing_pairs: set[tuple[str, str]] = {
            (str(item["service"]), str(item["year_month"])) for item in missing
        }
        watermarks: dict[str, datetime] = _replay_watermarks(spark)
        fallback_services: list[str] = [
            service for service in services if service not in watermarks
        ]
        covered: dict[tuple[str, str], set[datetime]] = {}
        if fallback_services:
            covered = _silver_covered_hours(
                spark, silver_table, fallback_services, extension_months
            )
        incomplete: list[dict[str, Any]] = []
        for service in services:
            for month in extension_months:
                pair: tuple[str, str] = (service, month)
                if pair in missing_pairs:
                    continue
                month_end: datetime = month_range_bounds(month, month)[1]
                watermark: datetime | None = watermarks.get(service)
                if watermark is not None:
                    if watermark >= month_end:
                        continue
                    incomplete.append(
                        {
                            "service": service,
                            "year_month": month,
                            "reason": "replay watermark before month end",
                            "last_hour": watermark.isoformat(),
                            "month_end": month_end.isoformat(),
                        }
                    )
                    continue
                expected_hours: list[datetime] = expected_month_hours(month)
                covered_hours: set[datetime] = covered.get(pair, set())
                overlap: int = len(covered_hours.intersection(expected_hours))
                if overlap < len(expected_hours):
                    incomplete.append(
                        {
                            "service": service,
                            "year_month": month,
                            "reason": "incomplete replay month",
                            "covered_hours": overlap,
                            "expected_hours": len(expected_hours),
                        }
                    )
        if incomplete:
            missing = sorted(
                [*missing, *incomplete],
                key=lambda item: (str(item["year_month"]), str(item["service"])),
            )[:50]
    return missing


def assert_silver_coverage(
    spark: Any,
    silver_table: str,
    services: list[str],
    start_month: str,
    effective_end_month: str,
    configured_end_month: str | None = None,
) -> None:
    """Fail when any expected service-month is missing or partially covered.

    Args:
        spark: Spark session injected by the Fabric notebook runtime.
        silver_table: Fully qualified silver trips table name.
        services: Channel names in scope.
        start_month: First expected month, as ``YYYY-MM``.
        effective_end_month: Last expected month, including replay months.
        configured_end_month: Configured window end month, as ``YYYY-MM``; months
            after it are replay-extension months that require full coverage.

    Raises:
        RuntimeError: If any expected service-month has no silver rows or a
            replay-extension month is incomplete.
    """
    missing: list[dict[str, Any]] = find_missing_silver_coverage(
        spark,
        silver_table,
        services,
        start_month,
        effective_end_month,
        configured_end_month,
    )
    if missing:
        raise RuntimeError(f"silver coverage is incomplete for gold: {missing}")


def reset_gold_tables(spark: Any) -> None:
    """Drop every gold table before a configured rebuild.

    Args:
        spark: Spark session injected by the Fabric notebook runtime.
    """
    for table_name in GOLD_TABLES:
        spark.sql(f"DROP TABLE IF EXISTS {table_name}")


def build_dimensions(spark: Any, reference_dir: str) -> dict[str, int]:
    """Load the committed reference CSVs into the gold dimension tables.

    Args:
        spark: Spark session injected by the Fabric notebook runtime.
        reference_dir: Lakehouse directory holding the reference CSVs.

    Returns:
        The row count of each dimension table.
    """
    from pyspark.sql import functions as F

    codes_path: str = f"{reference_dir}/tlc_codes.csv"
    zones_path: str = f"{reference_dir}/taxi_zone_lookup.csv"
    codes: DataFrame = (
        spark.read.option("header", True).option("inferSchema", False).csv(codes_path)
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
    spark: Any,
    silver_table: str,
    services: list[str],
    grid_start: datetime,
    grid_end: datetime,
) -> dict[str, int]:
    """Build ``gold_demand_hourly`` for the configured services and grid.

    Args:
        spark: Spark session injected by the Fabric notebook runtime.
        silver_table: Fully qualified silver trips table name.
        services: Channel names in scope.
        grid_start: First local hour of the target grid.
        grid_end: Last local hour of the target grid.

    Returns:
        The row count of ``gold_demand_hourly``.
    """
    from pyspark.sql import functions as F

    start_month: str = grid_start.strftime("%Y-%m")
    end_month: str = grid_end.strftime("%Y-%m")
    silver: DataFrame = (
        spark.table(silver_table)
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


def build_daily(spark: Any) -> dict[str, int]:
    """Build ``gold_demand_daily`` from ``gold_demand_hourly``.

    Args:
        spark: Spark session injected by the Fabric notebook runtime.

    Returns:
        The row count of ``gold_demand_daily``.
    """
    from pyspark.sql import functions as F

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


def build_features(
    spark: Any,
    services: list[str],
    first_origin: datetime,
    last_origin: datetime,
    horizon_hours: int,
    d_max_hours: int,
) -> dict[str, int]:
    """Build ``gold_features`` for every origin, service and horizon.

    Args:
        spark: Spark session injected by the Fabric notebook runtime.
        services: Channel names in scope.
        first_origin: First forecast origin (local midnight).
        last_origin: Last forecast origin (local midnight).
        horizon_hours: Forecast horizon length.
        d_max_hours: Counting bound ``D_max`` in hours.

    Returns:
        The row count of ``gold_features``.
    """
    from pyspark.sql import functions as F

    demand: DataFrame = spark.table("gold_demand_hourly").select("service", "pickup_hour", "trips")
    anchor: DataFrame = build_anchor(demand).withColumnRenamed("pickup_hour", "last_finalized_hour")
    first_literal: str = first_origin.strftime("%Y-%m-%d %H:%M:%S")
    last_literal: str = last_origin.strftime("%Y-%m-%d %H:%M:%S")
    origins: DataFrame = spark.sql(
        "SELECT explode(sequence(to_timestamp("
        f"'{first_literal}'), to_timestamp('{last_literal}'), interval 1 day)) AS origin"
    )
    services_frame: DataFrame = spark.createDataFrame([(name,) for name in services], ["service"])
    horizons: DataFrame = spark.range(0, horizon_hours).select(F.col("id").cast("int").alias("h"))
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


def build_success_summary(
    config: dict[str, Any],
    grid_start: datetime,
    grid_end: datetime,
    effective_end_month: str,
    first_origin: datetime,
    last_origin: datetime,
    tables: dict[str, int],
) -> dict[str, Any]:
    """Build the success summary written after a gold rebuild.

    Args:
        config: Normalised and effective-end-month gold configuration.
        grid_start: First local hour of the demand grid.
        grid_end: Last local hour of the demand grid.
        effective_end_month: Last month resolved for the build.
        first_origin: First forecast origin.
        last_origin: Last forecast origin.
        tables: Row counts keyed by output table name.

    Returns:
        The summary payload persisted as ``summary.json``.
    """
    return {
        "status": "ok",
        "config": config,
        "grid": {"start": grid_start.isoformat(), "end": grid_end.isoformat()},
        "effective_end_month": effective_end_month,
        "origins": {"first": first_origin.isoformat(), "last": last_origin.isoformat()},
        "tables": tables,
        "finished_at": datetime.now(UTC).isoformat(),
    }


def build_failure_summary(config: dict[str, Any], error: Exception) -> dict[str, Any]:
    """Build the failure summary written when a gold rebuild raises.

    Args:
        config: Normalised and effective-end-month gold configuration.
        error: Exception raised by the builder.

    Returns:
        The failure payload persisted as ``summary.json``.
    """
    return {
        "status": "failed",
        "config": config,
        "error": str(error),
        "finished_at": datetime.now(UTC).isoformat(),
    }


def run_gold_build(
    spark: Any,
    *,
    config_path: str,
    window_path: str,
    reference_dir: str,
    result_dir: str,
    silver_table: str,
) -> dict[str, Any]:
    """Run the full Build_Gold workflow and persist its summary.

    Args:
        spark: Spark session injected by the Fabric notebook runtime.
        config_path: Lakehouse Files path of ``gold.json``.
        window_path: Lakehouse Files path of ``window.json``.
        reference_dir: Lakehouse directory holding the reference CSVs.
        result_dir: Lakehouse directory for ``summary.json``.
        silver_table: Fully qualified silver trips table name.

    Returns:
        The success summary that was written to ``summary.json``.

    Raises:
        RuntimeError: If silver coverage is incomplete, or if any build phase
            raises (after writing the failure summary and re-raising).
        FileNotFoundError: If either configuration file is missing.
        ValueError: If the configuration or grid is invalid.
    """
    config: dict[str, Any] = validate_gold_config(
        load_gold_config(config_path), load_ingestion_window(window_path)
    )
    services: list[str] = list(config["services"])
    configured_end_month: str = str(config["end_month"])
    silver_latest: Any = latest_silver_month(spark, silver_table, services)
    effective_end_month: str = resolve_effective_end_month(configured_end_month, silver_latest)
    assert_silver_coverage(
        spark,
        silver_table,
        services,
        str(config["start_month"]),
        effective_end_month,
        configured_end_month,
    )
    grid_start: datetime
    grid_end: datetime
    grid_start, grid_end = month_range_bounds(str(config["start_month"]), effective_end_month)
    config["end_month"] = effective_end_month
    horizon_hours: int = int(config["horizon_hours"])
    d_max_hours: int = int(config["d_max_hours"])
    if config["reset_tables"]:
        reset_gold_tables(spark)
    try:
        counts: dict[str, int] = {}
        counts.update(build_dimensions(spark, reference_dir))
        counts.update(build_hourly(spark, silver_table, services, grid_start, grid_end))
        counts.update(build_daily(spark))
        first_origin: datetime
        last_origin: datetime
        first_origin, last_origin = origin_bounds(grid_start, grid_end, horizon_hours, d_max_hours)
        counts.update(
            build_features(
                spark,
                services,
                first_origin,
                last_origin,
                horizon_hours,
                d_max_hours,
            )
        )
        summary: dict[str, Any] = build_success_summary(
            config,
            grid_start,
            grid_end,
            effective_end_month,
            first_origin,
            last_origin,
            counts,
        )
        write_json(f"{result_dir}/summary.json", summary)
        print(json.dumps(summary, indent=2, default=str))
        return summary
    except Exception as exc:
        failure: dict[str, Any] = build_failure_summary(config, exc)
        write_json(f"{result_dir}/summary.json", failure)
        print(json.dumps(failure, indent=2, default=str))
        raise
