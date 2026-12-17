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

# Gold validation: dimensions, hourly/daily coherence, DST, features and leakage.
import json
import math
import os
from calendar import monthrange
from datetime import date, datetime, timedelta, timezone
from typing import Any

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.window import WindowSpec

CONFIG_PATH: str = "/lakehouse/default/Files/_config/gold.json"
REFERENCE_DIR: str = "Files/reference"
RESULT_DIR: str = "/lakehouse/default/Files/_validation"
SILVER_TABLE: str = "ws_dataplatform_dev.lh_silver.dbo.silver_trips"
VALID_SERVICES: tuple[str, ...] = ("yellow", "green", "fhv", "fhvhv")
HOUR_SECONDS: int = 3600
ANCHOR_COLUMNS: list[str] = [
    "y_f",
    "lag_1",
    "lag_2",
    "lag_3",
    "lag_24",
    "lag_168",
    "rolling_mean_24",
    "rolling_mean_168",
]
REQUIRED_TABLES: tuple[str, ...] = (
    "gold_code_lookup",
    "gold_taxi_zone",
    "gold_demand_hourly",
    "gold_demand_daily",
    "gold_features",
)

spark.conf.set("spark.sql.session.timeZone", "UTC")
os.makedirs(RESULT_DIR, exist_ok=True)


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
    """Return the first and last hour of an inclusive month range.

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


def is_dst_fold(moment: datetime) -> bool:
    """Return whether a local wall-time hour is the duplicated fall-back hour.

    Args:
        moment: Naive local datetime.

    Returns:
        True when the datetime is 01:00 on a US fall-back date.
    """
    if moment.hour != 1:
        return False
    fall: date
    _spring: date
    _spring, fall = us_dst_transition_dates(moment.year)
    return moment.date() == fall


def is_dst_skip(moment: datetime) -> bool:
    """Return whether a local wall-time hour does not exist (spring forward).

    Args:
        moment: Naive local datetime.

    Returns:
        True when the datetime is 02:00 on a US spring-forward date.
    """
    if moment.hour != 2:
        return False
    spring: date
    _fall: date
    spring, _fall = us_dst_transition_dates(moment.year)
    return moment.date() == spring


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


def build_anchor(demand: DataFrame) -> DataFrame:
    """Recompute the backward-looking anchor features from a demand frame.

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
    return anchor.select("service", "pickup_hour", *ANCHOR_COLUMNS)


def write_result(payload: dict[str, Any]) -> None:
    """Write the validation result JSON to the lakehouse Files area.

    Args:
        payload: Validation result payload.
    """
    with open(f"{RESULT_DIR}/gold_validation.json", "w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, default=str)


def compare_dimension(
    table_name: str, file_name: str, casts: dict[str, str]
) -> dict[str, Any]:
    """Compare a gold dimension table with its committed CSV byte-for-byte.

    Args:
        table_name: Gold dimension table name.
        file_name: Reference CSV file name under ``Files/reference``.
        casts: Columns to cast on the CSV frame so both schemas match.

    Returns:
        A check payload with the row counts and both set differences.
    """
    table: DataFrame = spark.table(table_name)
    expected: DataFrame = spark.read.option("header", True).option("inferSchema", False).csv(
        f"{REFERENCE_DIR}/{file_name}"
    )
    for column_name, data_type in casts.items():
        expected = expected.withColumn(column_name, F.col(column_name).cast(data_type))
    missing_in_table: int = expected.exceptAll(table).count()
    missing_in_csv: int = table.exceptAll(expected).count()
    rows: int = table.count()
    return {
        "ok": missing_in_table == 0 and missing_in_csv == 0 and rows > 0,
        "rows": rows,
        "missing_in_table": missing_in_table,
        "missing_in_csv": missing_in_csv,
    }


def check_hourly(
    services: list[str],
    sample_month: str,
    grid_start: datetime,
    grid_end: datetime,
    start_month: str,
    end_month: str,
) -> dict[str, Any]:
    """Reconcile ``gold_demand_hourly`` with silver and check total coherence.

    The silver partition filter mirrors the builder: ``year_month`` between the
    configured start and end months. Without it, a stray trip in an adjacent
    month partition but with a pickup in the sample month would be counted by
    the builder and missed by the validator.

    Args:
        services: Channel names in scope.
        sample_month: Month used for the detail reconciliation.
        grid_start: First local hour of the overall grid.
        grid_end: Last local hour of the overall grid.
        start_month: First configured month, as ``YYYY-MM``.
        end_month: Last configured month, as ``YYYY-MM``.

    Returns:
        A check payload.
    """
    sample_start: datetime
    sample_end: datetime
    sample_start, sample_end = month_bounds(sample_month, sample_month)
    silver: DataFrame = (
        spark.table(SILVER_TABLE)
        .select("service", "year_month", "pickup_ts", "valid_for_count")
        .where(F.col("service").isin(services))
        .where(F.col("year_month").between(F.lit(start_month), F.lit(end_month)))
        .where(F.col("valid_for_count"))
        .withColumn("pickup_hour", F.date_trunc("hour", F.col("pickup_ts")))
        .where(F.col("pickup_hour").between(F.lit(sample_start), F.lit(sample_end)))
    )
    silver_counts: DataFrame = silver.groupBy("service", "pickup_hour").agg(
        F.count(F.lit(1)).cast("long").alias("silver_trips")
    )
    gold: DataFrame = spark.table("gold_demand_hourly").where(
        F.col("year_month") == sample_month
    )
    gold_counts: DataFrame = gold.select(
        "service", "pickup_hour", F.col("trips").cast("long").alias("gold_trips")
    )
    joined: DataFrame = silver_counts.join(
        gold_counts, ["service", "pickup_hour"], "full_outer"
    ).fillna(0, subset=["silver_trips", "gold_trips"])
    mismatches: int = joined.where(
        F.col("silver_trips") != F.col("gold_trips")
    ).count()
    silver_total: DataFrame = silver.groupBy("pickup_hour").agg(
        F.count(F.lit(1)).cast("long").alias("silver_total")
    )
    gold_total: DataFrame = gold.groupBy("pickup_hour").agg(
        F.sum("trips").cast("long").alias("gold_total")
    )
    totals: DataFrame = silver_total.join(gold_total, ["pickup_hour"], "full_outer").fillna(
        0, subset=["silver_total", "gold_total"]
    )
    total_mismatches: int = totals.where(
        F.col("silver_total") != F.col("gold_total")
    ).count()
    grid_rows: int = spark.table("gold_demand_hourly").count()
    return {
        "ok": mismatches == 0 and total_mismatches == 0,
        "sample_month": sample_month,
        "rows": grid_rows,
        "hour_mismatches": mismatches,
        "total_mismatches": total_mismatches,
        "grid_start": grid_start.isoformat(),
        "grid_end": grid_end.isoformat(),
    }


def check_daily() -> dict[str, Any]:
    """Check that every daily row equals the sum of its existing hourly slots.

    Returns:
        A check payload.
    """
    hourly: DataFrame = spark.table("gold_demand_hourly")
    daily: DataFrame = spark.table("gold_demand_daily")
    aggregated: DataFrame = hourly.groupBy(
        "service", F.to_date("pickup_hour").alias("date")
    ).agg(
        F.sum("trips").cast("long").alias("hourly_trips"),
        F.count(F.lit(1)).cast("int").alias("hourly_slots"),
        F.max(F.col("is_dst_fold").cast("int")).cast("boolean").alias("hourly_fold"),
    )
    joined: DataFrame = daily.join(aggregated, ["service", "date"], "full_outer").fillna(
        0, subset=["trips", "hourly_trips", "hour_slots", "hourly_slots"]
    )
    bad_sums: int = joined.where(F.col("trips") != F.col("hourly_trips")).count()
    bad_slots: int = joined.where(F.col("hour_slots") != F.col("hourly_slots")).count()
    invalid_slots: int = daily.where(~F.col("hour_slots").isin(23, 24)).count()
    return {
        "ok": bad_sums == 0 and bad_slots == 0 and invalid_slots == 0,
        "rows": daily.count(),
        "bad_sums": bad_sums,
        "bad_slots": bad_slots,
        "invalid_slots": invalid_slots,
    }


def check_dst(grid_start: datetime, grid_end: datetime) -> dict[str, Any]:
    """Check the DST fold and gap flags and the 2026-11-01 fold logic.

    Args:
        grid_start: First local hour of the overall grid.
        grid_end: Last local hour of the overall grid.

    Returns:
        A check payload.
    """
    hourly: DataFrame = spark.table("gold_demand_hourly")
    folds: list[datetime] = sorted(
        hour
        for hour in dst_hours(grid_start.year, grid_end.year, fold=True)
        if grid_start <= hour <= grid_end
    )
    skips: list[datetime] = sorted(
        hour
        for hour in dst_hours(grid_start.year, grid_end.year, fold=False)
        if grid_start <= hour <= grid_end
    )
    fold_rows: int = hourly.where(F.col("is_dst_fold")).count()
    expected_folds: int = len(folds) * hourly.select("service").distinct().count()
    expected_fold_ok: bool = fold_rows == expected_folds
    fold_flag_ok: bool = True
    if folds:
        flagged: set[datetime] = {
            row["pickup_hour"]
            for row in hourly.where(F.col("is_dst_fold"))
            .select("pickup_hour")
            .distinct()
            .collect()
        }
        fold_flag_ok = flagged == set(folds)
    skip_rows: int = 0
    if skips:
        skip_rows = hourly.where(F.col("pickup_hour").isin(skips)).count()
    logic_2026: bool = is_dst_fold(datetime(2026, 11, 1, 1))
    logic_2026_gap: bool = is_dst_skip(datetime(2026, 3, 8, 2))
    return {
        "ok": expected_fold_ok and fold_flag_ok and skip_rows == 0 and logic_2026,
        "fold_hours_in_range": len(folds),
        "fold_rows": fold_rows,
        "expected_fold_rows": expected_folds,
        "fold_flags_match": fold_flag_ok,
        "skip_hours_in_range": len(skips),
        "skip_rows_present": skip_rows,
        "logic_2026_11_01_fold": logic_2026,
        "logic_2026_03_08_gap": logic_2026_gap,
    }


def origin_bounds(
    grid_start: datetime,
    grid_end: datetime,
    horizon_hours: int,
    d_max_hours: int,
) -> tuple[datetime, datetime]:
    """Return the configured first and last forecast origins for a grid.

    Args:
        grid_start: First local hour of the grid.
        grid_end: Last local hour of the grid.
        horizon_hours: Forecast horizon length.
        d_max_hours: Counting bound ``D_max`` in hours.

    Returns:
        The first and last origin as naive local midnights.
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


def expected_months(start: str, end: str) -> list[str]:
    """Return every inclusive ``YYYY-MM`` month between the bounds.

    Args:
        start: First month.
        end: Last month.

    Returns:
        The ordered month list.
    """
    start_year, start_number = parse_month(start)
    end_year, end_number = parse_month(end)
    months: list[str] = []
    year, month = start_year, start_number
    while (year, month) <= (end_year, end_number):
        months.append(f"{year:04d}-{month:02d}")
        month += 1
        if month > 12:
            year, month = year + 1, 1
    return months


def check_features(
    services: list[str],
    horizon_hours: int,
    d_max_hours: int,
    grid_start: datetime,
    grid_end: datetime,
) -> dict[str, Any]:
    """Check completeness, target/baseline correctness and leakage of features.

    Args:
        services: Channel names in scope.
        horizon_hours: Forecast horizon length.
        d_max_hours: Counting bound ``D_max`` in hours.
        grid_start: First local hour of the overall grid.
        grid_end: Last local hour of the overall grid.

    Returns:
        A check payload.
    """
    features: DataFrame = spark.table("gold_features")
    demand: DataFrame = spark.table("gold_demand_hourly").select(
        "service", "pickup_hour", "trips"
    )
    origin_count: int = features.select("origin").distinct().count()
    rows: int = features.count()
    expected_first, expected_last = origin_bounds(
        grid_start, grid_end, horizon_hours, d_max_hours
    )
    expected_origins: int = int((expected_last - expected_first).total_seconds() // 86400) + 1
    expected_rows: int = expected_origins * len(services) * horizon_hours
    present_origins: set[datetime] = {
        row["origin"] for row in features.select("origin").distinct().collect()
    }
    expected_origin_set: set[datetime] = {
        expected_first + timedelta(days=day) for day in range(expected_origins)
    }
    missing_origins: int = len(expected_origin_set - present_origins)
    hour_bounds: Any = features.agg(F.min("h").alias("lo"), F.max("h").alias("hi")).first()
    hour_ok: bool = int(hour_bounds["lo"]) == 0 and int(hour_bounds["hi"]) == horizon_hours - 1
    target_shift_bad: int = features.where(
        F.col("target_hour") != shift_hours(F.col("origin"), F.col("h"))
    ).count()
    finalize_bad: int = features.where(
        F.col("last_finalized_hour")
        != shift_hours(F.col("origin"), -(d_max_hours + 1))
    ).count()
    midnight_bad: int = features.where(
        F.date_format("origin", "HH:mm:ss") != "00:00:00"
    ).count()
    input_columns: list[str] = [
        "origin",
        "service",
        "h",
        "target_hour",
        "last_finalized_hour",
        *ANCHOR_COLUMNS,
        "target_hour_of_day",
        "target_weekday_iso",
        "target_month",
        "target_iso_year",
        "target_iso_week",
        "target_is_weekend",
        "target_is_dst_fold",
    ]
    null_inputs: int = features.where(
        F.greatest(*[F.col(name).isNull().cast("int") for name in input_columns]) == 1
    ).count()
    expected_target: DataFrame = demand.select(
        "service",
        F.col("pickup_hour").alias("target_hour"),
        F.col("trips").cast("long").alias("expected_target"),
    )
    target_join: DataFrame = features.join(
        expected_target, ["service", "target_hour"], "left"
    )
    target_bad: int = target_join.where(
        F.col("target_trips").isNotNull()
        & (F.col("target_trips") != F.col("expected_target"))
    ).count()
    expected_baseline: DataFrame = demand.select(
        "service",
        shift_hours(F.col("pickup_hour"), horizon_hours).alias("target_hour"),
        F.col("trips").cast("long").alias("expected_baseline"),
    )
    baseline_join: DataFrame = features.join(
        expected_baseline, ["service", "target_hour"], "left"
    )
    baseline_bad: int = baseline_join.where(
        F.col("lag7_baseline").isNotNull()
        & (F.col("lag7_baseline") != F.col("expected_baseline"))
    ).count()
    skips: list[datetime] = sorted(
        hour
        for hour in dst_hours(grid_start.year, grid_end.year, fold=False)
        if grid_start <= hour <= grid_end
    )
    null_target: int = features.where(F.col("target_trips").isNull()).count()
    null_baseline: int = features.where(F.col("lag7_baseline").isNull()).count()
    bad_null_target: int = 0
    bad_null_baseline: int = 0
    if skips:
        bad_null_target = features.where(
            F.col("target_trips").isNull() & ~F.col("target_hour").isin(skips)
        ).count()
        baseline_hour: Column = shift_hours(F.col("target_hour"), -horizon_hours)
        bad_null_baseline = features.where(
            F.col("lag7_baseline").isNull() & ~baseline_hour.isin(skips)
        ).count()
    else:
        bad_null_target = null_target
        bad_null_baseline = null_baseline
    calendar_bad: int = features.where(
        (F.col("target_hour_of_day") != F.hour("target_hour"))
        | (F.col("target_month") != F.month("target_hour"))
        | (F.col("target_iso_week") != F.weekofyear(F.col("target_hour")))
        | (F.col("target_iso_year") != iso_year(F.col("target_hour")))
        | (F.col("target_weekday_iso") != iso_weekday(F.col("target_hour")))
        | (F.col("target_is_weekend") != (iso_weekday(F.col("target_hour")) >= 6))
    ).count()
    leak: dict[str, Any] = check_leakage(features, demand, d_max_hours)
    return {
        "ok": (
            rows == expected_rows
            and missing_origins == 0
            and hour_ok
            and target_shift_bad == 0
            and finalize_bad == 0
            and midnight_bad == 0
            and null_inputs == 0
            and target_bad == 0
            and baseline_bad == 0
            and bad_null_target == 0
            and bad_null_baseline == 0
            and calendar_bad == 0
            and leak["ok"]
        ),
        "rows": rows,
        "expected_rows": expected_rows,
        "origins": origin_count,
        "expected_origins": expected_origins,
        "missing_origins": missing_origins,
        "hour_bounds_ok": hour_ok,
        "target_shift_bad": target_shift_bad,
        "finalize_bad": finalize_bad,
        "midnight_bad": midnight_bad,
        "null_inputs": null_inputs,
        "target_bad": target_bad,
        "baseline_bad": baseline_bad,
        "null_targets": null_target,
        "null_baselines": null_baseline,
        "bad_null_targets": bad_null_target,
        "bad_null_baselines": bad_null_baseline,
        "calendar_bad": calendar_bad,
        "leakage": leak,
    }


def check_leakage(
    features: DataFrame, demand: DataFrame, d_max_hours: int
) -> dict[str, Any]:
    """Recompute anchor features from demand truncated at ``f`` and compare.

    Args:
        features: Persisted ``gold_features`` frame.
        demand: Dense ``(service, pickup_hour, trips)`` demand frame.
        d_max_hours: Counting bound ``D_max`` in hours.

    Returns:
        A check payload with the sampled origins and any discrepancies.
    """
    origins: list[datetime] = [
        row["origin"]
        for row in features.select("origin").distinct().orderBy("origin").collect()
    ]
    if not origins:
        return {"ok": False, "reason": "no origins", "sampled": 0, "mismatches": []}
    step: int = max(1, len(origins) // 8)
    sample: list[datetime] = origins[::step][:8]
    mismatches: list[dict[str, Any]] = []
    compared: int = 0
    for origin in sample:
        finalized: datetime = origin - timedelta(hours=d_max_hours + 1)
        truncated: DataFrame = demand.where(F.col("pickup_hour") <= F.lit(finalized))
        recomputed: DataFrame = build_anchor(truncated).where(
            F.col("pickup_hour") == F.lit(finalized)
        )
        stored: DataFrame = features.where(
            (F.col("origin") == F.lit(origin)) & (F.col("h") == 0)
        )
        recomputed_rows: dict[str, dict[str, Any]] = {
            row["service"]: row.asDict() for row in recomputed.collect()
        }
        stored_rows: dict[str, dict[str, Any]] = {
            row["service"]: row.asDict() for row in stored.collect()
        }
        for service, stored_row in stored_rows.items():
            compared += 1
            recomputed_row: dict[str, Any] | None = recomputed_rows.get(service)
            if recomputed_row is None:
                mismatches.append({"origin": origin.isoformat(), "service": service})
                continue
            for column_name in ANCHOR_COLUMNS:
                left: Any = recomputed_row[column_name]
                right: Any = stored_row[column_name]
                if left is None or right is None:
                    if left != right:
                        mismatches.append(
                            {
                                "origin": origin.isoformat(),
                                "service": service,
                                "column": column_name,
                            }
                        )
                elif not math.isclose(
                    float(left), float(right), rel_tol=1e-9, abs_tol=1e-6
                ):
                    mismatches.append(
                        {
                            "origin": origin.isoformat(),
                            "service": service,
                            "column": column_name,
                        }
                    )
    return {
        "ok": not mismatches,
        "sampled": len(sample),
        "compared": compared,
        "mismatches": mismatches[:20],
    }


def load_config() -> dict[str, Any]:
    """Load the gold builder configuration from the lakehouse Files area.

    Returns:
        The parsed configuration mapping.

    Raises:
        FileNotFoundError: If ``conf/gold.json`` was not uploaded.
    """
    if not os.path.exists(CONFIG_PATH):
        raise FileNotFoundError(
            f"missing {CONFIG_PATH}; upload conf/gold.json to lh_gold/Files/_config"
        )
    with open(CONFIG_PATH, encoding="utf-8") as handle:
        return json.load(handle)


config: dict[str, Any] = load_config()
raw_services: list[Any] = config.get("services") or []
services: list[str] = [str(name) for name in raw_services if str(name).strip()]
if not services:
    services = list(VALID_SERVICES)
horizon_hours: int = int(config.get("horizon_hours", 168))
d_max_hours: int = int(config.get("d_max_hours", 2))
start_month: str = str(config.get("start_month", "2019-02"))
end_month: str = str(config.get("end_month", "2026-07"))
grid_start: datetime
grid_end: datetime
silver_latest_value: Any = (
    spark.table(SILVER_TABLE).agg(F.max("year_month").alias("latest")).first()["latest"]
)
effective_end_month: str = (
    str(silver_latest_value)
    if silver_latest_value and str(silver_latest_value) > end_month
    else end_month
)
grid_start, grid_end = month_bounds(start_month, effective_end_month)
sample_month: str = end_month

result: dict[str, Any] = {}
try:
    missing_tables: list[str] = [
        name for name in REQUIRED_TABLES if not spark.catalog.tableExists(name)
    ]
    if missing_tables:
        raise RuntimeError(f"missing gold tables: {', '.join(missing_tables)}")
    dimensions: dict[str, Any] = {
        "gold_code_lookup": compare_dimension(
            "gold_code_lookup", "tlc_codes.csv", {}
        ),
        "gold_taxi_zone": compare_dimension(
            "gold_taxi_zone", "taxi_zone_lookup.csv", {"LocationID": "int"}
        ),
    }
    hourly: dict[str, Any] = check_hourly(
        services, sample_month, grid_start, grid_end, start_month, end_month
    )
    daily: dict[str, Any] = check_daily()
    dst: dict[str, Any] = check_dst(grid_start, grid_end)
    features: dict[str, Any] = check_features(
        services, horizon_hours, d_max_hours, grid_start, grid_end
    )
    expected_coverage_months: list[str] = expected_months(start_month, end_month)
    silver_months: set[str] = {
        str(row["year_month"])
        for row in spark.table(SILVER_TABLE)
        .where(F.col("service").isin(services))
        .select("year_month")
        .distinct()
        .collect()
    }
    gold_months: set[str] = {
        str(row["year_month"])
        for row in spark.table("gold_demand_hourly")
        .select("year_month")
        .distinct()
        .collect()
    }
    coverage_missing_silver: list[str] = [
        month for month in expected_coverage_months if month not in silver_months
    ]
    coverage_missing_gold: list[str] = [
        month for month in expected_coverage_months if month not in gold_months
    ]
    coverage: dict[str, Any] = {
        "ok": not coverage_missing_silver and not coverage_missing_gold,
        "expected_months": expected_coverage_months,
        "missing_silver": coverage_missing_silver,
        "missing_gold": coverage_missing_gold,
    }
    checks: dict[str, bool] = {
        "dimensions": all(item["ok"] for item in dimensions.values()),
        "hourly": bool(hourly["ok"]),
        "daily": bool(daily["ok"]),
        "dst": bool(dst["ok"]),
        "features": bool(features["ok"]),
        "expected_coverage": bool(coverage["ok"]),
    }
    status: str = "passed" if all(checks.values()) else "failed"
    result: dict[str, Any] = {
        "status": status,
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "checks": checks,
        "config": {
            "services": services,
            "start_month": config.get("start_month"),
            "end_month": config.get("end_month"),
            "horizon_hours": horizon_hours,
            "d_max_hours": d_max_hours,
        },
        "dimensions": dimensions,
        "hourly": hourly,
        "daily": daily,
        "dst": dst,
        "features": features,
        "coverage": coverage,
    }
    write_result(result)
    print(json.dumps(result, indent=2, default=str))
except Exception as exc:
    failure: dict[str, Any] = {
        "status": "failed",
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "error": str(exc),
        "details": result,
    }
    write_result(failure)
    print(json.dumps(failure, indent=2, default=str))
    raise
if status != "passed":
    raise RuntimeError(f"gold validation failed: {checks}")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
