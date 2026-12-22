"""Shared Validate_Gold workflow for the Fabric gold notebook.

The notebook owns only Fabric parameters (lakehouse paths, silver table name and
Spark session setup); this module owns the dimension, hourly/daily coherence,
DST, feature/leakage and coverage checks, result writing and the failure-result
contract. PySpark is imported lazily inside the Spark functions so the module
imports in the local test environment.
"""

from __future__ import annotations

import json
import math
import warnings
from collections.abc import Mapping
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
    ANCHOR_COLUMNS,
    build_anchor,
    iso_weekday,
    iso_year,
    shift_hours,
)
from fabric_forecast.timegrid import (
    DEFAULT_D_MAX_HOURS,
    DEFAULT_HORIZON_HOURS,
    dst_hours,
    is_dst_fold,
    is_dst_skip,
    month_range,
    month_range_bounds,
    origin_bounds,
    parse_month,
)
from fabric_forecast.validation import VALID_SERVICES

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame

# Last-resort months for legacy callers that pass neither window.json nor
# legacy gold.json months; resolve_validation_config warns when they are used.
DEFAULT_VALIDATION_START_MONTH: str = "2019-02"
DEFAULT_VALIDATION_END_MONTH: str = "2026-07"

__all__: list[str] = [
    "DEFAULT_VALIDATION_END_MONTH",
    "DEFAULT_VALIDATION_START_MONTH",
    "build_coverage",
    "build_failure_result",
    "build_leakage_payload",
    "build_validation_checks",
    "build_validation_result",
    "check_daily",
    "check_dst",
    "check_features",
    "check_hourly",
    "check_leakage",
    "compare_anchor_rows",
    "compare_dimension",
    "dst_hours_in_range",
    "expected_coverage_months",
    "gold_coverage_months",
    "resolve_validation_config",
    "run_gold_validation",
    "sample_origins",
    "silver_coverage_months",
]


def resolve_validation_config(
    config: dict[str, Any],
    window: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Resolve the Validate_Gold settings from gold.json and the window config.

    When ``window`` is supplied (the normal notebook path, loaded from
    ``window.json`` like ``Build_Gold``), its ``start_month``/``end_month`` are
    authoritative and validated. Legacy callers that omit ``window`` keep the
    historical ``gold.json`` month keys; the hardcoded default months are only
    used when those keys are absent too, and that fallback emits a
    ``RuntimeWarning`` naming the missing ``window.json``.

    Args:
        config: Parsed ``conf/gold.json`` mapping.
        window: Optional parsed ``window.json`` mapping with ``start_month``
            and ``end_month``.

    Returns:
        A mapping with the resolved service list, horizon, ``D_max`` and months.

    Raises:
        ValueError: If ``window`` omits a month bound or its range is reversed
            or malformed.
    """
    raw_services: Any = config.get("services") or []
    services: list[str] = [str(name) for name in raw_services if str(name).strip()]
    if not services:
        services = list(VALID_SERVICES)
    if window is not None:
        start_month: str = str(window.get("start_month", "")).strip()
        end_month: str = str(window.get("end_month", "")).strip()
        if not start_month or not end_month:
            raise ValueError("window requires start_month and end_month")
        month_range(start_month, end_month)
    else:
        config_start: str = str(config.get("start_month", "")).strip()
        config_end: str = str(config.get("end_month", "")).strip()
        if not config_start or not config_end:
            warnings.warn(
                "Validate_Gold received no window.json and gold.json omits the month "
                "range; falling back to default months "
                f"{DEFAULT_VALIDATION_START_MONTH}..{DEFAULT_VALIDATION_END_MONTH}. "
                "Upload conf/window.json to lh_gold/Files/_config.",
                RuntimeWarning,
                stacklevel=2,
            )
        start_month = config_start or DEFAULT_VALIDATION_START_MONTH
        end_month = config_end or DEFAULT_VALIDATION_END_MONTH
    return {
        "services": services,
        "horizon_hours": int(config.get("horizon_hours", DEFAULT_HORIZON_HOURS)),
        "d_max_hours": int(config.get("d_max_hours", DEFAULT_D_MAX_HOURS)),
        "start_month": start_month,
        "end_month": end_month,
    }


def expected_coverage_months(start_month: str, end_month: str) -> list[str]:
    """Return every inclusive ``YYYY-MM`` month between the bounds.

    A reversed but well-formed range stays empty, matching the historical
    Validate_Gold coverage behavior.

    Args:
        start_month: First month, as ``YYYY-MM``.
        end_month: Last month, as ``YYYY-MM``.

    Returns:
        The ordered month list, or an empty list for a reversed range.

    Raises:
        ValueError: If either month is malformed.
    """
    start_year: int
    start_number: int
    end_year: int
    end_number: int
    start_year, start_number = parse_month(start_month)
    end_year, end_number = parse_month(end_month)
    if (start_year, start_number) > (end_year, end_number):
        return []
    return month_range(start_month, end_month)


def dst_hours_in_range(
    grid_start: datetime,
    grid_end: datetime,
    *,
    fold: bool,
) -> list[datetime]:
    """Return the sorted DST fold or skip hours inside an inclusive grid.

    Args:
        grid_start: First local hour of the grid.
        grid_end: Last local hour of the grid.
        fold: True for fall-back fold hours, False for spring-forward skips.

    Returns:
        Sorted affected naive local datetimes within the grid.
    """
    return sorted(
        hour
        for hour in dst_hours(grid_start.year, grid_end.year, fold=fold)
        if grid_start <= hour <= grid_end
    )


def sample_origins(origins: list[datetime]) -> list[datetime]:
    """Select up to eight regularly spaced origins for leakage recomputation.

    Args:
        origins: Ordered distinct forecast origins.

    Returns:
        The sampled origins, or an empty list when no origins exist.
    """
    if not origins:
        return []
    step: int = max(1, len(origins) // 8)
    return origins[::step][:8]


def compare_anchor_rows(
    origin: datetime,
    recomputed_rows: dict[str, dict[str, Any]],
    stored_rows: dict[str, dict[str, Any]],
) -> tuple[int, list[dict[str, Any]]]:
    """Compare stored and recomputed anchor rows for one origin.

    Args:
        origin: Forecast origin being checked.
        recomputed_rows: Recomputed anchor rows keyed by service.
        stored_rows: Persisted feature rows keyed by service.

    Returns:
        The number of compared services and the list of mismatch mappings.
    """
    compared: int = 0
    mismatches: list[dict[str, Any]] = []
    origin_text: str = origin.isoformat()
    for service, stored_row in stored_rows.items():
        compared += 1
        recomputed_row: dict[str, Any] | None = recomputed_rows.get(service)
        if recomputed_row is None:
            mismatches.append({"origin": origin_text, "service": service})
            continue
        for column_name in ANCHOR_COLUMNS:
            left: Any = recomputed_row[column_name]
            right: Any = stored_row[column_name]
            if left is None or right is None:
                if left != right:
                    mismatches.append(
                        {
                            "origin": origin_text,
                            "service": service,
                            "column": column_name,
                        }
                    )
            elif not math.isclose(float(left), float(right), rel_tol=1e-9, abs_tol=1e-6):
                mismatches.append(
                    {
                        "origin": origin_text,
                        "service": service,
                        "column": column_name,
                    }
                )
    return compared, mismatches


def build_leakage_payload(
    sampled: int,
    compared: int,
    mismatches: list[dict[str, Any]],
) -> dict[str, Any]:
    """Build the leakage check payload from the comparison results.

    Args:
        sampled: Number of origins sampled.
        compared: Number of service rows compared.
        mismatches: All mismatch mappings found across the sample.

    Returns:
        The check payload with at most 20 mismatches.
    """
    return {
        "ok": not mismatches,
        "sampled": sampled,
        "compared": compared,
        "mismatches": mismatches[:20],
    }


def build_coverage(
    expected_months: list[str],
    silver_months: set[str],
    gold_months: set[str],
) -> dict[str, Any]:
    """Build the expected-coverage payload for the configured months.

    Args:
        expected_months: Inclusive expected ``YYYY-MM`` months.
        silver_months: Months present in silver for the services.
        gold_months: Months present in ``gold_demand_hourly``.

    Returns:
        The coverage payload persisted in the validation result.
    """
    missing_silver: list[str] = [month for month in expected_months if month not in silver_months]
    missing_gold: list[str] = [month for month in expected_months if month not in gold_months]
    return {
        "ok": not missing_silver and not missing_gold,
        "expected_months": expected_months,
        "missing_silver": missing_silver,
        "missing_gold": missing_gold,
    }


def build_validation_checks(
    *,
    dimensions: dict[str, Any],
    hourly: dict[str, Any],
    daily: dict[str, Any],
    dst: dict[str, Any],
    features: dict[str, Any],
    coverage: dict[str, Any],
) -> dict[str, bool]:
    """Build the boolean check map from each validation payload.

    Args:
        dimensions: Dimension comparison payloads keyed by table.
        hourly: Hourly reconciliation payload.
        daily: Daily coherence payload.
        dst: DST flag payload.
        features: Feature completeness and leakage payload.
        coverage: Expected-coverage payload.

    Returns:
        The top-level checks mapping.
    """
    return {
        "dimensions": all(item["ok"] for item in dimensions.values()),
        "hourly": bool(hourly["ok"]),
        "daily": bool(daily["ok"]),
        "dst": bool(dst["ok"]),
        "features": bool(features["ok"]),
        "expected_coverage": bool(coverage["ok"]),
    }


def build_validation_result(
    *,
    config: dict[str, Any],
    services: list[str],
    horizon_hours: int,
    d_max_hours: int,
    checks: dict[str, bool],
    dimensions: dict[str, Any],
    hourly: dict[str, Any],
    daily: dict[str, Any],
    dst: dict[str, Any],
    features: dict[str, Any],
    coverage: dict[str, Any],
) -> dict[str, Any]:
    """Build the validation result payload persisted as JSON.

    Args:
        config: Raw ``gold.json`` mapping (kept for the result config block).
        services: Resolved channel names in scope.
        horizon_hours: Resolved forecast horizon length.
        d_max_hours: Resolved counting bound ``D_max`` in hours.
        checks: Boolean check map.
        dimensions: Dimension comparison payloads keyed by table.
        hourly: Hourly reconciliation payload.
        daily: Daily coherence payload.
        dst: DST flag payload.
        features: Feature completeness and leakage payload.
        coverage: Expected-coverage payload.

    Returns:
        The validation result payload.
    """
    status: str = "passed" if all(checks.values()) else "failed"
    return {
        "status": status,
        "checked_at": datetime.now(UTC).isoformat(),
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


def build_failure_result(error: Exception, details: dict[str, Any]) -> dict[str, Any]:
    """Build the validation failure payload persisted as JSON.

    Args:
        error: Exception raised while validating.
        details: Partial result accumulated before the failure.

    Returns:
        The failure payload.
    """
    return {
        "status": "failed",
        "checked_at": datetime.now(UTC).isoformat(),
        "error": str(error),
        "details": details,
    }


def gold_coverage_months(spark: Any) -> set[str]:
    """Return the distinct ``year_month`` values in ``gold_demand_hourly``.

    Args:
        spark: Spark session injected by the Fabric notebook runtime.

    Returns:
        The set of ``YYYY-MM`` months present in gold hourly demand.
    """
    return {
        str(row["year_month"])
        for row in spark.table("gold_demand_hourly").select("year_month").distinct().collect()
    }


def silver_coverage_months(
    spark: Any,
    silver_table: str,
    services: list[str],
) -> set[str]:
    """Return the distinct ``year_month`` values in silver for the services.

    Args:
        spark: Spark session injected by the Fabric notebook runtime.
        silver_table: Fully qualified silver trips table name.
        services: Channel names in scope.

    Returns:
        The set of ``YYYY-MM`` months present in silver.
    """
    from pyspark.sql import functions as F

    return {
        str(row["year_month"])
        for row in spark.table(silver_table)
        .where(F.col("service").isin(services))
        .select("year_month")
        .distinct()
        .collect()
    }


def compare_dimension(
    spark: Any,
    table_name: str,
    reference_dir: str,
    file_name: str,
    casts: Mapping[str, str],
) -> dict[str, Any]:
    """Compare a gold dimension table with its committed CSV set-wise.

    Args:
        spark: Spark session injected by the Fabric notebook runtime.
        table_name: Gold dimension table name.
        reference_dir: Lakehouse directory holding the reference CSVs.
        file_name: Reference CSV file name.
        casts: Columns to cast on the CSV frame so both schemas match.

    Returns:
        A check payload with the row counts and both set differences.
    """
    from pyspark.sql import functions as F

    table: DataFrame = spark.table(table_name)
    expected: DataFrame = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .csv(f"{reference_dir}/{file_name}")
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
    spark: Any,
    silver_table: str,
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
        spark: Spark session injected by the Fabric notebook runtime.
        silver_table: Fully qualified silver trips table name.
        services: Channel names in scope.
        sample_month: Month used for the detail reconciliation.
        grid_start: First local hour of the overall grid.
        grid_end: Last local hour of the overall grid.
        start_month: First configured month, as ``YYYY-MM``.
        end_month: Last configured month, as ``YYYY-MM``.

    Returns:
        A check payload.
    """
    from pyspark.sql import functions as F

    sample_start: datetime
    sample_end: datetime
    sample_start, sample_end = month_range_bounds(sample_month, sample_month)
    silver: DataFrame = (
        spark.table(silver_table)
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
    gold: DataFrame = spark.table("gold_demand_hourly").where(F.col("year_month") == sample_month)
    gold_counts: DataFrame = gold.select(
        "service", "pickup_hour", F.col("trips").cast("long").alias("gold_trips")
    )
    joined: DataFrame = silver_counts.join(
        gold_counts, ["service", "pickup_hour"], "full_outer"
    ).fillna(0, subset=["silver_trips", "gold_trips"])
    mismatches: int = joined.where(F.col("silver_trips") != F.col("gold_trips")).count()
    silver_total: DataFrame = silver.groupBy("pickup_hour").agg(
        F.count(F.lit(1)).cast("long").alias("silver_total")
    )
    gold_total: DataFrame = gold.groupBy("pickup_hour").agg(
        F.sum("trips").cast("long").alias("gold_total")
    )
    totals: DataFrame = silver_total.join(gold_total, ["pickup_hour"], "full_outer").fillna(
        0, subset=["silver_total", "gold_total"]
    )
    total_mismatches: int = totals.where(F.col("silver_total") != F.col("gold_total")).count()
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


def check_daily(spark: Any, replay_month: str | None = None) -> dict[str, Any]:
    """Check that every daily row equals the sum of its existing hourly slots.

    The full-table coherence check always covers every persisted month. When
    ``replay_month`` is supplied (the effective end month extends past the
    configured window because silver holds a replay month), the payload also
    reports that month's rows and mismatches so replay-month daily
    reconciliation is explicit in the validation result.

    Args:
        spark: Spark session injected by the Fabric notebook runtime.
        replay_month: Optional ``YYYY-MM`` replay month to report explicitly.

    Returns:
        A check payload.
    """
    from pyspark.sql import functions as F

    hourly: DataFrame = spark.table("gold_demand_hourly")
    daily: DataFrame = spark.table("gold_demand_daily")
    aggregated: DataFrame = hourly.groupBy("service", F.to_date("pickup_hour").alias("date")).agg(
        F.sum("trips").cast("long").alias("hourly_trips"),
        F.count(F.lit(1)).cast("int").alias("hourly_slots"),
        F.max(F.col("is_dst_fold").cast("int")).cast("boolean").alias("hourly_fold"),
    )
    joined: DataFrame = daily.join(aggregated, ["service", "date"], "full_outer").fillna(
        0,
        subset=["trips", "hourly_trips", "hour_slots", "hourly_slots"],
    )
    bad_sums: int = joined.where(F.col("trips") != F.col("hourly_trips")).count()
    bad_slots: int = joined.where(F.col("hour_slots") != F.col("hourly_slots")).count()
    invalid_slots: int = daily.where(~F.col("hour_slots").isin(23, 24)).count()
    replay_rows: int = 0
    replay_bad_sums: int = 0
    replay_bad_slots: int = 0
    if replay_month:
        replay_scope: Column = F.date_format("date", "yyyy-MM") == replay_month
        replay_rows = daily.where(replay_scope).count()
        replay_bad_sums = joined.where(
            replay_scope & (F.col("trips") != F.col("hourly_trips"))
        ).count()
        replay_bad_slots = joined.where(
            replay_scope & (F.col("hour_slots") != F.col("hourly_slots"))
        ).count()
    return {
        "ok": (
            bad_sums == 0
            and bad_slots == 0
            and invalid_slots == 0
            and replay_bad_sums == 0
            and replay_bad_slots == 0
        ),
        "rows": daily.count(),
        "bad_sums": bad_sums,
        "bad_slots": bad_slots,
        "invalid_slots": invalid_slots,
        "replay_month": replay_month,
        "replay_rows": replay_rows,
        "replay_bad_sums": replay_bad_sums,
        "replay_bad_slots": replay_bad_slots,
    }


def check_dst(spark: Any, grid_start: datetime, grid_end: datetime) -> dict[str, Any]:
    """Check the DST fold and gap flags and the 2026 fold and spring-gap logic.

    Args:
        spark: Spark session injected by the Fabric notebook runtime.
        grid_start: First local hour of the overall grid.
        grid_end: Last local hour of the overall grid.

    Returns:
        A check payload.
    """
    from pyspark.sql import functions as F

    hourly: DataFrame = spark.table("gold_demand_hourly")
    folds: list[datetime] = dst_hours_in_range(grid_start, grid_end, fold=True)
    skips: list[datetime] = dst_hours_in_range(grid_start, grid_end, fold=False)
    fold_rows: int = hourly.where(F.col("is_dst_fold")).count()
    expected_folds: int = len(folds) * hourly.select("service").distinct().count()
    expected_fold_ok: bool = fold_rows == expected_folds
    fold_flag_ok: bool = True
    if folds:
        flagged: set[datetime] = {
            row["pickup_hour"]
            for row in hourly.where(F.col("is_dst_fold")).select("pickup_hour").distinct().collect()
        }
        fold_flag_ok = flagged == set(folds)
    skip_rows: int = 0
    if skips:
        skip_rows = hourly.where(F.col("pickup_hour").isin(skips)).count()
    logic_2026: bool = is_dst_fold(datetime(2026, 11, 1, 1))
    logic_2026_gap: bool = is_dst_skip(datetime(2026, 3, 8, 2))
    return {
        "ok": (
            expected_fold_ok and fold_flag_ok and skip_rows == 0 and logic_2026 and logic_2026_gap
        ),
        "fold_hours_in_range": len(folds),
        "fold_rows": fold_rows,
        "expected_fold_rows": expected_folds,
        "fold_flags_match": fold_flag_ok,
        "skip_hours_in_range": len(skips),
        "skip_rows_present": skip_rows,
        "logic_2026_11_01_fold": logic_2026,
        "logic_2026_03_08_gap": logic_2026_gap,
    }


def check_leakage(
    features: DataFrame,
    demand: DataFrame,
    d_max_hours: int,
) -> dict[str, Any]:
    """Recompute anchor features from demand truncated at ``f`` and compare.

    Args:
        features: Persisted ``gold_features`` frame.
        demand: Dense ``(service, pickup_hour, trips)`` demand frame.
        d_max_hours: Counting bound ``D_max`` in hours.

    Returns:
        A check payload with the sampled origins and any discrepancies.
    """
    from pyspark.sql import functions as F

    origins: list[datetime] = [
        row["origin"] for row in features.select("origin").distinct().orderBy("origin").collect()
    ]
    if not origins:
        return {"ok": False, "reason": "no origins", "sampled": 0, "mismatches": []}
    sample: list[datetime] = sample_origins(origins)
    mismatches: list[dict[str, Any]] = []
    compared: int = 0
    for origin in sample:
        finalized: datetime = origin - timedelta(hours=d_max_hours + 1)
        truncated: DataFrame = demand.where(F.col("pickup_hour") <= F.lit(finalized))
        recomputed: DataFrame = build_anchor(truncated).where(
            F.col("pickup_hour") == F.lit(finalized)
        )
        stored: DataFrame = features.where((F.col("origin") == F.lit(origin)) & (F.col("h") == 0))
        recomputed_rows: dict[str, dict[str, Any]] = {
            row["service"]: row.asDict() for row in recomputed.collect()
        }
        stored_rows: dict[str, dict[str, Any]] = {
            row["service"]: row.asDict() for row in stored.collect()
        }
        origin_compared: int
        origin_mismatches: list[dict[str, Any]]
        origin_compared, origin_mismatches = compare_anchor_rows(
            origin, recomputed_rows, stored_rows
        )
        compared += origin_compared
        mismatches.extend(origin_mismatches)
    return build_leakage_payload(len(sample), compared, mismatches)


def check_features(
    spark: Any,
    services: list[str],
    horizon_hours: int,
    d_max_hours: int,
    grid_start: datetime,
    grid_end: datetime,
) -> dict[str, Any]:
    """Check completeness, target/baseline correctness and leakage of features.

    Args:
        spark: Spark session injected by the Fabric notebook runtime.
        services: Channel names in scope.
        horizon_hours: Forecast horizon length.
        d_max_hours: Counting bound ``D_max`` in hours.
        grid_start: First local hour of the overall grid.
        grid_end: Last local hour of the overall grid.

    Returns:
        A check payload.
    """
    from pyspark.sql import functions as F

    features: DataFrame = spark.table("gold_features")
    demand: DataFrame = spark.table("gold_demand_hourly").select("service", "pickup_hour", "trips")
    origin_count: int = features.select("origin").distinct().count()
    rows: int = features.count()
    expected_first: datetime
    expected_last: datetime
    expected_first, expected_last = origin_bounds(grid_start, grid_end, horizon_hours, d_max_hours)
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
        F.col("last_finalized_hour") != shift_hours(F.col("origin"), -(d_max_hours + 1))
    ).count()
    midnight_bad: int = features.where(F.date_format("origin", "HH:mm:ss") != "00:00:00").count()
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
    target_join: DataFrame = features.join(expected_target, ["service", "target_hour"], "left")
    target_bad: int = target_join.where(
        F.col("target_trips").isNotNull() & (F.col("target_trips") != F.col("expected_target"))
    ).count()
    expected_baseline: DataFrame = demand.select(
        "service",
        shift_hours(F.col("pickup_hour"), horizon_hours).alias("target_hour"),
        F.col("trips").cast("long").alias("expected_baseline"),
    )
    baseline_join: DataFrame = features.join(expected_baseline, ["service", "target_hour"], "left")
    baseline_bad: int = baseline_join.where(
        F.col("lag7_baseline").isNotNull() & (F.col("lag7_baseline") != F.col("expected_baseline"))
    ).count()
    skips: list[datetime] = dst_hours_in_range(grid_start, grid_end, fold=False)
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


def run_gold_validation(
    spark: Any,
    *,
    config_path: str,
    silver_table: str,
    reference_dir: str,
    result_dir: str,
    window_path: str | None = None,
) -> dict[str, Any]:
    """Run the full Validate_Gold workflow and persist its result.

    ``window.json`` is loaded the same way as ``Build_Gold`` when
    ``window_path`` is supplied, and its start/effective-end months drive the
    grid, sample-month reconciliation and expected coverage. The effective end
    month extends to the latest replay month in silver; that replay month is
    reconciled hourly against silver and explicitly in the daily check.

    Args:
        spark: Spark session injected by the Fabric notebook runtime.
        config_path: Lakehouse Files path of ``gold.json``.
        silver_table: Fully qualified silver trips table name.
        reference_dir: Lakehouse directory holding the reference CSVs.
        result_dir: Lakehouse directory for ``gold_validation.json``.
        window_path: Optional Lakehouse Files path of ``window.json``; supplied
            by the notebook so validation shares the canonical window.

    Returns:
        The validation result payload that was written.

    Raises:
        FileNotFoundError: If ``gold.json`` or the supplied ``window.json`` is
            missing.
        ValueError: If the window configuration is malformed.
        RuntimeError: If gold tables are missing, a check fails, or any check
            raises (after writing the failure result and re-raising).
    """
    config: dict[str, Any] = load_gold_config(config_path)
    window: dict[str, Any] | None = (
        load_ingestion_window(window_path) if window_path is not None else None
    )
    resolved: dict[str, Any] = resolve_validation_config(config, window)
    services: list[str] = list(resolved["services"])
    horizon_hours: int = int(resolved["horizon_hours"])
    d_max_hours: int = int(resolved["d_max_hours"])
    start_month: str = str(resolved["start_month"])
    end_month: str = str(resolved["end_month"])
    silver_latest_value: Any = latest_silver_month(spark, silver_table)
    effective_end_month: str = resolve_effective_end_month(end_month, silver_latest_value)
    grid_start: datetime
    grid_end: datetime
    grid_start, grid_end = month_range_bounds(start_month, effective_end_month)
    sample_month: str = effective_end_month
    replay_month: str | None = effective_end_month if effective_end_month != end_month else None
    result: dict[str, Any] = {}
    try:
        missing_tables: list[str] = [
            name for name in GOLD_TABLES if not spark.catalog.tableExists(name)
        ]
        if missing_tables:
            raise RuntimeError(f"missing gold tables: {', '.join(missing_tables)}")
        dimensions: dict[str, Any] = {
            "gold_code_lookup": compare_dimension(
                spark,
                "gold_code_lookup",
                reference_dir,
                "tlc_codes.csv",
                {},
            ),
            "gold_taxi_zone": compare_dimension(
                spark,
                "gold_taxi_zone",
                reference_dir,
                "taxi_zone_lookup.csv",
                {"LocationID": "int"},
            ),
        }
        hourly: dict[str, Any] = check_hourly(
            spark,
            silver_table,
            services,
            sample_month,
            grid_start,
            grid_end,
            start_month,
            effective_end_month,
        )
        daily: dict[str, Any] = check_daily(spark, replay_month)
        dst: dict[str, Any] = check_dst(spark, grid_start, grid_end)
        features: dict[str, Any] = check_features(
            spark,
            services,
            horizon_hours,
            d_max_hours,
            grid_start,
            grid_end,
        )
        expected_months: list[str] = expected_coverage_months(start_month, effective_end_month)
        silver_months: set[str] = silver_coverage_months(spark, silver_table, services)
        gold_months: set[str] = gold_coverage_months(spark)
        coverage: dict[str, Any] = build_coverage(expected_months, silver_months, gold_months)
        checks: dict[str, bool] = build_validation_checks(
            dimensions=dimensions,
            hourly=hourly,
            daily=daily,
            dst=dst,
            features=features,
            coverage=coverage,
        )
        result = build_validation_result(
            config=config,
            services=services,
            horizon_hours=horizon_hours,
            d_max_hours=d_max_hours,
            checks=checks,
            dimensions=dimensions,
            hourly=hourly,
            daily=daily,
            dst=dst,
            features=features,
            coverage=coverage,
        )
        write_json(f"{result_dir}/gold_validation.json", result)
        print(json.dumps(result, indent=2, default=str))
    except Exception as exc:
        failure: dict[str, Any] = build_failure_result(exc, result)
        write_json(f"{result_dir}/gold_validation.json", failure)
        print(json.dumps(failure, indent=2, default=str))
        raise
    if result["status"] != "passed":
        raise RuntimeError(f"gold validation failed: {result['checks']}")
    return result
