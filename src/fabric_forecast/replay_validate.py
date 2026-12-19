"""Replay equivalence validation against the bulk silver and gold tables.

The validation notebook compares one configured day of replay silver/gold tables
with the bulk production tables. This module owns the canonical read helpers and
the summary assembly so the notebook stays a minimal entrypoint; PySpark is
imported lazily inside the Spark adapters.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from fabric_forecast.replay import service_list
from fabric_forecast.replay_gold import GOLD_COLUMNS

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

RESULT_DIR: str = "/lakehouse/default/Files/_replay_log"

__all__: list[str] = [
    "RESULT_DIR",
    "comparison_status",
    "day_bounds",
    "gold_frame",
    "run_validate",
    "silver_rows",
]


def day_bounds(day: str, hours: int) -> tuple[datetime, datetime]:
    """Return the half-open local timestamp range of a validation day.

    Args:
        day: ISO date or datetime string (``YYYY-MM-DD`` by default).
        hours: Number of hours to compare.

    Returns:
        ``(start, end)`` with ``end`` exclusive.

    Raises:
        ValueError: If the day is malformed.
    """
    start: datetime = datetime.fromisoformat(day)
    end: datetime = start + timedelta(hours=hours)
    return start, end


def comparison_status(
    gold_missing: int,
    gold_extra: int,
    silver_missing: int,
    silver_extra: int,
) -> str:
    """Return ``ok`` only when both silver and gold have no differences.

    Args:
        gold_missing: Rows present in bulk gold but absent from replay gold.
        gold_extra: Rows present in replay gold but absent from bulk gold.
        silver_missing: Rows present in bulk silver but absent from replay silver.
        silver_extra: Rows present in replay silver but absent from bulk silver.

    Returns:
        ``ok`` or ``mismatch``.
    """
    if gold_missing == 0 and gold_extra == 0 and silver_missing == 0 and silver_extra == 0:
        return "ok"
    return "mismatch"


def gold_frame(
    spark: Any,
    table: str,
    day: datetime,
    end: datetime,
    services: list[str],
) -> DataFrame:
    """Read one day of a gold table in the canonical column order.

    Args:
        spark: Active Spark session.
        table: Gold table name.
        day: First local hour, inclusive.
        end: End hour, exclusive.
        services: Channel names.

    Returns:
        The canonical gold rows.
    """
    from pyspark.sql import functions as F

    return (
        spark.read.table(table)
        .where(F.col("pickup_hour") >= F.lit(day))
        .where(F.col("pickup_hour") < F.lit(end))
        .where(F.col("service").isin(services))
        .select(*GOLD_COLUMNS)
    )


def silver_rows(
    spark: Any,
    table: str,
    day: datetime,
    end: datetime,
    services: list[str],
) -> DataFrame:
    """Return one canonical day of a silver table for row-level equivalence.

    Args:
        spark: Active Spark session.
        table: Silver table name.
        day: First local hour, inclusive.
        end: End hour, exclusive.
        services: Channel names.

    Returns:
        The canonical silver rows (all columns, including technical columns).
    """
    from pyspark.sql import functions as F

    return (
        spark.read.table(table)
        .where(F.col("pickup_ts") >= F.lit(day))
        .where(F.col("pickup_ts") < F.lit(end))
        .where(F.col("service").isin(services))
    )


def run_validate(
    spark: Any,
    *,
    day: str,
    hours: int,
    table_suffix: str,
    services_raw: str,
    prod_gold: str,
    prod_silver: str,
    result_dir: str = RESULT_DIR,
) -> dict[str, Any]:
    """Compare the replay tables with the bulk tables for one day.

    Args:
        spark: Active Spark session.
        day: ISO day string to compare.
        hours: Number of hours to compare.
        table_suffix: Validated replay table suffix.
        services_raw: Comma-separated service names; empty for all four channels.
        prod_gold: Bulk gold table name.
        prod_silver: Bulk silver table name.
        result_dir: Result directory under the lakehouse Files area.

    Returns:
        The validation summary.

    Raises:
        ValueError: If the day is malformed.
    """
    import json

    day_start: datetime
    end: datetime
    day_start, end = day_bounds(day, hours)
    services: list[str] = service_list(services_raw)
    test_gold: str = f"{prod_gold}{table_suffix}"
    test_silver: str = f"{prod_silver}{table_suffix}"
    prod_gold_frame: DataFrame = gold_frame(spark, prod_gold, day_start, end, services)
    replay_gold_frame: DataFrame = gold_frame(spark, test_gold, day_start, end, services)
    prod_count: int = prod_gold_frame.count()
    replay_count: int = replay_gold_frame.count()
    missing: DataFrame = prod_gold_frame.exceptAll(replay_gold_frame)
    extra: DataFrame = replay_gold_frame.exceptAll(prod_gold_frame)
    missing_count: int = missing.count()
    extra_count: int = extra.count()
    prod_silver_frame: DataFrame = silver_rows(spark, prod_silver, day_start, end, services)
    replay_silver_frame: DataFrame = silver_rows(spark, test_silver, day_start, end, services)
    silver_missing_df: DataFrame = prod_silver_frame.exceptAll(replay_silver_frame)
    silver_extra_df: DataFrame = replay_silver_frame.exceptAll(prod_silver_frame)
    silver_missing: int = silver_missing_df.count()
    silver_extra: int = silver_extra_df.count()
    status: str = comparison_status(missing_count, extra_count, silver_missing, silver_extra)
    summary: dict[str, Any] = {
        "status": status,
        "day": day,
        "hours": hours,
        "table_suffix": table_suffix,
        "services": services,
        "gold": {
            "bulk_rows": prod_count,
            "replay_rows": replay_count,
            "missing": missing_count,
            "extra": extra_count,
            "missing_sample": (
                missing.limit(10).toPandas().to_dict(orient="records") if missing_count else []
            ),
            "extra_sample": (
                extra.limit(10).toPandas().to_dict(orient="records") if extra_count else []
            ),
        },
        "silver": {
            "bulk_rows": prod_silver_frame.count(),
            "replay_rows": replay_silver_frame.count(),
            "missing": silver_missing,
            "extra": silver_extra,
            "missing_sample": (
                silver_missing_df.limit(10).toPandas().to_dict(orient="records")
                if silver_missing
                else []
            ),
            "extra_sample": (
                silver_extra_df.limit(10).toPandas().to_dict(orient="records")
                if silver_extra
                else []
            ),
        },
        "finished_at": datetime.now(UTC).isoformat(),
    }
    with open(f"{result_dir}/validate_summary.json", "w", encoding="utf-8") as handle:
        json.dump(summary, handle, indent=2, default=str)
    return summary
