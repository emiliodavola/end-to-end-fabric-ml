"""Shared Spark feature expressions for the Fabric gold layer.

``Build_Gold`` computes the backward-looking anchor features and writes the
feature table, while ``Validate_Gold`` recomputes the same anchor frame to check
for leakage. Keeping the timestamp shifts, ISO calendar helpers, anchor windows
and column contract here prevents the builder and validator from drifting.

PySpark is imported lazily inside the functions so this module imports in the
local test environment, where PySpark is not installed.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame
    from pyspark.sql.window import WindowSpec

__all__: list[str] = [
    "ANCHOR_COLUMNS",
    "FEATURE_COLUMNS",
    "HOUR_SECONDS",
    "build_anchor",
    "iso_weekday",
    "iso_year",
    "shift_hours",
]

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


def shift_hours(column: Column, hours: int | Column) -> Column:
    """Shift a naive local timestamp by hours without a time zone conversion.

    Args:
        column: Timestamp column holding a naive local wall-time label.
        hours: Integer or column of hours to add.

    Returns:
        The shifted timestamp column.
    """
    from pyspark.sql import functions as F

    amount: Column = F.lit(hours) if isinstance(hours, int) else hours
    return F.to_timestamp(F.from_unixtime(F.unix_timestamp(column) + amount * HOUR_SECONDS))


def iso_weekday(column: Column) -> Column:
    """Return the ISO weekday (Monday=1 .. Sunday=7) for a date/timestamp column.

    Args:
        column: Date or timestamp column.

    Returns:
        The ISO weekday number column.
    """
    from pyspark.sql import functions as F

    return ((F.dayofweek(column) + 5) % 7) + 1


def iso_year(column: Column) -> Column:
    """Return the ISO-8601 week-numbering year for a date/timestamp column.

    Args:
        column: Date or timestamp column.

    Returns:
        The ISO year column.
    """
    from pyspark.sql import functions as F

    return F.year(F.date_add(column, F.lit(4) - iso_weekday(column)))


def build_anchor(demand: DataFrame) -> DataFrame:
    """Build the backward-looking feature row for every service and finalized hour.

    Every feature is a lag or a rolling mean ending at ``pickup_hour``; nothing
    looks forward, so the same row is valid for every horizon of an origin.

    Args:
        demand: Dense ``(service, pickup_hour, trips)`` demand frame.

    Returns:
        One anchor row per service and hour.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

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
