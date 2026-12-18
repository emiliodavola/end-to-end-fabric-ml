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

DAY: str = "2026-07-01"
HOURS: int = 24
TABLE_SUFFIX: str = "_replay_test"
SERVICES: str = ""

# CELL ********************

# T4 equivalence: replay silver/gold vs the bulk tables for one day.
import json
import os
import re
from datetime import datetime, timedelta, timezone
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

SOURCE_WORKSPACE: str = "ws_dataplatform_dev"
PROD_GOLD: str = f"{SOURCE_WORKSPACE}.lh_gold.dbo.gold_demand_hourly"
PROD_SILVER: str = f"{SOURCE_WORKSPACE}.lh_silver.dbo.silver_trips"
RESULT_DIR: str = "/lakehouse/default/Files/_replay_log"
DEFAULT_SERVICES: tuple[str, ...] = ("yellow", "green", "fhv", "fhvhv")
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

TABLE_SUFFIX_PATTERN: re.Pattern[str] = re.compile(r"^(?:_[A-Za-z0-9_]+)?$")


def validate_table_suffix(value: str) -> str:
    """Validate the optional replay table suffix.

    Args:
        value: Candidate suffix.

    Returns:
        The unchanged suffix.

    Raises:
        ValueError: If the suffix contains unsafe characters.
    """
    text: str = str(value).strip()
    if not TABLE_SUFFIX_PATTERN.fullmatch(text):
        raise ValueError(f"invalid table suffix: {value!r}")
    return text


spark.conf.set("spark.sql.session.timeZone", "UTC")
os.makedirs(RESULT_DIR, exist_ok=True)
TABLE_SUFFIX = validate_table_suffix(TABLE_SUFFIX)


def service_list(raw: str) -> list[str]:
    """Parse the services parameter.

    Args:
        raw: Comma-separated names; empty for the four channels.

    Returns:
        The validated service names.

    Raises:
        ValueError: If a name is unknown.
    """
    names: list[str] = [part.strip() for part in raw.split(",") if part.strip()]
    selected: list[str] = names or list(DEFAULT_SERVICES)
    unknown: list[str] = [name for name in selected if name not in DEFAULT_SERVICES]
    if unknown:
        raise ValueError(f"unknown services: {unknown}")
    return selected


def gold_frame(table: str, day: datetime, end: datetime, services: list[str]) -> DataFrame:
    """Read one day of a gold table in the canonical column order.

    Args:
        table: Gold table name.
        day: First local hour, inclusive.
        end: End hour, exclusive.
        services: Channel names.

    Returns:
        The canonical gold rows.
    """
    return (
        spark.read.table(table)
        .where(F.col("pickup_hour") >= F.lit(day))
        .where(F.col("pickup_hour") < F.lit(end))
        .where(F.col("service").isin(services))
        .select(*GOLD_COLUMNS)
    )


def silver_rows(table: str, day: datetime, end: datetime, services: list[str]) -> DataFrame:
    """Return one canonical day of a silver table for row-level equivalence.

    Args:
        table: Silver table name.
        day: First local hour, inclusive.
        end: End hour, exclusive.
        services: Channel names.

    Returns:
        The canonical silver rows (all columns, including technical columns).
    """
    return (
        spark.read.table(table)
        .where(F.col("pickup_ts") >= F.lit(day))
        .where(F.col("pickup_ts") < F.lit(end))
        .where(F.col("service").isin(services))
    )


def main() -> dict[str, Any]:
    """Compare the replay tables with the bulk tables for one day.

    Returns:
        The validation summary.

    Raises:
        ValueError: If the day is malformed.
    """
    day: datetime = datetime.fromisoformat(DAY)
    end: datetime = day + timedelta(hours=HOURS)
    services: list[str] = service_list(SERVICES)
    test_gold: str = f"{PROD_GOLD}{TABLE_SUFFIX}"
    test_silver: str = f"{PROD_SILVER}{TABLE_SUFFIX}"
    prod_gold: DataFrame = gold_frame(PROD_GOLD, day, end, services)
    replay_gold: DataFrame = gold_frame(test_gold, day, end, services)
    prod_count: int = prod_gold.count()
    replay_count: int = replay_gold.count()
    missing: DataFrame = prod_gold.exceptAll(replay_gold)
    extra: DataFrame = replay_gold.exceptAll(prod_gold)
    missing_count: int = missing.count()
    extra_count: int = extra.count()
    prod_silver: DataFrame = silver_rows(PROD_SILVER, day, end, services)
    replay_silver: DataFrame = silver_rows(test_silver, day, end, services)
    silver_missing_df: DataFrame = prod_silver.exceptAll(replay_silver)
    silver_extra_df: DataFrame = replay_silver.exceptAll(prod_silver)
    silver_missing: int = silver_missing_df.count()
    silver_extra: int = silver_extra_df.count()
    status: str = (
        "ok"
        if missing_count == 0 and extra_count == 0 and silver_missing == 0 and silver_extra == 0
        else "mismatch"
    )
    summary: dict[str, Any] = {
        "status": status,
        "day": DAY,
        "hours": HOURS,
        "table_suffix": TABLE_SUFFIX,
        "services": services,
        "gold": {
            "bulk_rows": prod_count,
            "replay_rows": replay_count,
            "missing": missing_count,
            "extra": extra_count,
            "missing_sample": (
                missing.limit(10).toPandas().to_dict(orient="records")
                if missing_count
                else []
            ),
            "extra_sample": (
                extra.limit(10).toPandas().to_dict(orient="records")
                if extra_count
                else []
            ),
        },
        "silver": {
            "bulk_rows": prod_silver.count(),
            "replay_rows": replay_silver.count(),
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
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }
    with open(f"{RESULT_DIR}/validate_summary.json", "w", encoding="utf-8") as handle:
        json.dump(summary, handle, indent=2, default=str)
    return summary


try:
    result: dict[str, Any] = main()
    print(json.dumps(result, indent=2, default=str))
except Exception as exc:
    failure: dict[str, Any] = {
        "status": "failed",
        "day": DAY,
        "hours": HOURS,
        "table_suffix": TABLE_SUFFIX,
        "error": str(exc),
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }
    with open(f"{RESULT_DIR}/validate_summary.json", "w", encoding="utf-8") as handle:
        json.dump(failure, handle, indent=2, default=str)
    print(json.dumps(failure, indent=2, default=str))
    raise


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
