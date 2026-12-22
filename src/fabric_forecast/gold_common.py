"""Shared configuration, path and JSON helpers for the Fabric gold layer.

``Build_Gold`` and ``Validate_Gold`` load their lakehouse configuration from
``Files/_config`` and write their run payloads back into Files. These helpers
keep that I/O contract, the silver effective-end-month rule and the gold table
manifest in one place, and import without PySpark so offline tests can exercise
them.
"""

from __future__ import annotations

import os
from typing import Any

from fabric_forecast.atomic_io import atomic_write_json, load_json_object

__all__: list[str] = [
    "GOLD_TABLES",
    "latest_silver_month",
    "load_gold_config",
    "load_ingestion_window",
    "resolve_effective_end_month",
    "write_json",
]

GOLD_TABLES: tuple[str, ...] = (
    "gold_code_lookup",
    "gold_taxi_zone",
    "gold_demand_hourly",
    "gold_demand_daily",
    "gold_features",
)


def _load_json_object(path: str, *, upload_hint: str) -> dict[str, Any]:
    """Load a required JSON object from the lakehouse Files area.

    Args:
        path: Lakehouse Files path to read.
        upload_hint: Remediation text naming the committed config file.

    Returns:
        The parsed JSON mapping.

    Raises:
        FileNotFoundError: If the file was not uploaded.
        JsonArtifactError: If the file is corrupt, truncated or not a JSON object.
    """
    if not os.path.exists(path):
        raise FileNotFoundError(f"missing {path}; {upload_hint}")
    return load_json_object(path, source=path)


def load_gold_config(config_path: str) -> dict[str, Any]:
    """Load the gold builder configuration from the lakehouse Files area.

    Args:
        config_path: Lakehouse Files path of ``gold.json``.

    Returns:
        The parsed configuration mapping.

    Raises:
        FileNotFoundError: If ``conf/gold.json`` was not uploaded to the
            lakehouse.
    """
    return _load_json_object(
        config_path,
        upload_hint="upload conf/gold.json to lh_gold/Files/_config",
    )


def load_ingestion_window(window_path: str) -> dict[str, Any]:
    """Load the canonical ingestion window from the lakehouse Files area.

    Args:
        window_path: Lakehouse Files path of ``window.json``.

    Returns:
        The parsed window mapping with ``start_month`` and ``end_month``.

    Raises:
        FileNotFoundError: If ``conf/window.json`` was not uploaded to the
            lakehouse.
        ValueError: If either required month bound is missing.
    """
    raw: dict[str, Any] = _load_json_object(
        window_path,
        upload_hint="upload conf/window.json to lh_gold/Files/_config",
    )
    if not str(raw.get("start_month", "")).strip() or not str(raw.get("end_month", "")).strip():
        raise ValueError("window.json requires start_month and end_month")
    return raw


def resolve_effective_end_month(config_end_month: str, silver_latest: Any) -> str:
    """Extend the configured end month when silver holds a later month.

    Args:
        config_end_month: Configured last month, as ``YYYY-MM``.
        silver_latest: Latest ``year_month`` present in silver, if any.

    Returns:
        The effective end month, extending past the configured end when silver
        has a later replay month.
    """
    if silver_latest and str(silver_latest) > config_end_month:
        return str(silver_latest)
    return str(config_end_month)


def latest_silver_month(
    spark: Any,
    silver_table: str,
    services: list[str] | None = None,
) -> Any:
    """Return the latest ``year_month`` stored in the silver trips table.

    Args:
        spark: Spark session injected by the Fabric notebook runtime.
        silver_table: Fully qualified silver trips table name.
        services: Optional channel filter; omitted by ``Validate_Gold``.

    Returns:
        The latest ``year_month`` value, or ``None`` when the table is empty.
    """
    from pyspark.sql import functions as F

    silver: Any = spark.table(silver_table)
    if services is not None:
        silver = silver.where(F.col("service").isin(services))
    latest: Any = silver.agg(F.max("year_month").alias("latest")).first()["latest"]
    return latest


def write_json(path: str, payload: dict[str, Any]) -> None:
    """Atomically write a JSON payload to the lakehouse Files area.

    Args:
        path: Destination JSON path.
        payload: Mapping to serialise.
    """
    atomic_write_json(path, payload, indent=2)
