"""Pure contracts for Delta change data feed enablement on bronze tables.

Enable_Bronze_CDF, Ingest_Bronze, Build_Silver and Validate_Silver share the
bronze table discovery rule, the CDF table-property check and the exit report
shape. The Spark statements live in :mod:`fabric_forecast.cdf_spark`.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from fabric_forecast.validation import validate_identifier, validate_table_name

CDF_PROPERTY: str = "delta.enableChangeDataFeed"


def bronze_table_names(tables: Iterable[str], schema: str, extra_tables: str) -> list[str]:
    """Return the sorted bronze tables in the schema plus configured extras.

    Args:
        tables: Raw table names present in the configured schema.
        schema: Schema name used to qualify every table.
        extra_tables: Optional comma-separated extra tables already qualified.

    Returns:
        Sorted unique fully qualified table names.

    Raises:
        ValueError: If the schema, a bronze table name or an extra table is unsafe.
    """
    schema_name: str = validate_identifier(schema, kind="schema")
    names: list[str] = []
    for table_name in tables:
        if table_name.startswith("bronze_"):
            qualified: str = validate_identifier(table_name, kind="table")
            names.append(f"{schema_name}.{qualified}")
    extras: list[str] = [
        validate_table_name(name) for name in extra_tables.split(",") if name.strip()
    ]
    return sorted(set(names) | set(extras))


def cdf_report(results: Mapping[str, bool]) -> dict[str, str]:
    """Build the per-table CDF result report.

    Args:
        results: Whether CDF is enabled per table, in reporting order.

    Returns:
        Lower-case ``"true"``/``"false"`` strings per table.
    """
    return {table: str(results[table]).lower() for table in results}


def cdf_exit_payload(results: Mapping[str, bool]) -> dict[str, dict[str, str]]:
    """Build the notebook exit JSON payload for Enable_Bronze_CDF.

    Args:
        results: Whether CDF is enabled per table, in reporting order.

    Returns:
        The property-keyed report payload.
    """
    return {CDF_PROPERTY: cdf_report(results)}


def failed_cdf_tables(results: Mapping[str, bool]) -> list[str]:
    """Return the tables whose CDF result is false.

    Args:
        results: Whether CDF is enabled per table, in reporting order.

    Returns:
        Tables where CDF is not enabled, in reporting order.
    """
    return [table for table, enabled in results.items() if not enabled]


def cdf_property_enabled(properties: Iterable[Any]) -> bool:
    """Return whether a ``SHOW TBLPROPERTIES`` result enables Delta CDF.

    Args:
        properties: Row-like mappings with ``key`` and ``value`` fields.

    Returns:
        True when ``delta.enableChangeDataFeed`` reads as ``true``.
    """
    return any(
        row["key"] == CDF_PROPERTY and str(row["value"]).lower() == "true" for row in properties
    )
