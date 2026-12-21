"""Spark adapters for enabling Delta change data feed on bronze tables.

PySpark is not imported at module import time: every adapter receives the
Fabric ``spark`` session and uses only its catalog, SQL and result methods, so
the module stays importable offline.
"""

from __future__ import annotations

from typing import Any

from fabric_forecast.cdf import (
    CDF_PROPERTY,
    bronze_table_names,
    cdf_exit_payload,
    cdf_property_enabled,
    failed_cdf_tables,
)
from fabric_forecast.validation import validate_identifier, validate_table_name


def ensure_cdf(spark: Any, table: str) -> None:
    """Enable CDF on an existing table on every call.

    Args:
        spark: Active Spark session.
        table: Target table name.

    Raises:
        ValueError: If the table name is not a valid table identifier.
    """
    table_name: str = validate_table_name(table)
    if spark.catalog.tableExists(table_name):
        spark.sql(f"ALTER TABLE {table_name} SET TBLPROPERTIES ({CDF_PROPERTY} = true)")


def ensure_cdf_once(spark: Any, table: str, enabled: set[str]) -> None:
    """Enable CDF on an existing table once per run.

    Args:
        spark: Active Spark session.
        table: Target table name.
        enabled: Set of tables already altered in this run.

    Raises:
        ValueError: If the table name is not a valid table identifier.
    """
    table_name: str = validate_table_name(table)
    if table_name in enabled or not spark.catalog.tableExists(table_name):
        return
    spark.sql(f"ALTER TABLE {table_name} SET TBLPROPERTIES ({CDF_PROPERTY} = true)")
    enabled.add(table_name)


def enable_cdf(spark: Any, table: str) -> bool:
    """Enable CDF on one existing table and return whether it is now enabled.

    Args:
        spark: Active Spark session.
        table: Fully qualified table name.

    Returns:
        True when the table exists and its CDF table property reads as enabled.

    Raises:
        ValueError: If the table name is not a valid table identifier.
    """
    table_name: str = validate_table_name(table)
    if not spark.catalog.tableExists(table_name):
        return False
    spark.sql(f"ALTER TABLE {table_name} SET TBLPROPERTIES ({CDF_PROPERTY} = true)")
    rows: Any = spark.sql(f"SHOW TBLPROPERTIES {table_name}").collect()
    return cdf_property_enabled(rows)


def run_enable_bronze_cdf(spark: Any, schema: str, extra_tables: str) -> dict[str, dict[str, str]]:
    """Enable CDF on every bronze table and return the notebook exit payload.

    Args:
        spark: Active Spark session.
        schema: Schema containing the bronze tables.
        extra_tables: Optional comma-separated extra tables.

    Returns:
        The property-keyed report payload for ``mssparkutils.notebook.exit``.

    Raises:
        ValueError: If the schema, a bronze table name or an extra table is unsafe.
        RuntimeError: If no bronze tables exist or any table fails to enable CDF.
    """
    schema_name: str = validate_identifier(schema, kind="schema")
    raw_tables: list[str] = [table.name for table in spark.catalog.listTables(schema_name)]
    targets: list[str] = bronze_table_names(raw_tables, schema_name, extra_tables)
    if not targets:
        raise RuntimeError(f"no bronze_* tables found in schema {schema_name}")
    results: dict[str, bool] = {table: enable_cdf(spark, table) for table in targets}
    for table in targets:
        print(f"{'OK  ' if results[table] else 'FAIL'} {table} CDF={results[table]}")
    missing: list[str] = failed_cdf_tables(results)
    if missing:
        raise RuntimeError(f"CDF not enabled on: {missing}")
    return cdf_exit_payload(results)
