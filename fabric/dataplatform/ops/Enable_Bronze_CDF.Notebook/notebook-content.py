# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "452c2ef3-61a6-45dd-971c-299f2d09e09e",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "a0d89c17-b828-455b-9ecc-efd5a056129a"
# META     }
# META   }
# META }

# CELL ********************

# Enable Delta change data feed (CDF) on every bronze_* table in this lakehouse
# so downstream materialized lake views can refresh incrementally. Safe to run
# repeatedly: ALTER TABLE ... SET TBLPROPERTIES is idempotent and metadata-only.
#
# Maintenance only: a fresh Ingest_Bronze already enables CDF on each table it
# creates. Run this notebook for tables that already exist or were created
# outside the ingester.
#
# IMPORTANT: CDF captures changes from the moment it is enabled. Enabling it on
# an existing table does not backfill history. That is fine here: the first
# refresh of a materialized lake view is a full refresh anyway.
import json

from notebookutils import mssparkutils

SCHEMA: str = "dbo"
# Optional comma-separated extra tables (same lakehouse) to enable CDF on.
EXTRA_TABLES: str = ""


def bronze_tables() -> list[str]:
    """Return the bronze_* tables present in the configured schema.

    Returns:
        The sorted, fully qualified table names, including EXTRA_TABLES.
    """
    names: list[str] = []
    for table in spark.catalog.listTables(SCHEMA):
        if table.name.startswith("bronze_"):
            names.append(f"{SCHEMA}.{table.name}")
    extras: list[str] = [name.strip() for name in EXTRA_TABLES.split(",") if name.strip()]
    return sorted(set(names) | set(extras))


def enable_cdf(table: str) -> bool:
    """Enable CDF on one existing table and return whether it is now enabled.

    Args:
        table: Fully qualified table name.

    Returns:
        True when the table exists and its CDF table property reads as enabled.
    """
    if not spark.catalog.tableExists(table):
        return False
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
    rows = spark.sql(f"SHOW TBLPROPERTIES {table}").collect()
    props: dict[str, str] = {row["key"]: row["value"] for row in rows}
    return str(props.get("delta.enableChangeDataFeed", "")).lower() == "true"


targets: list[str] = bronze_tables()
if not targets:
    raise RuntimeError(f"no bronze_* tables found in schema {SCHEMA}")

results: dict[str, bool] = {table: enable_cdf(table) for table in targets}
for table in targets:
    print(f"{'OK  ' if results[table] else 'FAIL'} {table} CDF={results[table]}")

missing: list[str] = [table for table in targets if not results[table]]
if missing:
    raise RuntimeError(f"CDF not enabled on: {missing}")
report: dict[str, str] = {table: str(results[table]).lower() for table in targets}
mssparkutils.notebook.exit(json.dumps({"delta.enableChangeDataFeed": report}, indent=2))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
