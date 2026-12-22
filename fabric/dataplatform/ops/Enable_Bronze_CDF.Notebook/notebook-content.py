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
# META     },
# META     "environment": {
# META       "environmentId": "00000000-0000-0000-0000-000000000000",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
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

from fabric_forecast.cdf_spark import run_enable_bronze_cdf

SCHEMA: str = "dbo"
# Optional comma-separated extra tables (same lakehouse) to enable CDF on.
EXTRA_TABLES: str = ""

spark.conf.set("spark.sql.session.timeZone", "UTC")
mssparkutils.notebook.exit(
    json.dumps(run_enable_bronze_cdf(spark, SCHEMA, EXTRA_TABLES), indent=2)
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
