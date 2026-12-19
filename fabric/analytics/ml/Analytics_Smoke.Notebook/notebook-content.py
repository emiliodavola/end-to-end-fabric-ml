# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "00000000-0000-0000-0000-000000000000",
# META       "default_lakehouse_name": "lh_analytics",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
# META     },
# META     "environment": {
# META       "environmentId": "00000000-0000-0000-0000-000000000000",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# CELL ********************

# Analytics smoke: read gold from the dataplatform workspace and write a tiny
# boundary-check table to lh_analytics.
import os

from fabric_forecast.analytics_checks import run_analytics_smoke

SOURCE_WORKSPACE: str = "ws_dataplatform_dev"
GOLD_LAKEHOUSE: str = "lh_gold"
FEATURES_TABLE: str = f"{SOURCE_WORKSPACE}.{GOLD_LAKEHOUSE}.dbo.gold_features"
HOURLY_TABLE: str = f"{SOURCE_WORKSPACE}.{GOLD_LAKEHOUSE}.dbo.gold_demand_hourly"
SMOKE_TABLE: str = "analytics_smoke"
RESULT_DIR: str = "/lakehouse/default/Files/_analytics_log"
REQUIRED_COLUMNS: tuple[str, ...] = (
    "origin",
    "service",
    "h",
    "target_hour",
    "lag7_baseline",
)

spark.conf.set("spark.sql.session.timeZone", "UTC")
os.makedirs(RESULT_DIR, exist_ok=True)

run_analytics_smoke(
    spark=spark,
    source_workspace=SOURCE_WORKSPACE,
    gold_lakehouse=GOLD_LAKEHOUSE,
    features_table=FEATURES_TABLE,
    hourly_table=HOURLY_TABLE,
    smoke_table=SMOKE_TABLE,
    result_dir=RESULT_DIR,
    required_columns=REQUIRED_COLUMNS,
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
