# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "00000000-0000-0000-0000-000000000000",
# META       "default_lakehouse_name": "lh_gold",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
# META     },
# META     "environment": {
# META       "environmentId": "00000000-0000-0000-0000-000000000000",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# CELL ********************

# Gold builder: silver_trips + reference data -> dimensions, demand and features.
import os

from fabric_forecast.gold_build import run_gold_build

CONFIG_PATH: str = "/lakehouse/default/Files/_config/gold.json"
WINDOW_PATH: str = "/lakehouse/default/Files/_config/window.json"
REFERENCE_DIR: str = "Files/reference"
RESULT_DIR: str = "/lakehouse/default/Files/_gold_log"
SILVER_TABLE: str = "ws_dataplatform_dev.lh_silver.dbo.silver_trips"

# The shared builder resolves the effective_end_month from silver, enforces the
# "silver coverage is incomplete for gold" gate and writes summary.json.
spark.conf.set("spark.sql.session.timeZone", "UTC")
os.makedirs(RESULT_DIR, exist_ok=True)

run_gold_build(
    spark,
    config_path=CONFIG_PATH,
    window_path=WINDOW_PATH,
    reference_dir=REFERENCE_DIR,
    result_dir=RESULT_DIR,
    silver_table=SILVER_TABLE,
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
