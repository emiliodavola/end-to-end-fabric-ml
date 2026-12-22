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

# Gold validation: dimensions, hourly/daily coherence, DST, features and leakage.
import os

from fabric_forecast.gold_validate import run_gold_validation

CONFIG_PATH: str = "/lakehouse/default/Files/_config/gold.json"
WINDOW_PATH: str = "/lakehouse/default/Files/_config/window.json"
REFERENCE_DIR: str = "Files/reference"
RESULT_DIR: str = "/lakehouse/default/Files/_validation"
SILVER_TABLE: str = "ws_dataplatform_dev.lh_silver.dbo.silver_trips"

# The shared validator reads window.json like Build_Gold, reconciles the
# effective end month (including any replay month in silver), and writes
# gold_validation.json with feature expected_origins and missing_origins
# counters and the expected_coverage gate.
spark.conf.set("spark.sql.session.timeZone", "UTC")
os.makedirs(RESULT_DIR, exist_ok=True)

run_gold_validation(
    spark,
    config_path=CONFIG_PATH,
    window_path=WINDOW_PATH,
    silver_table=SILVER_TABLE,
    reference_dir=REFERENCE_DIR,
    result_dir=RESULT_DIR,
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
