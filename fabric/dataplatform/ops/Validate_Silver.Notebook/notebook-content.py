# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "00000000-0000-0000-0000-000000000000",
# META       "default_lakehouse_name": "lh_silver",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
# META     },
# META     "environment": {
# META       "environmentId": "00000000-0000-0000-0000-000000000000",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# CELL ********************

# Silver validation: reconciliation, quality gates and the fhvhv total formula.
# Reconciliation uses left_anti coverage joins and reports expected_coverage_ok.
import json
import os
from typing import Any

from fabric_forecast.silver import SilverValidationSettings, parse_silver_validation_config
from fabric_forecast.silver_spark import run_silver_validation

CONFIG_PATH: str = "/lakehouse/default/Files/_config/silver.json"
WINDOW_PATH: str = "/lakehouse/default/Files/_config/window.json"
RESULT_DIR: str = "/lakehouse/default/Files/_validation"
BRONZE_PREFIX: str = "ws_dataplatform_dev.lh_bronze.dbo"
REPLAY_LEDGER_TABLE: str = "ws_dataplatform_dev.lh_gold.dbo.gold_replay_ledger"
FH_HV_TOTAL_TOLERANCE: float = 1.0

spark.conf.set("spark.sql.session.timeZone", "UTC")
os.makedirs(RESULT_DIR, exist_ok=True)

with open(CONFIG_PATH, encoding="utf-8") as config_handle:
    config: dict[str, Any] = json.load(config_handle)

if not os.path.exists(WINDOW_PATH):
    raise FileNotFoundError(
        f"missing {WINDOW_PATH}; upload conf/window.json to lh_silver/Files/_config"
    )
with open(WINDOW_PATH, encoding="utf-8") as window_handle:
    window: dict[str, Any] = json.load(window_handle)

settings: SilverValidationSettings = parse_silver_validation_config(config, window)
result: dict[str, Any] = run_silver_validation(
    spark,
    settings,
    bronze_prefix=BRONZE_PREFIX,
    result_dir=RESULT_DIR,
    tolerance=FH_HV_TOTAL_TOLERANCE,
    replay_ledger_table=REPLAY_LEDGER_TABLE,
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
