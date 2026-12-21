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

# Canonical silver builder: bronze_<service> -> silver_trips, idempotent per (service, month).
# Fails with "missing bronze rows for <month>" when a service-month has no bronze rows.
import json
import os
from typing import Any

from fabric_forecast.silver import SilverBuildSettings, parse_silver_build_config
from fabric_forecast.silver_spark import run_silver_build
from fabric_forecast.validation import validate_table_name

CONFIG_PATH: str = "/lakehouse/default/Files/_config/silver.json"
WINDOW_PATH: str = "/lakehouse/default/Files/_config/window.json"
RESULT_DIR: str = "/lakehouse/default/Files/_silver_log"
BRONZE_PREFIX: str = "ws_dataplatform_dev.lh_bronze.dbo"
D_MAX_SECONDS: int = 2 * 60 * 60

spark.conf.set("spark.sql.session.timeZone", "UTC")
os.makedirs(RESULT_DIR, exist_ok=True)

if not os.path.exists(CONFIG_PATH):
    raise FileNotFoundError(
        f"missing {CONFIG_PATH}; upload conf/silver.json to lh_silver/Files/_config "
        "(runbook setup step 11)"
    )

with open(CONFIG_PATH, encoding="utf-8") as config_handle:
    config: dict[str, Any] = json.load(config_handle)

if not os.path.exists(WINDOW_PATH):
    raise FileNotFoundError(
        f"missing {WINDOW_PATH}; upload conf/window.json to lh_silver/Files/_config"
    )
with open(WINDOW_PATH, encoding="utf-8") as window_handle:
    window: dict[str, Any] = json.load(window_handle)

target_table: str = validate_table_name(str(config.get("target_table", "silver_trips")))
settings: SilverBuildSettings = parse_silver_build_config(
    config, window, target_table=target_table
)
if settings.reset_table:
    spark.sql(f"DROP TABLE IF EXISTS {target_table}")

summary: dict[str, object] = run_silver_build(
    spark,
    settings,
    bronze_prefix=BRONZE_PREFIX,
    result_dir=RESULT_DIR,
    config=config,
    d_max_seconds=D_MAX_SECONDS,
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
