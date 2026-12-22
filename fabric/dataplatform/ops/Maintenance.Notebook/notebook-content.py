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

# PARAMETERS CELL ********************

TABLES: str = (
    "ws_dataplatform_dev.lh_silver.dbo.silver_trips,"
    "ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly,"
    "ws_dataplatform_dev.lh_gold.dbo.gold_replay_ledger,"
    "ws_dataplatform_dev.lh_gold.dbo.gold_replay_watermark,"
    "ws_dataplatform_dev.lh_gold.dbo.gold_replay_clock"
)
RETENTION_HOURS: int = 168
RUN_VACUUM: bool = True
DRY_RUN: bool = False

# CELL ********************

# Delta maintenance: OPTIMIZE and explicit-retention VACUUM for silver/gold/replay tables.
import json
import os
from typing import Any

from fabric_forecast.maintenance_spark import run_maintenance

RESULT_DIR: str = "/lakehouse/default/Files/_maintenance_log"
spark.conf.set("spark.sql.session.timeZone", "UTC")
os.makedirs(RESULT_DIR, exist_ok=True)

summary: dict[str, Any] = run_maintenance(
    spark,
    TABLES,
    RETENTION_HOURS,
    run_vacuum=RUN_VACUUM,
    dry_run=DRY_RUN,
    result_dir=RESULT_DIR,
)
print(json.dumps(summary, indent=2, default=str))


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
