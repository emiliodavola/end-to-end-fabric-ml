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

# PARAMETERS CELL ********************

DAY: str = "2026-07-01"
HOURS: int = 24
TABLE_SUFFIX: str = "_replay_test"
SERVICES: str = ""

# CELL ********************

# T4 equivalence: replay silver/gold vs the bulk tables for one day.
import json
import os
from datetime import datetime, timezone
from typing import Any

from fabric_forecast.replay_validate import run_validate
from fabric_forecast.validation import validate_table_suffix

SOURCE_WORKSPACE: str = "ws_dataplatform_dev"
PROD_GOLD: str = f"{SOURCE_WORKSPACE}.lh_gold.dbo.gold_demand_hourly"
PROD_SILVER: str = f"{SOURCE_WORKSPACE}.lh_silver.dbo.silver_trips"
RESULT_DIR: str = "/lakehouse/default/Files/_replay_log"

spark.conf.set("spark.sql.session.timeZone", "UTC")
os.makedirs(RESULT_DIR, exist_ok=True)
TABLE_SUFFIX = validate_table_suffix(TABLE_SUFFIX)

try:
    result: dict[str, Any] = run_validate(
        spark,
        day=DAY,
        hours=HOURS,
        table_suffix=TABLE_SUFFIX,
        services_raw=SERVICES,
        prod_gold=PROD_GOLD,
        prod_silver=PROD_SILVER,
        result_dir=RESULT_DIR,
    )
    print(json.dumps(result, indent=2, default=str))
except Exception as exc:
    failure: dict[str, Any] = {
        "status": "failed",
        "day": DAY,
        "hours": HOURS,
        "table_suffix": TABLE_SUFFIX,
        "error": str(exc),
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }
    with open(f"{RESULT_DIR}/validate_summary.json", "w", encoding="utf-8") as handle:
        json.dump(failure, handle, indent=2, default=str)
    print(json.dumps(failure, indent=2, default=str))
    raise


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
