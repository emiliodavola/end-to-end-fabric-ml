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

MONTH: str = "2026-08"
SERVICES: str = ""
SLICE_MINUTES: int = 15
REPLAY_ROOT: str = "Files/_replay"

# CELL ********************

# Pre-split the monthly files into day-batched 15-minute slot chunks (D9).
import json
import os
from datetime import datetime, timezone
from typing import Any

from fabric_forecast.replay_prepare import (
    LANDING_DIR,
    RESULT_DIR,
    run_prepare,
    validate_month,
    write_prepare_summary,
)
from fabric_forecast.validation import validate_relative_path

MONTH: str = validate_month(MONTH)
REPLAY_ROOT: str = validate_relative_path(REPLAY_ROOT)
if SLICE_MINUTES <= 0:
    raise ValueError("SLICE_MINUTES must be positive")

spark.conf.set("spark.sql.session.timeZone", "UTC")
os.makedirs(LANDING_DIR, exist_ok=True)
os.makedirs(f"/lakehouse/default/{REPLAY_ROOT}", exist_ok=True)
os.makedirs(RESULT_DIR, exist_ok=True)

try:
    result: dict[str, Any] = run_prepare(
        spark,
        month=MONTH,
        services_raw=SERVICES,
        slice_minutes=SLICE_MINUTES,
        replay_root=REPLAY_ROOT,
        result_dir=RESULT_DIR,
        landing_dir=LANDING_DIR,
    )
    print(json.dumps(result, indent=2, default=str))
except Exception as exc:
    failure: dict[str, Any] = {
        "status": "failed",
        "month": MONTH,
        "error": str(exc),
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }
    write_prepare_summary(failure, RESULT_DIR, MONTH)
    print(json.dumps(failure, indent=2, default=str))
    raise


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
