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

SERVICE: str = ""
SLICE_LABEL: str = ""
SLICE_MINUTES: int = 15
REPLAY_START: str = "2026-08-01T0000"
REPLAY_END: str = "2026-09-01T0245"
SERVICES: str = ""
MODE: str = "accelerated"
MAX_SLICES: int = 500
RETRY_CAP: int = 3
LEASE_MINUTES: int = 15
STOP_ON_ERROR: bool = True
RUN_ID: str = ""
REQUEUE_QUARANTINED: bool = False
REPLAY_ROOT: str = "Files/_replay"
TABLE_SUFFIX: str = ""

# CELL ********************

# Replay cycle: ledger/lease, chunk -> silver -> watermark-driven gold hours.
import json
import os
from datetime import datetime, timezone
from typing import Any

from fabric_forecast.replay_month import (
    CLOCK_EVERY_ROWS,
    PROGRESS_EVERY_ROWS,
    ReplayConfig,
    main,
    write_summary,
)
from fabric_forecast.validation import validate_relative_path, validate_table_suffix

TABLE_SUFFIX: str = validate_table_suffix(TABLE_SUFFIX)
REPLAY_ROOT: str = validate_relative_path(REPLAY_ROOT)
SILVER_TABLE: str = f"ws_dataplatform_dev.lh_silver.dbo.silver_trips{TABLE_SUFFIX}"
GOLD_TABLE: str = f"ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly{TABLE_SUFFIX}"
DAILY_TABLE: str = f"ws_dataplatform_dev.lh_gold.dbo.gold_demand_daily{TABLE_SUFFIX}"
LEDGER_TABLE: str = f"ws_dataplatform_dev.lh_gold.dbo.gold_replay_ledger{TABLE_SUFFIX}"
WATERMARK_TABLE: str = f"ws_dataplatform_dev.lh_gold.dbo.gold_replay_watermark{TABLE_SUFFIX}"
CLOCK_TABLE: str = f"ws_dataplatform_dev.lh_gold.dbo.gold_replay_clock{TABLE_SUFFIX}"
RESULT_DIR: str = "/lakehouse/default/Files/_replay_log"
D_MAX_HOURS: int = 2

spark.conf.set("spark.sql.session.timeZone", "UTC")
os.makedirs(RESULT_DIR, exist_ok=True)

CONFIG: ReplayConfig = ReplayConfig(
    replay_start=REPLAY_START,
    replay_end=REPLAY_END,
    services=SERVICES,
    slice_minutes=SLICE_MINUTES,
    mode=MODE,
    max_slices=MAX_SLICES,
    retry_cap=RETRY_CAP,
    lease_minutes=LEASE_MINUTES,
    stop_on_error=STOP_ON_ERROR,
    run_id=RUN_ID,
    replay_root=REPLAY_ROOT,
    table_suffix=TABLE_SUFFIX,
    silver_table=SILVER_TABLE,
    gold_table=GOLD_TABLE,
    daily_table=DAILY_TABLE,
    ledger_table=LEDGER_TABLE,
    watermark_table=WATERMARK_TABLE,
    clock_table=CLOCK_TABLE,
    result_dir=RESULT_DIR,
    service=SERVICE,
    slice_label=SLICE_LABEL,
    d_max_hours=D_MAX_HOURS,
    clock_every_rows=CLOCK_EVERY_ROWS,
    progress_every_rows=PROGRESS_EVERY_ROWS,
    requeue_quarantined=REQUEUE_QUARANTINED,
)

try:
    result: dict[str, Any] = main(spark, CONFIG)
    print(json.dumps(result, indent=2, default=str))
except Exception as exc:
    failure: dict[str, Any] = {
        "status": "failed",
        "service": SERVICE,
        "slice_label": SLICE_LABEL,
        "error": str(exc),
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }
    write_summary(failure, result_dir=RESULT_DIR)
    print(json.dumps(failure, indent=2, default=str))
    raise


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
