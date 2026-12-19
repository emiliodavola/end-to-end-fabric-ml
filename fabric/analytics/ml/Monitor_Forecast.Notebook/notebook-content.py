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

# PARAMETERS CELL ********************

LOOKBACK_DAYS: int = 35
DELTA: float = 0.20
CONSECUTIVE: int = 3

# CELL ********************

# Forecast monitoring: R_k on 24-hour windows, alerts and gold_monitoring.
import os

from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from fabric_forecast.orchestration import run_monitor_forecast

SOURCE_WORKSPACE: str = "ws_dataplatform_dev"
GOLD_LAKEHOUSE: str = "lh_gold"
HOURLY_TABLE: str = f"{SOURCE_WORKSPACE}.{GOLD_LAKEHOUSE}.dbo.gold_demand_hourly"
PREDICTIONS_TABLE: str = "gold_predictions"
MONITORING_TABLE: str = "gold_monitoring"
BASELINE_TABLE: str = "forecast_monitoring_baseline"
TRAIN_SUMMARY_PATH: str = "/lakehouse/default/Files/_train_log/summary.json"
RESULT_DIR: str = "/lakehouse/default/Files/_monitor_log"

spark.conf.set("spark.sql.session.timeZone", "UTC")
os.makedirs(RESULT_DIR, exist_ok=True)

MONITORING_SCHEMA: StructType = StructType(
    [
        StructField("series", StringType()),
        StructField("level", StringType()),
        StructField("window_start", TimestampType()),
        StructField("window_end", TimestampType()),
        StructField("hours", IntegerType()),
        StructField("actual", DoubleType()),
        StructField("predicted", DoubleType()),
        StructField("baseline", DoubleType()),
        StructField("r_k", DoubleType()),
        StructField("r0", DoubleType()),
        StructField("threshold", DoubleType()),
        StructField("breach", BooleanType()),
        StructField("consecutive_breaches", IntegerType()),
        StructField("alert", BooleanType()),
        StructField("complete", BooleanType()),
        StructField("dq_alert", BooleanType()),
        StructField("dq_reason", StringType()),
        StructField("model_uri", StringType()),
        StructField("run_id", StringType()),
        StructField("created_at", TimestampType()),
    ]
)

run_monitor_forecast(
    spark=spark,
    monitoring_schema=MONITORING_SCHEMA,
    lookback_days=LOOKBACK_DAYS,
    delta=DELTA,
    consecutive=CONSECUTIVE,
    hourly_table=HOURLY_TABLE,
    predictions_table=PREDICTIONS_TABLE,
    monitoring_table=MONITORING_TABLE,
    baseline_table=BASELINE_TABLE,
    train_summary_path=TRAIN_SUMMARY_PATH,
    result_dir=RESULT_DIR,
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
