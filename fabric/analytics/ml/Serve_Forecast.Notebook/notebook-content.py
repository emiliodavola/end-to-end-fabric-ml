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

FORCE_REISSUE: bool = False

# CELL ********************

# Hourly forecast serving: watermark/lease, champion load, update, reconcile and write.
import os

from mlforecast import flavor as mlforecast_flavor

from fabric_forecast.serving_store import run_serve_forecast

SOURCE_WORKSPACE: str = "ws_dataplatform_dev"
GOLD_LAKEHOUSE: str = "lh_gold"
HOURLY_TABLE: str = f"{SOURCE_WORKSPACE}.{GOLD_LAKEHOUSE}.dbo.gold_demand_hourly"
CONFIG_PATH: str = "/lakehouse/default/Files/_config/forecast.json"
TRAIN_SUMMARY_PATH: str = "/lakehouse/default/Files/_train_log/summary.json"
RESULT_DIR: str = "/lakehouse/default/Files/_serve_log"
WATERMARK_TABLE: str = "forecast_watermark"
REPLAY_CLOCK_TABLE: str = "ws_dataplatform_dev.lh_gold.dbo.gold_replay_clock"
CALIBRATION_TABLE: str = "forecast_calibration"
INTERVAL_RESIDUALS_TABLE: str = "forecast_interval_residuals"
PREDICTIONS_TABLE: str = "gold_predictions"
DEFAULT_MODEL_URI: str = "models:/demand/Production"
DEFAULT_RECONCILIATION: str = "bottom_up"
NUM_SAMPLES: int = 1000
LEASE_MINUTES: int = 120
LAG_ALERT_MINUTES: int = 90

spark.conf.set("spark.sql.session.timeZone", "UTC")
os.makedirs(RESULT_DIR, exist_ok=True)

run_serve_forecast(
    spark=spark,
    flavor=mlforecast_flavor,
    force_reissue=FORCE_REISSUE,
    config_path=CONFIG_PATH,
    result_dir=RESULT_DIR,
    hourly_table=HOURLY_TABLE,
    train_summary_path=TRAIN_SUMMARY_PATH,
    replay_clock_table=REPLAY_CLOCK_TABLE,
    watermark_table=WATERMARK_TABLE,
    calibration_table=CALIBRATION_TABLE,
    interval_residuals_table=INTERVAL_RESIDUALS_TABLE,
    predictions_table=PREDICTIONS_TABLE,
    default_model_uri=DEFAULT_MODEL_URI,
    default_reconciliation=DEFAULT_RECONCILIATION,
    num_samples=NUM_SAMPLES,
    lease_minutes=LEASE_MINUTES,
    lag_alert_minutes=LAG_ALERT_MINUTES,
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
