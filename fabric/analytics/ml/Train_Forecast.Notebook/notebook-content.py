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

# CELL ********************

# Train the hourly 168-hour forecast, select the scheme/family and register @champion.
import os

import mlflow
from mlflow import MlflowClient
from mlforecast import flavor as mlforecast_flavor

from fabric_forecast.orchestration import run_train_forecast

SOURCE_WORKSPACE: str = "ws_dataplatform_dev"
GOLD_LAKEHOUSE: str = "lh_gold"
HOURLY_TABLE: str = f"{SOURCE_WORKSPACE}.{GOLD_LAKEHOUSE}.dbo.gold_demand_hourly"
CONFIG_PATH: str = "/lakehouse/default/Files/_config/forecast.json"
RESULT_DIR: str = "/lakehouse/default/Files/_train_log"
EXPERIMENT: str = "demand"
REGISTERED_MODEL: str = "demand"
CHAMPION_ALIAS: str = "champion"
BASELINE_TABLE: str = "forecast_monitoring_baseline"
CALIBRATION_TABLE: str = "forecast_calibration"
INTERVAL_RESIDUALS_TABLE: str = "forecast_interval_residuals"
SMOKE: bool = False

spark.conf.set("spark.sql.session.timeZone", "UTC")
os.makedirs(RESULT_DIR, exist_ok=True)

run_train_forecast(
    spark=spark,
    config_path=CONFIG_PATH,
    result_dir=RESULT_DIR,
    hourly_table=HOURLY_TABLE,
    experiment=EXPERIMENT,
    registered_model=REGISTERED_MODEL,
    champion_alias=CHAMPION_ALIAS,
    baseline_table=BASELINE_TABLE,
    calibration_table=CALIBRATION_TABLE,
    interval_residuals_table=INTERVAL_RESIDUALS_TABLE,
    smoke=SMOKE,
    logger=mlflow,
    client=MlflowClient(),
    flavor=mlforecast_flavor,
    display_fn=display,
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
