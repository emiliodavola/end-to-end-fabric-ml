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
import json
import os
import uuid
from datetime import datetime, timezone
from typing import Any

import pandas as pd
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from fabric_forecast.monitoring import AlertPolicy, attach_lag7_baseline
from fabric_forecast.orchestration import (
    build_failure_summary,
    build_monitoring_no_predictions_summary,
    build_monitoring_no_windows_summary,
    build_monitoring_summary,
    evaluate_monitoring_run,
    load_monitoring_actuals,
    load_monitoring_baseline,
    load_monitoring_predictions,
    load_serving_identity,
    write_monitoring_table,
    write_summary_json,
)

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


def write_summary(payload: dict[str, Any]) -> None:
    """Write the monitoring summary JSON to the analytics lakehouse Files area.

    Args:
        payload: Summary payload.
    """
    write_summary_json(f"{RESULT_DIR}/summary.json", payload)


def read_serving_version() -> tuple[str, str]:
    """Read the serving champion version and model URI from the training summary.

    Returns:
        The registered version (as a string) and the physical model URI; empty
        strings when the summary is missing or has no champion.
    """
    identity = load_serving_identity(TRAIN_SUMMARY_PATH)
    return identity.registered_version, identity.model_uri


def main() -> dict[str, Any]:
    """Compute the rolling windows, persist them and summarize the alert state.

    Returns:
        The monitoring summary.
    """
    now: datetime = datetime.now(timezone.utc)
    run_id: str = str(uuid.uuid4())
    version, model_uri = read_serving_version()
    loaded_predictions = load_monitoring_predictions(
        spark, table=PREDICTIONS_TABLE, lookback_days=LOOKBACK_DAYS
    )
    predictions: pd.DataFrame = loaded_predictions.predictions
    actuals: pd.DataFrame = load_monitoring_actuals(
        spark, table=HOURLY_TABLE, cutoff=loaded_predictions.cutoff
    )
    if actuals.empty:
        raise ValueError("gold_demand_hourly has no finalized rows")
    baseline_source: pd.DataFrame = attach_lag7_baseline(actuals)
    if predictions.empty:
        summary: dict[str, Any] = build_monitoring_no_predictions_summary(
            version=version,
            model_uri=model_uri,
            run_id=run_id,
            now=now,
        )
        write_summary(summary)
        return summary
    baseline: pd.DataFrame = load_monitoring_baseline(
        spark, table=BASELINE_TABLE, version=version
    )
    evaluation = evaluate_monitoring_run(
        predictions,
        actuals,
        baseline_source,
        baseline,
        lookback_days=LOOKBACK_DAYS,
        policy=AlertPolicy(delta=DELTA, consecutive=CONSECUTIVE),
        model_uri=model_uri,
        run_id=run_id,
        created_at=now,
    )
    write_monitoring_table(
        spark,
        evaluation.table,
        schema=MONITORING_SCHEMA,
        table_name=MONITORING_TABLE,
    )
    table_exists: bool = bool(spark.catalog.tableExists(MONITORING_TABLE))
    if evaluation.table.empty:
        empty: dict[str, Any] = build_monitoring_no_windows_summary(
            version=version,
            model_uri=model_uri,
            run_id=run_id,
            predictions=evaluation.predictions,
            actuals=actuals,
            monitoring_table=table_exists,
        )
        write_summary(empty)
        return empty
    summary = build_monitoring_summary(
        version=version,
        model_uri=model_uri,
        run_id=run_id,
        evaluation=evaluation,
        baseline=baseline,
        monitoring_table=table_exists,
    )
    write_summary(summary)
    return summary


try:
    result: dict[str, Any] = main()
    print(json.dumps(result, indent=2, default=str))
except Exception as exc:
    failure: dict[str, Any] = build_failure_summary(exc)
    write_summary(failure)
    print(json.dumps(failure, indent=2, default=str))
    raise


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
