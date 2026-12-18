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
from datetime import datetime, timedelta, timezone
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

from fabric_forecast.monitoring import (
    AlertPolicy,
    attach_lag7_baseline,
    build_monitoring_table,
    evaluate_windows,
    retrain_decision,
    window_relative_error,
)
from fabric_forecast.series import build_model_series, filter_for_metrics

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
    with open(f"{RESULT_DIR}/summary.json", "w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, default=str)


def read_serving_version() -> tuple[str, str]:
    """Read the serving champion version and model URI from the training summary.

    Returns:
        The registered version (as a string) and the physical model URI; empty
        strings when the summary is missing or has no champion.
    """
    if not os.path.exists(TRAIN_SUMMARY_PATH):
        return "", ""
    with open(TRAIN_SUMMARY_PATH, encoding="utf-8") as handle:
        summary: dict[str, Any] = json.load(handle)
    champion: dict[str, Any] = summary.get("champion", {})
    return str(champion.get("registered_version") or ""), str(
        champion.get("model_uri") or ""
    )


def load_actuals() -> pd.DataFrame:
    """Read the finalized hourly demand and rebuild the model series.

    Returns:
        Rows with ``series``, UTC ``ds`` and ``y``.
    """
    gold: pd.DataFrame = (
        spark.read.table(HOURLY_TABLE)
        .select("service", "pickup_hour", "trips")
        .toPandas()
    )
    series: pd.DataFrame = filter_for_metrics(build_model_series(gold))
    return series.loc[:, ["unique_id", "ds", "y"]].rename(columns={"unique_id": "series"})


def load_predictions() -> pd.DataFrame:
    """Read the hourly reconciled predictions and keep the latest origin per hour.

    Returns:
        Rows with ``series``, UTC ``ds`` and ``y_hat``; empty when the table is
        absent.
    """
    if not spark.catalog.tableExists(PREDICTIONS_TABLE):
        return pd.DataFrame(columns=["series", "ds", "y_hat"])
    frame: pd.DataFrame = (
        spark.read.table(PREDICTIONS_TABLE)
        .where("level = 'hour' AND variant = 'reconciled'")
        .select("series", "target_start_utc", "origin", "y_hat")
        .toPandas()
    )
    if frame.empty:
        return pd.DataFrame(columns=["series", "ds", "y_hat"])
    frame["ds"] = pd.to_datetime(frame["target_start_utc"], utc=True)
    frame["origin"] = pd.to_datetime(frame["origin"], utc=True)
    frame = frame.sort_values(["series", "ds", "origin"]).drop_duplicates(
        ["series", "ds"], keep="last"
    )
    return frame.loc[:, ["series", "ds", "y_hat"]].reset_index(drop=True)


def load_baseline(version: str) -> pd.DataFrame:
    """Read the monitoring baseline of the serving version.

    Args:
        version: Registered version of the serving champion.

    Returns:
        Rows with ``series`` and ``r0``; empty when there is no baseline.
    """
    columns: list[str] = ["series", "r0"]
    if not version or not spark.catalog.tableExists(BASELINE_TABLE):
        return pd.DataFrame(columns=columns)
    frame: pd.DataFrame = spark.read.table(BASELINE_TABLE).toPandas()
    frame = frame.loc[frame["registered_version"].astype(str) == version]
    return frame.loc[:, columns].reset_index(drop=True)


def write_monitoring(table: pd.DataFrame) -> None:
    """Append newly evaluated monitoring windows without rewriting history.

    Existing rows keep their original alert/decision state; only windows not
    yet present are inserted. An empty run still creates ``gold_monitoring``
    with the documented schema so the table exists before the first window.

    Args:
        table: Rows from :func:`build_monitoring_table`.
    """
    if table.empty:
        if not spark.catalog.tableExists(MONITORING_TABLE):
            spark.createDataFrame([], schema=MONITORING_SCHEMA).write.format(
                "delta"
            ).saveAsTable(MONITORING_TABLE)
        return
    frame = spark.createDataFrame(table)
    if not spark.catalog.tableExists(MONITORING_TABLE):
        frame.write.format("delta").saveAsTable(MONITORING_TABLE)
        return
    view: str = f"_gold_monitoring_{uuid.uuid4().hex}"
    frame.createOrReplaceTempView(view)
    spark.sql(
        f"MERGE INTO {MONITORING_TABLE} AS target USING {view} AS source "
        "ON target.series = source.series "
        "AND target.level = source.level "
        "AND target.window_start = source.window_start "
        "WHEN NOT MATCHED THEN INSERT *"
    )


def main() -> dict[str, Any]:
    """Compute the rolling windows, persist them and summarize the alert state.

    Returns:
        The monitoring summary.
    """
    now: datetime = datetime.now(timezone.utc)
    run_id: str = str(uuid.uuid4())
    version, model_uri = read_serving_version()
    actuals: pd.DataFrame = load_actuals()
    if actuals.empty:
        raise ValueError("gold_demand_hourly has no finalized rows")
    baseline_source: pd.DataFrame = attach_lag7_baseline(actuals)
    predictions: pd.DataFrame = load_predictions()
    if predictions.empty:
        summary: dict[str, Any] = {
            "status": "no-predictions",
            "serving_version": version,
            "model_uri": model_uri,
            "run_id": run_id,
            "finished_at": now.isoformat(),
        }
        write_summary(summary)
        return summary
    cutoff: pd.Timestamp = pd.Timestamp(
        predictions["ds"].max() - timedelta(days=LOOKBACK_DAYS)
    )
    predictions = predictions.loc[predictions["ds"] >= cutoff]
    merged: pd.DataFrame = predictions.merge(actuals, on=["series", "ds"], how="inner")
    merged["level"] = "hour"
    merged = merged.merge(
        baseline_source.loc[:, ["series", "ds", "y_lag7"]],
        on=["series", "ds"],
        how="left",
    )
    windows: pd.DataFrame = window_relative_error(merged)
    baseline: pd.DataFrame = load_baseline(version)
    evaluated: pd.DataFrame = evaluate_windows(
        windows, baseline, AlertPolicy(delta=DELTA, consecutive=CONSECUTIVE)
    )
    table: pd.DataFrame = build_monitoring_table(
        evaluated,
        model_uri=model_uri,
        run_id=run_id,
        created_at=now,
    )
    write_monitoring(table)
    table_exists: bool = bool(spark.catalog.tableExists(MONITORING_TABLE))
    if table.empty:
        empty: dict[str, Any] = {
            "status": "no-windows",
            "reason": "predictions and actuals do not overlap",
            "serving_version": version,
            "model_uri": model_uri,
            "run_id": run_id,
            "predictions_min": pd.Timestamp(predictions["ds"].min()).isoformat(),
            "predictions_max": pd.Timestamp(predictions["ds"].max()).isoformat(),
            "actuals_max": pd.Timestamp(actuals["ds"].max()).isoformat(),
            "monitoring_table": table_exists,
            "windows_written": 0,
            "finished_at": now.isoformat(),
        }
        write_summary(empty)
        return empty
    decision: dict[str, object] = retrain_decision(evaluated)
    latest_evaluated: pd.DataFrame = (
        evaluated.assign(_order=pd.to_datetime(evaluated["window_start"]))
        .sort_values(["series", "_order"])
        .groupby("series", sort=False)
        .tail(1)
    )
    summary = {
        "status": "ok" if not baseline.empty else "baseline-missing",
        "serving_version": version,
        "model_uri": model_uri,
        "run_id": run_id,
        "windows": len(evaluated),
        "windows_written": len(table),
        "monitoring_table": table_exists,
        "alerts": int(latest_evaluated["alert"].sum()) if not latest_evaluated.empty else 0,
        "dq_alerts": (
            int(latest_evaluated["dq_alert"].sum()) if not latest_evaluated.empty else 0
        ),
        "retrain_requested": bool(decision["requested"]),
        "retrain_context": decision,
        "latest_window": (
            None if evaluated.empty else pd.Timestamp(evaluated["window_start"].max()).isoformat()
        ),
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }
    write_summary(summary)
    return summary


try:
    result: dict[str, Any] = main()
    print(json.dumps(result, indent=2, default=str))
except Exception as exc:
    failure: dict[str, Any] = {
        "status": "failed",
        "error": str(exc),
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }
    write_summary(failure)
    print(json.dumps(failure, indent=2, default=str))
    raise


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
