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
import json
import os
from datetime import datetime, timezone
from typing import Any

import mlflow
import pandas as pd
from mlflow import MlflowClient
from mlforecast import flavor as mlforecast_flavor

from fabric_forecast.config import ForecastConfig, load_forecast_config
from fabric_forecast.monitoring import attach_lag7_baseline
from fabric_forecast.orchestration import (
    apply_promotion_guard,
    build_baseline_rows,
    build_failure_summary,
    build_interval_calibration,
    build_training_summary,
    evaluate_august_holdout,
    fit_champion,
    load_summary_json,
    persist_interval_artifacts,
    register_champion,
    run_selection,
    write_baseline_table,
    write_summary_json,
)
from fabric_forecast.reconcile import cross_sectional_frame
from fabric_forecast.series import (
    assert_missing_hours,
    build_model_series,
    filter_for_metrics,
)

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


def write_summary(payload: dict[str, Any]) -> None:
    """Write the training summary JSON to the analytics lakehouse Files area.

    Args:
        payload: Summary payload.
    """
    write_summary_json(f"{RESULT_DIR}/summary.json", payload)


def read_previous_summary() -> dict[str, Any]:
    """Read the previous training summary.

    Returns:
        The parsed summary, or an empty mapping when it does not exist.
    """
    return load_summary_json(f"{RESULT_DIR}/summary.json")


def main() -> dict[str, Any]:
    """Run selection, the final refit, the registry step and the August test.

    Returns:
        The run summary.
    """
    config: ForecastConfig = load_forecast_config(CONFIG_PATH)
    budget = config.tuning["smoke" if SMOKE else "full"]
    gold: pd.DataFrame = (
        spark.read.table(HOURLY_TABLE)
        .select("service", "pickup_hour", "trips")
        .toPandas()
    )
    raw_series: pd.DataFrame = build_model_series(gold)
    missing_counts: dict[str, int] = assert_missing_hours(
        raw_series, max_missing_hours=config.max_missing_hours
    )
    print(f"missing hours by series: {missing_counts}")
    history: pd.DataFrame = filter_for_metrics(raw_series)
    history = cross_sectional_frame(
        history.loc[:, ["unique_id", "ds", "y"]], value_cols=("y",)
    ).rename(columns={"unique_id": "series"})
    baseline_source: pd.DataFrame = attach_lag7_baseline(history)
    selection = run_selection(
        config,
        raw_series,
        budget,
        logger=mlflow,
        experiment=EXPERIMENT,
        smoke=SMOKE,
    )
    display(selection.report)
    best: dict[str, Any] = selection.best
    best_scheme_name: str = selection.best_scheme_name
    best_family: str = selection.best_family
    best_reconciliation: str = selection.best_reconciliation
    best_selected: dict[str, Any] = selection.best_selected
    fitted = fit_champion(
        raw_series,
        config,
        budget,
        best=best,
        best_selected=best_selected,
    )
    champion = fitted.champion
    champion_name: str = fitted.champion_name
    weekly: bool = fitted.weekly
    candidate_used: bool = fitted.candidate_used
    train_and_val: pd.DataFrame = fitted.train_and_val
    client = MlflowClient()
    registration = register_champion(
        champion,
        train_and_val,
        config,
        champion_name=champion_name,
        best=best,
        best_scheme_name=best_scheme_name,
        best_family=best_family,
        best_reconciliation=best_reconciliation,
        best_selected=best_selected,
        weekly=weekly,
        candidate_used=candidate_used,
        smoke=SMOKE,
        logger=mlflow,
        flavor=mlforecast_flavor,
        client=client,
        registered_model=REGISTERED_MODEL,
    )
    version = registration.version
    candidate_uri: str = registration.candidate_uri
    calibration: pd.DataFrame = registration.calibration
    load_check_rows: int = registration.load_check_rows
    run_id: str = registration.run_id
    baseline = build_baseline_rows(
        raw_series,
        baseline_source,
        config,
        scheme_name=best_scheme_name,
        val_predictions=selection.val_predictions[(best_scheme_name, best_family)],
        reconciliation=best_reconciliation,
        version=version,
        candidate_uri=candidate_uri,
        run_id=run_id,
    )
    baseline_rows: pd.DataFrame = baseline.baseline_rows
    write_baseline_table(spark, baseline_rows, table=BASELINE_TABLE)
    previous_summary: dict[str, Any] = read_previous_summary()
    serving_block: dict[str, Any] = dict(previous_summary.get("champion") or {})
    holdout = evaluate_august_holdout(
        raw_series,
        train_and_val,
        baseline_source,
        config,
        champion,
        champion_name=champion_name,
        scheme_name=best_scheme_name,
        best_scheme_name=best_scheme_name,
        best_family=best_family,
        candidate_uri=candidate_uri,
        serving_block=serving_block,
        version=version,
        logger=mlflow,
        client=client,
        flavor=mlforecast_flavor,
        registered_model=REGISTERED_MODEL,
    )
    interval = build_interval_calibration(
        champion,
        train_and_val,
        config,
        model_name=champion_name,
        model_version=str(version),
        run_id=run_id,
        smoke=SMOKE,
    )
    if interval.gates is not None:
        print(f"interval calibration gates: {json.dumps(interval.gates, default=str)}")
    now: datetime = datetime.now(timezone.utc)
    candidate_block: dict[str, Any] = {
        "scheme": best_scheme_name,
        "family": best_family,
        "reconciliation": best_reconciliation,
        "selected_configuration": best_selected,
        "final_refit_source": "selected_configuration",
        "model": champion_name,
        "weekly_lag": weekly,
        "candidate_used": candidate_used,
        "model_uri": candidate_uri,
        "registered_version": version,
        "run_id": run_id,
        "val_r": baseline.candidate_r,
    }
    promotion = apply_promotion_guard(
        previous_summary=previous_summary,
        candidate_block=candidate_block,
        candidate_uri=candidate_uri,
        challenger_r=holdout.challenger_r,
        champion_r=holdout.champion_r,
        dm_pvalue=holdout.dm_pvalue,
        interval_gates=interval.gates,
        version=version,
        smoke=SMOKE,
        holdout_available=holdout.holdout_available,
        now=now,
        client=client,
        registered_model=REGISTERED_MODEL,
        alias_name=CHAMPION_ALIAS,
    )
    artifacts = persist_interval_artifacts(
        spark,
        calibration=calibration,
        calibration_table=CALIBRATION_TABLE,
        promoted=promotion.decision.action == "promote",
        interval=interval,
        model_version=str(version),
        result_dir=RESULT_DIR,
        residuals_table=INTERVAL_RESIDUALS_TABLE,
    )
    summary: dict[str, Any] = build_training_summary(
        config=config,
        smoke=SMOKE,
        best=best,
        selected_configuration=best_selected,
        best_reconciliation=best_reconciliation,
        report=selection.report,
        champion_block=promotion.champion_block,
        candidate_block=candidate_block,
        champion_prev=promotion.champion_prev,
        promotion=promotion.promotion,
        august_metrics=holdout.august_metrics,
        load_check_rows=load_check_rows,
        missing_counts=missing_counts,
        calibration_rows=len(calibration),
        calibration_written=artifacts.calibration_written,
        baseline_rows=len(baseline_rows),
        interval=interval,
        artifacts=artifacts,
        finished_at=datetime.now(timezone.utc),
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
