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
from fabric_forecast.series import build_model_series, filter_for_metrics
from fabric_forecast.train import (
    august_walk_forward,
    build_calibration_frame,
    evaluate_base,
    fit_final,
    fit_selection,
    fit_weekly_lag_candidate,
    has_full_product_window,
    rolling_origin_mase,
    weekly_lag_present,
    window_frame,
)
from fabric_forecast.tune import default_models, selected_configuration

SOURCE_WORKSPACE: str = "ws_dataplatform_dev"
GOLD_LAKEHOUSE: str = "lh_gold"
HOURLY_TABLE: str = f"{SOURCE_WORKSPACE}.{GOLD_LAKEHOUSE}.dbo.gold_demand_hourly"
CONFIG_PATH: str = "/lakehouse/default/Files/_config/forecast.json"
RESULT_DIR: str = "/lakehouse/default/Files/_train_log"
EXPERIMENT: str = "demand_168h"
REGISTERED_MODEL: str = "demand_168h"
MODEL_COLUMNS: list[str] = ["unique_id", "ds", "y"]
SMOKE: bool = False

spark.conf.set("spark.sql.session.timeZone", "UTC")
os.makedirs(RESULT_DIR, exist_ok=True)


def write_summary(payload: dict[str, Any]) -> None:
    """Write the training summary JSON to the analytics lakehouse Files area.

    Args:
        payload: Summary payload.
    """
    with open(f"{RESULT_DIR}/summary.json", "w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, default=str)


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
    mlflow.set_experiment(EXPERIMENT)

    rows: list[dict[str, Any]] = []
    for scheme_name in config.selection.schemes:
        scheme = config.splits[scheme_name]
        train = window_frame(scheme, raw_series, "train")[MODEL_COLUMNS]
        val = filter_for_metrics(window_frame(scheme, raw_series, "val"))[MODEL_COLUMNS]
        auto = fit_selection(train, config, budget)
        selected = selected_configuration(auto)
        for family, fitted in auto.models_.items():
            model_name: str = next(iter(fitted.models_))
            metrics: dict[str, float] = evaluate_base(
                fitted, val, train, model_name=model_name
            )
            rolling: float = rolling_origin_mase(
                fitted,
                train,
                config,
                model_name=model_name,
                n_windows=budget.n_windows,
            )
            weekly: bool = weekly_lag_present({family: selected.get(family, {})})
            row: dict[str, Any] = {
                "scheme": scheme_name,
                "family": family,
                "model": model_name,
                "rolling_mase": rolling,
                "weekly_lag": weekly,
                **metrics,
            }
            rows.append(row)
            with mlflow.start_run(run_name=f"select-{scheme_name}-{family}"):
                mlflow.log_params(
                    {
                        "scheme": scheme_name,
                        "family": family,
                        "model": model_name,
                        "smoke": str(SMOKE),
                        "season_length": config.season_length,
                        "raw_steps": config.raw_steps,
                        "selected_config": json.dumps(
                            selected.get(family, {}), default=str
                        ),
                    }
                )
                mlflow.log_metric("rolling_mase", rolling)
                mlflow.log_metric("weekly_lag", float(weekly))
                mlflow.log_metrics(
                    {
                        key: float(value)
                        for key, value in metrics.items()
                        if isinstance(value, (int, float))
                    }
                )
                mlflow.set_tag("stage", "selection")

    report: pd.DataFrame = pd.DataFrame(rows).sort_values("mase_mean").reset_index(drop=True)
    display(report)
    best: dict[str, Any] = report.iloc[0].to_dict()
    best_scheme_name: str = str(best["scheme"])
    best_family: str = str(best["family"])
    best_scheme = config.splits[best_scheme_name]
    train = window_frame(best_scheme, raw_series, "train")[MODEL_COLUMNS]
    val = filter_for_metrics(window_frame(best_scheme, raw_series, "val"))[MODEL_COLUMNS]
    train_and_val = pd.concat([train, val], ignore_index=True)

    final = fit_final(
        train_and_val,
        config,
        budget,
        models={best_family: default_models()[best_family]},
    )
    champion = final.models_[best_family]
    champion_name: str = next(iter(champion.models_))
    final_selected = selected_configuration(final)
    weekly = weekly_lag_present({best_family: final_selected.get(best_family, {})})
    candidate_used: bool = False
    if not weekly:
        candidate_train = fit_weekly_lag_candidate(
            train, config, champion.models_[champion_name]
        )
        candidate_metrics = evaluate_base(
            candidate_train, val, train, model_name="weekly_lag"
        )
        if candidate_metrics["mase_mean"] <= float(best["mase_mean"]):
            champion = fit_weekly_lag_candidate(
                train_and_val, config, champion.models_[champion_name]
            )
            champion_name = "weekly_lag"
            weekly = True
            candidate_used = True

    model_uri: str = f"models:/{REGISTERED_MODEL}@champion"
    alias_supported: bool = True
    with mlflow.start_run(run_name=f"final-{best_scheme_name}-{best_family}") as run:
        mlflow.log_params(
            {
                "scheme": best_scheme_name,
                "family": best_family,
                "model": champion_name,
                "smoke": str(SMOKE),
                "season_length": config.season_length,
                "raw_steps": config.raw_steps,
                "product_horizon": config.product_horizon,
                "weekly_lag": str(weekly),
                "candidate_used": str(candidate_used),
                "selected_config": json.dumps(
                    final_selected.get(best_family, {}), default=str
                ),
            }
        )
        mlflow.log_metric("val_mase_mean", float(best["mase_mean"]))
        mlflow.log_metric("val_rolling_mase", float(best["rolling_mase"]))
        model_info = mlforecast_flavor.log_model(
            model=champion,
            artifact_path="model",
            registered_model_name=REGISTERED_MODEL,
        )
        client = MlflowClient()
        version = getattr(model_info, "registered_model_version", None)
        if version is None:
            versions = client.search_model_versions(f"name='{REGISTERED_MODEL}'")
            version = max(int(item.version) for item in versions)
        try:
            client.set_registered_model_alias(REGISTERED_MODEL, "champion", version)
        except Exception as alias_error:
            alias_supported = False
            model_uri = f"models:/{REGISTERED_MODEL}/{version}"
            mlflow.set_tag("alias_error", str(alias_error)[:250])
            try:
                client.transition_model_version_stage(
                    REGISTERED_MODEL, version, stage="Production"
                )
                model_uri = f"models:/{REGISTERED_MODEL}/Production"
            except Exception as stage_error:
                mlflow.set_tag("stage_error", str(stage_error)[:250])
        loaded = mlforecast_flavor.load_model(model_uri=model_uri)
        load_check = loaded.predict(171)
        mlflow.log_metric("load_check_rows", float(len(load_check)))
        mlflow.set_tag("model_uri", model_uri)
        mlflow.set_tag("alias_supported", str(alias_supported))
        calibration = build_calibration_frame(
            champion, train_and_val, model_name=champion_name, weeks=8
        )
        spark.createDataFrame(calibration).write.mode("overwrite").option(
            "overwriteSchema", "true"
        ).format("delta").saveAsTable("forecast_calibration")
        mlflow.log_metric("calibration_rows", float(len(calibration)))
        run_id: str = run.info.run_id

    august = filter_for_metrics(window_frame(best_scheme, raw_series, "test"))[MODEL_COLUMNS]
    august_metrics: dict[str, Any]
    if not has_full_product_window(train_and_val, august, config):
        august_metrics = {
            "status": "pending",
            "reason": (
                "August does not yet cover a full 168-hour window; "
                "the replay (D9) is out of scope"
            ),
            "august_rows": len(august),
            "august_max": str(august["ds"].max()) if not august.empty else None,
        }
        with mlflow.start_run(run_name=f"august-{best_scheme_name}-{best_family}"):
            mlflow.set_tag("stage", "august-pending")
            mlflow.set_tag("model_uri", model_uri)
    else:
        walk = august_walk_forward(
            champion, train_and_val, august, config, model_name=champion_name
        )
        august_metrics = {"status": "ok", **walk.metrics}
        with mlflow.start_run(run_name=f"august-{best_scheme_name}-{best_family}"):
            mlflow.log_metrics(walk.metrics)
            mlflow.set_tag("stage", "august-walk-forward")
            mlflow.set_tag("model_uri", model_uri)

    summary: dict[str, Any] = {
        "status": "ok",
        "config": {
            "schemes": list(config.selection.schemes),
            "smoke": SMOKE,
            "raw_steps": config.raw_steps,
            "product_horizon": config.product_horizon,
        },
        "report": report.to_dict(orient="records"),
        "champion": {
            "scheme": best_scheme_name,
            "family": best_family,
            "model": champion_name,
            "weekly_lag": weekly,
            "candidate_used": candidate_used,
            "model_uri": model_uri,
            "alias_supported": alias_supported,
            "run_id": run_id,
            "registered_version": version,
        },
        "august": august_metrics,
        "load_check_rows": len(load_check),
        "calibration_rows": len(calibration),
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }
    write_summary(summary)
    return summary


try:
    result = main()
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
