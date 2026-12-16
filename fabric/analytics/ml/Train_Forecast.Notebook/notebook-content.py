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
import uuid
from datetime import datetime, timezone
from typing import Any

import mlflow
import pandas as pd
from mlflow import MlflowClient
from mlforecast import flavor as mlforecast_flavor

from fabric_forecast.config import ForecastConfig, load_forecast_config
from fabric_forecast.monitoring import (
    PromotionDecision,
    PromotionPolicy,
    aggregate_r_k,
    attach_lag7_baseline,
    calibration_r0,
    diebold_mariano,
    promotion_decision,
    window_loss_series,
    window_mean_absolute_error,
    window_relative_error,
)
from fabric_forecast.reconcile import cross_sectional_frame
from fabric_forecast.series import build_model_series, filter_for_metrics
from fabric_forecast.train import (
    august_walk_forward,
    build_calibration_frame,
    build_interval_report,
    build_interval_residuals,
    evaluate_base,
    fit_final,
    fit_selection,
    fit_weekly_lag_candidate,
    has_full_product_window,
    predict_window,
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
EXPERIMENT: str = "demand"
REGISTERED_MODEL: str = "demand"
BASELINE_TABLE: str = "forecast_monitoring_baseline"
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


def read_previous_summary() -> dict[str, Any]:
    """Read the previous training summary.

    Returns:
        The parsed summary, or an empty mapping when it does not exist.
    """
    path: str = f"{RESULT_DIR}/summary.json"
    if not os.path.exists(path):
        return {}
    with open(path, encoding="utf-8") as handle:
        return json.load(handle)


def monitoring_windows(
    predictions: pd.DataFrame,
    actuals: pd.DataFrame,
    baseline_source: pd.DataFrame,
) -> pd.DataFrame:
    """Build hourly ``R_k`` windows for a prediction frame and its realized actuals.

    Args:
        predictions: Rows with ``unique_id``, ``ds`` and ``y_hat``.
        actuals: Rows with ``unique_id``, ``ds`` and ``y``.
        baseline_source: Full history with ``series``, ``ds`` and ``y_lag7``.

    Returns:
        Per-series windows from :func:`window_relative_error`.
    """
    columns: list[str] = ["unique_id", "ds", "y_hat"]
    merged: pd.DataFrame = predictions.loc[:, columns].merge(
        actuals.loc[:, ["unique_id", "ds", "y"]], on=["unique_id", "ds"], how="inner"
    )
    merged = cross_sectional_frame(merged, value_cols=("y", "y_hat"))
    merged = merged.rename(columns={"unique_id": "series"})
    merged["level"] = "hour"
    merged = merged.merge(
        baseline_source.loc[:, ["series", "ds", "y_lag7"]],
        on=["series", "ds"],
        how="left",
    )
    return window_relative_error(merged)


def set_stage(client: MlflowClient, version: int | str, stage: str) -> bool:
    """Move a registered version to a stage.

    Args:
        client: MLflow client.
        version: Registered model version.
        stage: Target stage.

    Returns:
        ``True`` when the registry accepted the transition.
    """
    try:
        client.transition_model_version_stage(
            REGISTERED_MODEL,
            version,
            stage=stage,
            archive_existing_versions=(stage == "Production"),
        )
        return True
    except Exception:
        return False


def tag_version(client: MlflowClient, version: int | str, key: str, value: str) -> None:
    """Attach a diagnostic tag to a model version, ignoring registry failures.

    Args:
        client: MLflow client.
        version: Registered model version.
        key: Tag name.
        value: Tag value.
    """
    try:
        client.set_model_version_tag(REGISTERED_MODEL, version, key, value[:250])
    except Exception:
        return


def write_baseline(rows: pd.DataFrame) -> None:
    """Upsert the monitoring baseline by version, series and level.

    Args:
        rows: Baseline rows with ``series``, ``r0``, ``level`` and
            ``registered_version``.
    """
    frame = spark.createDataFrame(rows)
    if not spark.catalog.tableExists(BASELINE_TABLE):
        frame.write.format("delta").saveAsTable(BASELINE_TABLE)
        return
    view: str = f"_forecast_baseline_{uuid.uuid4().hex}"
    frame.createOrReplaceTempView(view)
    spark.sql(
        f"MERGE INTO {BASELINE_TABLE} AS target USING {view} AS source "
        "ON target.registered_version = source.registered_version "
        "AND target.series = source.series "
        "AND target.level = source.level "
        "WHEN MATCHED THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *"
    )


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
    history: pd.DataFrame = filter_for_metrics(raw_series)
    history = cross_sectional_frame(
        history.loc[:, ["unique_id", "ds", "y"]], value_cols=("y",)
    ).rename(columns={"unique_id": "series"})
    baseline_source: pd.DataFrame = attach_lag7_baseline(history)
    val_predictions: dict[tuple[str, str], pd.DataFrame] = {}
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
            val_predictions[(scheme_name, family)] = predict_window(
                fitted, val, model_name=model_name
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

    alias_supported: bool = False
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
        candidate_uri: str = f"models:/{REGISTERED_MODEL}/{version}"
        loaded = mlforecast_flavor.load_model(model_uri=candidate_uri)
        load_check = loaded.predict(171)
        mlflow.log_metric("load_check_rows", float(len(load_check)))
        mlflow.set_tag("candidate_uri", candidate_uri)
        calibration = build_calibration_frame(
            champion, train_and_val, model_name=champion_name, weeks=8
        )
        mlflow.log_metric("calibration_rows", float(len(calibration)))
        run_id: str = run.info.run_id

    best_val = filter_for_metrics(window_frame(best_scheme, raw_series, "val"))
    val_windows = monitoring_windows(
        val_predictions[(best_scheme_name, best_family)], best_val, baseline_source
    )
    baseline: pd.DataFrame = calibration_r0(val_windows)
    candidate_r: float = aggregate_r_k(val_windows)
    baseline_rows: pd.DataFrame = baseline.assign(
        level="hour",
        registered_version=str(version),
        model_uri=candidate_uri,
        run_id=run_id,
        created_at=pd.Timestamp.now(tz="UTC"),
    )
    if baseline_rows.empty:
        raise ValueError("the validation windows produced no monitoring baseline")
    write_baseline(baseline_rows)

    previous_summary: dict[str, Any] = read_previous_summary()
    serving_block: dict[str, Any] = previous_summary.get("champion", {})
    previous_promotion: dict[str, Any] = previous_summary.get("promotion", {})
    last_promoted_at: datetime | None = None
    if previous_promotion.get("promoted_at"):
        last_promoted_at = datetime.fromisoformat(str(previous_promotion["promoted_at"]))

    august = filter_for_metrics(window_frame(best_scheme, raw_series, "test"))[MODEL_COLUMNS]
    holdout_available: bool = has_full_product_window(train_and_val, august, config)
    challenger_r: float | None = None
    champion_r: float | None = None
    dm_pvalue: float | None = None
    august_metrics: dict[str, Any]
    if not holdout_available:
        august_metrics = {
            "status": "pending",
            "reason": (
                "August does not yet cover a full 672-hour window; "
                "the replay (D9) is out of scope"
            ),
            "august_rows": len(august),
            "august_max": str(august["ds"].max()) if not august.empty else None,
        }
        with mlflow.start_run(run_name=f"august-{best_scheme_name}-{best_family}"):
            mlflow.set_tag("stage", "august-pending")
            mlflow.set_tag("model_uri", candidate_uri)
    else:
        challenger_walk = august_walk_forward(
            champion, train_and_val, august, config, model_name=champion_name
        )
        challenger_rows = monitoring_windows(
            challenger_walk.predictions, august, baseline_source
        )
        challenger_r = aggregate_r_k(challenger_rows)
        serving_uri: str = str(serving_block.get("model_uri") or "")
        if serving_uri and serving_uri != candidate_uri:
            try:
                serving_model = mlforecast_flavor.load_model(model_uri=serving_uri)
                serving_name: str = next(iter(serving_model.models_))
                serving_walk = august_walk_forward(
                    serving_model, train_and_val, august, config, model_name=serving_name
                )
                champion_rows = monitoring_windows(
                    serving_walk.predictions, august, baseline_source
                )
                champion_r = aggregate_r_k(champion_rows)
                challenger_losses: pd.Series = window_loss_series(
                    window_mean_absolute_error(challenger_rows)
                )
                champion_losses: pd.Series = window_loss_series(
                    window_mean_absolute_error(champion_rows)
                )
                common = challenger_losses.index.intersection(champion_losses.index)
                if len(common) >= 2:
                    dm_pvalue = diebold_mariano(
                        challenger_losses.loc[common].tolist(),
                        champion_losses.loc[common].tolist(),
                    )
            except Exception as guard_error:
                tag_version(
                    client, version, "champion_guard_error", str(guard_error)
                )
        august_metrics = {"status": "ok", **challenger_walk.metrics}
        with mlflow.start_run(run_name=f"august-{best_scheme_name}-{best_family}"):
            mlflow.log_metrics(challenger_walk.metrics)
            mlflow.set_tag("stage", "august-walk-forward")
            mlflow.set_tag("model_uri", candidate_uri)

    now: datetime = datetime.now(timezone.utc)
    if not SMOKE and not serving_block.get("model_uri") and holdout_available:
        decision: PromotionDecision = PromotionDecision("promote", "bootstrap")
    else:
        decision = promotion_decision(
            challenger_r,
            champion_r,
            policy=PromotionPolicy(),
            dm_pvalue=dm_pvalue,
            now=now,
            last_promoted_at=last_promoted_at,
            smoke=SMOKE,
            holdout_available=holdout_available,
        )

    serving_uri = str(serving_block.get("model_uri") or "")
    candidate_block: dict[str, Any] = {
        "scheme": best_scheme_name,
        "family": best_family,
        "model": champion_name,
        "weekly_lag": weekly,
        "candidate_used": candidate_used,
        "model_uri": candidate_uri,
        "registered_version": version,
        "run_id": run_id,
        "val_r": candidate_r,
    }
    promotion: dict[str, Any] = {
        "action": decision.action,
        "reason": decision.reason,
        "challenger_r": challenger_r,
        "champion_r": champion_r,
        "dm_pvalue": dm_pvalue,
        "decided_at": now.isoformat(),
        "promoted_at": previous_promotion.get("promoted_at"),
    }
    champion_prev: dict[str, Any] | None = previous_summary.get("champion") or None
    if decision.action == "promote":
        try:
            client.set_registered_model_alias(REGISTERED_MODEL, "champion", version)
            alias_supported = True
            serving_uri = f"models:/{REGISTERED_MODEL}@champion"
        except Exception as alias_error:
            tag_version(client, version, "alias_error", str(alias_error))
            if set_stage(client, version, "Production"):
                serving_uri = f"models:/{REGISTERED_MODEL}/Production"
            else:
                serving_uri = candidate_uri
        if champion_prev and champion_prev.get("registered_version") not in (None, version):
            previous_version = champion_prev["registered_version"]
            champion_prev = {
                **champion_prev,
                "model_uri": f"models:/{REGISTERED_MODEL}/{previous_version}",
                "stage": "Archived",
            }
            set_stage(client, previous_version, "Archived")
        promotion["promoted_at"] = now.isoformat()
    else:
        set_stage(client, version, "Staging")

    calibration_written: bool = False
    if decision.action == "promote":
        spark.createDataFrame(calibration).write.mode("overwrite").option(
            "overwriteSchema", "true"
        ).format("delta").saveAsTable("forecast_calibration")
        calibration_written = True

    champion_block: dict[str, Any] = dict(serving_block)
    if decision.action == "promote" or not serving_block:
        champion_block = {
            **candidate_block,
            "model_uri": serving_uri,
            "alias_supported": alias_supported,
        }

    interval_method: str = config.interval_calibration.method
    interval_residuals_written: bool = False
    interval_residual_rows: int = 0
    interval_report_rows: int = 0
    interval_calibration_version: str | None = None
    if interval_method != "legacy":
        calibration_settings = config.interval_calibration
        serving_version: str = str(champion_block.get("registered_version") or version)
        serving_uri_for_intervals: str = str(
            champion_block.get("model_uri") or candidate_uri
        )
        if str(version) == serving_version:
            backtest_model = champion
            backtest_model_name: str = champion_name
        else:
            backtest_model = mlforecast_flavor.load_model(
                model_uri=serving_uri_for_intervals
            )
            backtest_model_name = next(iter(backtest_model.models_))
        backtest_origins: int = 8 if SMOKE else calibration_settings.origins
        residuals: pd.DataFrame = build_interval_residuals(
            backtest_model,
            train_and_val,
            config,
            model_name=backtest_model_name,
            model_version=serving_version,
            interval_method=interval_method,
            origins=backtest_origins,
            refit_weeks=calibration_settings.refit_weeks,
            run_id=run_id,
        )
        interval_report: pd.DataFrame = build_interval_report(residuals, config)
        interval_residual_rows = len(residuals)
        interval_report_rows = len(interval_report)
        interval_calibration_version = serving_version
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
        spark.createDataFrame(residuals).write.mode("overwrite").partitionBy(
            "model_version", "interval_method"
        ).format("delta").saveAsTable("forecast_interval_residuals")
        interval_residuals_written = True
        with open(f"{RESULT_DIR}/interval_report.json", "w", encoding="utf-8") as handle:
            json.dump(interval_report.to_dict(orient="records"), handle, indent=2, default=str)

    summary: dict[str, Any] = {
        "status": "ok",
        "config": {
            "schemes": list(config.selection.schemes),
            "smoke": SMOKE,
            "raw_steps": config.raw_steps,
            "product_horizon": config.product_horizon,
        },
        "report": report.to_dict(orient="records"),
        "champion": champion_block,
        "candidate": candidate_block,
        "champion_prev": champion_prev,
        "promotion": promotion,
        "august": august_metrics,
        "load_check_rows": len(load_check),
        "calibration_rows": len(calibration),
        "calibration_written": calibration_written,
        "baseline_rows": len(baseline_rows),
        "interval_method": interval_method,
        "interval_residuals_written": interval_residuals_written,
        "interval_residual_rows": interval_residual_rows,
        "interval_report_rows": interval_report_rows,
        "interval_calibration_version": interval_calibration_version,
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
