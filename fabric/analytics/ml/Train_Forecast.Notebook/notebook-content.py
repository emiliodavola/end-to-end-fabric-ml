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
    bootstrap_promotion_guard,
    calibration_r0,
    diebold_mariano,
    promotion_decision,
    window_loss_series,
    window_mean_absolute_error,
    window_relative_error,
)
from fabric_forecast.reconcile import cross_sectional_frame
from fabric_forecast.select import evaluate_reconciliation_levels, selection_ranking
from fabric_forecast.series import (
    assert_missing_hours,
    build_model_series,
    filter_for_metrics,
    impute_missing_hours,
)
from fabric_forecast.train import (
    august_walk_forward,
    build_calibration_frame,
    build_interval_report,
    build_interval_residuals,
    evaluate_base,
    evaluate_interval_gates,
    fit_final,
    fit_selection,
    fit_weekly_lag_candidate,
    has_full_product_window,
    predict_window,
    promotion_with_interval_gates,
    reconcile_validation_predictions,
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


def production_model_exists(client: MlflowClient) -> bool:
    """Return whether a Production model version exists, failing closed on errors.

    Args:
        client: MLflow client.

    Returns:
        ``True`` when a Production version is found or the registry cannot be queried.
    """
    try:
        versions = client.get_latest_versions(REGISTERED_MODEL, stages=["Production"])
        return len(versions) > 0
    except Exception:
        try:
            versions = client.search_model_versions(f"name='{REGISTERED_MODEL}'")
            return any(
                str(getattr(item, "current_stage", "")).lower() == "production"
                for item in versions
            )
        except Exception:
            return True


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
    missing_counts: dict[str, int] = assert_missing_hours(
        raw_series, max_missing_hours=config.max_missing_hours
    )
    print(f"missing hours by series: {missing_counts}")
    history: pd.DataFrame = filter_for_metrics(raw_series)
    history = cross_sectional_frame(
        history.loc[:, ["unique_id", "ds", "y"]], value_cols=("y",)
    ).rename(columns={"unique_id": "series"})
    baseline_source: pd.DataFrame = attach_lag7_baseline(history)
    val_predictions: dict[tuple[str, str], pd.DataFrame] = {}
    selected_configs: dict[tuple[str, str], dict[str, Any]] = {}
    mlflow.set_experiment(EXPERIMENT)

    rows: list[dict[str, Any]] = []
    for scheme_name in config.selection.schemes:
        scheme = config.splits[scheme_name]
        train_raw = window_frame(scheme, raw_series, "train")
        train = impute_missing_hours(train_raw)[MODEL_COLUMNS]
        train_metric = filter_for_metrics(train_raw)[MODEL_COLUMNS]
        val = filter_for_metrics(window_frame(scheme, raw_series, "val"))[MODEL_COLUMNS]
        auto = fit_selection(train, config, budget)
        selected = selected_configuration(auto)
        for family, fitted in auto.models_.items():
            model_name: str = next(iter(fitted.models_))
            metrics: dict[str, float] = evaluate_base(
                fitted, val, train_metric, model_name=model_name
            )
            base_predictions = predict_window(fitted, val, model_name=model_name)
            val_predictions[(scheme_name, family)] = base_predictions
            selected_configs[(scheme_name, family)] = dict(selected.get(family, {}))
            weekly: bool = weekly_lag_present({family: selected.get(family, {})})
            for reconciliation in config.selection.reconciliation:
                reconciled = reconcile_validation_predictions(
                    base_predictions, method=reconciliation
                )
                level_metrics: dict[str, float] = evaluate_reconciliation_levels(
                    val[["unique_id", "ds", "y"]],
                    reconciled,
                    train_metric,
                    levels=config.selection.levels,
                    primary_metric=config.selection.primary_metric,
                )
                row: dict[str, Any] = {
                    "scheme": scheme_name,
                    "family": family,
                    "reconciliation": reconciliation,
                    "model": model_name,
                    "weekly_lag": weekly,
                    **metrics,
                    **level_metrics,
                }
                rows.append(row)
                with mlflow.start_run(
                    run_name=f"select-{scheme_name}-{family}-{reconciliation}"
                ):
                    mlflow.log_params(
                        {
                            "scheme": scheme_name,
                            "family": family,
                            "reconciliation": reconciliation,
                            "model": model_name,
                            "smoke": str(SMOKE),
                            "season_length": config.season_length,
                            "raw_steps": config.raw_steps,
                            "selected_config": json.dumps(
                                selected.get(family, {}), default=str
                            ),
                        }
                    )
                    mlflow.log_metric("weekly_lag", float(weekly))
                    mlflow.log_metrics(
                        {
                            key: float(value)
                            for key, value in {**metrics, **level_metrics}.items()
                            if isinstance(value, (int, float))
                        }
                    )
                    mlflow.set_tag("stage", "selection")

    report: pd.DataFrame = selection_ranking(
        pd.DataFrame(rows),
        primary_metric=config.selection.primary_metric,
        levels=config.selection.levels,
    )
    display(report)
    best: dict[str, Any] = report.iloc[0].to_dict()
    best_scheme_name: str = str(best["scheme"])
    best_family: str = str(best["family"])
    best_reconciliation: str = str(best["reconciliation"])
    best_selected: dict[str, Any] = selected_configs[(best_scheme_name, best_family)]
    best_scheme = config.splits[best_scheme_name]
    train_raw = window_frame(best_scheme, raw_series, "train")
    val_raw = window_frame(best_scheme, raw_series, "val")
    train = filter_for_metrics(train_raw)[MODEL_COLUMNS]
    val = filter_for_metrics(val_raw)[MODEL_COLUMNS]
    train_fit = impute_missing_hours(train_raw)[MODEL_COLUMNS]
    val_fit = impute_missing_hours(val_raw)[MODEL_COLUMNS]
    train_and_val = pd.concat([train_fit, val_fit], ignore_index=True)

    final = fit_final(
        train_and_val,
        config,
        budget,
        family=best_family,
        selected=best_selected,
        models=default_models(),
    )
    champion = final
    champion_name: str = next(iter(champion.models_))
    final_selected: dict[str, dict[str, Any]] = {best_family: best_selected}
    weekly = weekly_lag_present({best_family: final_selected.get(best_family, {})})
    candidate_used: bool = False
    if not weekly:
        candidate_train = fit_weekly_lag_candidate(
            train_fit, config, champion.models_[champion_name]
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
                "reconciliation": best_reconciliation,
                "final_refit_source": "selected_configuration",
                "selected_config": json.dumps(
                    final_selected.get(best_family, {}), default=str
                ),
            }
        )
        mlflow.set_tag("reconciliation", best_reconciliation)
        mlflow.set_tag("final_refit_source", "selected_configuration")
        mlflow.log_metric("val_mase_mean", float(best["mase_mean"]))
        mlflow.log_metric("selection_score", float(best["selection_score"]))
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
        tag_version(client, version, "reconciliation", best_reconciliation)
        tag_version(client, version, "final_refit_source", "selected_configuration")
        loaded = mlforecast_flavor.load_model(model_uri=candidate_uri)
        load_check = loaded.predict(config.raw_steps)
        mlflow.log_metric("load_check_rows", float(len(load_check)))
        mlflow.set_tag("candidate_uri", candidate_uri)
        calibration = build_calibration_frame(
            champion, train_and_val, model_name=champion_name, weeks=8
        )
        mlflow.log_metric("calibration_rows", float(len(calibration)))
        run_id: str = run.info.run_id

    best_val = filter_for_metrics(window_frame(best_scheme, raw_series, "val"))
    best_val_predictions = reconcile_validation_predictions(
        val_predictions[(best_scheme_name, best_family)], method=best_reconciliation
    )
    val_windows = monitoring_windows(best_val_predictions, best_val, baseline_source)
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

    august_full = impute_missing_hours(window_frame(best_scheme, raw_series, "test"))
    august = august_full[MODEL_COLUMNS]
    august_actuals = filter_for_metrics(august_full)[MODEL_COLUMNS]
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
            challenger_walk.predictions, august_actuals, baseline_source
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
                    serving_walk.predictions, august_actuals, baseline_source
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

    interval_method: str = config.interval_calibration.method
    candidate_interval_residuals: pd.DataFrame | None = None
    candidate_interval_report: pd.DataFrame | None = None
    interval_gates: dict[str, Any] | None = None
    if interval_method != "legacy":
        calibration_settings = config.interval_calibration
        backtest_origins: int = 8 if SMOKE else calibration_settings.origins
        candidate_interval_residuals = build_interval_residuals(
            champion,
            train_and_val,
            config,
            model_name=champion_name,
            model_version=str(version),
            interval_method=interval_method,
            origins=backtest_origins,
            refit_weeks=calibration_settings.refit_weeks,
            run_id=run_id,
        )
        candidate_interval_report = build_interval_report(candidate_interval_residuals, config)
        interval_gates = evaluate_interval_gates(candidate_interval_report)
        print(f"interval calibration gates: {json.dumps(interval_gates, default=str)}")

    now: datetime = datetime.now(timezone.utc)
    bootstrap_decision: PromotionDecision | None = bootstrap_promotion_guard(
        smoke=SMOKE,
        serving_uri=str(serving_block.get("model_uri") or ""),
        holdout_available=holdout_available,
        production_exists=production_model_exists(client),
    )
    if bootstrap_decision is not None:
        decision: PromotionDecision = bootstrap_decision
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
    decision = promotion_with_interval_gates(decision, interval_gates)

    serving_uri = str(serving_block.get("model_uri") or "")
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

    interval_residuals_written: bool = False
    interval_residual_rows: int = 0
    interval_report_rows: int = 0
    interval_calibration_version: str | None = None
    interval_gates_passed: bool = True
    if interval_method != "legacy":
        if candidate_interval_residuals is None or candidate_interval_report is None:
            raise ValueError("the interval calibration report was not computed")
        interval_residual_rows = len(candidate_interval_residuals)
        interval_report_rows = len(candidate_interval_report)
        interval_calibration_version = str(version)
        interval_gates_passed = bool(
            interval_gates is not None and interval_gates.get("passed", False)
        )
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
        spark.createDataFrame(candidate_interval_residuals).write.mode("overwrite").partitionBy(
            "model_version", "interval_method"
        ).format("delta").saveAsTable("forecast_interval_residuals")
        interval_residuals_written = True
        report_payload: dict[str, Any] = {
            "gates": interval_gates,
            "rows": candidate_interval_report.to_dict(orient="records"),
        }
        with open(f"{RESULT_DIR}/interval_report.json", "w", encoding="utf-8") as handle:
            json.dump(report_payload, handle, indent=2, default=str)

    summary: dict[str, Any] = {
        "status": "ok",
        "config": {
            "schemes": list(config.selection.schemes),
            "smoke": SMOKE,
            "raw_steps": config.raw_steps,
            "product_horizon": config.product_horizon,
            "primary_metric": config.selection.primary_metric,
            "levels": list(config.selection.levels),
            "reconciliation": list(config.selection.reconciliation),
        },
        "selection_score": float(best["selection_score"]),
        "selected_configuration": best_selected,
        "final_refit_source": "selected_configuration",
        "reconciliation": best_reconciliation,
        "report": report.to_dict(orient="records"),
        "champion": champion_block,
        "candidate": candidate_block,
        "champion_prev": champion_prev,
        "promotion": promotion,
        "august": august_metrics,
        "load_check_rows": len(load_check),
        "missing_hours": missing_counts,
        "calibration_rows": len(calibration),
        "calibration_written": calibration_written,
        "baseline_rows": len(baseline_rows),
        "interval_method": interval_method,
        "interval_gates": interval_gates,
        "interval_gates_passed": interval_gates_passed,
        "interval_residuals_written": interval_residuals_written,
        "interval_residual_rows": interval_residual_rows,
        "interval_report_rows": interval_report_rows,
        "interval_calibration_version": interval_calibration_version,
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
