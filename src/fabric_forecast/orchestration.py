"""Orchestration phases for the training, serving and monitoring notebooks.

The notebooks own Fabric I/O (Spark sessions, MLflow modules and the lakehouse
paths); this module owns the deterministic orchestration around them:

- Spark predicate/column pushdown for the hourly serving and monitoring reads.
- Selection, champion refit, registration, August holdout evaluation, guarded
  promotion and baseline writing for ``Train_Forecast``.
- Serving configuration/residual/calibration wiring and summary builders.
- Monitoring input loading, window evaluation and summary builders.

Spark and MLflow touch the module only through the narrow protocols declared
here, so the full orchestration can be tested offline with fake adapters.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable, Mapping, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

import pandas as pd

from fabric_forecast.atomic_io import atomic_write_json, load_json_object
from fabric_forecast.config import ForecastConfig, SplitScheme, TuningBudget, load_forecast_config
from fabric_forecast.monitoring import (
    AlertPolicy,
    PromotionDecision,
    PromotionPolicy,
    aggregate_r_k,
    attach_lag7_baseline,
    bootstrap_promotion_guard,
    build_monitoring_table,
    calibration_r0,
    diebold_mariano,
    evaluate_windows,
    promotion_decision,
    retrain_decision,
    window_loss_series,
    window_mean_absolute_error,
    window_relative_error,
)
from fabric_forecast.reconcile import SERVICES, cross_sectional_frame
from fabric_forecast.schema import NEW_YORK_TIMEZONE
from fabric_forecast.select import evaluate_reconciliation_levels, selection_ranking
from fabric_forecast.series import (
    OBSERVATION_FLAG_COLUMNS,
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
from fabric_forecast.tune import selected_configuration
from fabric_forecast.validation import (
    validate_interval_method,
    validate_model_uri,
    validate_reconciliation,
    validate_table_name,
)
from fabric_forecast.watermark import Watermark

TRAIN_MODEL_COLUMNS: list[str] = ["unique_id", "ds", "y"]


def _training_observation_columns(frame: pd.DataFrame) -> list[str]:
    """Return model columns plus the DST/missing flags present in ``frame``.

    Args:
        frame: Source frame that may carry the series flags.

    Returns:
        The model columns followed by the available flag columns.
    """
    flags: list[str] = [flag for flag in OBSERVATION_FLAG_COLUMNS if flag in frame.columns]
    return [*TRAIN_MODEL_COLUMNS, *flags]


INTERVAL_RESIDUAL_SERVING_COLUMNS: tuple[str, ...] = (
    "origin",
    "series",
    "h",
    "residual",
    "run_id",
)
RESIDUAL_BOOTSTRAP_COLUMNS: tuple[str, ...] = ("origin", "series", "h", "residual")
MONITORING_PREDICTION_COLUMNS: tuple[str, ...] = (
    "series",
    "target_start_utc",
    "origin",
    "y_hat",
)


class MlflowLogger(Protocol):
    """Narrow MLflow logging adapter used by the orchestration phases."""

    def set_experiment(self, experiment: str) -> Any:
        """Select the active MLflow experiment.

        Args:
            experiment: Experiment name.

        Returns:
            The MLflow experiment response.
        """
        ...

    def start_run(self, *, run_name: str | None = None) -> AbstractContextManager[Any]:
        """Start an MLflow run context.

        Args:
            run_name: Optional run name.

        Returns:
            A context manager yielding an active run with ``info.run_id``.
        """
        ...

    def log_params(self, params: Mapping[str, Any]) -> Any:
        """Log run parameters.

        Args:
            params: Parameter mapping.

        Returns:
            The MLflow response.
        """
        ...

    def log_metric(self, key: str, value: float) -> Any:
        """Log one run metric.

        Args:
            key: Metric name.
            value: Metric value.

        Returns:
            The MLflow response.
        """
        ...

    def log_metrics(self, metrics: Mapping[str, float]) -> Any:
        """Log several run metrics.

        Args:
            metrics: Metric mapping.

        Returns:
            The MLflow response.
        """
        ...

    def set_tag(self, key: str, value: Any) -> Any:
        """Set one run tag.

        Args:
            key: Tag name.
            value: Tag value.

        Returns:
            The MLflow response.
        """
        ...


class ModelFlavor(Protocol):
    """Narrow ``mlforecast.flavor`` adapter."""

    def log_model(self, *, model: Any, artifact_path: str, registered_model_name: str) -> Any:
        """Log and register a fitted model.

        Args:
            model: Fitted model.
            artifact_path: Artifact path.
            registered_model_name: Registered model name.

        Returns:
            Model info with ``registered_model_version`` when available.
        """
        ...

    def load_model(self, *, model_uri: str) -> Any:
        """Load a registered model from a URI.

        Args:
            model_uri: MLflow model URI.

        Returns:
            The loaded model.
        """
        ...


class MlflowClientLike(Protocol):
    """Narrow ``mlflow.MlflowClient`` adapter."""

    def transition_model_version_stage(
        self,
        name: str,
        version: int | str,
        stage: str,
        archive_existing_versions: bool = False,
    ) -> Any:
        """Move a registered version to a stage.

        Args:
            name: Registered model name.
            version: Model version.
            stage: Target stage.
            archive_existing_versions: Whether to archive existing versions.

        Returns:
            The updated version object.
        """
        ...

    def set_model_version_tag(self, name: str, version: int | str, key: str, value: str) -> Any:
        """Set a tag on a model version.

        Args:
            name: Registered model name.
            version: Model version.
            key: Tag name.
            value: Tag value.

        Returns:
            The MLflow response.
        """
        ...

    def get_latest_versions(self, name: str, stages: list[str] | None = None) -> Any:
        """Return the latest versions in the requested stages.

        Args:
            name: Registered model name.
            stages: Requested stages.

        Returns:
            The model versions.
        """
        ...

    def search_model_versions(self, filter_string: str) -> Any:
        """Search model versions by filter string.

        Args:
            filter_string: MLflow filter string.

        Returns:
            The matching model versions.
        """
        ...

    def set_registered_model_alias(self, name: str, alias: str, version: int | str) -> Any:
        """Assign a registered model alias.

        Args:
            name: Registered model name.
            alias: Alias name.
            version: Model version.

        Returns:
            The MLflow response.
        """
        ...


class SparkCatalogLike(Protocol):
    """Narrow Spark catalog adapter."""

    def tableExists(self, table: str) -> bool:
        """Return whether a table exists.

        Args:
            table: Table name.

        Returns:
            ``True`` when the table exists.
        """
        ...


class SparkReadLike(Protocol):
    """Narrow Spark reader adapter."""

    def table(self, name: str) -> Any:
        """Return a Spark DataFrame for a table.

        Args:
            name: Table name.

        Returns:
            The DataFrame.
        """
        ...


class SparkLike(Protocol):
    """Narrow Spark session adapter used by the orchestration phases."""

    @property
    def read(self) -> SparkReadLike:
        """Return the Spark table reader.

        Returns:
            The narrow table reader.
        """
        ...

    @property
    def catalog(self) -> SparkCatalogLike:
        """Return the Spark catalog.

        Returns:
            The narrow catalog adapter.
        """
        ...

    @property
    def conf(self) -> Any:
        """Return the Spark configuration mapping.

        Returns:
            The configuration object.
        """
        ...

    def sql(self, query: str) -> Any:
        """Execute a Spark SQL statement.

        Args:
            query: SQL text.

        Returns:
            The SQL result.
        """
        ...

    def createDataFrame(self, data: Any, schema: Any = None) -> Any:
        """Build a Spark DataFrame from rows.

        Args:
            data: Rows as a DataFrame or row sequence.
            schema: Optional schema.

        Returns:
            The Spark DataFrame.
        """
        ...


@dataclass(frozen=True)
class SelectionResult:
    """Outcome of the training selection phase.

    Attributes:
        report: Ranked selection report.
        best: Winning candidate row as a mapping.
        best_scheme_name: Winning split scheme name.
        best_family: Winning model family.
        best_reconciliation: Winning reconciliation method.
        best_selected: Selected configuration of the winning family.
        val_predictions: Base validation predictions per scheme and family.
        selected_configs: Selected configuration per scheme and family.
    """

    report: pd.DataFrame
    best: dict[str, Any]
    best_scheme_name: str
    best_family: str
    best_reconciliation: str
    best_selected: dict[str, Any]
    val_predictions: dict[tuple[str, str], pd.DataFrame]
    selected_configs: dict[tuple[str, str], dict[str, Any]]


@dataclass(frozen=True)
class ChampionFit:
    """Outcome of the final champion refit.

    Attributes:
        champion: Fitted champion model.
        champion_name: Fitted model column name.
        weekly: Whether the champion includes the weekly lag.
        candidate_used: Whether the weekly-lag candidate replaced the final fit.
        train_and_val: Imputed train plus validation rows used by the final
            refit, carrying the DST/missing flags when present.
        train: Filtered train rows for metrics.
        val: Filtered validation rows for metrics.
        train_fit: Imputed train rows for fitting.
        val_fit: Imputed validation rows for fitting.
    """

    champion: Any
    champion_name: str
    weekly: bool
    candidate_used: bool
    train_and_val: pd.DataFrame
    train: pd.DataFrame
    val: pd.DataFrame
    train_fit: pd.DataFrame
    val_fit: pd.DataFrame


@dataclass(frozen=True)
class RegistrationResult:
    """Outcome of the final model registration.

    Attributes:
        version: Registered model version.
        candidate_uri: Physical URI of the registered candidate.
        calibration: Calibration frame built from the champion.
        load_check_rows: Row count returned by the load check.
        run_id: MLflow run id of the final run.
    """

    version: int | str
    candidate_uri: str
    calibration: pd.DataFrame
    load_check_rows: int
    run_id: str


@dataclass(frozen=True)
class BaselineResult:
    """Outcome of the monitoring baseline computation.

    Attributes:
        candidate_r: Validation aggregate ``R_k``.
        baseline_rows: Baseline rows ready for persistence.
    """

    candidate_r: float
    baseline_rows: pd.DataFrame


@dataclass(frozen=True)
class HoldoutResult:
    """Outcome of the August holdout evaluation.

    Attributes:
        holdout_available: Whether a full product window is realized.
        august_metrics: Summary metrics or the pending mapping.
        challenger_r: Challenger holdout ``R_k`` when available.
        champion_r: Serving champion holdout ``R_k`` when computed.
        dm_pvalue: Diebold-Mariano p-value when computed.
    """

    holdout_available: bool
    august_metrics: dict[str, Any]
    challenger_r: float | None
    champion_r: float | None
    dm_pvalue: float | None


@dataclass(frozen=True)
class PromotionOutcome:
    """Outcome of the guarded promotion phase.

    Attributes:
        decision: Promotion decision.
        promotion: Promotion summary block.
        champion_block: Champion summary block after the transition.
        champion_prev: Archived previous champion block, when present.
        serving_uri: Serving model URI after the transition.
        alias_supported: Whether the champion alias was assigned.
    """

    decision: PromotionDecision
    promotion: dict[str, Any]
    champion_block: dict[str, Any]
    champion_prev: dict[str, Any] | None
    serving_uri: str
    alias_supported: bool


@dataclass(frozen=True)
class IntervalCalibration:
    """Origin-bootstrap calibration artifacts for one training run.

    Attributes:
        method: Configured interval method.
        residuals: Rolling-origin residuals when the method is not legacy.
        report: Holdout calibration report when the method is not legacy.
        gates: Interval calibration gates when the method is not legacy.
    """

    method: str
    residuals: pd.DataFrame | None
    report: pd.DataFrame | None
    gates: dict[str, Any] | None


@dataclass(frozen=True)
class IntervalArtifactsResult:
    """Persistence outcome of the calibration and interval artifacts.

    Attributes:
        calibration_written: Whether ``forecast_calibration`` was overwritten.
        interval_residuals_written: Whether residuals were written.
        interval_residual_rows: Number of residual rows written.
        interval_report_rows: Number of interval report rows.
        interval_calibration_version: Version tag of the residuals.
        interval_gates_passed: Whether the interval gates passed.
    """

    calibration_written: bool
    interval_residuals_written: bool
    interval_residual_rows: int
    interval_report_rows: int
    interval_calibration_version: str | None
    interval_gates_passed: bool


@dataclass(frozen=True)
class ServingSelection:
    """Serving configuration resolved from the training summary.

    Attributes:
        model_uri: Model URI to serve.
        reconciliation: Reconciliation method.
        serving_version: Registered champion version.
        interval_method: Configured interval method.
    """

    model_uri: str
    reconciliation: str
    serving_version: str
    interval_method: str


@dataclass(frozen=True)
class IntervalResiduals:
    """Filtered residuals loaded for the origin-bootstrap path.

    Attributes:
        residuals: Residual rows with only bootstrap columns, or ``None``.
        calibration_run_id: Training run id recorded in the residuals.
    """

    residuals: pd.DataFrame | None
    calibration_run_id: str | None


@dataclass(frozen=True)
class ServingCalibration:
    """Calibration inputs resolved for one serving run.

    Attributes:
        calibration: Legacy calibration frame, or an empty bootstrap frame.
        interval_residuals: Bootstrap residuals, or ``None``.
        calibration_run_id: Residual calibration run id, or ``None``.
    """

    calibration: pd.DataFrame
    interval_residuals: pd.DataFrame | None
    calibration_run_id: str | None


@dataclass(frozen=True)
class ServingIdentity:
    """Serving champion identity read by the monitoring notebook.

    Attributes:
        registered_version: Registered champion version as a string.
        model_uri: Physical model URI.
        reconciliation: Active reconciliation method, or an empty string when
            the training summary does not record one.
    """

    registered_version: str
    model_uri: str
    reconciliation: str = ""


@dataclass(frozen=True)
class LoadedPredictions:
    """Monitoring predictions loaded with the lookback cutoff.

    Attributes:
        predictions: Rows with ``series``, UTC ``ds`` and ``y_hat``.
        cutoff: UTC lookback cutoff applied in Spark, or ``None``.
    """

    predictions: pd.DataFrame
    cutoff: pd.Timestamp | None


@dataclass(frozen=True)
class MonitoringEvaluation:
    """Monitoring windows, alerts and table built for one run.

    Attributes:
        predictions: Predictions after the lookback cutoff.
        merged: Predictions merged with actuals and the lag-7 baseline.
        windows: Per-window relative errors.
        evaluated: Windows with alert and data-quality flags; incomplete rows
            carry the latest completed streak and alert state.
        table: ``gold_monitoring`` rows ready for persistence.
        decision: Retraining decision mapping.
        latest_evaluated: Latest evaluated window per series.
    """

    predictions: pd.DataFrame
    merged: pd.DataFrame
    windows: pd.DataFrame
    evaluated: pd.DataFrame
    table: pd.DataFrame
    decision: dict[str, object]
    latest_evaluated: pd.DataFrame


def sql_literal(value: Any) -> str:
    """Render a value as a single-quoted Spark SQL string literal.

    Args:
        value: Value to render.

    Returns:
        The escaped SQL literal.
    """
    text: str = str(value)
    escaped: str = text.replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


def sql_timestamp(value: pd.Timestamp) -> str:
    """Render a timestamp as the naive timestamp text used in Spark SQL.

    Args:
        value: Timestamp value.

    Returns:
        ``YYYY-MM-DD HH:MM:SS`` in the timestamp's own clock.
    """
    return pd.Timestamp(value).strftime("%Y-%m-%d %H:%M:%S")


def load_summary_json(path: str) -> dict[str, Any]:
    """Read a validated JSON summary file, returning an empty mapping when absent.

    Args:
        path: Summary file path.

    Returns:
        The parsed mapping, or an empty mapping when the file is absent.

    Raises:
        JsonArtifactError: If the file is corrupt, truncated or not a JSON object.
    """
    try:
        return load_json_object(path, source=path)
    except FileNotFoundError:
        return {}


def write_summary_json(path: str, payload: Mapping[str, Any]) -> None:
    """Atomically write a summary mapping as formatted UTF-8 JSON.

    Args:
        path: Destination path.
        payload: Summary mapping.
    """
    atomic_write_json(path, dict(payload), indent=2)


def _monitoring_rows(
    predictions: pd.DataFrame,
    actuals: pd.DataFrame,
) -> pd.DataFrame:
    """Merge predictions and realized actuals into cross-sectional hourly rows.

    Args:
        predictions: Rows with ``unique_id``, ``ds`` and ``y_hat``.
        actuals: Rows with ``unique_id``, ``ds`` and ``y``.

    Returns:
        Cross-sectional rows with ``series``, ``level``, ``ds``, ``y`` and ``y_hat``.
    """
    columns: list[str] = ["unique_id", "ds", "y_hat"]
    merged: pd.DataFrame = predictions.loc[:, columns].merge(
        actuals.loc[:, ["unique_id", "ds", "y"]], on=["unique_id", "ds"], how="inner"
    )
    merged = cross_sectional_frame(merged, value_cols=("y", "y_hat"))
    merged = merged.rename(columns={"unique_id": "series"})
    merged["level"] = "hour"
    return merged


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
    merged: pd.DataFrame = _monitoring_rows(predictions, actuals)
    merged = merged.merge(
        baseline_source.loc[:, ["series", "ds", "y_lag7"]],
        on=["series", "ds"],
        how="left",
    )
    return window_relative_error(merged)


def run_selection(
    config: ForecastConfig,
    raw_series: pd.DataFrame,
    budget: TuningBudget,
    *,
    logger: MlflowLogger,
    experiment: str,
    smoke: bool,
    fit_fn: Callable[..., Any] = fit_selection,
) -> SelectionResult:
    """Evaluate every configured selection candidate and rank them.

    Args:
        config: Forecast configuration.
        raw_series: Complete channel model series.
        budget: Tuning budget.
        logger: MLflow logging adapter.
        experiment: Experiment name to select.
        smoke: Whether this is a smoke run.
        fit_fn: Tuning function override for tests.

    Returns:
        The ranked report, winning candidate and validation predictions.
    """
    val_predictions: dict[tuple[str, str], pd.DataFrame] = {}
    selected_configs: dict[tuple[str, str], dict[str, Any]] = {}
    logger.set_experiment(experiment)
    rows: list[dict[str, Any]] = []
    for scheme_name in config.selection.schemes:
        scheme: SplitScheme = config.splits[scheme_name]
        train_raw: pd.DataFrame = window_frame(scheme, raw_series, "train")
        train: pd.DataFrame = impute_missing_hours(train_raw)[TRAIN_MODEL_COLUMNS]
        train_metric: pd.DataFrame = filter_for_metrics(train_raw)[TRAIN_MODEL_COLUMNS]
        val: pd.DataFrame = filter_for_metrics(window_frame(scheme, raw_series, "val"))[
            TRAIN_MODEL_COLUMNS
        ]
        auto: Any = fit_fn(train, config, budget)
        selected: dict[str, dict[str, Any]] = selected_configuration(auto)
        for family, fitted in auto.models_.items():
            model_name: str = str(next(iter(fitted.models_)))
            metrics: dict[str, float] = evaluate_base(
                fitted, val, train_metric, model_name=model_name
            )
            base_predictions: pd.DataFrame = predict_window(fitted, val, model_name=model_name)
            val_predictions[(scheme_name, family)] = base_predictions
            selected_configs[(scheme_name, family)] = dict(selected.get(family, {}))
            weekly: bool = weekly_lag_present({family: selected.get(family, {})})
            for reconciliation in config.selection.reconciliation:
                reconciled: pd.DataFrame = reconcile_validation_predictions(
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
                with logger.start_run(run_name=f"select-{scheme_name}-{family}-{reconciliation}"):
                    logger.log_params(
                        {
                            "scheme": scheme_name,
                            "family": family,
                            "reconciliation": reconciliation,
                            "model": model_name,
                            "smoke": str(smoke),
                            "season_length": config.season_length,
                            "raw_steps": config.raw_steps,
                            "selected_config": json.dumps(selected.get(family, {}), default=str),
                        }
                    )
                    logger.log_metric("weekly_lag", float(weekly))
                    logger.log_metrics(
                        {
                            key: float(value)
                            for key, value in {**metrics, **level_metrics}.items()
                            if isinstance(value, (int, float))
                        }
                    )
                    logger.set_tag("stage", "selection")
    report: pd.DataFrame = selection_ranking(
        pd.DataFrame(rows),
        primary_metric=config.selection.primary_metric,
        levels=config.selection.levels,
    )
    best: dict[str, Any] = report.iloc[0].to_dict()
    best_scheme_name: str = str(best["scheme"])
    best_family: str = str(best["family"])
    best_reconciliation: str = str(best["reconciliation"])
    best_selected: dict[str, Any] = dict(selected_configs[(best_scheme_name, best_family)])
    return SelectionResult(
        report=report,
        best=best,
        best_scheme_name=best_scheme_name,
        best_family=best_family,
        best_reconciliation=best_reconciliation,
        best_selected=best_selected,
        val_predictions=val_predictions,
        selected_configs=selected_configs,
    )


def fit_champion(
    raw_series: pd.DataFrame,
    config: ForecastConfig,
    budget: TuningBudget,
    *,
    best: Mapping[str, Any],
    best_selected: Mapping[str, Any],
    models: Mapping[str, Any] | None = None,
    fit_final_fn: Callable[..., Any] = fit_final,
    fit_candidate_fn: Callable[..., Any] = fit_weekly_lag_candidate,
) -> ChampionFit:
    """Refit the selected configuration and apply the weekly-lag candidate.

    The candidate is scored with the configured selection objective: its
    validation predictions are reconciled with the winning method and scored by
    :func:`fabric_forecast.select.evaluate_reconciliation_levels` on the
    configured ``primary_metric`` and levels, not base hourly MASE alone.

    Args:
        raw_series: Complete channel model series.
        config: Forecast configuration.
        budget: Tuning budget.
        best: Winning selection row.
        best_selected: Selected configuration of the winning family.
        models: Optional family mapping passed to the final refit.
        fit_final_fn: Final refit override for tests.
        fit_candidate_fn: Weekly-lag candidate override for tests.

    Returns:
        The fitted champion and its split frames.
    """
    best_scheme_name: str = str(best["scheme"])
    best_family: str = str(best["family"])
    best_scheme: SplitScheme = config.splits[best_scheme_name]
    train_raw: pd.DataFrame = window_frame(best_scheme, raw_series, "train")
    val_raw: pd.DataFrame = window_frame(best_scheme, raw_series, "val")
    train: pd.DataFrame = filter_for_metrics(train_raw)[TRAIN_MODEL_COLUMNS]
    val: pd.DataFrame = filter_for_metrics(val_raw)[TRAIN_MODEL_COLUMNS]
    train_fit_full: pd.DataFrame = impute_missing_hours(train_raw)
    val_fit_full: pd.DataFrame = impute_missing_hours(val_raw)
    train_fit: pd.DataFrame = train_fit_full[TRAIN_MODEL_COLUMNS]
    val_fit: pd.DataFrame = val_fit_full[TRAIN_MODEL_COLUMNS]
    observation_columns: list[str] = _training_observation_columns(train_raw)
    train_and_val: pd.DataFrame = pd.concat(
        [
            train_fit_full[observation_columns],
            val_fit_full[observation_columns],
        ],
        ignore_index=True,
    )
    final: Any = fit_final_fn(
        train_and_val[TRAIN_MODEL_COLUMNS],
        config,
        budget,
        family=best_family,
        selected=dict(best_selected),
        models=models,
    )
    champion: Any = final
    champion_name: str = str(next(iter(champion.models_)))
    final_selected: dict[str, dict[str, Any]] = {best_family: dict(best_selected)}
    weekly: bool = weekly_lag_present(final_selected)
    candidate_used: bool = False
    if not weekly:
        best_reconciliation: str = str(best["reconciliation"])
        candidate_train: Any = fit_candidate_fn(
            train_fit, config, champion.models_[champion_name], budget=budget
        )
        candidate_predictions: pd.DataFrame = predict_window(
            candidate_train, val, model_name="weekly_lag"
        )
        candidate_reconciled: pd.DataFrame = reconcile_validation_predictions(
            candidate_predictions, method=best_reconciliation
        )
        candidate_metrics: dict[str, float] = evaluate_reconciliation_levels(
            val[["unique_id", "ds", "y"]],
            candidate_reconciled,
            train,
            levels=config.selection.levels,
            primary_metric=config.selection.primary_metric,
        )
        if float(candidate_metrics["selection_score"]) <= float(best["selection_score"]):
            champion = fit_candidate_fn(
                train_and_val[TRAIN_MODEL_COLUMNS],
                config,
                champion.models_[champion_name],
                budget=budget,
            )
            champion_name = "weekly_lag"
            weekly = True
            candidate_used = True
    return ChampionFit(
        champion=champion,
        champion_name=champion_name,
        weekly=weekly,
        candidate_used=candidate_used,
        train_and_val=train_and_val,
        train=train,
        val=val,
        train_fit=train_fit,
        val_fit=val_fit,
    )


def set_stage(
    client: MlflowClientLike,
    registered_model: str,
    version: int | str,
    stage: str,
) -> bool:
    """Move a registered version to a stage.

    Args:
        client: MLflow client adapter.
        registered_model: Registered model name.
        version: Registered model version.
        stage: Target stage.

    Returns:
        ``True`` when the registry accepted the transition.
    """
    try:
        client.transition_model_version_stage(
            registered_model,
            version,
            stage=stage,
            archive_existing_versions=(stage == "Production"),
        )
        return True
    except Exception:
        return False


def tag_version(
    client: MlflowClientLike,
    registered_model: str,
    version: int | str,
    key: str,
    value: str,
) -> None:
    """Attach a diagnostic tag to a model version, ignoring registry failures.

    Args:
        client: MLflow client adapter.
        registered_model: Registered model name.
        version: Registered model version.
        key: Tag name.
        value: Tag value.
    """
    try:
        client.set_model_version_tag(registered_model, version, key, value[:250])
    except Exception:
        return


def production_model_exists(client: MlflowClientLike, registered_model: str) -> bool:
    """Return whether a Production model version exists, failing closed on errors.

    Args:
        client: MLflow client adapter.
        registered_model: Registered model name.

    Returns:
        ``True`` when a Production version is found or the registry cannot be queried.
    """
    try:
        versions: Any = client.get_latest_versions(registered_model, stages=["Production"])
        return len(versions) > 0
    except Exception:
        try:
            versions = client.search_model_versions(f"name='{registered_model}'")
            return any(
                str(getattr(item, "current_stage", "")).lower() == "production" for item in versions
            )
        except Exception:
            return True


def register_champion(
    champion: Any,
    train_and_val: pd.DataFrame,
    config: ForecastConfig,
    *,
    champion_name: str,
    best: Mapping[str, Any],
    best_scheme_name: str,
    best_family: str,
    best_reconciliation: str,
    best_selected: Mapping[str, Any],
    weekly: bool,
    candidate_used: bool,
    smoke: bool,
    logger: MlflowLogger,
    flavor: ModelFlavor,
    client: MlflowClientLike,
    registered_model: str,
    calibration_weeks: int = 8,
) -> RegistrationResult:
    """Log and register the final champion, tag it and run the load check.

    Args:
        champion: Fitted champion model.
        train_and_val: Train plus validation rows.
        config: Forecast configuration.
        champion_name: Fitted model column name.
        best: Winning selection row.
        best_scheme_name: Winning split scheme name.
        best_family: Winning model family.
        best_reconciliation: Winning reconciliation method.
        best_selected: Selected configuration of the winning family.
        weekly: Whether the champion includes the weekly lag.
        candidate_used: Whether the weekly-lag candidate replaced the final fit.
        smoke: Whether this is a smoke run.
        logger: MLflow logging adapter.
        flavor: Model flavor adapter.
        client: MLflow registry client adapter.
        registered_model: Registered model name.
        calibration_weeks: Calibration window length in weeks.

    Returns:
        The registered version, URI, calibration frame and load-check rows.
    """
    with logger.start_run(run_name=f"final-{best_scheme_name}-{best_family}") as run:
        logger.log_params(
            {
                "scheme": best_scheme_name,
                "family": best_family,
                "model": champion_name,
                "smoke": str(smoke),
                "season_length": config.season_length,
                "raw_steps": config.raw_steps,
                "product_horizon": config.product_horizon,
                "weekly_lag": str(weekly),
                "candidate_used": str(candidate_used),
                "reconciliation": best_reconciliation,
                "final_refit_source": "selected_configuration",
                "selected_config": json.dumps(dict(best_selected), default=str),
            }
        )
        logger.set_tag("reconciliation", best_reconciliation)
        logger.set_tag("final_refit_source", "selected_configuration")
        logger.log_metric("val_mase_mean", float(best["mase_mean"]))
        logger.log_metric("selection_score", float(best["selection_score"]))
        model_info: Any = flavor.log_model(
            model=champion,
            artifact_path="model",
            registered_model_name=registered_model,
        )
        version: Any = getattr(model_info, "registered_model_version", None)
        if version is None:
            versions: Any = client.search_model_versions(f"name='{registered_model}'")
            version = max(int(item.version) for item in versions)
        candidate_uri: str = f"models:/{registered_model}/{version}"
        tag_version(client, registered_model, version, "reconciliation", best_reconciliation)
        tag_version(
            client, registered_model, version, "final_refit_source", "selected_configuration"
        )
        loaded: Any = flavor.load_model(model_uri=candidate_uri)
        load_check: pd.DataFrame = loaded.predict(config.raw_steps)
        logger.log_metric("load_check_rows", float(len(load_check)))
        logger.set_tag("candidate_uri", candidate_uri)
        calibration: pd.DataFrame = build_calibration_frame(
            champion, train_and_val, model_name=champion_name, weeks=calibration_weeks
        )
        logger.log_metric("calibration_rows", float(len(calibration)))
        run_id: str = str(run.info.run_id)
    return RegistrationResult(
        version=version,
        candidate_uri=candidate_uri,
        calibration=calibration,
        load_check_rows=len(load_check),
        run_id=run_id,
    )


def build_baseline_rows(
    raw_series: pd.DataFrame,
    baseline_source: pd.DataFrame,
    config: ForecastConfig,
    *,
    scheme_name: str,
    val_predictions: pd.DataFrame,
    reconciliation: str,
    version: int | str,
    candidate_uri: str,
    run_id: str,
    created_at: pd.Timestamp | None = None,
) -> BaselineResult:
    """Compute the validation ``R_k`` baseline and versioned baseline rows.

    Args:
        raw_series: Complete channel model series.
        baseline_source: History with the lag-7 baseline attached.
        config: Forecast configuration.
        scheme_name: Winning split scheme name.
        val_predictions: Base validation predictions of the winning family.
        reconciliation: Winning reconciliation method.
        version: Registered model version.
        candidate_uri: Physical model URI.
        run_id: Training run id.
        created_at: Optional row timestamp override for tests.

    Returns:
        The validation aggregate ``R_k`` and the baseline rows.

    Raises:
        ValueError: If the validation windows produce no baseline rows.
    """
    scheme: SplitScheme = config.splits[scheme_name]
    best_val: pd.DataFrame = filter_for_metrics(window_frame(scheme, raw_series, "val"))
    best_val_predictions: pd.DataFrame = reconcile_validation_predictions(
        val_predictions, method=reconciliation
    )
    val_windows: pd.DataFrame = monitoring_windows(best_val_predictions, best_val, baseline_source)
    baseline: pd.DataFrame = calibration_r0(val_windows)
    candidate_r: float = aggregate_r_k(val_windows)
    stamp: pd.Timestamp = created_at if created_at is not None else pd.Timestamp.now(tz="UTC")
    baseline_rows: pd.DataFrame = baseline.assign(
        level="hour",
        registered_version=str(version),
        model_uri=candidate_uri,
        run_id=run_id,
        created_at=stamp,
    )
    if baseline_rows.empty:
        raise ValueError("the validation windows produced no monitoring baseline")
    return BaselineResult(candidate_r=candidate_r, baseline_rows=baseline_rows)


def write_baseline_table(spark: SparkLike, rows: pd.DataFrame, *, table: str) -> None:
    """Upsert monitoring baseline rows by version, series and level.

    Args:
        spark: Spark session adapter.
        rows: Baseline rows to write.
        table: Target baseline table.

    Raises:
        ValueError: If the table name is invalid.
    """
    table_name: str = validate_table_name(table)
    frame: Any = spark.createDataFrame(rows)
    if not spark.catalog.tableExists(table_name):
        frame.write.format("delta").saveAsTable(table_name)
        return
    view: str = f"_forecast_baseline_{uuid.uuid4().hex}"
    frame.createOrReplaceTempView(view)
    spark.sql(
        f"MERGE INTO {table_name} AS target USING {view} AS source "
        "ON target.registered_version = source.registered_version "
        "AND target.series = source.series "
        "AND target.level = source.level "
        "WHEN MATCHED THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *"
    )


def evaluate_august_holdout(
    raw_series: pd.DataFrame,
    train_and_val: pd.DataFrame,
    baseline_source: pd.DataFrame,
    config: ForecastConfig,
    champion: Any,
    *,
    champion_name: str,
    scheme_name: str,
    best_scheme_name: str,
    best_family: str,
    candidate_uri: str,
    serving_block: Mapping[str, Any],
    version: int | str,
    logger: MlflowLogger,
    client: MlflowClientLike,
    flavor: ModelFlavor,
    registered_model: str,
    walk_forward_fn: Callable[..., Any] = august_walk_forward,
    monitoring_windows_fn: Callable[..., pd.DataFrame] = monitoring_windows,
) -> HoldoutResult:
    """Evaluate the challenger on August with the D22 comparison guards.

    The August frame carries the DST/missing flags and imputed gap-free values
    into the walk-forward; the August metrics and monitoring actuals exclude
    flagged observations.

    Args:
        raw_series: Complete channel model series.
        train_and_val: Train plus validation rows.
        baseline_source: History with the lag-7 baseline attached.
        config: Forecast configuration.
        champion: Fitted challenger.
        champion_name: Challenger model column name.
        scheme_name: Split scheme supplying the August window.
        best_scheme_name: Winning scheme name for run labels.
        best_family: Winning family name for run labels.
        candidate_uri: Physical URI of the candidate.
        serving_block: Previous champion summary block.
        version: Registered candidate version.
        logger: MLflow logging adapter.
        client: MLflow client adapter.
        flavor: Model flavor adapter.
        registered_model: Registered model name.
        walk_forward_fn: Walk-forward override for tests.
        monitoring_windows_fn: Window builder override for tests.

    Returns:
        The holdout availability, metrics and comparison values.
    """
    scheme: SplitScheme = config.splits[scheme_name]
    august_full: pd.DataFrame = impute_missing_hours(window_frame(scheme, raw_series, "test"))
    august: pd.DataFrame = august_full[_training_observation_columns(august_full)]
    august_actuals: pd.DataFrame = filter_for_metrics(august_full)[TRAIN_MODEL_COLUMNS]
    holdout_available: bool = has_full_product_window(train_and_val, august, config)
    challenger_r: float | None = None
    champion_r: float | None = None
    dm_pvalue: float | None = None
    august_metrics: dict[str, Any]
    if not holdout_available:
        august_metrics = {
            "status": "pending",
            "reason": (
                "August does not yet cover a full 672-hour window; the replay (D9) is out of scope"
            ),
            "august_rows": len(august),
            "august_max": str(august["ds"].max()) if not august.empty else None,
        }
        with logger.start_run(run_name=f"august-{best_scheme_name}-{best_family}"):
            logger.set_tag("stage", "august-pending")
            logger.set_tag("model_uri", candidate_uri)
    else:
        challenger_walk: Any = walk_forward_fn(
            champion, train_and_val, august, config, model_name=champion_name
        )
        challenger_rows: pd.DataFrame = monitoring_windows_fn(
            challenger_walk.predictions, august_actuals, baseline_source
        )
        challenger_r = aggregate_r_k(challenger_rows)
        serving_uri: str = str(serving_block.get("model_uri") or "")
        if serving_uri and serving_uri != candidate_uri:
            try:
                serving_model: Any = flavor.load_model(model_uri=serving_uri)
                serving_name: str = str(next(iter(serving_model.models_)))
                serving_walk: Any = walk_forward_fn(
                    serving_model, train_and_val, august, config, model_name=serving_name
                )
                champion_rows: pd.DataFrame = monitoring_windows_fn(
                    serving_walk.predictions, august_actuals, baseline_source
                )
                champion_r = aggregate_r_k(champion_rows)
                challenger_losses: pd.Series = window_loss_series(
                    window_mean_absolute_error(
                        _monitoring_rows(challenger_walk.predictions, august_actuals)
                    )
                )
                champion_losses: pd.Series = window_loss_series(
                    window_mean_absolute_error(
                        _monitoring_rows(serving_walk.predictions, august_actuals)
                    )
                )
                common: pd.Index = challenger_losses.index.intersection(champion_losses.index)
                if len(common) >= 2:
                    dm_pvalue = diebold_mariano(
                        challenger_losses.loc[common].tolist(),
                        champion_losses.loc[common].tolist(),
                    )
            except Exception as guard_error:
                tag_version(
                    client, registered_model, version, "champion_guard_error", str(guard_error)
                )
                raise
        august_metrics = {"status": "ok", **challenger_walk.metrics}
        with logger.start_run(run_name=f"august-{best_scheme_name}-{best_family}"):
            logger.log_metrics(challenger_walk.metrics)
            logger.set_tag("stage", "august-walk-forward")
            logger.set_tag("model_uri", candidate_uri)
    return HoldoutResult(
        holdout_available=holdout_available,
        august_metrics=august_metrics,
        challenger_r=challenger_r,
        champion_r=champion_r,
        dm_pvalue=dm_pvalue,
    )


def apply_promotion_guard(
    *,
    previous_summary: Mapping[str, Any],
    candidate_block: Mapping[str, Any],
    candidate_uri: str,
    challenger_r: float | None,
    champion_r: float | None,
    dm_pvalue: float | None,
    interval_gates: Mapping[str, Any] | None,
    interval_method: str | None = None,
    version: int | str,
    smoke: bool,
    holdout_available: bool,
    now: datetime,
    client: MlflowClientLike,
    registered_model: str,
    alias_name: str = "champion",
) -> PromotionOutcome:
    """Apply the D22 promotion guards and the registry transition.

    Args:
        previous_summary: Previous training summary.
        candidate_block: Candidate summary block.
        candidate_uri: Physical URI of the candidate.
        challenger_r: Challenger August ``R_k``.
        champion_r: Serving champion August ``R_k``.
        dm_pvalue: Diebold-Mariano p-value.
        interval_gates: Interval calibration gates, if any.
        interval_method: Interval method of the candidate, recorded in the
            champion block when the candidate is promoted.
        version: Registered candidate version.
        smoke: Whether this is a smoke run.
        holdout_available: Whether a full August holdout is available.
        now: Decision timestamp.
        client: MLflow registry client adapter.
        registered_model: Registered model name.
        alias_name: Champion alias name.

    Returns:
        The decision, promotion block and updated champion blocks.
    """
    serving_block: dict[str, Any] = dict(previous_summary.get("champion") or {})
    previous_promotion: dict[str, Any] = dict(previous_summary.get("promotion") or {})
    last_promoted_at: datetime | None = None
    if previous_promotion.get("promoted_at"):
        last_promoted_at = datetime.fromisoformat(str(previous_promotion["promoted_at"]))
    bootstrap_decision: PromotionDecision | None = bootstrap_promotion_guard(
        smoke=smoke,
        serving_uri=str(serving_block.get("model_uri") or ""),
        holdout_available=holdout_available,
        production_exists=production_model_exists(client, registered_model),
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
            smoke=smoke,
            holdout_available=holdout_available,
        )
    decision = promotion_with_interval_gates(decision, interval_gates)
    serving_uri: str = str(serving_block.get("model_uri") or "")
    promotion: dict[str, Any] = {
        "action": decision.action,
        "reason": decision.reason,
        "challenger_r": challenger_r,
        "champion_r": champion_r,
        "dm_pvalue": dm_pvalue,
        "decided_at": now.isoformat(),
        "promoted_at": previous_promotion.get("promoted_at"),
    }
    previous_champion: dict[str, Any] | None = previous_summary.get("champion") or None
    alias_supported: bool = False
    if decision.action == "promote":
        try:
            client.set_registered_model_alias(registered_model, alias_name, version)
            alias_supported = True
            serving_uri = f"models:/{registered_model}@{alias_name}"
        except Exception as alias_error:
            tag_version(client, registered_model, version, "alias_error", str(alias_error))
            if set_stage(client, registered_model, version, "Production"):
                serving_uri = f"models:/{registered_model}/Production"
            else:
                serving_uri = candidate_uri
        if previous_champion and previous_champion.get("registered_version") not in (
            None,
            version,
        ):
            previous_version: Any = previous_champion["registered_version"]
            previous_champion = {
                **previous_champion,
                "model_uri": f"models:/{registered_model}/{previous_version}",
                "stage": "Archived",
            }
            set_stage(client, registered_model, previous_version, "Archived")
        promotion["promoted_at"] = now.isoformat()
    else:
        set_stage(client, registered_model, version, "Staging")
    champion_block: dict[str, Any] = dict(serving_block)
    if decision.action == "promote":
        champion_block = {
            **dict(candidate_block),
            "model_uri": serving_uri,
            "alias_supported": alias_supported,
        }
        if interval_method is not None:
            champion_block["interval_method"] = interval_method
    elif champion_block and not champion_block.get("interval_method"):
        champion_block["interval_method"] = str(previous_summary.get("interval_method") or "legacy")
    return PromotionOutcome(
        decision=decision,
        promotion=promotion,
        champion_block=champion_block,
        champion_prev=previous_champion,
        serving_uri=serving_uri,
        alias_supported=alias_supported,
    )


def build_interval_calibration(
    champion: Any,
    train_and_val: pd.DataFrame,
    config: ForecastConfig,
    *,
    model_name: str,
    model_version: str,
    run_id: str,
    smoke: bool,
    method: str | None = None,
) -> IntervalCalibration:
    """Run the origin-bootstrap interval backtest and gates when configured.

    Args:
        champion: Fitted champion.
        train_and_val: Train plus validation rows.
        config: Forecast configuration.
        model_name: Champion model column name.
        model_version: Registered model version.
        run_id: Training run id.
        smoke: Whether this is a smoke run.
        method: Interval method override; defaults to the configured method.

    Returns:
        The interval calibration artifacts (empty for the legacy method).
    """
    active_method: str = method or config.interval_calibration.method
    if active_method == "legacy":
        return IntervalCalibration(method=active_method, residuals=None, report=None, gates=None)
    calibration_settings: Any = config.interval_calibration
    backtest_origins: int = 8 if smoke else calibration_settings.origins
    residuals: pd.DataFrame = build_interval_residuals(
        champion,
        train_and_val,
        config,
        model_name=model_name,
        model_version=model_version,
        interval_method=active_method,
        origins=backtest_origins,
        refit_weeks=calibration_settings.refit_weeks,
        run_id=run_id,
    )
    report: pd.DataFrame = build_interval_report(residuals, config)
    gates: dict[str, Any] = evaluate_interval_gates(report)
    return IntervalCalibration(
        method=active_method, residuals=residuals, report=report, gates=gates
    )


def persist_interval_artifacts(
    spark: SparkLike,
    *,
    calibration: pd.DataFrame,
    calibration_table: str,
    promoted: bool,
    interval: IntervalCalibration,
    model_version: str,
    result_dir: str,
    residuals_table: str,
    serving_interval: IntervalCalibration | None = None,
) -> IntervalArtifactsResult:
    """Persist calibration and interval artifacts for one training run.

    ``interval`` supplies the candidate report and promotion gates. When
    ``serving_interval`` is given, its residuals are persisted instead, keyed
    by ``model_version`` (the effective serving version) and its method, so a
    retained candidate never replaces the serving model's residual partition.

    Args:
        spark: Spark session adapter.
        calibration: Calibration frame to overwrite when promoted.
        calibration_table: Calibration table name.
        promoted: Whether the candidate was promoted.
        interval: Candidate interval calibration artifacts (report and gates).
        model_version: Effective serving model version for persisted residuals.
        result_dir: Directory for ``interval_report.json``.
        residuals_table: Residual table name.
        serving_interval: Optional interval artifacts of the serving model whose
            residuals are persisted instead of the candidate's.

    Returns:
        The persistence flags and row counts.

    Raises:
        ValueError: If a non-legacy method is missing its computed artifacts or
            a table name is invalid.
    """
    calibration_name: str = validate_table_name(calibration_table)
    residuals_name: str = validate_table_name(residuals_table)
    calibration_written: bool = False
    if promoted:
        spark.createDataFrame(calibration).write.mode("overwrite").option(
            "overwriteSchema", "true"
        ).format("delta").saveAsTable(calibration_name)
        calibration_written = True
    residuals_interval: IntervalCalibration = serving_interval or interval
    interval_residuals_written: bool = False
    interval_residual_rows: int = 0
    interval_report_rows: int = 0
    interval_calibration_version: str | None = None
    interval_gates_passed: bool = True
    if interval.method != "legacy":
        if interval.report is None:
            raise ValueError("the interval calibration report was not computed")
        interval_report_rows = len(interval.report)
        interval_gates_passed = bool(
            interval.gates is not None and interval.gates.get("passed", False)
        )
        report_payload: dict[str, Any] = {
            "gates": interval.gates,
            "rows": interval.report.to_dict(orient="records"),
        }
        atomic_write_json(
            f"{result_dir}/interval_report.json",
            report_payload,
            indent=2,
        )
    if residuals_interval.method != "legacy":
        if residuals_interval.residuals is None:
            raise ValueError("the interval residuals were not computed")
        residuals_frame: pd.DataFrame = residuals_interval.residuals.assign(
            model_version=str(model_version),
            interval_method=str(residuals_interval.method),
        )
        interval_residual_rows = len(residuals_frame)
        interval_calibration_version = str(model_version)
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
        spark.createDataFrame(residuals_frame).write.mode("overwrite").partitionBy(
            "model_version", "interval_method"
        ).format("delta").saveAsTable(residuals_name)
        interval_residuals_written = True
    return IntervalArtifactsResult(
        calibration_written=calibration_written,
        interval_residuals_written=interval_residuals_written,
        interval_residual_rows=interval_residual_rows,
        interval_report_rows=interval_report_rows,
        interval_calibration_version=interval_calibration_version,
        interval_gates_passed=interval_gates_passed,
    )


def build_training_summary(
    *,
    config: ForecastConfig,
    smoke: bool,
    best: Mapping[str, Any],
    selected_configuration: Mapping[str, Any],
    best_reconciliation: str,
    report: pd.DataFrame,
    champion_block: Mapping[str, Any],
    candidate_block: Mapping[str, Any],
    champion_prev: Mapping[str, Any] | None,
    promotion: Mapping[str, Any],
    august_metrics: Mapping[str, Any],
    load_check_rows: int,
    missing_counts: Mapping[str, int],
    calibration_rows: int,
    calibration_written: bool,
    baseline_rows: int,
    interval: IntervalCalibration,
    artifacts: IntervalArtifactsResult,
    finished_at: datetime | None = None,
) -> dict[str, Any]:
    """Build the training summary payload.

    Args:
        config: Forecast configuration.
        smoke: Whether this is a smoke run.
        best: Winning selection row.
        selected_configuration: Winning selected configuration.
        best_reconciliation: Winning reconciliation method.
        report: Ranked selection report.
        champion_block: Champion summary block.
        candidate_block: Candidate summary block.
        champion_prev: Archived previous champion block.
        promotion: Promotion summary block.
        august_metrics: August holdout metrics or pending mapping.
        load_check_rows: Rows from the load check.
        missing_counts: Missing-hour counts per series.
        calibration_rows: Calibration frame row count.
        calibration_written: Whether calibration was written.
        baseline_rows: Baseline row count.
        interval: Interval calibration artifacts.
        artifacts: Interval artifact persistence outcome.
        finished_at: Optional finish timestamp override for tests.

    Returns:
        The summary mapping.
    """
    finished: datetime = finished_at or datetime.now(UTC)
    return {
        "status": "ok",
        "config": {
            "schemes": list(config.selection.schemes),
            "smoke": smoke,
            "raw_steps": config.raw_steps,
            "product_horizon": config.product_horizon,
            "primary_metric": config.selection.primary_metric,
            "levels": list(config.selection.levels),
            "reconciliation": list(config.selection.reconciliation),
        },
        "selection_score": float(best["selection_score"]),
        "selected_configuration": dict(selected_configuration),
        "final_refit_source": "selected_configuration",
        "reconciliation": best_reconciliation,
        "report": report.to_dict(orient="records"),
        "champion": dict(champion_block),
        "candidate": dict(candidate_block),
        "champion_prev": None if champion_prev is None else dict(champion_prev),
        "promotion": dict(promotion),
        "august": dict(august_metrics),
        "load_check_rows": load_check_rows,
        "missing_hours": dict(missing_counts),
        "calibration_rows": calibration_rows,
        "calibration_written": calibration_written,
        "baseline_rows": baseline_rows,
        "interval_method": interval.method,
        "interval_gates": interval.gates,
        "interval_gates_passed": artifacts.interval_gates_passed,
        "interval_residuals_written": artifacts.interval_residuals_written,
        "interval_residual_rows": artifacts.interval_residual_rows,
        "interval_report_rows": artifacts.interval_report_rows,
        "interval_calibration_version": artifacts.interval_calibration_version,
        "finished_at": finished.isoformat(),
    }


def select_serving_configuration(
    train_summary: Mapping[str, Any],
    *,
    default_model_uri: str,
    default_reconciliation: str,
) -> ServingSelection:
    """Resolve serving model, reconciliation, version and interval method.

    The champion block is authoritative for the model URI, reconciliation,
    registered version and interval method. The top-level summary reconciliation
    and interval method are legacy fallbacks for summaries written before the
    champion block carried them; an empty champion block falls back to the
    legacy defaults so a retained candidate cannot change the served model.

    Args:
        train_summary: Training summary mapping.
        default_model_uri: Fallback model URI.
        default_reconciliation: Fallback reconciliation method.

    Returns:
        The resolved serving selection.

    Raises:
        ValueError: If the model URI, reconciliation method or interval method
            is malformed or outside the configured allowlist.
    """
    default_uri: str = validate_model_uri(default_model_uri)
    default_method: str = validate_reconciliation(default_reconciliation)
    registered_model: str = default_uri[len("models:/") :].replace("@", "/", 1).split("/", 1)[0]
    champion: Any = train_summary.get("champion") or {}
    if not isinstance(champion, Mapping):
        champion = {}
    model_uri: str = validate_model_uri(
        str(champion.get("model_uri") or default_uri),
        registered_model=registered_model,
    )
    reconciliation: str = validate_reconciliation(
        str(champion.get("reconciliation") or train_summary.get("reconciliation") or default_method)
    )
    serving_version: str = str(champion.get("registered_version") or "")
    champion_method: str = str(champion.get("interval_method") or "")
    if champion_method:
        interval_method: str = validate_interval_method(champion_method)
    elif champion:
        interval_method = validate_interval_method(
            str(train_summary.get("interval_method") or "") or "legacy"
        )
    else:
        interval_method = "legacy"
    return ServingSelection(
        model_uri=model_uri,
        reconciliation=reconciliation,
        serving_version=serving_version,
        interval_method=interval_method,
    )


def load_interval_residuals(
    spark: SparkLike,
    *,
    table: str,
    model_version: str,
    interval_method: str,
) -> IntervalResiduals:
    """Load the origin-bootstrap residuals for one model version and method.

    The partition columns are filtered in Spark and only the columns needed by
    ``bootstrap_interval_paths`` (plus ``run_id`` for the serving summary) are
    collected before ``toPandas``.

    Args:
        spark: Spark session adapter.
        table: Residual table name.
        model_version: Active registered model version.
        interval_method: Active interval method.

    Returns:
        The filtered residuals and their calibration run id.

    Raises:
        ValueError: If the interval method or table name is invalid.
    """
    table_name: str = validate_table_name(table)
    method: str = validate_interval_method(interval_method)
    if not spark.catalog.tableExists(table_name):
        return IntervalResiduals(residuals=None, calibration_run_id=None)
    predicate: str = (
        f"model_version = {sql_literal(model_version)} AND interval_method = {sql_literal(method)}"
    )
    frame: pd.DataFrame = (
        spark.read.table(table_name)
        .filter(predicate)
        .select(*INTERVAL_RESIDUAL_SERVING_COLUMNS)
        .toPandas()
    )
    if frame.empty:
        return IntervalResiduals(residuals=None, calibration_run_id=None)
    residuals: pd.DataFrame = frame.loc[:, list(RESIDUAL_BOOTSTRAP_COLUMNS)].copy()
    return IntervalResiduals(residuals=residuals, calibration_run_id=str(frame["run_id"].iloc[0]))


def load_serving_calibration(
    spark: SparkLike,
    *,
    interval_method: str,
    serving_version: str,
    residuals_table: str,
    calibration_table: str,
) -> ServingCalibration:
    """Resolve the calibration inputs for one serving run.

    Args:
        spark: Spark session adapter.
        interval_method: Active interval method.
        serving_version: Active registered model version.
        residuals_table: Interval residual table.
        calibration_table: Legacy calibration table.

    Returns:
        The calibration frame and optional bootstrap residuals/run id.

    Raises:
        ValueError: If the interval method or a table name is invalid.
    """
    method: str = validate_interval_method(interval_method)
    residuals_name: str = validate_table_name(residuals_table)
    calibration_name: str = validate_table_name(calibration_table)
    if method == "origin_bootstrap_v1":
        calibration: pd.DataFrame = pd.DataFrame(columns=["unique_id", "ds", "y", "y_hat"])
        loaded: IntervalResiduals = load_interval_residuals(
            spark,
            table=residuals_name,
            model_version=serving_version,
            interval_method=method,
        )
        return ServingCalibration(
            calibration=calibration,
            interval_residuals=loaded.residuals,
            calibration_run_id=loaded.calibration_run_id,
        )
    legacy: pd.DataFrame = spark.read.table(calibration_name).toPandas()
    legacy["ds"] = pd.to_datetime(legacy["ds"], utc=True)
    return ServingCalibration(calibration=legacy, interval_residuals=None, calibration_run_id=None)


def build_serving_issued_summary(
    *,
    origin_sql: str,
    last_finalized: pd.Timestamp,
    issued_at: datetime,
    issued_wall_at: datetime,
    clock_source: str,
    issued: Watermark,
    lag_alert_minutes: int,
    run_id: str,
    model_uri: str,
    reconciliation: str,
    interval_method: str,
    calibration_run_id: str | None,
    predictions: pd.DataFrame,
    missing_counts: Mapping[str, int],
    finished_at: datetime | None = None,
) -> dict[str, Any]:
    """Build the issued serving summary payload.

    Args:
        origin_sql: Issuance hour as Spark timestamp text.
        last_finalized: Last finalized data timestamp.
        issued_at: Effective issuance time.
        issued_wall_at: Wall-clock issuance time.
        clock_source: Clock mode used for the issuance.
        issued: Final issued watermark row.
        lag_alert_minutes: Lag alert threshold in minutes.
        run_id: Serving run id.
        model_uri: Served model URI.
        reconciliation: Reconciliation method.
        interval_method: Interval method.
        calibration_run_id: Residual calibration run id.
        predictions: Written prediction rows.
        missing_counts: Missing-hour counts per series.
        finished_at: Optional finish timestamp override for tests.

    Returns:
        The issued summary mapping.
    """
    level_counts: dict[str, int] = {
        str(key): int(value) for key, value in predictions.groupby("level").size().items()
    }
    finished: datetime = finished_at or datetime.now(UTC)
    return {
        "status": "issued",
        "origin": origin_sql,
        "data_through": last_finalized.isoformat(),
        "issued_at": issued_at.isoformat(),
        "issued_wall_at": issued_wall_at.isoformat(),
        "clock_source": clock_source,
        "clock_now": issued_at.isoformat(),
        "lag_minutes": issued.lag_minutes,
        "lag_alert": issued.lag_minutes > lag_alert_minutes,
        "run_id": run_id,
        "model_uri": model_uri,
        "reconciliation": reconciliation,
        "interval_method": interval_method,
        "calibration_run_id": calibration_run_id,
        "rows": len(predictions),
        "missing_hours": dict(missing_counts),
        "level_counts": level_counts,
        "series": int(predictions["series"].nunique()),
        "finished_at": finished.isoformat(),
    }


def build_serving_skip_summary(
    *,
    reason: str,
    origin_sql: str,
    last_finalized: pd.Timestamp,
    clock_source: str,
    issued_wall_at: datetime,
    run_id: str,
    now: datetime,
    existing: Watermark | None,
    include_existing: bool,
) -> dict[str, Any]:
    """Build a skipped serving summary payload.

    Args:
        reason: Human-readable skip reason.
        origin_sql: Issuance hour as Spark timestamp text.
        last_finalized: Last finalized data timestamp.
        clock_source: Clock mode used for the issuance.
        issued_wall_at: Wall-clock time of the run.
        run_id: Serving run id.
        now: Effective current time.
        existing: Existing watermark row, when present.
        include_existing: Whether to include fields from the existing row.

    Returns:
        The skipped summary mapping.
    """
    summary: dict[str, Any] = {
        "status": "skipped",
        "origin": origin_sql,
        "data_through": last_finalized.isoformat(),
        "clock_source": clock_source,
        "issued_wall_at": issued_wall_at.isoformat(),
        "reason": reason,
    }
    if include_existing:
        summary["existing_status"] = None if existing is None else existing.status
        summary["lease_owner"] = None if existing is None else existing.lease_owner
        summary["lease_until"] = None if existing is None else existing.lease_until
    summary["run_id"] = run_id
    summary["finished_at"] = now.isoformat()
    return summary


def build_failure_summary(
    error: Exception,
    *,
    origin_sql: str | None = None,
    data_through: str | None = None,
    run_id: str | None = None,
    finished_at: datetime | None = None,
) -> dict[str, Any]:
    """Build a failed-run summary payload.

    Args:
        error: Raised exception.
        origin_sql: Optional issuance hour.
        data_through: Optional last finalized timestamp.
        run_id: Optional serving run id.
        finished_at: Optional finish timestamp override for tests.

    Returns:
        The failure summary mapping.
    """
    summary: dict[str, Any] = {"status": "failed"}
    if origin_sql is not None:
        summary["origin"] = origin_sql
    if data_through is not None:
        summary["data_through"] = data_through
    summary["error"] = str(error)
    if run_id is not None:
        summary["run_id"] = run_id
    finished: datetime = finished_at or datetime.now(UTC)
    summary["finished_at"] = finished.isoformat()
    return summary


def serving_identity(summary: Mapping[str, Any]) -> ServingIdentity:
    """Extract the serving champion identity from a training summary.

    Args:
        summary: Training summary mapping.

    Returns:
        The registered version, model URI and active reconciliation method.

    Raises:
        ValueError: If the summary model URI or reconciliation method is
            malformed or outside the allowlist.
    """
    champion: Any = summary.get("champion") or {}
    if not isinstance(champion, Mapping):
        champion = {}
    model_uri: str = str(champion.get("model_uri") or "")
    reconciliation: str = str(champion.get("reconciliation") or summary.get("reconciliation") or "")
    return ServingIdentity(
        registered_version=str(champion.get("registered_version") or ""),
        model_uri=validate_model_uri(model_uri) if model_uri else "",
        reconciliation=validate_reconciliation(reconciliation) if reconciliation else "",
    )


def load_serving_identity(path: str) -> ServingIdentity:
    """Read a training summary file and extract the serving identity.

    Args:
        path: Training summary file path.

    Returns:
        The registered version and model URI.
    """
    return serving_identity(load_summary_json(path))


def load_monitoring_data_through(
    spark: SparkLike,
    *,
    table: str,
    services: Sequence[str] = SERVICES,
) -> pd.Timestamp | None:
    """Read the latest finalized actual hour from the gold hourly table.

    The timestamp is the maximum ``pickup_hour`` (naive New York local wall
    time) across the monitored services converted to UTC. It anchors the
    monitoring lookback so a future forecast horizon cannot shorten the window
    of realized hours.

    Args:
        spark: Spark session adapter.
        table: Gold hourly demand table.
        services: Channel series identifiers.

    Returns:
        The latest finalized UTC hour, or ``None`` when the table is absent or
        has no finalized rows.

    Raises:
        ValueError: If the table name is invalid.
    """
    table_name: str = validate_table_name(table)
    if not spark.catalog.tableExists(table_name):
        return None
    services_sql: str = ", ".join(sql_literal(service) for service in services)
    base: Any = spark.read.table(table_name).filter(f"service IN ({services_sql})")
    rows: list[Any] = base.agg({"pickup_hour": "max"}).collect()
    if not rows or rows[0][0] is None or bool(pd.isna(rows[0][0])):
        return None
    local: pd.Timestamp = pd.Timestamp(rows[0][0])
    if local.tzinfo is None:
        local = local.tz_localize(NEW_YORK_TIMEZONE, ambiguous=True, nonexistent="shift_forward")
    return local.tz_convert("UTC")


def load_monitoring_predictions(
    spark: SparkLike,
    *,
    table: str,
    lookback_days: int,
    data_through: pd.Timestamp | None,
    reconciliation: str,
    services: Sequence[str] = SERVICES,
) -> LoadedPredictions:
    """Load hourly reconciled predictions with the lookback cutoff in Spark.

    The cutoff is anchored to the latest finalized actual hour (``data_through``)
    instead of the maximum predicted target, so a full future forecast horizon
    does not shorten the realized lookback window. The Spark filter applies the
    level/variant predicates, the active reconciliation method, the required
    series list and the ``target_start_utc >= data_through - lookback_days``
    cutoff; only the four prediction columns are collected before latest-origin
    selection. An empty reconciliation (a legacy summary without an active
    method) yields no predictions.

    Args:
        spark: Spark session adapter.
        table: Predictions table.
        lookback_days: Lookback window in days.
        data_through: Latest finalized actual hour in UTC used to anchor the
            cutoff; ``None`` when no finalized actual hour is available.
        reconciliation: Active reconciliation method; rows written with another
            method are excluded so monitoring never mixes methods.
        services: Channel series identifiers.

    Returns:
        The latest-origin predictions and the UTC cutoff applied.

    Raises:
        ValueError: If the reconciliation method or table name is invalid.
    """
    table_name: str = validate_table_name(table)
    method: str = validate_reconciliation(reconciliation) if reconciliation else ""
    empty: pd.DataFrame = pd.DataFrame(columns=["series", "ds", "y_hat"])
    if data_through is None:
        return LoadedPredictions(predictions=empty, cutoff=None)
    anchor: pd.Timestamp = pd.Timestamp(data_through)
    if anchor.tzinfo is None:
        anchor = anchor.tz_localize("UTC")
    cutoff: pd.Timestamp = anchor - timedelta(days=lookback_days)
    if not method or not spark.catalog.tableExists(table_name):
        return LoadedPredictions(predictions=empty, cutoff=cutoff)
    base: Any = spark.read.table(table_name).where("level = 'hour' AND variant = 'reconciled'")
    services_sql: str = ", ".join(sql_literal(service) for service in services)
    predicate: str = (
        f"series IN ({services_sql}) AND reconciliation = {sql_literal(method)} "
        f"AND target_start_utc >= TIMESTAMP {sql_literal(sql_timestamp(cutoff))}"
    )
    frame: pd.DataFrame = base.filter(predicate).select(*MONITORING_PREDICTION_COLUMNS).toPandas()
    if frame.empty:
        return LoadedPredictions(predictions=empty, cutoff=cutoff)
    frame["ds"] = pd.to_datetime(frame["target_start_utc"], utc=True)
    frame["origin"] = pd.to_datetime(frame["origin"], utc=True)
    frame = frame.sort_values(["series", "ds", "origin"]).drop_duplicates(
        ["series", "ds"], keep="last"
    )
    result: pd.DataFrame = frame.loc[:, ["series", "ds", "y_hat"]].reset_index(drop=True)
    return LoadedPredictions(predictions=result, cutoff=cutoff)


def load_monitoring_actuals(
    spark: SparkLike,
    *,
    table: str,
    cutoff: pd.Timestamp | None,
    lag_hours: int = 168,
    services: Sequence[str] = SERVICES,
) -> pd.DataFrame:
    """Read finalized hourly demand and rebuild the model series.

    When ``cutoff`` is present the Spark filter keeps only the channels and the
    hours needed for the lag-7 baseline of the monitored windows
    (``cutoff - lag_hours`` converted to New York local wall time). The select
    prunes to the three gold columns before ``toPandas``.

    Args:
        spark: Spark session adapter.
        table: Gold hourly demand table.
        cutoff: UTC lookback cutoff, or ``None`` for the full read.
        lag_hours: Lag-7 lookback in hours.
        services: Channel series identifiers.

    Returns:
        Rows with ``series``, UTC ``ds`` and ``y``.

    Raises:
        ValueError: If the table name is invalid.
    """
    table_name: str = validate_table_name(table)
    source: Any = spark.read.table(table_name)
    gold: pd.DataFrame
    if cutoff is not None:
        threshold: pd.Timestamp = pd.Timestamp(cutoff)
        if threshold.tzinfo is None:
            threshold = threshold.tz_localize("UTC")
        threshold = threshold - timedelta(hours=lag_hours)
        local_threshold: pd.Timestamp = threshold.tz_convert(NEW_YORK_TIMEZONE).tz_localize(None)
        services_sql: str = ", ".join(sql_literal(service) for service in services)
        predicate: str = (
            f"service IN ({services_sql}) "
            f"AND pickup_hour >= TIMESTAMP {sql_literal(sql_timestamp(local_threshold))}"
        )
        filtered_gold: pd.DataFrame = (
            source.filter(predicate).select("service", "pickup_hour", "trips").toPandas()
        )
        if filtered_gold.empty:
            gold = source.select("service", "pickup_hour", "trips").toPandas()
        else:
            gold = filtered_gold
    else:
        gold = source.select("service", "pickup_hour", "trips").toPandas()
    series: pd.DataFrame = filter_for_metrics(build_model_series(gold))
    return series.loc[:, ["unique_id", "ds", "y"]].rename(columns={"unique_id": "series"})


def load_monitoring_baseline(spark: SparkLike, *, table: str, version: str) -> pd.DataFrame:
    """Read the monitoring baseline of the serving version.

    Args:
        spark: Spark session adapter.
        table: Baseline table.
        version: Registered serving version.

    Returns:
        Rows with ``series`` and ``r0``; empty when no baseline is available.

    Raises:
        ValueError: If the table name is invalid.
    """
    table_name: str = validate_table_name(table)
    columns: list[str] = ["series", "r0"]
    if not version or not spark.catalog.tableExists(table_name):
        return pd.DataFrame(columns=columns)
    frame: pd.DataFrame = (
        spark.read.table(table_name)
        .filter(f"registered_version = {sql_literal(version)}")
        .select("series", "r0")
        .toPandas()
    )
    return frame.loc[:, columns].reset_index(drop=True)


def evaluate_monitoring_run(
    predictions: pd.DataFrame,
    actuals: pd.DataFrame,
    baseline_source: pd.DataFrame,
    baseline: pd.DataFrame,
    *,
    lookback_days: int,
    policy: AlertPolicy,
    model_uri: str,
    run_id: str,
    created_at: datetime,
) -> MonitoringEvaluation:
    """Build the monitored windows, alert evaluation and monitoring table.

    The lookback cutoff is anchored to the latest finalized actual hour
    (``actuals["ds"].max()``) instead of the maximum predicted target, so a
    future forecast horizon does not shorten the realized lookback window.

    Args:
        predictions: Predictions after the Spark cutoff.
        actuals: Finalized actual rows.
        baseline_source: History with the lag-7 baseline attached.
        baseline: Per-series ``r0`` baseline.
        lookback_days: Lookback window in days.
        policy: Alert policy.
        model_uri: Monitored champion URI.
        run_id: Monitoring run id.
        created_at: Row creation timestamp.

    Returns:
        The filtered predictions, windows, evaluated rows, table and decision.
    """
    if actuals.empty:
        filtered_predictions: pd.DataFrame = predictions.iloc[0:0].copy()
    else:
        anchor: pd.Timestamp = pd.Timestamp(actuals["ds"].max())
        cutoff: pd.Timestamp = anchor - timedelta(days=lookback_days)
        filtered_predictions = predictions.loc[predictions["ds"] >= cutoff].copy()
    merged: pd.DataFrame = filtered_predictions.merge(actuals, on=["series", "ds"], how="inner")
    merged["level"] = "hour"
    merged = merged.merge(
        baseline_source.loc[:, ["series", "ds", "y_lag7"]],
        on=["series", "ds"],
        how="left",
    )
    windows: pd.DataFrame = window_relative_error(merged)
    evaluated: pd.DataFrame = evaluate_windows(windows, baseline, policy)
    table: pd.DataFrame = build_monitoring_table(
        evaluated, model_uri=model_uri, run_id=run_id, created_at=created_at
    )
    decision: dict[str, object] = retrain_decision(evaluated)
    if evaluated.empty:
        latest_evaluated: pd.DataFrame = evaluated.copy()
    else:
        latest_evaluated = (
            evaluated.assign(_order=pd.to_datetime(evaluated["window_start"]))
            .sort_values(["series", "_order"])
            .groupby("series", sort=False)
            .tail(1)
        )
    return MonitoringEvaluation(
        predictions=filtered_predictions,
        merged=merged,
        windows=windows,
        evaluated=evaluated,
        table=table,
        decision=decision,
        latest_evaluated=latest_evaluated,
    )


def build_monitoring_no_predictions_summary(
    *,
    version: str,
    model_uri: str,
    run_id: str,
    now: datetime,
) -> dict[str, Any]:
    """Build the monitoring summary for a run without predictions.

    Args:
        version: Serving registered version.
        model_uri: Serving model URI.
        run_id: Monitoring run id.
        now: Run timestamp.

    Returns:
        The summary mapping.
    """
    return {
        "status": "no-predictions",
        "serving_version": version,
        "model_uri": model_uri,
        "run_id": run_id,
        "finished_at": now.isoformat(),
    }


def build_monitoring_no_windows_summary(
    *,
    version: str,
    model_uri: str,
    run_id: str,
    predictions: pd.DataFrame,
    actuals: pd.DataFrame,
    monitoring_table: bool,
    finished_at: datetime | None = None,
) -> dict[str, Any]:
    """Build the monitoring summary for a run without overlapping windows.

    Args:
        version: Serving registered version.
        model_uri: Serving model URI.
        run_id: Monitoring run id.
        predictions: Predictions after the lookback cutoff.
        actuals: Finalized actual rows.
        monitoring_table: Whether ``gold_monitoring`` exists.
        finished_at: Optional finish timestamp override for tests.

    Returns:
        The summary mapping.
    """
    finished: datetime = finished_at or datetime.now(UTC)
    return {
        "status": "no-windows",
        "reason": "predictions and actuals do not overlap",
        "serving_version": version,
        "model_uri": model_uri,
        "run_id": run_id,
        "predictions_min": pd.Timestamp(predictions["ds"].min()).isoformat(),
        "predictions_max": pd.Timestamp(predictions["ds"].max()).isoformat(),
        "actuals_max": pd.Timestamp(actuals["ds"].max()).isoformat(),
        "monitoring_table": monitoring_table,
        "windows_written": 0,
        "finished_at": finished.isoformat(),
    }


def build_monitoring_summary(
    *,
    version: str,
    model_uri: str,
    run_id: str,
    evaluation: MonitoringEvaluation,
    baseline: pd.DataFrame,
    monitoring_table: bool,
    finished_at: datetime | None = None,
) -> dict[str, Any]:
    """Build the monitoring summary for a run that evaluated windows.

    ``alerts`` and ``retrain_requested`` reflect each series' latest completed
    window, while ``dq_alerts`` still reports a trailing incomplete window.

    Args:
        version: Serving registered version.
        model_uri: Serving model URI.
        run_id: Monitoring run id.
        evaluation: Evaluation result.
        baseline: Per-series ``r0`` baseline.
        monitoring_table: Whether ``gold_monitoring`` exists.
        finished_at: Optional finish timestamp override for tests.

    Returns:
        The summary mapping.
    """
    finished: datetime = finished_at or datetime.now(UTC)
    latest_evaluated: pd.DataFrame = evaluation.latest_evaluated
    alerts: int
    completed_columns: set[str] = {"series", "window_start", "alert", "complete"}
    if not evaluation.evaluated.empty and completed_columns.issubset(evaluation.evaluated.columns):
        ordered: pd.DataFrame = evaluation.evaluated.assign(
            _order=pd.to_datetime(evaluation.evaluated["window_start"], errors="coerce")
        ).sort_values(["series", "_order"], kind="mergesort")
        latest_completed: pd.DataFrame = (
            ordered.loc[ordered["complete"].astype(bool)].groupby("series", sort=False).tail(1)
        )
        alerts = int(latest_completed["alert"].astype(bool).sum())
    else:
        alerts = int(latest_evaluated["alert"].sum()) if not latest_evaluated.empty else 0
    return {
        "status": "ok" if not baseline.empty else "baseline-missing",
        "serving_version": version,
        "model_uri": model_uri,
        "run_id": run_id,
        "windows": len(evaluation.evaluated),
        "windows_written": len(evaluation.table),
        "monitoring_table": monitoring_table,
        "alerts": alerts,
        "dq_alerts": (int(latest_evaluated["dq_alert"].sum()) if not latest_evaluated.empty else 0),
        "retrain_requested": bool(evaluation.decision["requested"]),
        "retrain_context": evaluation.decision,
        "latest_window": (
            None
            if evaluation.evaluated.empty
            else pd.Timestamp(evaluation.evaluated["window_start"].max()).isoformat()
        ),
        "finished_at": finished.isoformat(),
    }


def write_monitoring_table(
    spark: SparkLike,
    table: pd.DataFrame,
    *,
    schema: Any,
    table_name: str,
) -> None:
    """Merge evaluated monitoring windows, maturing incomplete rows until finalized.

    New windows are inserted. A matching row whose stored ``complete`` flag is
    false is updated while the window is still incomplete, so a first-seen
    partial UTC-day row matures once the full 24 hours are observed. A row
    stored with ``complete = true`` is frozen and later runs do not rewrite it.

    Args:
        spark: Spark session adapter.
        table: Rows from :func:`build_monitoring_table`.
        schema: Schema for the empty first run.
        table_name: Target monitoring table.

    Raises:
        ValueError: If the table name is invalid.
    """
    name: str = validate_table_name(table_name)
    if table.empty:
        if not spark.catalog.tableExists(name):
            spark.createDataFrame([], schema=schema).write.format("delta").saveAsTable(name)
        return
    frame: Any = spark.createDataFrame(table)
    if not spark.catalog.tableExists(name):
        frame.write.format("delta").saveAsTable(name)
        return
    view: str = f"_gold_monitoring_{uuid.uuid4().hex}"
    frame.createOrReplaceTempView(view)
    spark.sql(
        f"MERGE INTO {name} AS target USING {view} AS source "
        "ON target.series = source.series "
        "AND target.level = source.level "
        "AND target.window_start = source.window_start "
        "WHEN MATCHED AND target.complete = false THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *"
    )


def run_train_forecast(
    spark: SparkLike,
    *,
    config_path: str,
    result_dir: str,
    hourly_table: str,
    experiment: str,
    registered_model: str,
    champion_alias: str,
    baseline_table: str,
    calibration_table: str,
    interval_residuals_table: str,
    smoke: bool,
    logger: MlflowLogger,
    client: MlflowClientLike,
    flavor: ModelFlavor,
    display_fn: Callable[[Any], None] | None = None,
    now: datetime | None = None,
    finished_at: datetime | None = None,
) -> dict[str, Any]:
    """Run the hourly training notebook end to end and persist its summary.

    Args:
        spark: Spark session adapter.
        config_path: Path to the forecast configuration JSON.
        result_dir: Directory for ``summary.json``.
        hourly_table: Gold hourly demand table.
        experiment: MLflow experiment name.
        registered_model: Registered model name.
        champion_alias: Champion alias name.
        baseline_table: Monitoring baseline table.
        calibration_table: Legacy calibration table.
        interval_residuals_table: Interval residual table.
        smoke: Whether this is a smoke run.
        logger: MLflow logging adapter.
        client: MLflow registry client adapter.
        flavor: MLforecast flavor adapter.
        display_fn: Optional display callback for the selection report.
        now: Optional decision timestamp override for tests.
        finished_at: Optional finish timestamp override for tests.

    Returns:
        The training summary mapping.

    Raises:
        Exception: Re-raises the failure after persisting the failure summary.
    """
    summary_path: str = f"{result_dir}/summary.json"
    try:
        hourly_name: str = validate_table_name(hourly_table)
        baseline_name: str = validate_table_name(baseline_table)
        calibration_name: str = validate_table_name(calibration_table)
        residuals_name: str = validate_table_name(interval_residuals_table)
        config: ForecastConfig = load_forecast_config(config_path)
        budget: TuningBudget = config.tuning["smoke" if smoke else "full"]
        gold: pd.DataFrame = (
            spark.read.table(hourly_name).select("service", "pickup_hour", "trips").toPandas()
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
        selection: SelectionResult = run_selection(
            config,
            raw_series,
            budget,
            logger=logger,
            experiment=experiment,
            smoke=smoke,
        )
        if display_fn is not None:
            display_fn(selection.report)
        best: dict[str, Any] = selection.best
        best_scheme_name: str = selection.best_scheme_name
        best_family: str = selection.best_family
        best_reconciliation: str = selection.best_reconciliation
        best_selected: dict[str, Any] = selection.best_selected
        fitted: ChampionFit = fit_champion(
            raw_series,
            config,
            budget,
            best=best,
            best_selected=best_selected,
        )
        champion: Any = fitted.champion
        champion_name: str = fitted.champion_name
        weekly: bool = fitted.weekly
        candidate_used: bool = fitted.candidate_used
        train_and_val: pd.DataFrame = fitted.train_and_val
        registration: RegistrationResult = register_champion(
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
            smoke=smoke,
            logger=logger,
            flavor=flavor,
            client=client,
            registered_model=registered_model,
        )
        version: int | str = registration.version
        candidate_uri: str = registration.candidate_uri
        calibration: pd.DataFrame = registration.calibration
        load_check_rows: int = registration.load_check_rows
        run_id: str = registration.run_id
        baseline: BaselineResult = build_baseline_rows(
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
        write_baseline_table(spark, baseline_rows, table=baseline_name)
        previous_summary: dict[str, Any] = load_summary_json(summary_path)
        serving_block: dict[str, Any] = dict(previous_summary.get("champion") or {})
        holdout: HoldoutResult = evaluate_august_holdout(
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
            logger=logger,
            client=client,
            flavor=flavor,
            registered_model=registered_model,
        )
        interval: IntervalCalibration = build_interval_calibration(
            champion,
            train_and_val,
            config,
            model_name=champion_name,
            model_version=str(version),
            run_id=run_id,
            smoke=smoke,
        )
        if interval.gates is not None:
            print(f"interval calibration gates: {json.dumps(interval.gates, default=str)}")
        decision_time: datetime = now if now is not None else datetime.now(UTC)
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
        promotion: PromotionOutcome = apply_promotion_guard(
            previous_summary=previous_summary,
            candidate_block=candidate_block,
            candidate_uri=candidate_uri,
            challenger_r=holdout.challenger_r,
            champion_r=holdout.champion_r,
            dm_pvalue=holdout.dm_pvalue,
            interval_gates=interval.gates,
            interval_method=interval.method,
            version=version,
            smoke=smoke,
            holdout_available=holdout.holdout_available,
            now=decision_time,
            client=client,
            registered_model=registered_model,
            alias_name=champion_alias,
        )
        champion_block: Mapping[str, Any] = promotion.champion_block
        champion_version: str = str(champion_block.get("registered_version") or "")
        champion_method: str = str(
            champion_block.get("interval_method") or interval.method or "legacy"
        )
        effective_version: str = str(version)
        serving_interval: IntervalCalibration = interval
        if promotion.decision.action != "promote":
            if not champion_version or champion_method == "legacy":
                serving_interval = IntervalCalibration(
                    method="legacy", residuals=None, report=None, gates=None
                )
                if champion_version:
                    effective_version = champion_version
            elif champion_version == str(version) and champion_method == interval.method:
                effective_version = champion_version
            else:
                effective_version = champion_version
                serving_uri: str = str(
                    champion_block.get("model_uri")
                    or f"models:/{registered_model}/{champion_version}"
                )
                serving_model: Any = flavor.load_model(model_uri=serving_uri)
                serving_name: str = str(next(iter(serving_model.models_)))
                serving_interval = build_interval_calibration(
                    serving_model,
                    train_and_val,
                    config,
                    model_name=serving_name,
                    model_version=champion_version,
                    run_id=run_id,
                    smoke=smoke,
                    method=champion_method,
                )
        artifacts: IntervalArtifactsResult = persist_interval_artifacts(
            spark,
            calibration=calibration,
            calibration_table=calibration_name,
            promoted=promotion.decision.action == "promote",
            interval=interval,
            serving_interval=serving_interval,
            model_version=effective_version,
            result_dir=result_dir,
            residuals_table=residuals_name,
        )
        completed_at: datetime = finished_at if finished_at is not None else datetime.now(UTC)
        summary: dict[str, Any] = build_training_summary(
            config=config,
            smoke=smoke,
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
            finished_at=completed_at,
        )
        write_summary_json(summary_path, summary)
        print(json.dumps(summary, indent=2, default=str))
        return summary
    except Exception as exc:
        failed_at: datetime = finished_at if finished_at is not None else datetime.now(UTC)
        failure: dict[str, Any] = build_failure_summary(exc, finished_at=failed_at)
        write_summary_json(summary_path, failure)
        print(json.dumps(failure, indent=2, default=str))
        raise


def run_monitor_forecast(
    spark: SparkLike,
    *,
    monitoring_schema: Any,
    lookback_days: int,
    delta: float,
    consecutive: int,
    hourly_table: str,
    predictions_table: str,
    monitoring_table: str,
    baseline_table: str,
    train_summary_path: str,
    result_dir: str,
    now: datetime | None = None,
    run_id: str | None = None,
    finished_at: datetime | None = None,
) -> dict[str, Any]:
    """Run the hourly monitoring notebook end to end and persist its summary.

    Args:
        spark: Spark session adapter.
        monitoring_schema: Spark schema for the empty first monitoring write.
        lookback_days: Lookback window in days.
        delta: Alert relative-error threshold.
        consecutive: Consecutive breaches required for an alert.
        hourly_table: Gold hourly demand table.
        predictions_table: Serving predictions table.
        monitoring_table: Monitoring output table.
        baseline_table: Monitoring baseline table.
        train_summary_path: Training summary path used for serving identity.
        result_dir: Directory for ``summary.json``.
        now: Optional evaluation timestamp override for tests.
        run_id: Optional run identifier override for tests.
        finished_at: Optional finish timestamp override for tests.

    Returns:
        The monitoring summary mapping.

    Raises:
        Exception: Re-raises the failure after persisting the failure summary.
    """
    summary_path: str = f"{result_dir}/summary.json"
    try:
        hourly_name: str = validate_table_name(hourly_table)
        predictions_name: str = validate_table_name(predictions_table)
        monitoring_name: str = validate_table_name(monitoring_table)
        baseline_name: str = validate_table_name(baseline_table)
        current: datetime = now if now is not None else datetime.now(UTC)
        monitor_run_id: str = run_id if run_id is not None else str(uuid.uuid4())
        identity: ServingIdentity = load_serving_identity(train_summary_path)
        version: str = identity.registered_version
        model_uri: str = identity.model_uri
        data_through: pd.Timestamp | None = None
        if spark.catalog.tableExists(predictions_name):
            data_through = load_monitoring_data_through(spark, table=hourly_name)
        loaded_predictions: LoadedPredictions = load_monitoring_predictions(
            spark,
            table=predictions_name,
            lookback_days=lookback_days,
            data_through=data_through,
            reconciliation=identity.reconciliation,
        )
        predictions: pd.DataFrame = loaded_predictions.predictions
        actuals: pd.DataFrame = load_monitoring_actuals(
            spark, table=hourly_name, cutoff=loaded_predictions.cutoff
        )
        if actuals.empty:
            raise ValueError("gold_demand_hourly has no finalized rows")
        baseline_source: pd.DataFrame = attach_lag7_baseline(actuals)
        if predictions.empty:
            no_predictions: dict[str, Any] = build_monitoring_no_predictions_summary(
                version=version,
                model_uri=model_uri,
                run_id=monitor_run_id,
                now=current,
            )
            write_summary_json(summary_path, no_predictions)
            print(json.dumps(no_predictions, indent=2, default=str))
            return no_predictions
        baseline: pd.DataFrame = load_monitoring_baseline(
            spark, table=baseline_name, version=version
        )
        evaluation: MonitoringEvaluation = evaluate_monitoring_run(
            predictions,
            actuals,
            baseline_source,
            baseline,
            lookback_days=lookback_days,
            policy=AlertPolicy(delta=delta, consecutive=consecutive),
            model_uri=model_uri,
            run_id=monitor_run_id,
            created_at=current,
        )
        write_monitoring_table(
            spark,
            evaluation.table,
            schema=monitoring_schema,
            table_name=monitoring_name,
        )
        table_exists: bool = bool(spark.catalog.tableExists(monitoring_name))
        if evaluation.table.empty:
            empty: dict[str, Any] = build_monitoring_no_windows_summary(
                version=version,
                model_uri=model_uri,
                run_id=monitor_run_id,
                predictions=evaluation.predictions,
                actuals=actuals,
                monitoring_table=table_exists,
                finished_at=finished_at,
            )
            write_summary_json(summary_path, empty)
            print(json.dumps(empty, indent=2, default=str))
            return empty
        summary: dict[str, Any] = build_monitoring_summary(
            version=version,
            model_uri=model_uri,
            run_id=monitor_run_id,
            evaluation=evaluation,
            baseline=baseline,
            monitoring_table=table_exists,
            finished_at=finished_at,
        )
        write_summary_json(summary_path, summary)
        print(json.dumps(summary, indent=2, default=str))
        return summary
    except Exception as exc:
        failed_at: datetime = finished_at if finished_at is not None else datetime.now(UTC)
        failure: dict[str, Any] = build_failure_summary(exc, finished_at=failed_at)
        write_summary_json(summary_path, failure)
        print(json.dumps(failure, indent=2, default=str))
        raise


__all__: list[str] = [
    "INTERVAL_RESIDUAL_SERVING_COLUMNS",
    "BaselineResult",
    "ChampionFit",
    "HoldoutResult",
    "IntervalArtifactsResult",
    "IntervalCalibration",
    "IntervalResiduals",
    "LoadedPredictions",
    "MonitoringEvaluation",
    "PromotionOutcome",
    "RegistrationResult",
    "SelectionResult",
    "ServingCalibration",
    "ServingIdentity",
    "ServingSelection",
    "apply_promotion_guard",
    "build_baseline_rows",
    "build_failure_summary",
    "build_interval_calibration",
    "build_monitoring_no_predictions_summary",
    "build_monitoring_no_windows_summary",
    "build_monitoring_summary",
    "build_serving_issued_summary",
    "build_serving_skip_summary",
    "build_training_summary",
    "evaluate_august_holdout",
    "evaluate_monitoring_run",
    "fit_champion",
    "load_interval_residuals",
    "load_monitoring_actuals",
    "load_monitoring_baseline",
    "load_monitoring_data_through",
    "load_monitoring_predictions",
    "load_serving_calibration",
    "load_serving_identity",
    "load_summary_json",
    "monitoring_windows",
    "persist_interval_artifacts",
    "production_model_exists",
    "register_champion",
    "run_monitor_forecast",
    "run_selection",
    "run_train_forecast",
    "select_serving_configuration",
    "serving_identity",
    "set_stage",
    "sql_literal",
    "sql_timestamp",
    "tag_version",
    "write_baseline_table",
    "write_monitoring_table",
    "write_summary_json",
]
