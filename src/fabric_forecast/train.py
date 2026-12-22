"""Two-phase training helpers.

Selection fits on the scheme's train window and evaluates on validation. The
final champion refits the chosen scheme/family on ``train + val``; August is
never used for selection or refit. The helpers are thin so the notebook owns
the split slicing and MLflow logging.
"""

from __future__ import annotations

import copy
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import numpy as np
import pandas as pd

from fabric_forecast.config import ForecastConfig, SplitScheme, TuningBudget
from fabric_forecast.horizon import ForecastOrigin, forecast_path
from fabric_forecast.intervals import PINBALL_QUANTILES, metrics_by, pinball_loss
from fabric_forecast.reconcile import (
    DAY_HOURS,
    SERVICES,
    TOTAL,
    WEEK_HOURS,
    bootstrap_interval_paths,
    reconcile_cross_sectional,
)
from fabric_forecast.schema import NEW_YORK_TIMEZONE
from fabric_forecast.select import SEASONALITY_HOURS, mase_by_series, wape
from fabric_forecast.series import OBSERVATION_FLAG_COLUMNS, filter_for_metrics
from fabric_forecast.tune import (
    AutomlFactory,
    build_automlforecast,
    default_models,
    prediction_intervals,
)

WINDOW_KINDS: tuple[str, ...] = ("train", "val", "test")
TUNING_MODEL_COLUMN: str = "model"
_AUTOML_ONLY_FIT_KEYS: frozenset[str] = frozenset(
    {
        "n_windows",
        "h",
        "num_samples",
        "optimize_kwargs",
        "optimize",
        "step_size",
        "refit",
        "input_size",
        "loss",
        "cv_splits",
        "fitted",
        "prediction_intervals",
        "id_col",
        "time_col",
        "target_col",
        "weight_col",
    }
)


def _observation_columns(frame: pd.DataFrame, columns: Sequence[str]) -> list[str]:
    """Return model columns plus the DST/missing flags present in ``frame``.

    Args:
        frame: Source frame that may carry the series flags.
        columns: Base model columns to keep.

    Returns:
        The base columns followed by the available flag columns.
    """
    flags: list[str] = [flag for flag in OBSERVATION_FLAG_COLUMNS if flag in frame.columns]
    return [*columns, *flags]


def _observed_rows(frame: pd.DataFrame) -> pd.DataFrame:
    """Drop rows flagged ``is_dst_missing`` or ``is_dst_fold`` when present.

    Args:
        frame: Observation frame that may carry the series flags.

    Returns:
        A copy without flagged rows; frames without flag columns pass through.
    """
    if not any(flag in frame.columns for flag in OBSERVATION_FLAG_COLUMNS):
        return frame.copy()
    return filter_for_metrics(frame)


def window_frame(scheme: SplitScheme, frame: pd.DataFrame, kind: str) -> pd.DataFrame:
    """Filter a series frame to a scheme window.

    Args:
        scheme: Split scheme.
        frame: Model series with ``ds``.
        kind: ``train``, ``val`` or ``test``.

    Returns:
        Rows whose New York local month is inside the inclusive window.

    Raises:
        ValueError: If ``kind`` is unknown.
    """
    if kind not in WINDOW_KINDS:
        raise ValueError(f"unknown window: {kind}")
    start: str = str(getattr(scheme, f"{kind}_start"))
    end: str = str(getattr(scheme, f"{kind}_end"))
    months: pd.Series = frame["ds"].dt.tz_convert(NEW_YORK_TIMEZONE).dt.strftime("%Y-%m")
    mask: pd.Series = (months >= start) & (months <= end)
    return frame.loc[mask].copy()


def horizon_steps(frame: pd.DataFrame, *, id_col: str = "unique_id", time_col: str = "ds") -> int:
    """Return the number of hourly rows per series in a window.

    Args:
        frame: Window rows.
        id_col: Series identifier column.
        time_col: Timestamp column.

    Returns:
        The common row count.

    Raises:
        ValueError: If the series have different lengths or the window is empty.
    """
    counts: pd.Series = frame.groupby(id_col)[time_col].count()
    if counts.empty:
        raise ValueError("the window is empty")
    if int(counts.nunique()) != 1:
        raise ValueError("the window series have different lengths")
    return int(counts.iloc[0])


def predict_window(
    forecast: Any,
    frame: pd.DataFrame,
    *,
    model_name: str,
    id_col: str = "unique_id",
    time_col: str = "ds",
) -> pd.DataFrame:
    """Predict the rows of a validation window with a fitted model.

    Args:
        forecast: Fitted ``MLForecast``-compatible model.
        frame: Window rows (supplies the horizon length).
        model_name: Model column to select.
        id_col: Series identifier column.
        time_col: Timestamp column.

    Returns:
        ``id_col``, ``time_col`` and ``y_hat`` rows.

    Raises:
        ValueError: If the model column is missing.
    """
    steps: int = horizon_steps(frame, id_col=id_col, time_col=time_col)
    predictions: pd.DataFrame = forecast.predict(h=steps)
    if model_name not in predictions.columns:
        raise ValueError(f"model column {model_name!r} is missing from predict()")
    return predictions[[id_col, time_col, model_name]].rename(columns={model_name: "y_hat"})


def wape_by_level(
    actuals: pd.DataFrame,
    predictions: pd.DataFrame,
    *,
    id_col: str = "unique_id",
    time_col: str = "ds",
    target_col: str = "y",
    prediction_col: str = "y_hat",
) -> dict[str, float]:
    """Compute city-level WAPE at the hour, day and week levels.

    The levels are exact 24 h / 168 h blocks from the window start. Channels
    are summed per timestamp before the metric.

    Args:
        actuals: Realized channel rows.
        predictions: Channel point forecasts.
        id_col: Series identifier column.
        time_col: Timestamp column.
        target_col: Target column.
        prediction_col: Point forecast column.

    Returns:
        A mapping with ``wape_hour``, ``wape_day`` and ``wape_week``.

    Raises:
        ValueError: If the merge is empty.
    """
    merged: pd.DataFrame = actuals[[id_col, time_col, target_col]].merge(
        predictions[[id_col, time_col, prediction_col]],
        on=[id_col, time_col],
        how="inner",
    )
    if merged.empty:
        raise ValueError("the actual and predicted windows do not overlap")
    totals: pd.DataFrame = merged.groupby(time_col, as_index=False)[
        [target_col, prediction_col]
    ].sum()
    start: pd.Timestamp = pd.Timestamp(totals[time_col].min())
    metrics: dict[str, float] = {}
    for level, hours in (("hour", 1), ("day", 24), ("week", 168)):
        block: pd.Series = (
            (pd.to_datetime(totals[time_col]) - start).dt.total_seconds() // (3600 * hours)
        ).astype(int)
        totals["block"] = block
        grouped: pd.DataFrame = totals.groupby("block", as_index=False)[
            [target_col, prediction_col]
        ].sum()
        metrics[f"wape_{level}"] = wape(grouped[target_col], grouped[prediction_col])
    return metrics


def evaluate_base(
    forecast: Any,
    actuals: pd.DataFrame,
    train: pd.DataFrame,
    *,
    model_name: str,
    seasonality: int = 168,
) -> dict[str, float]:
    """Evaluate a family on a validation window (base forecasts).

    Args:
        forecast: Fitted ``MLForecast``-compatible model.
        actuals: Validation rows.
        train: In-sample rows for the MASE scale.
        model_name: Model column to select.
        seasonality: Scale lag (168).

    Returns:
        ``mase_mean``, per-channel MASE and the level WAPEs.
    """
    predictions: pd.DataFrame = predict_window(forecast, actuals, model_name=model_name)
    by_series: pd.DataFrame = mase_by_series(actuals, predictions, train, seasonality=seasonality)
    result: dict[str, float] = {"mase_mean": float(by_series["mase"].mean())}
    for _, row in by_series.iterrows():
        result[f"mase_{row['series']}"] = float(row["mase"])
    result.update(wape_by_level(actuals, predictions))
    return result


def build_calibration_frame(
    champion: Any,
    frame: pd.DataFrame,
    *,
    model_name: str,
    weeks: int = 8,
) -> pd.DataFrame:
    """Build a held-out calibration frame from the final champion.

    The champion's configuration (lags, transforms, date features and fitted
    estimator) is cloned and refit on the data before the last ``weeks`` weeks;
    the held-out window is then predicted and merged with the realized target.
    The result is the calibration input for the reconciled conformal intervals.
    Flagged ``is_dst_missing``/``is_dst_fold`` rows stay in the gap-free model
    input (with their imputed values) but are excluded from the returned
    calibration observations.

    Args:
        champion: Fitted final ``MLForecast``.
        frame: Train plus validation rows (``unique_id``, ``ds``, ``y`` and
            optionally the DST/missing flags).
        model_name: Model column to select.
        weeks: Held-out calibration length in weeks.

    Returns:
        ``unique_id``, ``ds``, ``y`` and ``y_hat`` rows without flagged
        observations; ``y`` and ``y_hat`` are cast to ``float64`` so the Delta
        table keeps a stable schema across model families.

    Raises:
        ValueError: If the calibration split leaves no rows or the model column
            is missing.
    """
    if weeks <= 0:
        raise ValueError("weeks must be positive")
    end: pd.Timestamp = pd.Timestamp(frame["ds"].max())
    start: pd.Timestamp = end - pd.Timedelta(hours=weeks * 7 * 24) + pd.Timedelta(hours=1)
    base_columns: list[str] = ["unique_id", "ds", "y"]
    observation_columns: list[str] = _observation_columns(frame, base_columns)
    input_columns: list[str] = [
        column for column in frame.columns if column not in OBSERVATION_FLAG_COLUMNS
    ]
    fit_frame: pd.DataFrame = frame.loc[frame["ds"] < start, input_columns]
    calibration_window: pd.DataFrame = frame.loc[frame["ds"] >= start]
    if fit_frame.empty or calibration_window.empty:
        raise ValueError("the calibration split leaves no rows")
    clone: Any = copy.deepcopy(champion)
    clone.fit(fit_frame)
    steps: int = horizon_steps(calibration_window)
    predictions: pd.DataFrame = clone.predict(h=steps)
    if model_name not in predictions.columns:
        raise ValueError(f"model column {model_name!r} is missing from predict()")
    merged: pd.DataFrame = (
        predictions[["unique_id", "ds", model_name]]
        .rename(columns={model_name: "y_hat"})
        .merge(
            calibration_window[observation_columns],
            on=["unique_id", "ds"],
            how="inner",
        )
    )
    calibration: pd.DataFrame = (
        _observed_rows(merged).loc[:, ["unique_id", "ds", "y", "y_hat"]].copy()
    )
    calibration["y"] = calibration["y"].astype("float64")
    calibration["y_hat"] = calibration["y_hat"].astype("float64")
    return calibration


def weekly_lag_present(selected: Mapping[str, Mapping[str, Any]]) -> bool:
    """Return whether any tuned configuration includes the 168-hour lag.

    Args:
        selected: Output of :func:`fabric_forecast.tune.selected_configuration`.

    Returns:
        ``True`` when a selected configuration has ``168`` in its lags.
    """
    for configuration in selected.values():
        init: Mapping[str, Any] = configuration.get("mlf_init_params", configuration)
        lags: Sequence[Any] = init.get("lags") or []
        if 168 in lags:
            return True
    return False


def fit_weekly_lag_candidate(
    train: pd.DataFrame,
    config: ForecastConfig,
    estimator: Any,
    *,
    budget: TuningBudget,
    model_name: str = "weekly_lag",
) -> Any:
    """Fit an explicit ``lags=[24, 168]`` candidate.

    The candidate is fitted with the same conformal ``prediction_intervals``
    configuration as :func:`fit_final` so
    :func:`fabric_forecast.horizon.forecast_path` produces interval columns when
    the candidate becomes the champion.

    Args:
        train: In-sample rows.
        config: Forecast configuration.
        estimator: Fitted estimator to clone for the candidate.
        budget: Tuning budget supplying the conformal prediction-interval config.
        model_name: Candidate column name.

    Returns:
        A fitted ``MLForecast`` with the weekly lag and calibrated intervals.
    """
    from mlforecast import MLForecast
    from mlforecast.lag_transforms import RollingMean

    candidate: Any = MLForecast(
        models={model_name: copy.deepcopy(estimator)},
        freq=config.freq,
        lags=[24, 168],
        lag_transforms={1: [RollingMean(24)], 24: [RollingMean(168)]},
        date_features=["hour", "dayofweek", "month"],
    )
    candidate.fit(
        train,
        prediction_intervals=prediction_intervals(budget.n_windows, config.raw_steps),
    )
    return candidate


@dataclass(frozen=True)
class WalkForwardResult:
    """August walk-forward predictions and metrics.

    Attributes:
        predictions: Out-of-sample rows with ``y`` and ``y_hat``.
        metrics: Mean MASE and level WAPEs.
    """

    predictions: pd.DataFrame
    metrics: dict[str, float]


def has_full_product_window(
    train_val: pd.DataFrame, august: pd.DataFrame, config: ForecastConfig
) -> bool:
    """Return whether August covers at least one full product window.

    Args:
        train_val: Rows used for the final fit.
        august: Realized August rows (may be empty or partial).
        config: Forecast configuration.

    Returns:
        ``True`` when the first origin's product window has realized rows.
    """
    if august.empty:
        return False
    required_last: pd.Timestamp = pd.Timestamp(train_val["ds"].max()) + pd.Timedelta(
        hours=config.d_max_hours + 1 + config.product_horizon
    )
    return bool(pd.Timestamp(august["ds"].max()) >= required_last)


def august_walk_forward(
    champion: Any,
    train_val: pd.DataFrame,
    august: pd.DataFrame,
    config: ForecastConfig,
    *,
    model_name: str,
    step_hours: int = 24,
    max_origins: int | None = None,
) -> WalkForwardResult:
    """Evaluate the final champion on August with ``update`` and no refit.

    Refreshed forecasts are kept: when several origins cover a target hour, the
    most recent origin's forecast wins (``keep="last"``). The retained path is a
    target-hour series that mixes origins, so the later Diebold-Mariano and
    ``R_k`` windows are not independent across overlapping origin horizons; the
    overlap is documented in ``docs/runbook.md`` rather than adjusted here.
    Model updates keep the imputed gap-free August rows, while rows flagged
    ``is_dst_missing`` or ``is_dst_fold`` are excluded from the returned
    predictions and from the August MASE/WAPE observations.

    Args:
        champion: Model fitted on ``train + val``.
        train_val: Rows used for the final fit (may carry the DST/missing flags).
        august: Realized August rows (may carry the DST/missing flags).
        config: Forecast configuration.
        model_name: Model column to select.
        step_hours: Distance between origins.
        max_origins: Optional cap for tests and smoke runs.

    Returns:
        Walk-forward predictions without flagged observations and metrics.

    Raises:
        ValueError: If there is no origin with a full product window.
    """
    train_end: pd.Timestamp = pd.Timestamp(train_val["ds"].max())
    august_end: pd.Timestamp = pd.Timestamp(august["ds"].max())
    base_columns: list[str] = ["unique_id", "ds", "y"]
    observation_columns: list[str] = _observation_columns(august, base_columns)
    input_columns: list[str] = [
        column for column in august.columns if column not in OBSERVATION_FLAG_COLUMNS
    ]
    first_origin: pd.Timestamp = train_end + timedelta(hours=config.d_max_hours + 1)
    origins: list[pd.Timestamp] = []
    origin: pd.Timestamp = first_origin
    while origin + timedelta(hours=config.product_horizon) <= august_end:
        origins.append(origin)
        origin = origin + timedelta(hours=step_hours)
        if max_origins is not None and len(origins) >= max_origins:
            break
    if not origins:
        raise ValueError("August has no origin with a full product window")

    frames: list[pd.DataFrame] = []
    last_seen: pd.Timestamp = train_end
    for origin_ts in origins:
        forecast_origin: ForecastOrigin = ForecastOrigin(
            issuance_hour=origin_ts.to_pydatetime(),
            d_max_hours=config.d_max_hours,
            product_horizon=config.product_horizon,
        )
        finalized: pd.Timestamp = pd.Timestamp(forecast_origin.last_finalized)
        new_rows: pd.DataFrame = august.loc[
            (august["ds"] > last_seen) & (august["ds"] <= finalized), input_columns
        ]
        if not new_rows.empty:
            champion.update(new_rows, validate_new_data=True)
            last_seen = finalized
        path: pd.DataFrame = forecast_path(champion, forecast_origin, model_name=model_name)
        path = path.rename(columns={model_name: "y_hat"})
        merged: pd.DataFrame = path[["unique_id", "ds", "y_hat"]].merge(
            august[observation_columns], on=["unique_id", "ds"], how="inner"
        )
        frames.append(merged)
    predictions: pd.DataFrame = pd.concat(frames, ignore_index=True).drop_duplicates(
        subset=["unique_id", "ds"], keep="last"
    )
    observed: pd.DataFrame = _observed_rows(predictions).loc[:, ["unique_id", "ds", "y_hat", "y"]]
    scale_source: pd.DataFrame = _observed_rows(train_val).loc[:, base_columns]
    by_series: pd.DataFrame = mase_by_series(observed, observed, scale_source)
    metrics: dict[str, float] = {"august_mase_mean": float(by_series["mase"].mean())}
    for _, row in by_series.iterrows():
        metrics[f"august_mase_{row['series']}"] = float(row["mase"])
    metrics.update(wape_by_level(observed, observed))
    return WalkForwardResult(predictions=observed, metrics=metrics)


RESIDUAL_COLUMNS: tuple[str, ...] = (
    "model_version",
    "interval_method",
    "origin",
    "h",
    "series",
    "y",
    "y_hat",
    "residual",
    "target_hour_utc",
    "target_hour_local",
    "hour_of_day",
    "weekday_iso",
    "run_id",
    "created_at",
)


def build_interval_residuals(
    champion: Any,
    frame: pd.DataFrame,
    config: ForecastConfig,
    *,
    model_name: str,
    model_version: str,
    interval_method: str = "origin_bootstrap_v1",
    origins: int = 104,
    refit_weeks: int = 13,
    run_id: str = "local",
    created_at: Any | None = None,
) -> pd.DataFrame:
    """Build the rolling-origin residuals for the interval calibration (#70).

    The frame is the calibration history: the test month is never passed in.
    Origins are weekly issuance hours whose full ``product_horizon`` window is
    realized inside the frame. The champion configuration is reused without
    retuning: it is refit from scratch every ``refit_weeks`` origins and updated
    with the new observations between refits. Rows flagged ``is_dst_missing``
    or ``is_dst_fold`` keep their imputed values in the model fit/update inputs
    but are excluded from residual observations; an origin whose product window
    contains a flagged row is skipped as incomplete.

    Args:
        champion: Fitted champion (``MLForecast``-compatible with ``fit``,
            ``update`` and ``predict``).
        frame: Calibration history with ``unique_id``, ``ds`` and ``y`` for the
            four channels (optionally with the DST/missing flags); no test-month
            rows.
        config: Forecast configuration (horizon, D_max, frequency).
        model_name: Model column produced by ``predict``.
        model_version: Registered model version the residuals belong to.
        interval_method: Interval method label written to the table.
        origins: Maximum number of weekly origins (the latest valid ones).
        refit_weeks: Refit cadence in origins; between refits the model updates.
        run_id: MLflow run id for the audit column.
        created_at: Row creation timestamp; defaults to now in UTC.

    Returns:
        One row per ``(origin, series, h)`` with ``y``, ``y_hat``, ``residual``
        and the target calendar columns; ``h`` is ``1..product_horizon``.

    Raises:
        ValueError: If the frame lacks a channel, is too short for one origin or
            no origin has a complete realized product window.
    """
    if origins <= 0:
        raise ValueError("origins must be positive")
    if refit_weeks <= 0:
        raise ValueError("refit_weeks must be positive")
    required: set[str] = {"unique_id", "ds", "y"}
    if not required <= set(frame.columns):
        raise ValueError(f"frame needs columns: {', '.join(sorted(required))}")
    base_columns: list[str] = ["unique_id", "ds", "y"]
    observation_columns: list[str] = _observation_columns(frame, base_columns)
    data: pd.DataFrame = frame.loc[:, observation_columns].copy()
    data["unique_id"] = data["unique_id"].astype(str)
    data["ds"] = pd.to_datetime(data["ds"], utc=True)
    data["y"] = data["y"].astype("float64")
    present: set[str] = set(data["unique_id"].unique())
    expected_series: set[str] = set(SERVICES)
    if present != expected_series:
        missing: list[str] = sorted(expected_series - present)
        extra: list[str] = sorted(present - expected_series)
        raise ValueError(
            f"frame must contain exactly the four channels; missing={missing}, extra={extra}"
        )
    data = data.sort_values(["unique_id", "ds"]).reset_index(drop=True)
    start: pd.Timestamp = data["ds"].min()
    end: pd.Timestamp = data["ds"].max()
    last_origin: pd.Timestamp = end - pd.Timedelta(hours=config.product_horizon)
    candidates: list[pd.Timestamp] = [
        last_origin - pd.Timedelta(weeks=index) for index in range(origins - 1, -1, -1)
    ]
    usable: list[pd.Timestamp] = [
        origin
        for origin in candidates
        if origin - pd.Timedelta(hours=config.d_max_hours + 1) >= start
    ]
    if not usable:
        raise ValueError("frame is too short for an interval residual origin")
    stamp: pd.Timestamp = (
        pd.Timestamp(created_at) if created_at is not None else pd.Timestamp.now(tz="UTC")
    )
    stamp = stamp.tz_localize("UTC") if stamp.tzinfo is None else stamp.tz_convert("UTC")
    model: Any = None
    last_seen: pd.Timestamp | None = None
    frames: list[pd.DataFrame] = []
    expected_rows: int = len(SERVICES) * config.product_horizon
    for index, origin_ts in enumerate(usable):
        forecast_origin: ForecastOrigin = ForecastOrigin(
            issuance_hour=origin_ts.to_pydatetime(),
            d_max_hours=config.d_max_hours,
            product_horizon=config.product_horizon,
        )
        finalized: pd.Timestamp = pd.Timestamp(forecast_origin.last_finalized)
        if model is None or index % refit_weeks == 0:
            fit_frame: pd.DataFrame = data.loc[data["ds"] <= finalized, base_columns]
            if fit_frame.empty:
                continue
            model = copy.deepcopy(champion)
            model.fit(fit_frame)
            last_seen = finalized
        else:
            if last_seen is not None:
                new_rows: pd.DataFrame = data.loc[
                    (data["ds"] > last_seen) & (data["ds"] <= finalized), base_columns
                ]
                if not new_rows.empty:
                    model.update(new_rows, validate_new_data=True)
            last_seen = finalized
        path: pd.DataFrame = forecast_path(model, forecast_origin, model_name=model_name)
        path_rows: pd.DataFrame = path.loc[
            :, ["unique_id", "ds", "h", "target_hour_utc", model_name]
        ].rename(columns={model_name: "y_hat"})
        merged: pd.DataFrame = path_rows.merge(
            data.loc[:, observation_columns], on=["unique_id", "ds"], how="inner"
        )
        merged = _observed_rows(merged)
        if len(merged) != expected_rows:
            continue
        merged["origin"] = origin_ts
        merged["h"] = merged["h"].astype(int) + 1
        merged["series"] = merged["unique_id"]
        merged["residual"] = merged["y"] - merged["y_hat"]
        utc_targets: pd.Series = pd.to_datetime(merged["target_hour_utc"], utc=True)
        local: pd.Series = utc_targets.dt.tz_convert(NEW_YORK_TIMEZONE)
        merged["target_hour_utc"] = utc_targets
        merged["target_hour_local"] = local
        merged["hour_of_day"] = local.dt.hour.astype(int)
        merged["weekday_iso"] = (local.dt.dayofweek + 1).astype(int)
        merged["model_version"] = str(model_version)
        merged["interval_method"] = str(interval_method)
        merged["run_id"] = str(run_id)
        merged["created_at"] = stamp
        frames.append(merged.loc[:, list(RESIDUAL_COLUMNS)])
    if not frames:
        raise ValueError("no origin has a complete realized product window")
    residuals: pd.DataFrame = pd.concat(frames, ignore_index=True)
    residuals = residuals.sort_values(["origin", "series", "h"]).reset_index(drop=True)
    numeric: np.ndarray = residuals.loc[:, ["y", "y_hat", "residual"]].to_numpy(dtype=float)
    if not bool(np.isfinite(numeric).all()):
        raise ValueError("the interval residuals contain non-finite values")
    return residuals


REPORT_COLUMNS: tuple[str, ...] = (
    "series",
    "level",
    "h",
    "hour_of_day",
    "weekday_iso",
    "n",
    "width_85",
    "width_90",
    "coverage_85",
    "coverage_90",
    "pinball_85",
    "pinball_90",
    "pinball_legacy_85",
    "pinball_legacy_90",
    "backoff",
)
# Documented calibration gates (docs/interval-calibration.md).
INTERVAL_GATE_COVERAGE_85_BAND: tuple[float, float] = (0.82, 0.88)
INTERVAL_GATE_COVERAGE_90_BAND: tuple[float, float] = (0.87, 0.93)
# Preferred minimum bucket size for the floor gates; the enforced threshold is
# capped at the largest bucket present in the report (the holdout origin count).
INTERVAL_GATE_BUCKET_MIN_N: int = 60
INTERVAL_GATE_MIN_DISTINCT_WIDTHS: int = 10


def evaluate_interval_gates(
    report: pd.DataFrame,
    *,
    coverage_85_band: tuple[float, float] = INTERVAL_GATE_COVERAGE_85_BAND,
    coverage_90_band: tuple[float, float] = INTERVAL_GATE_COVERAGE_90_BAND,
    min_bucket_n: int = INTERVAL_GATE_BUCKET_MIN_N,
    min_distinct_widths: int = INTERVAL_GATE_MIN_DISTINCT_WIDTHS,
) -> dict[str, Any]:
    """Evaluate the documented interval calibration gates on a holdout report.

    Gates: overall coverage 85 in ``[0.82, 0.88]`` and coverage 90 in
    ``[0.87, 0.93]``; overall pinball 85/90 no worse than the legacy baseline;
    no ``backoff`` rows; evaluated buckets no lower than the overall coverage
    lower bounds (conservative over-coverage is allowed); and at least
    ``min(min_distinct_widths, blocks_for_level)`` distinct ``width_85`` values
    per series x level, where ``blocks_for_level`` is the number of distinct
    ``h`` blocks achievable for that level (the week level has 4 for a 672-hour
    horizon).

    The bucket floor is ``min(min_bucket_n, largest bucket n)`` so the floor
    gates evaluate the largest buckets the configured holdout can produce
    instead of passing vacuously when the holdout has fewer than
    ``min_bucket_n`` origins.

    Args:
        report: Rows from :func:`build_interval_report`.
        coverage_85_band: Inclusive coverage band for the 85% interval.
        coverage_90_band: Inclusive coverage band for the 90% interval.
        min_bucket_n: Preferred minimum bucket size for the per-bucket floor
            gates; capped at the largest bucket count in ``report``.
        min_distinct_widths: Maximum distinct ``width_85`` requirement per
            series x level; capped at the level's achievable block count.

    Returns:
        Mapping with ``passed``, ``gates`` (booleans by gate name), ``failing``
        (names of failed gates), ``overall`` (weighted overall metrics),
        ``buckets_evaluated`` (number of buckets in the floor gates) and
        ``thresholds`` (including the effective ``min_bucket_n``).

    Raises:
        ValueError: If the report is empty or lacks required columns.
    """
    required: set[str] = {
        "series",
        "level",
        "n",
        "width_85",
        "coverage_85",
        "coverage_90",
        "pinball_85",
        "pinball_90",
        "pinball_legacy_85",
        "pinball_legacy_90",
        "backoff",
    }
    missing: set[str] = required - set(report.columns)
    if missing:
        raise ValueError(f"interval report is missing columns: {sorted(missing)}")
    if report.empty:
        raise ValueError("the interval report is empty")
    weights: np.ndarray = report["n"].astype(float).to_numpy()
    if not bool((weights > 0).all()):
        raise ValueError("interval report rows must have positive n")
    largest_bucket_n: int = int(report["n"].max())
    effective_min_bucket_n: int = min(min_bucket_n, largest_bucket_n)
    overall: dict[str, float] = {
        column: float(np.average(report[column].astype(float), weights=weights))
        for column in (
            "coverage_85",
            "coverage_90",
            "pinball_85",
            "pinball_90",
            "pinball_legacy_85",
            "pinball_legacy_90",
        )
    }
    buckets: pd.DataFrame = report.loc[report["n"] >= effective_min_bucket_n]
    buckets_evaluated: int = len(buckets)
    grouped: Any = report.groupby(["series", "level"])
    width_counts: pd.Series = grouped["width_85"].apply(
        lambda values: int(pd.Series(values).round(9).nunique())
    )
    block_counts: pd.Series | None = grouped["h"].nunique() if "h" in report.columns else None
    width_checks: pd.DataFrame = pd.DataFrame({"observed": width_counts})
    if block_counts is not None:
        width_checks["required"] = block_counts.clip(upper=min_distinct_widths)
    else:
        width_checks["required"] = min_distinct_widths
    width_variation_ok: bool = bool(
        width_checks.empty or bool((width_checks["observed"] >= width_checks["required"]).all())
    )
    gates: dict[str, bool] = {
        "overall_coverage_85": bool(
            coverage_85_band[0] <= overall["coverage_85"] <= coverage_85_band[1]
        ),
        "overall_coverage_90": bool(
            coverage_90_band[0] <= overall["coverage_90"] <= coverage_90_band[1]
        ),
        "pinball_85_le_legacy": bool(overall["pinball_85"] <= overall["pinball_legacy_85"]),
        "pinball_90_le_legacy": bool(overall["pinball_90"] <= overall["pinball_legacy_90"]),
        "no_backoff": not bool(report["backoff"].fillna(False).astype(bool).any()),
        "bucket_coverage_85_floor": bool(
            buckets["coverage_85"].astype(float).ge(coverage_85_band[0]).all()
        ),
        "bucket_coverage_90_floor": bool(
            buckets["coverage_90"].astype(float).ge(coverage_90_band[0]).all()
        ),
        "width_variation": width_variation_ok,
    }
    failing: list[str] = [name for name, passed in gates.items() if not passed]
    return {
        "passed": not failing,
        "gates": gates,
        "failing": failing,
        "overall": overall,
        "buckets_evaluated": buckets_evaluated,
        "thresholds": {
            "coverage_85_band": list(coverage_85_band),
            "coverage_90_band": list(coverage_90_band),
            "min_bucket_n": effective_min_bucket_n,
            "min_distinct_widths": min_distinct_widths,
        },
    }


def promotion_with_interval_gates(decision: Any, interval_gates: Mapping[str, Any] | None) -> Any:
    """Apply the interval calibration gate to a promotion decision.

    Args:
        decision: Existing promotion decision (``action``/``reason``).
        interval_gates: Result of :func:`evaluate_interval_gates`, or ``None``
            when the legacy interval method has no calibration gates.

    Returns:
        The original decision when gates pass or are absent; otherwise a
        ``retain`` decision with reason ``interval-gates``.
    """
    if interval_gates is None or bool(interval_gates.get("passed", True)):
        return decision
    if getattr(decision, "action", None) == "promote":
        return type(decision)("retain", "interval-gates")
    return decision


def _legacy_widths(
    data: pd.DataFrame,
    calibration_origins: list[pd.Timestamp],
    *,
    horizon: int,
    levels: Sequence[int],
) -> dict[tuple[str, str, int], float]:
    """Return the legacy fixed-width half-width per series, level and level.

    Args:
        data: Value passed as ``data``.
        calibration_origins: Value passed as ``calibration_origins``.
        horizon: Value passed as ``horizon``.
        levels: Value passed as ``levels``.

    Returns:
        Result of ``_legacy_widths``.
    """
    order: list[str] = [TOTAL, *SERVICES]
    widths: dict[tuple[str, str, int], float] = {}
    for level_name, block_hours in (("hour", 1), ("day", DAY_HOURS), ("week", WEEK_HOURS)):
        blocks: int = horizon // block_hours
        pooled: dict[str, list[np.ndarray]] = {series: [] for series in order}
        for origin in calibration_origins:
            rows: pd.DataFrame = data.loc[data["origin"] == origin]
            wide: pd.DataFrame = rows.pivot(index="h", columns="series", values="residual").reindex(
                range(1, horizon + 1)
            )[list(SERVICES)]
            if bool(wide.isna().any().any()):
                raise ValueError(f"origin {origin} has an incomplete residual window")
            channel: np.ndarray = wide.to_numpy(dtype=float)
            total: np.ndarray = channel.sum(axis=1, keepdims=True)
            all_series: np.ndarray = np.concatenate([total, channel], axis=1).T
            block_sums: np.ndarray = all_series.reshape(len(order), blocks, block_hours).sum(axis=2)
            absolute: np.ndarray = np.abs(block_sums)
            for index, series in enumerate(order):
                pooled[series].append(absolute[index])
        for series in order:
            values: np.ndarray = np.concatenate(pooled[series])
            for level in levels:
                widths[(series, level_name, level)] = float(np.quantile(values, level / 100.0))
    return widths


def build_interval_report(
    residuals: pd.DataFrame,
    config: ForecastConfig,
    *,
    holdout_fraction: float | None = None,
    samples: int | None = None,
    seed: int | None = None,
    min_origins: int | None = None,
) -> pd.DataFrame:
    """Evaluate the origin-bootstrap intervals on the calibration holdout (#70).

    The first ``1 - holdout_fraction`` origins calibrate the bootstrap; the
    last ``holdout_fraction`` origins are evaluated out of sample. Each holdout
    origin uses its realized channels and their forecast as hourly points,
    with the total derived as the channel sum. Bounds and actuals are compared
    at the hour, day and week levels; calendar keys come from the block's first
    target hour (New York local time). The report also adds the pinball loss of
    the legacy fixed-width baseline fitted on the calibration origins.

    Args:
        residuals: Rows from :func:`build_interval_residuals`.
        config: Forecast configuration.
        holdout_fraction: Fraction of origins kept for evaluation.
        samples: Origin paths drawn by the bootstrap.
        seed: Bootstrap seed.
        min_origins: Minimum origins before the bootstrap marks ``backoff``.

    Returns:
        One row per ``(series, level, h, hour_of_day, weekday_iso)`` with the
        coverage, width and pinball metrics, the legacy baseline pinball loss
        and the ``backoff`` flag.

    Raises:
        ValueError: If the residuals are incomplete, fewer than two origins
            exist, levels 85 and 90 are not both configured, or a holdout
            window is incomplete.
    """
    required: set[str] = {"origin", "series", "h", "y", "y_hat", "residual", "target_hour_utc"}
    if not required <= set(residuals.columns):
        raise ValueError(f"residuals need columns: {', '.join(sorted(required))}")
    levels: tuple[int, ...] = tuple(int(level) for level in config.intervals)
    if not {85, 90} <= set(levels):
        raise ValueError("the interval report needs levels 85 and 90")
    calibration: Any = config.interval_calibration
    fraction: float = calibration.holdout_fraction if holdout_fraction is None else holdout_fraction
    sample_count: int = calibration.samples if samples is None else samples
    rng_seed: int = calibration.seed if seed is None else seed
    min_count: int = calibration.min_origins if min_origins is None else min_origins
    if not 0.0 < fraction < 1.0:
        raise ValueError("holdout_fraction must be between 0 and 1")
    if sample_count <= 0 or min_count <= 0:
        raise ValueError("samples and min_origins must be positive")
    data: pd.DataFrame = residuals.copy()
    data["origin"] = pd.to_datetime(data["origin"], utc=True)
    data["target_hour_utc"] = pd.to_datetime(data["target_hour_utc"], utc=True)
    data["series"] = data["series"].astype(str)
    unknown: set[str] = set(data["series"].unique()) - set(SERVICES)
    if unknown:
        raise ValueError(f"residuals contain unknown series: {', '.join(sorted(unknown))}")
    horizon: int = int(config.product_horizon)
    expected_h: list[int] = list(range(1, horizon + 1))
    origins: list[pd.Timestamp] = sorted(data["origin"].drop_duplicates().tolist())
    if len(origins) < 2:
        raise ValueError("at least two origins are needed for the calibration holdout")
    calibration_count: int = int(np.floor(len(origins) * (1.0 - fraction)))
    calibration_count = max(1, min(calibration_count, len(origins) - 1))
    calibration_origins: list[pd.Timestamp] = origins[:calibration_count]
    holdout_origins: list[pd.Timestamp] = origins[calibration_count:]
    calibration_residuals: pd.DataFrame = data.loc[
        data["origin"].isin(calibration_origins),
        ["origin", "series", "h", "residual"],
    ].copy()
    legacy_widths: dict[tuple[str, str, int], float] = _legacy_widths(
        data,
        calibration_origins,
        horizon=horizon,
        levels=levels,
    )
    order: list[str] = [TOTAL, *SERVICES]
    eval_rows: list[dict[str, Any]] = []
    for holdout_index, origin in enumerate(holdout_origins):
        rows: pd.DataFrame = data.loc[data["origin"] == origin]
        points: pd.DataFrame = rows.pivot(index="h", columns="series", values="y_hat").reindex(
            expected_h
        )[list(SERVICES)]
        actuals: pd.DataFrame = rows.pivot(index="h", columns="series", values="y").reindex(
            expected_h
        )[list(SERVICES)]
        times: pd.Series = (
            rows.loc[rows["series"] == SERVICES[0], ["h", "target_hour_utc"]]
            .drop_duplicates("h")
            .sort_values("h")
            .set_index("h")["target_hour_utc"]
            .reindex(expected_h)
        )
        if (
            bool(points.isna().any().any())
            or bool(actuals.isna().any().any())
            or bool(times.isna().any())
        ):
            raise ValueError(f"origin {origin} has an incomplete product window")
        point_frames: list[pd.DataFrame] = [
            pd.DataFrame(
                {
                    "series": service,
                    "ds": times.to_numpy(),
                    "y_hat": points[service].to_numpy(dtype=float),
                }
            )
            for service in SERVICES
        ]
        point_frames.append(
            pd.DataFrame(
                {
                    "series": TOTAL,
                    "ds": times.to_numpy(),
                    "y_hat": points.sum(axis=1).to_numpy(dtype=float),
                }
            )
        )
        bounds: pd.DataFrame = bootstrap_interval_paths(
            pd.concat(point_frames, ignore_index=True),
            calibration_residuals,
            levels=levels,
            samples=sample_count,
            seed=rng_seed + holdout_index,
            min_origins=min_count,
        )
        channel_actual: np.ndarray = actuals.to_numpy(dtype=float)
        total_actual: np.ndarray = channel_actual.sum(axis=1, keepdims=True)
        actual_matrix: np.ndarray = np.concatenate([total_actual, channel_actual], axis=1).T
        for level_name, block_hours in (("hour", 1), ("day", DAY_HOURS), ("week", WEEK_HOURS)):
            blocks: int = horizon // block_hours
            for series_index, series in enumerate(order):
                series_bounds: pd.DataFrame = bounds.loc[
                    (bounds["series"] == series) & (bounds["level"] == level_name)
                ].sort_values("h")
                if len(series_bounds) != blocks:
                    raise ValueError(
                        f"the bootstrap bounds for {series}/{level_name} are incomplete"
                    )
                if block_hours == 1:
                    actual_blocks: Any = actual_matrix[series_index]
                else:
                    actual_blocks = (
                        actual_matrix[series_index].reshape(blocks, block_hours).sum(axis=1)
                    )
                point_blocks: np.ndarray = series_bounds["y_hat"].to_numpy(dtype=float)
                low85: np.ndarray = series_bounds["lo_85"].to_numpy(dtype=float)
                high85: np.ndarray = series_bounds["hi_85"].to_numpy(dtype=float)
                low90: np.ndarray = series_bounds["lo_90"].to_numpy(dtype=float)
                high90: np.ndarray = series_bounds["hi_90"].to_numpy(dtype=float)
                backoff_flag: bool = bool(series_bounds["backoff"].iloc[0])
                for block in range(blocks):
                    first_hour: int = 1 + block * block_hours
                    stamp: pd.Timestamp = pd.Timestamp(times.loc[first_hour])
                    if stamp.tzinfo is None:
                        stamp = stamp.tz_localize("UTC")
                    local: pd.Timestamp = stamp.tz_convert(NEW_YORK_TIMEZONE)
                    eval_rows.append(
                        {
                            "series": series,
                            "level": level_name,
                            "h": block,
                            "hour_of_day": int(local.hour),
                            "weekday_iso": int(local.dayofweek + 1),
                            "y": float(actual_blocks[block]),
                            "y_hat": float(point_blocks[block]),
                            "lo_85": float(low85[block]),
                            "hi_85": float(high85[block]),
                            "lo_90": float(low90[block]),
                            "hi_90": float(high90[block]),
                            "legacy_width_85": legacy_widths[(series, level_name, 85)],
                            "legacy_width_90": legacy_widths[(series, level_name, 90)],
                            "backoff": backoff_flag,
                        }
                    )
    eval_frame: pd.DataFrame = pd.DataFrame(eval_rows)
    point_series: pd.Series = eval_frame["y_hat"].astype(float)
    for level in (85, 90):
        width: pd.Series = eval_frame[f"legacy_width_{level}"].astype(float)
        lowered: pd.Series = np.minimum(point_series - width, point_series)
        eval_frame[f"lo_legacy_{level}"] = np.maximum(0.0, lowered)
        eval_frame[f"hi_legacy_{level}"] = np.maximum(point_series + width, point_series)
    group_columns: list[str] = ["series", "level", "h", "hour_of_day", "weekday_iso"]
    report: pd.DataFrame = metrics_by(eval_frame, group_columns)
    legacy_rows: list[dict[str, Any]] = []
    for keys, group in eval_frame.groupby(group_columns, dropna=False):
        values: tuple[Any, ...] = keys if isinstance(keys, tuple) else (keys,)
        row: dict[str, Any] = dict(zip(group_columns, values, strict=True))
        for level in (85, 90):
            q_low: Any
            q_med: Any
            q_high: Any
            q_low, q_med, q_high = PINBALL_QUANTILES[level]
            row[f"pinball_legacy_{level}"] = float(
                np.mean(
                    [
                        pinball_loss(group["y"], group[f"lo_legacy_{level}"], q_low),
                        pinball_loss(group["y"], group["y_hat"], q_med),
                        pinball_loss(group["y"], group[f"hi_legacy_{level}"], q_high),
                    ]
                )
            )
        legacy_rows.append(row)
    report = report.merge(pd.DataFrame(legacy_rows), on=group_columns, how="left")
    backoff: pd.DataFrame = eval_frame.groupby(group_columns, as_index=False)["backoff"].max()
    report = report.merge(backoff, on=group_columns, how="left")
    report["n"] = report["n"].astype(int)
    return report.loc[:, list(REPORT_COLUMNS)].sort_values(group_columns).reset_index(drop=True)


def _tuning_loss(metric: str) -> Callable[[pd.DataFrame, pd.DataFrame], float]:
    """Build the ``AutoMLForecast`` loss callable for a selection metric.

    The mapping is pinned to the selection contract (D21): ``mase`` scores each
    channel's hourly forecast with the lag-168 naive train scale and averages
    the channels; ``wape`` sums the channels per timestamp and scores the city
    total as ``sum|y - y_hat| / sum|y|``. mlforecast calls the loss as
    ``loss(validation, train_df=train)`` where ``validation`` carries the
    ``model`` prediction column.

    Args:
        metric: Configured ``selection.primary_metric`` (``mase`` or ``wape``).

    Returns:
        A callable ``(validation, train_df) -> float`` suitable for
        ``AutoMLForecast.fit(loss=...)``.

    Raises:
        ValueError: If ``metric`` is not a supported selection metric.
    """
    if metric == "mase":

        def mase_loss(validation: pd.DataFrame, train_df: pd.DataFrame) -> float:
            """Return the mean per-channel hourly MASE with the lag-168 scale.

            Args:
                validation: Validation rows with ``unique_id``, ``ds``, ``y``
                    and the ``model`` prediction column.
                train_df: Training rows used for the naive lag-168 scale.

            Returns:
                The mean MASE across channels.
            """
            actuals: pd.DataFrame = validation.loc[:, ["unique_id", "ds", "y"]]
            predictions: pd.DataFrame = validation.loc[
                :, ["unique_id", "ds", TUNING_MODEL_COLUMN]
            ].rename(columns={TUNING_MODEL_COLUMN: "y_hat"})
            by_series: pd.DataFrame = mase_by_series(
                actuals, predictions, train_df, seasonality=SEASONALITY_HOURS
            )
            return float(by_series["mase"].mean())

        return mase_loss
    if metric == "wape":

        def wape_loss(validation: pd.DataFrame, train_df: pd.DataFrame) -> float:
            """Return the city-total hourly WAPE over validation rows.

            Args:
                validation: Validation rows with ``unique_id``, ``ds``, ``y``
                    and the ``model`` prediction column.
                train_df: Unused; kept for the mlforecast loss signature.

            Returns:
                ``sum|total_y - total_y_hat| / sum|total_y|`` per timestamp.
            """
            del train_df
            frame: pd.DataFrame = validation.loc[:, ["unique_id", "ds", "y", TUNING_MODEL_COLUMN]]
            totals: pd.DataFrame = frame.groupby("ds", as_index=False)[
                ["y", TUNING_MODEL_COLUMN]
            ].sum()
            return float(wape(totals["y"], totals[TUNING_MODEL_COLUMN]))

        return wape_loss
    raise ValueError(f"unknown selection.primary_metric {metric!r}; expected 'mase' or 'wape'")


def _fit(
    frame: pd.DataFrame,
    config: ForecastConfig,
    budget: TuningBudget,
    *,
    models: Mapping[str, Any] | None,
    factory: AutomlFactory | None,
) -> Any:
    """Fit an ``AutoMLForecast`` with the selection objective and intervals.

    The tuning loss is derived from ``config.selection.primary_metric`` via
    :func:`_tuning_loss` and the CV cadence uses ``config.cv.step_size``
    (weekly origins). mlforecast has no CV ``mode`` switch: its backtest is a
    rolling/expanding-origin split, so ``config.cv.mode`` must be ``rolling``
    and any other value is rejected instead of being silently ignored.

    Args:
        frame: Training rows (``unique_id``, ``ds``, ``y``).
        config: Forecast configuration.
        budget: Tuning budget.
        models: Candidate families.
        factory: Constructor override for tests.

    Returns:
        The fitted ``AutoMLForecast``.

    Raises:
        ValueError: If ``config.cv.mode`` is not ``rolling`` or the configured
            selection metric has no tuning loss.
    """
    if config.cv.mode != "rolling":
        raise ValueError(
            f"unsupported cv.mode {config.cv.mode!r}: mlforecast backtests are rolling-origin only"
        )
    loss: Callable[[pd.DataFrame, pd.DataFrame], float] = _tuning_loss(
        config.selection.primary_metric
    )
    auto_forecast: Any = build_automlforecast(config, models=models, factory=factory)
    auto_forecast.fit(
        df=frame,
        n_windows=budget.n_windows,
        h=config.raw_steps,
        num_samples=budget.num_samples,
        step_size=config.cv.step_size,
        loss=loss,
        optimize_kwargs={"timeout": budget.timeout_s},
        fitted=True,
        prediction_intervals=prediction_intervals(budget.n_windows, config.raw_steps),
    )
    return auto_forecast


def fit_selection(
    train: pd.DataFrame,
    config: ForecastConfig,
    budget: TuningBudget,
    *,
    models: Mapping[str, Any] | None = None,
    factory: AutomlFactory | None = None,
) -> Any:
    """Tune each family on the scheme's train window.

    Args:
        train: Train rows for one split scheme.
        config: Forecast configuration.
        budget: Tuning budget (the smoke pass for a first measurement).
        models: Candidate families.
        factory: Constructor override for tests.

    Returns:
        The fitted ``AutoMLForecast``; ``models_`` holds one tuned
        ``MLForecast`` per family.
    """
    return _fit(train, config, budget, models=models, factory=factory)


def reconcile_validation_predictions(
    predictions: pd.DataFrame,
    *,
    method: str = "bottom_up",
    id_col: str = "unique_id",
    time_col: str = "ds",
    point_col: str = "y_hat",
) -> pd.DataFrame:
    """Reconcile hourly channel validation forecasts for a selection method.

    Point-only reconciliation runs without conformal intervals or calibration
    and returns the reconciled channel and total rows with a ``y_hat`` column.

    Args:
        predictions: Channel forecasts with ``unique_id``, ``ds`` and ``y_hat``.
        method: ``bottom_up`` or ``mint_ols``.
        id_col: Series identifier column.
        time_col: Timestamp column.
        point_col: Point forecast column.

    Returns:
        Reconciled rows with ``id_col``, ``time_col`` and ``y_hat``.

    Raises:
        ValueError: If the reconciler output does not expose a single point column.
    """
    reconciled: Any
    _: Any
    reconciled, _, _ = reconcile_cross_sectional(
        predictions.loc[:, [id_col, time_col, point_col]],
        None,
        method=method,
        levels=(),
        with_intervals=False,
        id_col=id_col,
        time_col=time_col,
        point_col=point_col,
    )
    candidates: list[str] = [
        column
        for column in reconciled.columns
        if column.startswith(f"{point_col}/")
        and "-lo-" not in column
        and "-hi-" not in column
        and "-sample-" not in column
    ]
    if len(candidates) != 1:
        raise ValueError(f"could not identify the reconciled point column: {candidates}")
    result: pd.DataFrame = reconciled.loc[:, [id_col, time_col, candidates[0]]].rename(
        columns={candidates[0]: "y_hat"}
    )
    return result.sort_values([id_col, time_col]).reset_index(drop=True)


def fit_final(
    train_and_val: pd.DataFrame,
    config: ForecastConfig,
    budget: TuningBudget,
    *,
    family: str,
    selected: Mapping[str, Any],
    models: Mapping[str, Any] | None = None,
    mlforecast_factory: Any | None = None,
) -> Any:
    """Refit the selected tuned configuration on ``train + val`` without tuning.

    The selected Optuna configuration is reconstructed deterministically: the
    family estimator is cloned from the candidate template, the selected
    ``model_params`` are applied, an ``MLForecast`` is built with the selected
    ``mlf_init_params`` and fit on ``train + val`` with the selected
    ``mlf_fit_params``. No ``AutoMLForecast``/Optuna search is invoked, so
    validation stays the selection holdout.

    Args:
        train_and_val: Train plus validation rows; never August.
        config: Forecast configuration.
        budget: Tuning budget supplying the conformal prediction-interval config.
        family: Selected model family name.
        selected: Selected configuration mapping with ``model_params``,
            ``mlf_init_params`` and ``mlf_fit_params``.
        models: Candidate family mapping; defaults to :func:`default_models`.
        mlforecast_factory: Optional ``MLForecast`` constructor override for tests.

    Returns:
        The fitted ``MLForecast`` for the final champion.

    Raises:
        ValueError: If the selected family is not available.
    """
    from sklearn.base import clone

    forecast_factory: Any = mlforecast_factory
    if forecast_factory is None:
        from mlforecast import MLForecast

        forecast_factory = MLForecast
    candidates: Mapping[str, Any] = models if models is not None else default_models()
    if family not in candidates:
        raise ValueError(f"selected family {family!r} is not available: {sorted(candidates)}")
    template: Any = candidates[family]
    template = getattr(template, "model", template)
    estimator: Any = clone(template)
    model_params: Mapping[str, Any] = dict(selected.get("model_params") or {})
    if model_params:
        estimator.set_params(**model_params)
    init_params: dict[str, Any] = dict(selected.get("mlf_init_params") or {})
    init_params.pop("freq", None)
    fit_params: dict[str, Any] = {
        key: value
        for key, value in dict(selected.get("mlf_fit_params") or {}).items()
        if key not in _AUTOML_ONLY_FIT_KEYS
    }
    fit_params["fitted"] = True
    fit_params["prediction_intervals"] = prediction_intervals(budget.n_windows, config.raw_steps)
    forecast: Any = forecast_factory(models={family: estimator}, freq=config.freq, **init_params)
    forecast.fit(train_and_val, **fit_params)
    return forecast


def scheme_window(scheme: SplitScheme, frame: pd.DataFrame) -> pd.DataFrame:
    """Filter a series frame to a scheme's train window.

    Args:
        scheme: Split scheme.
        frame: Model series with ``ds``.

    Returns:
        Rows whose New York local month is inside ``[train_start, train_end]``.
    """
    months: pd.Series = frame["ds"].dt.tz_convert(NEW_YORK_TIMEZONE).dt.strftime("%Y-%m")
    mask: pd.Series = (months >= scheme.train_start) & (months <= scheme.train_end)
    return frame.loc[mask].copy()
