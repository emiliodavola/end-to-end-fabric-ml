"""Two-phase training helpers.

Selection fits on the scheme's train window and evaluates on validation. The
final champion refits the chosen scheme/family on ``train + val``; August is
never used for selection or refit. The helpers are thin so the notebook owns
the split slicing and MLflow logging.
"""

from __future__ import annotations

import copy
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import numpy as np
import pandas as pd

from fabric_forecast.config import ForecastConfig, SplitScheme, TuningBudget
from fabric_forecast.horizon import ForecastOrigin, forecast_path
from fabric_forecast.reconcile import SERVICES
from fabric_forecast.schema import NEW_YORK_TIMEZONE
from fabric_forecast.select import mase_by_series, wape
from fabric_forecast.tune import AutomlFactory, build_automlforecast, prediction_intervals

WINDOW_KINDS: tuple[str, ...] = ("train", "val", "test")


def window_frame(scheme: SplitScheme, frame: pd.DataFrame, kind: str) -> pd.DataFrame:
    """Filter a series frame to a scheme window.

    Args:
        scheme: Split scheme.
        frame: Model series with ``ds``.
        kind: ``train``, ``val`` or ``test``.

    Returns:
        Rows whose UTC month is inside the inclusive window.

    Raises:
        ValueError: If ``kind`` is unknown.
    """
    if kind not in WINDOW_KINDS:
        raise ValueError(f"unknown window: {kind}")
    start: str = str(getattr(scheme, f"{kind}_start"))
    end: str = str(getattr(scheme, f"{kind}_end"))
    months: pd.Series = frame["ds"].dt.strftime("%Y-%m")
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


def calibration_from_cv(
    forecast: Any,
    train: pd.DataFrame,
    config: ForecastConfig,
    *,
    model_name: str,
    n_windows: int | None = None,
) -> pd.DataFrame:
    """Build a held-out calibration frame from rolling-origin predictions.

    Args:
        forecast: Fitted ``MLForecast``-compatible model.
        train: In-sample rows.
        config: Forecast configuration.
        model_name: Model column to select.
        n_windows: Override the CV window count (smoke budget).

    Returns:
        Rows with ``unique_id``, ``ds``, ``y`` and ``y_hat``.

    Raises:
        ValueError: If the CV output has no model column.
    """
    cv: pd.DataFrame = forecast.cross_validation(
        df=train,
        n_windows=n_windows or config.cv.n_windows,
        h=config.raw_steps,
        step_size=config.cv.step_size,
        refit=False,
    )
    if model_name not in cv.columns:
        raise ValueError(f"model column {model_name!r} is missing from cross_validation()")
    merged: pd.DataFrame = (
        cv
        if "y" in cv.columns
        else cv.merge(train[["unique_id", "ds", "y"]], on=["unique_id", "ds"], how="inner")
    )
    return merged.rename(columns={model_name: "y_hat"})[["unique_id", "ds", "y", "y_hat"]]


def rolling_origin_mase(
    forecast: Any,
    train: pd.DataFrame,
    config: ForecastConfig,
    *,
    model_name: str,
    n_windows: int | None = None,
) -> float:
    """Compute the mean rolling-origin MASE per channel.

    Args:
        forecast: Fitted ``MLForecast``-compatible model.
        train: In-sample rows.
        config: Forecast configuration.
        model_name: Model column to select.
        n_windows: Override the CV window count (smoke budget).

    Returns:
        The mean MASE across channels.
    """
    calibration: pd.DataFrame = calibration_from_cv(
        forecast, train, config, model_name=model_name, n_windows=n_windows
    )
    by_series: pd.DataFrame = mase_by_series(calibration, calibration, train)
    return float(by_series["mase"].mean())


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

    Args:
        champion: Fitted final ``MLForecast``.
        frame: Train plus validation rows (``unique_id``, ``ds``, ``y``).
        model_name: Model column to select.
        weeks: Held-out calibration length in weeks.

    Returns:
        ``unique_id``, ``ds``, ``y`` and ``y_hat`` rows; ``y`` and ``y_hat``
        are cast to ``float64`` so the Delta table keeps a stable schema across
        model families.

    Raises:
        ValueError: If the calibration split leaves no rows or the model column
            is missing.
    """
    if weeks <= 0:
        raise ValueError("weeks must be positive")
    end: pd.Timestamp = pd.Timestamp(frame["ds"].max())
    start: pd.Timestamp = end - pd.Timedelta(hours=weeks * 7 * 24) + pd.Timedelta(hours=1)
    fit_frame: pd.DataFrame = frame.loc[frame["ds"] < start]
    calibration_window: pd.DataFrame = frame.loc[frame["ds"] >= start]
    if fit_frame.empty or calibration_window.empty:
        raise ValueError("the calibration split leaves no rows")
    clone = copy.deepcopy(champion)
    clone.fit(fit_frame)
    steps: int = horizon_steps(calibration_window)
    predictions: pd.DataFrame = clone.predict(h=steps)
    if model_name not in predictions.columns:
        raise ValueError(f"model column {model_name!r} is missing from predict()")
    merged: pd.DataFrame = (
        predictions[["unique_id", "ds", model_name]]
        .rename(columns={model_name: "y_hat"})
        .merge(
            calibration_window[["unique_id", "ds", "y"]],
            on=["unique_id", "ds"],
            how="inner",
        )
    )
    calibration: pd.DataFrame = merged[["unique_id", "ds", "y", "y_hat"]].copy()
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
    model_name: str = "weekly_lag",
) -> Any:
    """Fit an explicit ``lags=[24, 168]`` candidate.

    Args:
        train: In-sample rows.
        config: Forecast configuration.
        estimator: Fitted estimator to clone for the candidate.
        model_name: Candidate column name.

    Returns:
        A fitted ``MLForecast`` with the weekly lag.
    """
    from mlforecast import MLForecast
    from mlforecast.lag_transforms import RollingMean

    candidate = MLForecast(
        models={model_name: copy.deepcopy(estimator)},
        freq=config.freq,
        lags=[24, 168],
        lag_transforms={1: [RollingMean(24)], 24: [RollingMean(168)]},
        date_features=["hour", "dayofweek", "month"],
    )
    candidate.fit(train)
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

    Args:
        champion: Model fitted on ``train + val``.
        train_val: Rows used for the final fit.
        august: Realized August rows.
        config: Forecast configuration.
        model_name: Model column to select.
        step_hours: Distance between origins.
        max_origins: Optional cap for tests and smoke runs.

    Returns:
        Walk-forward predictions and metrics.

    Raises:
        ValueError: If there is no origin with a full product window.
    """
    train_end: pd.Timestamp = pd.Timestamp(train_val["ds"].max())
    august_end: pd.Timestamp = pd.Timestamp(august["ds"].max())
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
            (august["ds"] > last_seen) & (august["ds"] <= finalized)
        ]
        if not new_rows.empty:
            champion.update(new_rows, validate_new_data=True)
            last_seen = finalized
        path: pd.DataFrame = forecast_path(champion, forecast_origin, model_name=model_name)
        path = path.rename(columns={model_name: "y_hat"})
        merged: pd.DataFrame = path[["unique_id", "ds", "y_hat"]].merge(
            august[["unique_id", "ds", "y"]], on=["unique_id", "ds"], how="inner"
        )
        frames.append(merged)
    predictions: pd.DataFrame = pd.concat(frames, ignore_index=True).drop_duplicates(
        subset=["unique_id", "ds"], keep="first"
    )
    by_series: pd.DataFrame = mase_by_series(predictions, predictions, train_val)
    metrics: dict[str, float] = {"august_mase_mean": float(by_series["mase"].mean())}
    for _, row in by_series.iterrows():
        metrics[f"august_mase_{row['series']}"] = float(row["mase"])
    metrics.update(wape_by_level(predictions, predictions))
    return WalkForwardResult(predictions=predictions, metrics=metrics)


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
    with the new observations between refits.

    Args:
        champion: Fitted champion (``MLForecast``-compatible with ``fit``,
            ``update`` and ``predict``).
        frame: Calibration history with ``unique_id``, ``ds`` and ``y`` for the
            four channels; no test-month rows.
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
    data: pd.DataFrame = frame.loc[:, ["unique_id", "ds", "y"]].copy()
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
            fit_frame: pd.DataFrame = data.loc[data["ds"] <= finalized, ["unique_id", "ds", "y"]]
            if fit_frame.empty:
                continue
            model = copy.deepcopy(champion)
            model.fit(fit_frame)
            last_seen = finalized
        else:
            if last_seen is not None:
                new_rows: pd.DataFrame = data.loc[
                    (data["ds"] > last_seen) & (data["ds"] <= finalized),
                    ["unique_id", "ds", "y"],
                ]
                if not new_rows.empty:
                    model.update(new_rows, validate_new_data=True)
            last_seen = finalized
        path: pd.DataFrame = forecast_path(model, forecast_origin, model_name=model_name)
        path_rows: pd.DataFrame = path.loc[
            :, ["unique_id", "ds", "h", "target_hour_utc", model_name]
        ].rename(columns={model_name: "y_hat"})
        merged: pd.DataFrame = path_rows.merge(
            data.loc[:, ["unique_id", "ds", "y"]], on=["unique_id", "ds"], how="inner"
        )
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


def _fit(
    frame: pd.DataFrame,
    config: ForecastConfig,
    budget: TuningBudget,
    *,
    models: Mapping[str, Any] | None,
    factory: AutomlFactory | None,
) -> Any:
    """Fit an ``AutoMLForecast`` with the shared interval configuration.

    Args:
        frame: Training rows (``unique_id``, ``ds``, ``y``).
        config: Forecast configuration.
        budget: Tuning budget.
        models: Candidate families.
        factory: Constructor override for tests.

    Returns:
        The fitted ``AutoMLForecast``.
    """
    auto_forecast: Any = build_automlforecast(config, models=models, factory=factory)
    auto_forecast.fit(
        df=frame,
        n_windows=budget.n_windows,
        h=config.raw_steps,
        num_samples=budget.num_samples,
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


def fit_final(
    train_and_val: pd.DataFrame,
    config: ForecastConfig,
    budget: TuningBudget,
    *,
    models: Mapping[str, Any] | None = None,
    factory: AutomlFactory | None = None,
) -> Any:
    """Refit the chosen scheme/family on ``train + val``.

    Args:
        train_and_val: Train plus validation rows; never August.
        config: Forecast configuration.
        budget: Tuning budget.
        models: The chosen family only, or the full candidate set.
        factory: Constructor override for tests.

    Returns:
        The fitted ``AutoMLForecast`` for the final champion.
    """
    return _fit(train_and_val, config, budget, models=models, factory=factory)


def scheme_window(scheme: SplitScheme, frame: pd.DataFrame) -> pd.DataFrame:
    """Filter a series frame to a scheme's train window.

    Args:
        scheme: Split scheme.
        frame: Model series with ``ds``.

    Returns:
        Rows whose UTC month is inside ``[train_start, train_end]``.
    """
    months: pd.Series = frame["ds"].dt.strftime("%Y-%m")
    mask: pd.Series = (months >= scheme.train_start) & (months <= scheme.train_end)
    return frame.loc[mask].copy()
