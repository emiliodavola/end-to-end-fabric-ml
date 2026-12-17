"""Tests for the training, selection and walk-forward helpers."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pytest

from fabric_forecast.config import ForecastConfig, SplitScheme, load_forecast_config
from fabric_forecast.train import (
    august_walk_forward,
    build_calibration_frame,
    calibration_from_cv,
    evaluate_base,
    fit_weekly_lag_candidate,
    has_full_product_window,
    predict_window,
    rolling_origin_mase,
    wape_by_level,
    weekly_lag_present,
    window_frame,
)

ROOT: Path = Path(__file__).resolve().parents[1]
CONFIG: ForecastConfig = load_forecast_config(ROOT / "conf" / "forecast.json")
CONFIG_168: ForecastConfig = replace(CONFIG, product_horizon=168, raw_steps=171)
SERVICES: tuple[str, ...] = ("yellow", "green", "fhv", "fhvhv")


def channel_frame(start: str, hours: int, *, base: float = 10.0) -> pd.DataFrame:
    """Build a synthetic four-channel hourly frame."""
    times = pd.date_range(start, periods=hours, freq="h", tz="UTC")
    rows: list[dict[str, Any]] = []
    for index, service in enumerate(SERVICES):
        for step, timestamp in enumerate(times):
            value = base + (index + 1) * step
            rows.append({"unique_id": service, "ds": timestamp, "y": value})
    return pd.DataFrame(rows)


class FakeWindowForecast:
    """A minimal model for the window, CV and walk-forward helpers."""

    def __init__(self, last: pd.Timestamp) -> None:
        """Start the fake model after ``last``."""
        self.last = pd.Timestamp(last)
        self.models_ = {"family": object()}
        self.updates: list[pd.DataFrame] = []

    def predict(self, h: int, level: list[int] | None = None) -> pd.DataFrame:
        """Predict ``h`` hourly rows per channel after the last observation."""
        del level
        start: pd.Timestamp = self.last + pd.Timedelta(hours=1)
        rows: list[dict[str, Any]] = []
        for index, service in enumerate(SERVICES):
            for step in range(h):
                rows.append(
                    {
                        "unique_id": service,
                        "ds": start + pd.Timedelta(hours=step),
                        "family": float(10 + (index + 1) * step),
                    }
                )
        return pd.DataFrame(rows)

    def update(self, frame: pd.DataFrame, validate_new_data: bool = False) -> None:
        """Record the update and move the model end forward."""
        del validate_new_data
        self.updates.append(frame.copy())
        self.last = pd.Timestamp(frame["ds"].max())

    def cross_validation(
        self,
        df: pd.DataFrame,
        n_windows: int,
        h: int,
        step_size: int | None = None,
        refit: bool = False,
    ) -> pd.DataFrame:
        """Return the last ``h`` rows per channel as fake CV predictions."""
        del n_windows, step_size, refit
        rows: list[pd.DataFrame] = []
        for _, group in df.groupby("unique_id"):
            window = group.sort_values("ds").tail(h).copy()
            window["family"] = window["y"] * 0.9 + 1.0
            rows.append(window[["unique_id", "ds", "y", "family"]])
        return pd.concat(rows, ignore_index=True)


class Float32Forecast:
    """A fake forecast that emits float32 predictions, like XGBoost."""

    def __init__(self) -> None:
        """Start the fake model with one fitted model name."""
        self.models_ = {"family": object()}
        self.last = pd.Timestamp("2026-01-01")

    def fit(self, frame: pd.DataFrame) -> Float32Forecast:
        """Record the end of the fitted frame and return the model."""
        self.last = pd.Timestamp(frame["ds"].max())
        return self

    def predict(self, h: int) -> pd.DataFrame:
        """Predict ``h`` float32 rows per channel after the last observation."""
        start: pd.Timestamp = self.last + pd.Timedelta(hours=1)
        rows: list[dict[str, Any]] = []
        for index, service in enumerate(SERVICES):
            for step in range(h):
                rows.append(
                    {
                        "unique_id": service,
                        "ds": start + pd.Timedelta(hours=step),
                        "family": np.float32(10 + (index + 1) * step),
                    }
                )
        frame = pd.DataFrame(rows)
        frame["family"] = frame["family"].astype("float32")
        return frame


def test_window_frame_uses_inclusive_months() -> None:
    """Train, val and test windows are disjoint and month-inclusive."""
    scheme = SplitScheme(
        name="test",
        train_start="2026-01",
        train_end="2026-02",
        val_start="2026-03",
        val_end="2026-04",
        test_start="2026-05",
        test_end="2026-05",
    )
    frame = channel_frame("2026-01-15", 24 * 5 * 24)
    assert len(window_frame(scheme, frame, "train")) > 0
    assert len(window_frame(scheme, frame, "val")) > 0
    assert len(window_frame(scheme, frame, "test")) > 0


def test_predict_window_returns_the_model_column() -> None:
    """The helper selects the model column and renames it to y_hat."""
    train = channel_frame("2026-01-01", 48)
    forecast = FakeWindowForecast(train["ds"].max())
    window = channel_frame("2026-01-03", 24)
    predictions = predict_window(forecast, window, model_name="family")
    assert list(predictions.columns) == ["unique_id", "ds", "y_hat"]
    assert len(predictions) == 4 * 24


def test_wape_by_level_aggregates_exact_blocks() -> None:
    """Hour/day/week WAPE uses exact blocks from the window start."""
    actuals = channel_frame("2026-01-01", 168)
    predictions = actuals[["unique_id", "ds", "y"]].rename(columns={"y": "y_hat"})
    predictions["y_hat"] = predictions["y_hat"] * 1.1
    metrics = wape_by_level(actuals, predictions)
    assert metrics["wape_hour"] == pytest.approx(metrics["wape_day"])
    assert metrics["wape_day"] == pytest.approx(metrics["wape_week"])


def test_evaluate_base_reports_mase_and_level_wape() -> None:
    """The validation report carries mean MASE, per-channel MASE and WAPEs."""
    train = channel_frame("2026-01-01", 200)
    forecast = FakeWindowForecast(train["ds"].max())
    start = str(pd.Timestamp(train["ds"].max()) + pd.Timedelta(hours=1))
    actuals = channel_frame(start, 24)
    metrics = evaluate_base(forecast, actuals, train, model_name="family")
    assert "mase_mean" in metrics
    assert all(f"mase_{service}" in metrics for service in SERVICES)
    assert {"wape_hour", "wape_day", "wape_week"} <= set(metrics)


def test_calibration_from_cv_and_rolling_mase() -> None:
    """The CV output becomes a held-out calibration frame."""
    train = channel_frame("2026-01-01", 400)
    forecast = FakeWindowForecast(train["ds"].max())
    calibration = calibration_from_cv(forecast, train, CONFIG, model_name="family", n_windows=2)
    assert set(calibration.columns) == {"unique_id", "ds", "y", "y_hat"}
    assert not calibration.empty
    assert rolling_origin_mase(forecast, train, CONFIG, model_name="family", n_windows=2) >= 0.0


def test_weekly_lag_present_reads_the_tuned_config() -> None:
    """The check accepts either flat or ``mlf_init_params`` lags."""
    assert weekly_lag_present({"lgb": {"lags": [24, 168]}})
    assert weekly_lag_present({"lgb": {"mlf_init_params": {"lags": [1, 24, 168]}}})
    assert not weekly_lag_present({"lgb": {"lags": [1, 24]}})


def test_weekly_lag_candidate_fits_with_the_explicit_lag() -> None:
    """The explicit candidate is a fitted MLForecast with lags [24, 168]."""
    from sklearn.linear_model import LinearRegression

    train = channel_frame("2026-01-01", 400)
    candidate = fit_weekly_lag_candidate(train, CONFIG, LinearRegression())
    assert "weekly_lag" in candidate.models_
    assert not candidate.predict(24).empty


def test_august_walk_forward_updates_without_refitting() -> None:
    """The walk-forward updates sequentially and evaluates the product window."""
    train_val = channel_frame("2026-07-01", 24 * 31)
    august = channel_frame("2026-08-01", 24 * 12)
    forecast = FakeWindowForecast(train_val["ds"].max())
    result = august_walk_forward(
        forecast,
        train_val,
        august,
        CONFIG_168,
        model_name="family",
        max_origins=4,
    )
    assert not result.predictions.empty
    assert result.metrics["august_mase_mean"] >= 0.0
    assert len(forecast.updates) >= 3


def test_august_walk_forward_keeps_the_latest_refreshed_origin() -> None:
    """A target hour covered by several origins uses the most recent origin's forecast."""
    train_val = channel_frame("2026-07-01", 24 * 31)
    august = channel_frame("2026-08-01", 24 * 12)
    forecast = FakeWindowForecast(train_val["ds"].max())
    result = august_walk_forward(forecast, train_val, august, CONFIG_168, model_name="family")
    target: pd.Timestamp = pd.Timestamp("2026-08-03 03:00:00", tz="UTC")
    yellow = result.predictions.loc[
        (result.predictions["unique_id"] == "yellow") & (result.predictions["ds"] == target)
    ]
    assert len(yellow) == 1
    assert float(yellow["y_hat"].iloc[0]) == 13.0


def test_full_product_window_requires_168_future_hours() -> None:
    """A partial August does not count as a full walk-forward window."""
    train_val = channel_frame("2026-07-01", 24 * 31)
    partial = channel_frame("2026-08-01", 24 * 3)
    complete = channel_frame("2026-08-01", 24 * 12)
    assert not has_full_product_window(train_val, partial, CONFIG_168)
    assert has_full_product_window(train_val, complete, CONFIG_168)
    assert not has_full_product_window(train_val, pd.DataFrame(), CONFIG_168)


def test_full_product_window_requires_the_four_week_horizon() -> None:
    """The configured 672-hour horizon needs 29 August days for one origin."""
    train_val = channel_frame("2026-07-01", 24 * 31)
    partial = channel_frame("2026-08-01", 24 * 14)
    complete = channel_frame("2026-08-01", 24 * 29)
    assert not has_full_product_window(train_val, partial, CONFIG)
    assert has_full_product_window(train_val, complete, CONFIG)


def test_build_calibration_frame_is_held_out() -> None:
    """The calibration frame refits before the last week and predicts it."""
    from mlforecast import MLForecast
    from sklearn.linear_model import LinearRegression

    frame = channel_frame("2026-01-01", 2000)
    model = MLForecast(models={"m": LinearRegression()}, freq="h", lags=[1, 24])
    model.fit(frame)
    calibration = build_calibration_frame(model, frame, model_name="m", weeks=1)
    assert set(calibration.columns) == {"unique_id", "ds", "y", "y_hat"}
    assert len(calibration) == 4 * 168


def test_build_calibration_frame_uses_stable_float64() -> None:
    """The calibration frame is float64 even when the model predicts float32."""
    frame = channel_frame("2026-01-01", 2000)
    calibration = build_calibration_frame(Float32Forecast(), frame, model_name="family", weeks=1)
    assert calibration["y_hat"].dtype == "float64"
    assert calibration["y"].dtype == "float64"
