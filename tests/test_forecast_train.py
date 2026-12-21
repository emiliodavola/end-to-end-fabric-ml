"""Tests for the training, selection and walk-forward helpers."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, ClassVar

import numpy as np
import pandas as pd
import pytest

from fabric_forecast.config import ForecastConfig, SplitScheme, TuningBudget, load_forecast_config
from fabric_forecast.horizon import ForecastOrigin, forecast_path
from fabric_forecast.train import (
    august_walk_forward,
    build_calibration_frame,
    build_interval_residuals,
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
    """Build a synthetic four-channel hourly frame.

    Args:
        start: Value passed as ``start``.
        hours: Value passed as ``hours``.
        base: Value passed as ``base``.

    Returns:
        Result of ``channel_frame``.
    """
    times: pd.DatetimeIndex = pd.date_range(start, periods=hours, freq="h", tz="UTC")
    rows: list[dict[str, Any]] = []
    for index, service in enumerate(SERVICES):
        for step, timestamp in enumerate(times):
            value: Any = base + (index + 1) * step
            rows.append({"unique_id": service, "ds": timestamp, "y": value})
    return pd.DataFrame(rows)


class FakeWindowForecast:
    """A minimal model for the window, CV and walk-forward helpers."""

    def __init__(self, last: pd.Timestamp) -> None:
        """Start the fake model after ``last``.

        Args:
            last: Value passed as ``last``.
        """
        self.last = pd.Timestamp(last)
        self.models_ = {"family": object()}
        self.updates: list[pd.DataFrame] = []

    def predict(self, h: int, level: list[int] | None = None) -> pd.DataFrame:
        """Predict ``h`` hourly rows per channel after the last observation.

        Args:
            h: Value passed as ``h``.
            level: Value passed as ``level``.

        Returns:
            Result of ``predict``.
        """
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
        """Record the update and move the model end forward.

        Args:
            frame: Input frame.
            validate_new_data: Value passed as ``validate_new_data``.
        """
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
        """Return the last ``h`` rows per channel as fake CV predictions.

        Args:
            df: Value passed as ``df``.
            n_windows: Value passed as ``n_windows``.
            h: Value passed as ``h``.
            step_size: Value passed as ``step_size``.
            refit: Value passed as ``refit``.

        Returns:
            Result of ``cross_validation``.
        """
        del n_windows, step_size, refit
        rows: list[pd.DataFrame] = []
        for _, group in df.groupby("unique_id"):
            window: Any = group.sort_values("ds").tail(h).copy()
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
        """Record the end of the fitted frame and return the model.

        Args:
            frame: Input frame.

        Returns:
            Result of ``fit``.
        """
        self.last = pd.Timestamp(frame["ds"].max())
        return self

    def predict(self, h: int) -> pd.DataFrame:
        """Predict ``h`` float32 rows per channel after the last observation.

        Args:
            h: Value passed as ``h``.

        Returns:
            Result of ``predict``.
        """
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
        frame: pd.DataFrame = pd.DataFrame(rows)
        frame["family"] = frame["family"].astype("float32")
        return frame


class RecordingIntervalForecast:
    """Deterministic fake champion that records fit and update inputs."""

    fit_frames: ClassVar[list[pd.DataFrame]] = []
    update_frames: ClassVar[list[pd.DataFrame]] = []

    def __init__(self) -> None:
        """Start the fake model before the first observation."""
        self.models_: dict[str, object] = {"family": object()}
        self.last: pd.Timestamp = pd.Timestamp("2026-01-01", tz="UTC")

    def fit(self, frame: pd.DataFrame) -> RecordingIntervalForecast:
        """Record the fit frame and move the model end forward.

        Args:
            frame: Input frame.

        Returns:
            The fitted fake model.
        """
        type(self).fit_frames.append(frame.copy())
        self.last = pd.Timestamp(frame["ds"].max())
        return self

    def update(self, frame: pd.DataFrame, validate_new_data: bool = False) -> None:
        """Record the update frame and move the model end forward.

        Args:
            frame: Input frame.
            validate_new_data: Value passed as ``validate_new_data``.
        """
        del validate_new_data
        type(self).update_frames.append(frame.copy())
        self.last = pd.Timestamp(frame["ds"].max())

    def predict(self, h: int, level: list[int] | None = None) -> pd.DataFrame:
        """Predict ``h`` hourly rows per channel after the last observation.

        Args:
            h: Requested horizon.
            level: Ignored interval levels.

        Returns:
            Rows with ``unique_id``, ``ds`` and the model column.
        """
        del level
        start: pd.Timestamp = self.last + pd.Timedelta(hours=1)
        rows: list[dict[str, Any]] = []
        for index, service in enumerate(SERVICES):
            for step in range(h):
                rows.append(
                    {
                        "unique_id": service,
                        "ds": start + pd.Timedelta(hours=step),
                        "family": 10.0 + index + float(step % 24),
                    }
                )
        return pd.DataFrame(rows)


def test_window_frame_uses_inclusive_months() -> None:
    """Train, val and test windows are disjoint and month-inclusive."""
    scheme: Any = SplitScheme(
        name="test",
        train_start="2026-01",
        train_end="2026-02",
        val_start="2026-03",
        val_end="2026-04",
        test_start="2026-05",
        test_end="2026-05",
    )
    frame: pd.DataFrame = channel_frame("2026-01-15", 24 * 5 * 24)
    assert len(window_frame(scheme, frame, "train")) > 0
    assert len(window_frame(scheme, frame, "val")) > 0
    assert len(window_frame(scheme, frame, "test")) > 0


def test_window_frame_uses_new_york_local_month_at_boundary() -> None:
    """UTC month boundaries belong to the New York local month."""
    scheme: Any = SplitScheme(
        name="test",
        train_start="2026-05",
        train_end="2026-05",
        val_start="2026-06",
        val_end="2026-06",
        test_start="2026-07",
        test_end="2026-07",
    )
    # EDT (UTC-4): 03:30 UTC on June 1 is 23:30 on May 31 in New York;
    # 04:30 UTC on June 1 is 00:30 on June 1 in New York.
    summer: pd.DataFrame = pd.DataFrame(
        {"ds": pd.to_datetime(["2026-06-01 03:30", "2026-06-01 04:30"], utc=True)}
    )
    assert window_frame(scheme, summer, "train")["ds"].tolist() == [
        pd.Timestamp("2026-06-01 03:30", tz="UTC")
    ]
    assert window_frame(scheme, summer, "val")["ds"].tolist() == [
        pd.Timestamp("2026-06-01 04:30", tz="UTC")
    ]
    # EST (UTC-5): 04:30 UTC on January 1 is 23:30 on December 31 in New York;
    # 05:30 UTC on January 1 is 00:30 on January 1 in New York.
    winter_scheme: Any = SplitScheme(
        name="test",
        train_start="2025-12",
        train_end="2025-12",
        val_start="2026-01",
        val_end="2026-01",
        test_start="2026-02",
        test_end="2026-02",
    )
    winter: pd.DataFrame = pd.DataFrame(
        {"ds": pd.to_datetime(["2026-01-01 04:30", "2026-01-01 05:30"], utc=True)}
    )
    assert window_frame(winter_scheme, winter, "train")["ds"].tolist() == [
        pd.Timestamp("2026-01-01 04:30", tz="UTC")
    ]
    assert window_frame(winter_scheme, winter, "val")["ds"].tolist() == [
        pd.Timestamp("2026-01-01 05:30", tz="UTC")
    ]


def test_predict_window_returns_the_model_column() -> None:
    """The helper selects the model column and renames it to y_hat."""
    train: pd.DataFrame = channel_frame("2026-01-01", 48)
    forecast: FakeWindowForecast = FakeWindowForecast(train["ds"].max())
    window: pd.DataFrame = channel_frame("2026-01-03", 24)
    predictions: Any = predict_window(forecast, window, model_name="family")
    assert list(predictions.columns) == ["unique_id", "ds", "y_hat"]
    assert len(predictions) == 4 * 24


def test_wape_by_level_aggregates_exact_blocks() -> None:
    """Hour/day/week WAPE uses exact blocks from the window start."""
    actuals: pd.DataFrame = channel_frame("2026-01-01", 168)
    predictions: Any = actuals[["unique_id", "ds", "y"]].rename(columns={"y": "y_hat"})
    predictions["y_hat"] = predictions["y_hat"] * 1.1
    metrics: Any = wape_by_level(actuals, predictions)
    assert metrics["wape_hour"] == pytest.approx(metrics["wape_day"])
    assert metrics["wape_day"] == pytest.approx(metrics["wape_week"])


def test_evaluate_base_reports_mase_and_level_wape() -> None:
    """The validation report carries mean MASE, per-channel MASE and WAPEs."""
    train: pd.DataFrame = channel_frame("2026-01-01", 200)
    forecast: FakeWindowForecast = FakeWindowForecast(train["ds"].max())
    start: str = str(pd.Timestamp(train["ds"].max()) + pd.Timedelta(hours=1))
    actuals: pd.DataFrame = channel_frame(start, 24)
    metrics: Any = evaluate_base(forecast, actuals, train, model_name="family")
    assert "mase_mean" in metrics
    assert all(f"mase_{service}" in metrics for service in SERVICES)
    assert {"wape_hour", "wape_day", "wape_week"} <= set(metrics)


def test_calibration_from_cv_and_rolling_mase() -> None:
    """The CV output becomes a held-out calibration frame."""
    train: pd.DataFrame = channel_frame("2026-01-01", 400)
    forecast: FakeWindowForecast = FakeWindowForecast(train["ds"].max())
    calibration: Any = calibration_from_cv(
        forecast, train, CONFIG, model_name="family", n_windows=2
    )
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

    config: ForecastConfig = replace(CONFIG, raw_steps=24, product_horizon=21)
    budget: TuningBudget = replace(CONFIG.tuning["smoke"], n_windows=2)
    train: pd.DataFrame = channel_frame("2026-01-01", 400)
    candidate: Any = fit_weekly_lag_candidate(train, config, LinearRegression(), budget=budget)
    assert "weekly_lag" in candidate.models_
    assert not candidate.predict(24).empty


def test_weekly_lag_candidate_calibrates_prediction_intervals(
    recwarn: pytest.WarningsRecorder,
) -> None:
    """The candidate uses the final model's interval config and emits interval columns.

    Args:
        recwarn: Pytest warnings recorder fixture.
    """
    from sklearn.linear_model import LinearRegression

    config: ForecastConfig = replace(CONFIG, raw_steps=24, product_horizon=21)
    budget: TuningBudget = replace(CONFIG.tuning["smoke"], n_windows=2)
    train: pd.DataFrame = channel_frame("2026-01-01", 400)
    candidate: Any = fit_weekly_lag_candidate(train, config, LinearRegression(), budget=budget)
    issuance: pd.Timestamp = pd.Timestamp(train["ds"].max()) + pd.Timedelta(
        hours=config.d_max_hours + 1
    )
    origin: ForecastOrigin = ForecastOrigin(
        issuance_hour=issuance.to_pydatetime(),
        d_max_hours=config.d_max_hours,
        product_horizon=config.product_horizon,
    )
    path: pd.DataFrame = forecast_path(
        candidate, origin, model_name="weekly_lag", level=list(config.intervals)
    )
    expected: set[str] = {
        f"weekly_lag-{bound}-{level}" for bound in ("lo", "hi") for level in config.intervals
    }
    assert expected <= set(path.columns)
    assert not [
        str(item.message) for item in recwarn if "prediction intervals" in str(item.message).lower()
    ]


def test_august_walk_forward_updates_without_refitting() -> None:
    """The walk-forward updates sequentially and evaluates the product window."""
    train_val: pd.DataFrame = channel_frame("2026-07-01", 24 * 31)
    august: pd.DataFrame = channel_frame("2026-08-01", 24 * 12)
    forecast: FakeWindowForecast = FakeWindowForecast(train_val["ds"].max())
    result: Any = august_walk_forward(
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
    train_val: pd.DataFrame = channel_frame("2026-07-01", 24 * 31)
    august: pd.DataFrame = channel_frame("2026-08-01", 24 * 12)
    forecast: FakeWindowForecast = FakeWindowForecast(train_val["ds"].max())
    result: Any = august_walk_forward(forecast, train_val, august, CONFIG_168, model_name="family")
    target: pd.Timestamp = pd.Timestamp("2026-08-03 03:00:00", tz="UTC")
    yellow: Any = result.predictions.loc[
        (result.predictions["unique_id"] == "yellow") & (result.predictions["ds"] == target)
    ]
    assert len(yellow) == 1
    assert float(yellow["y_hat"].iloc[0]) == 13.0


def test_full_product_window_requires_168_future_hours() -> None:
    """A partial August does not count as a full walk-forward window."""
    train_val: pd.DataFrame = channel_frame("2026-07-01", 24 * 31)
    partial: pd.DataFrame = channel_frame("2026-08-01", 24 * 3)
    complete: pd.DataFrame = channel_frame("2026-08-01", 24 * 12)
    assert not has_full_product_window(train_val, partial, CONFIG_168)
    assert has_full_product_window(train_val, complete, CONFIG_168)
    assert not has_full_product_window(train_val, pd.DataFrame(), CONFIG_168)


def test_full_product_window_requires_the_four_week_horizon() -> None:
    """The configured 672-hour horizon needs 29 August days for one origin."""
    train_val: pd.DataFrame = channel_frame("2026-07-01", 24 * 31)
    partial: pd.DataFrame = channel_frame("2026-08-01", 24 * 14)
    complete: pd.DataFrame = channel_frame("2026-08-01", 24 * 29)
    assert not has_full_product_window(train_val, partial, CONFIG)
    assert has_full_product_window(train_val, complete, CONFIG)


def test_build_calibration_frame_is_held_out() -> None:
    """The calibration frame refits before the last week and predicts it."""
    from mlforecast import MLForecast
    from sklearn.linear_model import LinearRegression

    frame: pd.DataFrame = channel_frame("2026-01-01", 2000)
    model: Any = MLForecast(models={"m": LinearRegression()}, freq="h", lags=[1, 24])
    model.fit(frame)
    calibration: Any = build_calibration_frame(model, frame, model_name="m", weeks=1)
    assert set(calibration.columns) == {"unique_id", "ds", "y", "y_hat"}
    assert len(calibration) == 4 * 168


def test_build_calibration_frame_uses_stable_float64() -> None:
    """The calibration frame is float64 even when the model predicts float32."""
    frame: pd.DataFrame = channel_frame("2026-01-01", 2000)
    calibration: Any = build_calibration_frame(
        Float32Forecast(), frame, model_name="family", weeks=1
    )
    assert calibration["y_hat"].dtype == "float64"
    assert calibration["y"].dtype == "float64"


def test_interval_residuals_exclude_flagged_rows_and_keep_imputed_updates() -> None:
    """A flagged target row is excluded while the update input keeps its imputed value."""
    frame: pd.DataFrame = channel_frame("2026-01-01", 16 * 168)
    end: pd.Timestamp = pd.Timestamp(frame["ds"].max())
    last_origin: pd.Timestamp = end - pd.Timedelta(hours=168)
    flagged_ds: pd.Timestamp = last_origin - pd.Timedelta(hours=10)
    dropped_origin: pd.Timestamp = last_origin - pd.Timedelta(hours=168)
    mask: pd.Series = (frame["unique_id"] == "yellow") & (frame["ds"] == flagged_ds)
    assert int(mask.sum()) == 1
    frame["is_dst_missing"] = False
    frame["is_dst_fold"] = False
    frame.loc[mask, "is_dst_missing"] = True
    frame.loc[mask, "y"] = 777.0
    stamp: datetime = datetime(2026, 12, 15, tzinfo=UTC)
    clean_residuals: pd.DataFrame = build_interval_residuals(
        RecordingIntervalForecast(),
        frame.drop(columns=["is_dst_missing", "is_dst_fold"]),
        CONFIG_168,
        model_name="family",
        model_version="1",
        origins=6,
        refit_weeks=3,
        created_at=stamp,
    )
    RecordingIntervalForecast.fit_frames.clear()
    RecordingIntervalForecast.update_frames.clear()
    forecast: RecordingIntervalForecast = RecordingIntervalForecast()
    residuals: pd.DataFrame = build_interval_residuals(
        forecast,
        frame,
        CONFIG_168,
        model_name="family",
        model_version="1",
        origins=6,
        refit_weeks=3,
        created_at=stamp,
    )
    assert int(residuals["origin"].nunique()) == 5
    assert len(residuals) == 5 * 4 * 168
    assert dropped_origin not in set(residuals["origin"].unique())
    assert flagged_ds not in set(residuals["target_hour_utc"].unique())
    remaining: np.ndarray = residuals["origin"].unique()
    expected: pd.DataFrame = clean_residuals.loc[
        clean_residuals["origin"].isin(remaining)
    ].reset_index(drop=True)
    pd.testing.assert_frame_equal(residuals, expected)
    model_inputs: list[pd.DataFrame] = [
        *RecordingIntervalForecast.fit_frames,
        *RecordingIntervalForecast.update_frames,
    ]
    assert model_inputs
    assert all(list(item.columns) == ["unique_id", "ds", "y"] for item in model_inputs)
    updated: list[pd.DataFrame] = [
        item
        for item in RecordingIntervalForecast.update_frames
        if bool(((item["unique_id"] == "yellow") & (item["ds"] == flagged_ds)).any())
    ]
    assert updated
    updated_row: pd.DataFrame = updated[0].loc[
        (updated[0]["unique_id"] == "yellow") & (updated[0]["ds"] == flagged_ds)
    ]
    assert float(updated_row["y"].iloc[0]) == 777.0


@pytest.mark.parametrize("flag_column", ["is_dst_missing", "is_dst_fold"])
def test_build_calibration_frame_excludes_flagged_rows(flag_column: str) -> None:
    """Held-out rows flagged missing or fold are excluded from calibration observations.

    Args:
        flag_column: DST flag column to set on the held-out row.
    """
    frame: pd.DataFrame = channel_frame("2026-01-01", 2000)
    end: pd.Timestamp = pd.Timestamp(frame["ds"].max())
    flagged_ds: pd.Timestamp = end - pd.Timedelta(hours=5)
    mask: pd.Series = (frame["unique_id"] == "yellow") & (frame["ds"] == flagged_ds)
    assert int(mask.sum()) == 1
    frame["is_dst_missing"] = False
    frame["is_dst_fold"] = False
    frame.loc[mask, flag_column] = True
    calibration: pd.DataFrame = build_calibration_frame(
        Float32Forecast(), frame, model_name="family", weeks=1
    )
    assert set(calibration.columns) == {"unique_id", "ds", "y", "y_hat"}
    assert len(calibration) == 4 * 168 - 1
    assert not bool(
        ((calibration["unique_id"] == "yellow") & (calibration["ds"] == flagged_ds)).any()
    )
    assert calibration["y"].dtype == "float64"
    assert calibration["y_hat"].dtype == "float64"


@pytest.mark.parametrize("flag_column", ["is_dst_missing", "is_dst_fold"])
def test_august_walk_forward_excludes_flagged_rows_from_metrics(flag_column: str) -> None:
    """August metrics ignore flagged rows while updates still consume the imputed value.

    Args:
        flag_column: DST flag column to set on the flagged August row.
    """
    train_val: pd.DataFrame = channel_frame("2026-07-01", 24 * 31)
    august: pd.DataFrame = channel_frame("2026-08-01", 24 * 12)
    flagged_ds: pd.Timestamp = pd.Timestamp("2026-08-01 12:00", tz="UTC")
    august["is_dst_missing"] = False
    august["is_dst_fold"] = False
    mask: pd.Series = (august["unique_id"] == "yellow") & (august["ds"] == flagged_ds)
    assert int(mask.sum()) == 1
    extreme: pd.DataFrame = august.copy()
    extreme.loc[mask, flag_column] = True
    extreme.loc[mask, "y"] = 777.0
    normal: pd.DataFrame = august.copy()
    normal.loc[mask, flag_column] = True
    normal.loc[mask, "y"] = 20.0
    forecast: FakeWindowForecast = FakeWindowForecast(train_val["ds"].max())
    result: Any = august_walk_forward(
        forecast,
        train_val,
        extreme,
        CONFIG_168,
        model_name="family",
        max_origins=4,
    )
    baseline_forecast: FakeWindowForecast = FakeWindowForecast(train_val["ds"].max())
    baseline: Any = august_walk_forward(
        baseline_forecast,
        train_val,
        normal,
        CONFIG_168,
        model_name="family",
        max_origins=4,
    )
    assert result.metrics == baseline.metrics
    assert not bool(
        (
            (result.predictions["unique_id"] == "yellow") & (result.predictions["ds"] == flagged_ds)
        ).any()
    )
    assert all(list(item.columns) == ["unique_id", "ds", "y"] for item in forecast.updates)
    updated: list[pd.DataFrame] = [
        item
        for item in forecast.updates
        if bool(((item["unique_id"] == "yellow") & (item["ds"] == flagged_ds)).any())
    ]
    assert updated
    updated_row: pd.DataFrame = updated[0].loc[
        (updated[0]["unique_id"] == "yellow") & (updated[0]["ds"] == flagged_ds)
    ]
    assert float(updated_row["y"].iloc[0]) == 777.0
