"""Tests for the two-phase tuning helpers."""

from __future__ import annotations

from dataclasses import dataclass, replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pandas as pd
import pytest

from fabric_forecast.config import ForecastConfig, SplitScheme, TuningBudget, load_forecast_config
from fabric_forecast.train import (
    fit_final,
    fit_selection,
    reconcile_validation_predictions,
    scheme_window,
)
from fabric_forecast.tune import build_automlforecast, selected_configuration

ROOT: Path = Path(__file__).resolve().parents[1]
CONFIG: ForecastConfig = load_forecast_config(ROOT / "conf" / "forecast.json")
BUDGET: TuningBudget = CONFIG.tuning["smoke"]


@dataclass
class FakeAutoForecast:
    """Capture constructor and fit arguments."""

    init_kwargs: dict[str, Any]
    fit_kwargs: dict[str, Any]

    def __init__(self, **kwargs: Any) -> None:
        """Store the constructor arguments.

        Args:
            **kwargs: Value passed as ``kwargs``.
        """
        self.init_kwargs = kwargs
        self.fit_kwargs = {}

    def fit(self, **kwargs: Any) -> FakeAutoForecast:
        """Store the fit arguments and return self.

        Args:
            **kwargs: Value passed as ``kwargs``.

        Returns:
            Result of ``fit``.
        """
        self.fit_kwargs = kwargs
        return self


def factory(**kwargs: Any) -> FakeAutoForecast:
    """Build a fake ``AutoMLForecast``.

    Args:
        **kwargs: Value passed as ``kwargs``.

    Returns:
        Result of ``factory``.
    """
    return FakeAutoForecast(**kwargs)


def test_build_uses_the_configured_frequency_and_seasonality() -> None:
    """The constructor receives freq='h' and season_length=24."""
    auto: Any = build_automlforecast(CONFIG, models={"fake": object()}, factory=factory)
    assert isinstance(auto, FakeAutoForecast)
    assert auto.init_kwargs["freq"] == "h"
    assert auto.init_kwargs["season_length"] == 24
    assert list(auto.init_kwargs["models"]) == ["fake"]


def test_selection_fit_uses_raw_steps_and_the_budget() -> None:
    """Selection fits the configured raw horizon with the smoke budget."""
    frame: pd.DataFrame = pd.DataFrame(
        {"unique_id": ["a"], "ds": [pd.Timestamp("2026-01-01")], "y": [1.0]}
    )
    auto: Any = fit_selection(frame, CONFIG, BUDGET, models={"fake": object()}, factory=factory)
    assert auto.fit_kwargs["h"] == CONFIG.raw_steps
    assert auto.fit_kwargs["n_windows"] == BUDGET.n_windows
    assert auto.fit_kwargs["num_samples"] == BUDGET.num_samples
    assert auto.fit_kwargs["optimize_kwargs"] == {"timeout": BUDGET.timeout_s}
    assert auto.fit_kwargs["fitted"] is True


def test_selection_fit_passes_configured_loss_and_cadence() -> None:
    """Selection passes the configured metric loss and configured step size to tuning."""
    cadence: ForecastConfig = replace(CONFIG, cv=replace(CONFIG.cv, step_size=24))
    frame: pd.DataFrame = pd.DataFrame(
        {"unique_id": ["a"], "ds": [pd.Timestamp("2026-01-01")], "y": [1.0]}
    )
    auto: Any = fit_selection(frame, cadence, BUDGET, models={"fake": object()}, factory=factory)
    assert auto.fit_kwargs["step_size"] == 24
    assert callable(auto.fit_kwargs["loss"])


def test_selection_fit_keeps_prediction_intervals() -> None:
    """Selection still passes the conformal interval configuration to tuning."""
    frame: pd.DataFrame = pd.DataFrame(
        {"unique_id": ["a"], "ds": [pd.Timestamp("2026-01-01")], "y": [1.0]}
    )
    auto: Any = fit_selection(frame, CONFIG, BUDGET, models={"fake": object()}, factory=factory)
    intervals: Any = auto.fit_kwargs["prediction_intervals"]
    assert intervals.n_windows == BUDGET.n_windows
    assert intervals.h == CONFIG.raw_steps
    assert intervals.method == "conformal_distribution"


def test_selection_loss_pins_mean_channel_mase_with_lag_168() -> None:
    """The mase objective is mean per-channel hourly MASE with the lag-168 scale."""
    from utilsforecast.losses import smape

    frame: pd.DataFrame = pd.DataFrame(
        {"unique_id": ["a"], "ds": [pd.Timestamp("2026-01-01")], "y": [1.0]}
    )
    auto: Any = fit_selection(frame, CONFIG, BUDGET, models={"fake": object()}, factory=factory)
    loss: Any = auto.fit_kwargs["loss"]
    times: pd.DatetimeIndex = pd.date_range("2026-01-01", periods=400, freq="h", tz="UTC")
    train_rows: list[dict[str, Any]] = []
    for index, series in enumerate(("a", "b")):
        for step, timestamp in enumerate(times):
            value: float = float(step * (index + 1) + (step % 24))
            train_rows.append({"unique_id": series, "ds": timestamp, "y": value})
    train: pd.DataFrame = pd.DataFrame(train_rows)
    errors: dict[str, float] = {"a": 1.0, "b": -2.0}
    validation_rows: list[dict[str, Any]] = []
    for series in ("a", "b"):
        group: pd.DataFrame = train.loc[train["unique_id"] == series].sort_values("ds")
        tail: pd.DataFrame = group.tail(24)
        for timestamp, actual in zip(tail["ds"], tail["y"], strict=True):
            validation_rows.append(
                {
                    "unique_id": series,
                    "ds": timestamp,
                    "y": float(actual),
                    "model": float(actual) + errors[series],
                }
            )
    validation: pd.DataFrame = pd.DataFrame(validation_rows)
    expected_scores: list[float] = []
    for series in ("a", "b"):
        values: list[float] = (
            train.loc[train["unique_id"] == series].sort_values("ds")["y"].tolist()
        )
        diffs: list[float] = [
            abs(values[index] - values[index - 168]) for index in range(168, len(values))
        ]
        scale: float = sum(diffs) / len(diffs)
        expected_scores.append(abs(errors[series]) / scale)
    expected: float = sum(expected_scores) / len(expected_scores)
    observed: float = loss(validation, train_df=train)
    assert observed == pytest.approx(expected)
    assert observed != pytest.approx(float(smape(validation, models=["model"])["model"].mean()))


def test_selection_loss_maps_wape_to_city_total() -> None:
    """The wape objective sums channels per timestamp before computing WAPE."""
    wape_config: ForecastConfig = replace(
        CONFIG, selection=replace(CONFIG.selection, primary_metric="wape")
    )
    frame: pd.DataFrame = pd.DataFrame(
        {"unique_id": ["a"], "ds": [pd.Timestamp("2026-01-01")], "y": [1.0]}
    )
    auto: Any = fit_selection(
        frame, wape_config, BUDGET, models={"fake": object()}, factory=factory
    )
    loss: Any = auto.fit_kwargs["loss"]
    stamps: pd.DatetimeIndex = pd.date_range("2026-01-01", periods=2, freq="h", tz="UTC")
    validation: pd.DataFrame = pd.DataFrame(
        [
            {"unique_id": "a", "ds": stamps[0], "y": 10.0, "model": 12.0},
            {"unique_id": "b", "ds": stamps[0], "y": 20.0, "model": 18.0},
            {"unique_id": "a", "ds": stamps[1], "y": 30.0, "model": 27.0},
            {"unique_id": "b", "ds": stamps[1], "y": 40.0, "model": 41.0},
        ]
    )
    assert loss(validation, train_df=frame) == pytest.approx(0.02)


def test_selection_fit_rejects_unsupported_cv_mode() -> None:
    """A non-rolling cv.mode is rejected instead of being silently ignored."""
    sliding: ForecastConfig = replace(CONFIG, cv=replace(CONFIG.cv, mode="sliding"))
    frame: pd.DataFrame = pd.DataFrame(
        {"unique_id": ["a"], "ds": [pd.Timestamp("2026-01-01")], "y": [1.0]}
    )
    with pytest.raises(ValueError, match=r"cv\.mode"):
        fit_selection(frame, sliding, BUDGET, models={"fake": object()}, factory=factory)


def test_selection_fit_rejects_unknown_primary_metric() -> None:
    """An unsupported selection metric fails instead of falling back to SMAPE."""
    unknown: ForecastConfig = replace(
        CONFIG, selection=replace(CONFIG.selection, primary_metric="smape")
    )
    frame: pd.DataFrame = pd.DataFrame(
        {"unique_id": ["a"], "ds": [pd.Timestamp("2026-01-01")], "y": [1.0]}
    )
    with pytest.raises(ValueError, match="primary_metric"):
        fit_selection(frame, unknown, BUDGET, models={"fake": object()}, factory=factory)


class FakeMLForecast:
    """Capture the reconstructed MLForecast without tuning."""

    def __init__(self, **kwargs: Any) -> None:
        """Store constructor arguments.

        Args:
            **kwargs: Value passed as ``kwargs``.
        """
        self.init_kwargs: dict[str, Any] = kwargs
        self.fit_kwargs: dict[str, Any] = {}
        self.fit_rows: pd.DataFrame | None = None

    def fit(self, frame: pd.DataFrame, **kwargs: Any) -> FakeMLForecast:
        """Store fit arguments and return self.

        Args:
            frame: Input frame.
            **kwargs: Value passed as ``kwargs``.

        Returns:
            Result of ``fit``.
        """
        self.fit_rows = frame
        self.fit_kwargs = kwargs
        return self


def test_final_fit_refits_selected_configuration_without_tuning() -> None:
    """Final refit uses the selected configuration and never invokes tuning again."""
    from sklearn.linear_model import LinearRegression

    frame: pd.DataFrame = pd.DataFrame(
        {"unique_id": ["a"], "ds": [pd.Timestamp("2026-01-01")], "y": [1.0]}
    )
    tuning_calls: list[int] = []

    def counting_factory(**kwargs: Any) -> FakeAutoForecast:
        """Test helper ``counting_factory``.

        Args:
            **kwargs: Value passed as ``kwargs``.

        Returns:
            Result of ``counting_factory``.
        """
        tuning_calls.append(1)
        return FakeAutoForecast(**kwargs)

    fit_selection(frame, CONFIG, BUDGET, models={"fake": object()}, factory=counting_factory)
    assert len(tuning_calls) == 1
    created: list[FakeMLForecast] = []

    def mlf_factory(**kwargs: Any) -> FakeMLForecast:
        """Test helper ``mlf_factory``.

        Args:
            **kwargs: Value passed as ``kwargs``.

        Returns:
            Result of ``mlf_factory``.
        """
        instance: FakeMLForecast = FakeMLForecast(**kwargs)
        created.append(instance)
        return instance

    selected: dict[str, Any] = {
        "model_params": {"fit_intercept": False},
        "mlf_init_params": {"lags": [1, 24]},
        "mlf_fit_params": {"n_windows": 99, "h": 99, "num_samples": 99, "optimize_kwargs": {}},
    }
    final: Any = fit_final(
        frame,
        CONFIG,
        BUDGET,
        family="fake",
        selected=selected,
        models={"fake": LinearRegression()},
        mlforecast_factory=mlf_factory,
    )
    assert len(tuning_calls) == 1
    assert len(created) == 1
    assert final is created[0]
    estimator: Any = final.init_kwargs["models"]["fake"]
    assert estimator.fit_intercept is False
    assert final.init_kwargs["lags"] == [1, 24]
    assert final.init_kwargs["freq"] == CONFIG.freq
    assert "n_windows" not in final.fit_kwargs
    assert "num_samples" not in final.fit_kwargs
    assert final.fit_kwargs["fitted"] is True
    assert final.fit_rows is frame


def test_reconcile_validation_predictions_returns_one_y_hat_column() -> None:
    """Point-only reconciliation does not duplicate the y_hat column."""
    times: pd.DatetimeIndex = pd.date_range("2026-06-01", periods=6, freq="h", tz="UTC")
    rows: list[dict[str, object]] = [
        {"unique_id": service, "ds": timestamp, "y_hat": float(index + step)}
        for index, service in enumerate(("yellow", "green", "fhv", "fhvhv"))
        for step, timestamp in enumerate(times)
    ]
    frame: pd.DataFrame = pd.DataFrame(rows)
    reconciled: pd.DataFrame = reconcile_validation_predictions(frame, method="bottom_up")
    assert list(reconciled.columns) == ["unique_id", "ds", "y_hat"]
    assert len(reconciled) == 5 * len(times)
    assert set(reconciled["unique_id"]) == {"total", "yellow", "green", "fhv", "fhvhv"}


def test_selected_configuration_extracts_the_best_trial() -> None:
    """The tuned lag configuration is read from the Optuna study."""
    auto: SimpleNamespace = SimpleNamespace(
        results_={
            "lgb": SimpleNamespace(
                best_trial=SimpleNamespace(
                    user_attrs={"config": {"mlf_init_params": {"lags": [24, 168]}}}
                )
            )
        }
    )
    selected: Any = selected_configuration(auto)
    assert selected["lgb"]["mlf_init_params"]["lags"] == [24, 168]


def test_scheme_window_filters_by_month() -> None:
    """The train window is inclusive on both month boundaries."""
    frame: pd.DataFrame = pd.DataFrame(
        {"ds": pd.to_datetime(["2026-01-15", "2026-02-15", "2026-03-15"], utc=True)}
    )
    scheme: Any = SplitScheme(
        name="test",
        train_start="2026-01",
        train_end="2026-02",
        val_start="2026-03",
        val_end="2026-03",
        test_start="2026-04",
        test_end="2026-04",
    )
    filtered: Any = scheme_window(scheme, frame)
    assert len(filtered) == 2


def test_scheme_window_uses_new_york_local_month_at_boundary() -> None:
    """A UTC month boundary belongs to the New York local month."""
    # EDT (UTC-4): 03:30 UTC on June 1 is 23:30 on May 31 in New York;
    # 04:30 UTC on June 1 is 00:30 on June 1 in New York.
    summer: pd.DataFrame = pd.DataFrame(
        {"ds": pd.to_datetime(["2026-06-01 03:30", "2026-06-01 04:30"], utc=True)}
    )
    summer_scheme: Any = SplitScheme(
        name="test",
        train_start="2026-05",
        train_end="2026-05",
        val_start="2026-06",
        val_end="2026-06",
        test_start="2026-07",
        test_end="2026-07",
    )
    assert scheme_window(summer_scheme, summer)["ds"].tolist() == [
        pd.Timestamp("2026-06-01 03:30", tz="UTC")
    ]
    # EST (UTC-5): 04:30 UTC on January 1 is 23:30 on December 31 in New York;
    # 05:30 UTC on January 1 is 00:30 on January 1 in New York.
    winter: pd.DataFrame = pd.DataFrame(
        {"ds": pd.to_datetime(["2026-01-01 04:30", "2026-01-01 05:30"], utc=True)}
    )
    winter_scheme: Any = SplitScheme(
        name="test",
        train_start="2025-12",
        train_end="2025-12",
        val_start="2026-01",
        val_end="2026-01",
        test_start="2026-02",
        test_end="2026-02",
    )
    assert scheme_window(winter_scheme, winter)["ds"].tolist() == [
        pd.Timestamp("2026-01-01 04:30", tz="UTC")
    ]
