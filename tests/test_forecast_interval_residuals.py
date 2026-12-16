"""Tests for the rolling-origin interval residuals (#70)."""

from __future__ import annotations

import itertools
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, ClassVar

import numpy as np
import pandas as pd
import pytest

from fabric_forecast.config import ForecastConfig, load_forecast_config
from fabric_forecast.train import RESIDUAL_COLUMNS, build_interval_residuals

ROOT: Path = Path(__file__).resolve().parents[1]
CONFIG: ForecastConfig = replace(
    load_forecast_config(ROOT / "conf" / "forecast.json"),
    product_horizon=168,
    raw_steps=171,
)
SERVICES: tuple[str, ...] = ("yellow", "green", "fhv", "fhvhv")
START: pd.Timestamp = pd.Timestamp("2026-01-01", tz="UTC")


def channel_frame(
    weeks: int = 16,
    *,
    drop: tuple[str, pd.Timestamp] | None = None,
) -> pd.DataFrame:
    """Build a synthetic four-channel hourly frame."""
    end: pd.Timestamp = START + pd.Timedelta(hours=weeks * 168)
    times: pd.DatetimeIndex = pd.date_range(START, end, freq="h", inclusive="left")
    rows: list[dict[str, Any]] = []
    for index, service in enumerate(SERVICES):
        for hour, timestamp in enumerate(times):
            rows.append(
                {
                    "unique_id": service,
                    "ds": timestamp,
                    "y": 100.0 + index * 10.0 + (hour % 24) * 0.5,
                }
            )
    frame: pd.DataFrame = pd.DataFrame(rows)
    if drop is not None:
        service, timestamp = drop
        frame = frame.loc[
            ~((frame["unique_id"] == service) & (frame["ds"] == timestamp))
        ].reset_index(drop=True)
    return frame


class FakeIntervalForecast:
    """Deterministic fake champion for the rolling-origin residual backtest."""

    events: ClassVar[list[str]] = []

    def __init__(self) -> None:
        """Start the fake model before the first observation."""
        self.models_: dict[str, object] = {"family": object()}
        self.last: pd.Timestamp = START

    def fit(self, frame: pd.DataFrame) -> FakeIntervalForecast:
        """Record a refit and move the model end to the frame maximum."""
        type(self).events.append("fit")
        self.last = pd.Timestamp(frame["ds"].max())
        return self

    def update(self, frame: pd.DataFrame, validate_new_data: bool = False) -> None:
        """Record an update and move the model end to the frame maximum."""
        del validate_new_data
        type(self).events.append("update")
        self.last = pd.Timestamp(frame["ds"].max())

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
                        "family": 10.0 + index + float(step % 24),
                    }
                )
        return pd.DataFrame(rows)


def test_residuals_contract_and_calendar_columns() -> None:
    """The backtest returns the documented rows, calendar keys and audit fields."""
    FakeIntervalForecast.events.clear()
    frame: pd.DataFrame = channel_frame(weeks=16)
    residuals: pd.DataFrame = build_interval_residuals(
        FakeIntervalForecast(),
        frame,
        CONFIG,
        model_name="family",
        model_version="7",
        origins=6,
        refit_weeks=3,
        run_id="run-1",
        created_at=datetime(2026, 12, 15, tzinfo=UTC),
    )
    assert tuple(residuals.columns) == RESIDUAL_COLUMNS
    assert len(residuals) == 6 * 4 * 168
    assert residuals.groupby("origin").size().eq(4 * 168).all()
    assert int(residuals["h"].min()) == 1
    assert int(residuals["h"].max()) == 168
    assert residuals["series"].nunique() == 4
    assert residual_values_close(residuals)
    assert bool(np.isfinite(residuals.loc[:, ["y", "y_hat", "residual"]].to_numpy()).all())
    local: pd.Series = residuals["target_hour_utc"].dt.tz_convert("America/New_York")
    assert (residuals["hour_of_day"].to_numpy() == local.dt.hour.to_numpy()).all()
    assert (residuals["weekday_iso"].to_numpy() == (local.dt.dayofweek + 1).to_numpy()).all()
    assert (residuals["model_version"] == "7").all()
    assert (residuals["interval_method"] == "origin_bootstrap_v1").all()
    assert (residuals["run_id"] == "run-1").all()
    assert residuals["target_hour_utc"].max() <= frame["ds"].max()
    origins: list[pd.Timestamp] = sorted(
        pd.Timestamp(value) for value in residuals["origin"].unique()
    )
    for first, second in itertools.pairwise(origins):
        assert second - first == pd.Timedelta(weeks=1)


def residual_values_close(residuals: pd.DataFrame) -> bool:
    """Return whether ``residual`` equals ``y - y_hat`` everywhere."""
    expected: np.ndarray = residuals["y"].to_numpy() - residuals["y_hat"].to_numpy()
    return bool(np.allclose(residuals["residual"].to_numpy(), expected))


def test_refit_every_three_origins_and_update_between() -> None:
    """The model refits at the cadence and updates on the other origins."""
    FakeIntervalForecast.events.clear()
    build_interval_residuals(
        FakeIntervalForecast(),
        channel_frame(weeks=16),
        CONFIG,
        model_name="family",
        model_version="1",
        origins=6,
        refit_weeks=3,
    )
    assert FakeIntervalForecast.events.count("fit") == 2
    assert FakeIntervalForecast.events.count("update") == 4
    assert FakeIntervalForecast.events == [
        "fit",
        "update",
        "update",
        "fit",
        "update",
        "update",
    ]


def test_incomplete_product_window_origin_is_dropped() -> None:
    """An origin whose realized product window has a gap is skipped."""
    frame: pd.DataFrame = channel_frame(weeks=16)
    end: pd.Timestamp = pd.Timestamp(frame["ds"].max())
    last_origin: pd.Timestamp = end - pd.Timedelta(hours=168)
    dropped: pd.DataFrame = channel_frame(
        weeks=16, drop=("yellow", last_origin + pd.Timedelta(hours=24))
    )
    residuals: pd.DataFrame = build_interval_residuals(
        FakeIntervalForecast(),
        dropped,
        CONFIG,
        model_name="family",
        model_version="1",
        origins=6,
        refit_weeks=3,
    )
    assert len(residuals) == 5 * 4 * 168
    assert residuals["origin"].nunique() == 5
    assert pd.Timestamp(residuals["origin"].max()) < last_origin


def test_missing_channel_and_short_frame_are_rejected() -> None:
    """A frame without a channel or too short for one origin raises."""
    missing: pd.DataFrame = channel_frame(weeks=4)
    missing = missing.loc[missing["unique_id"] != "green"]
    with pytest.raises(ValueError):
        build_interval_residuals(
            FakeIntervalForecast(),
            missing,
            CONFIG,
            model_name="family",
            model_version="1",
            origins=2,
        )
    with pytest.raises(ValueError):
        build_interval_residuals(
            FakeIntervalForecast(),
            channel_frame(weeks=1),
            CONFIG,
            model_name="family",
            model_version="1",
            origins=2,
        )
