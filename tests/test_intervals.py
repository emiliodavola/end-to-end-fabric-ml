"""Tests for the interval coverage and pinball metrics."""

from __future__ import annotations

from typing import Any

import pandas as pd
import pytest

from fabric_forecast.intervals import (
    add_calendar_columns,
    coverage,
    interval_metrics,
    metrics_by,
    pinball_loss,
)


def test_pinball_loss_matches_the_definition() -> None:
    """A positive error costs q times the error."""
    assert pinball_loss(pd.Series([10.0]), pd.Series([8.0]), 0.9) == pytest.approx(1.8)
    assert pinball_loss(pd.Series([10.0]), pd.Series([8.0]), 0.5) == pytest.approx(1.0)


def test_pinball_loss_rejects_invalid_quantiles() -> None:
    """Quantiles must stay inside (0, 1)."""
    with pytest.raises(ValueError):
        pinball_loss(pd.Series([1.0]), pd.Series([1.0]), 0.0)
    with pytest.raises(ValueError):
        pinball_loss(pd.Series([1.0]), pd.Series([1.0]), 1.0)


def test_coverage_counts_the_bounds() -> None:
    """Values on either bound count as covered."""
    actual: pd.Series = pd.Series([1.0, 2.0, 3.0, 4.0])
    low: pd.Series = pd.Series([1.0, 1.0, 1.0, 1.0])
    high: pd.Series = pd.Series([3.0, 3.0, 3.0, 3.0])
    assert coverage(actual, low, high) == pytest.approx(0.75)


def test_interval_metrics_and_groups() -> None:
    """The metrics aggregate coverage, width and pinball by group."""
    frame: pd.DataFrame = pd.DataFrame(
        {
            "level": ["hour", "hour", "day"],
            "series": ["yellow", "yellow", "yellow"],
            "y": [10.0, 20.0, 100.0],
            "y_hat": [11.0, 19.0, 110.0],
            "lo_85": [9.0, 18.0, 90.0],
            "hi_85": [12.0, 21.0, 120.0],
            "lo_90": [8.0, 17.0, 80.0],
            "hi_90": [13.0, 22.0, 130.0],
        }
    )
    overall: Any = interval_metrics(frame)
    assert overall["n"] == 3.0
    assert overall["coverage_85"] == 1.0
    assert overall["coverage_90"] == 1.0
    assert overall["width_85"] == pytest.approx((3.0 + 3.0 + 30.0) / 3.0)
    by: Any = metrics_by(frame, ("level", "series"))
    assert len(by) == 2
    assert set(by["level"]) == {"hour", "day"}
    assert by.loc[by["level"] == "day", "coverage_90"].iloc[0] == 1.0


def test_add_calendar_columns_derives_hour_and_weekday() -> None:
    """The calendar columns follow the local target timestamp."""
    frame: pd.DataFrame = pd.DataFrame(
        {"target_start_local": pd.to_datetime(["2026-08-01 04:00", "2026-08-02 20:00"])}
    )
    result: Any = add_calendar_columns(frame)
    assert result["hour_of_day"].tolist() == [4, 20]
    local: Any = pd.to_datetime(frame["target_start_local"])
    assert result["weekday_iso"].tolist() == (local.dt.dayofweek + 1).tolist()
    with pytest.raises(ValueError):
        add_calendar_columns(pd.DataFrame({"other": [1]}))


def test_metrics_by_groups_by_hour_and_weekday() -> None:
    """The metrics can be grouped by calendar columns."""
    frame: pd.DataFrame = pd.DataFrame(
        {
            "level": ["hour", "hour", "hour"],
            "series": ["yellow", "yellow", "yellow"],
            "h": [0, 1, 2],
            "hour_of_day": [10, 10, 22],
            "weekday_iso": [6, 6, 6],
            "y": [10.0, 20.0, 30.0],
            "y_hat": [11.0, 19.0, 31.0],
            "lo_85": [9.0, 18.0, 29.0],
            "hi_85": [12.0, 21.0, 32.0],
            "lo_90": [8.0, 17.0, 28.0],
            "hi_90": [13.0, 22.0, 33.0],
        }
    )
    by_hour: pd.DataFrame = metrics_by(frame, ("level", "series", "hour_of_day"))
    assert set(by_hour["hour_of_day"]) == {10, 22}
    assert by_hour.loc[by_hour["hour_of_day"] == 10, "n"].iloc[0] == 2.0
    by_weekday: pd.DataFrame = metrics_by(frame, ("level", "series", "weekday_iso"))
    assert by_weekday["n"].iloc[0] == 3.0


def test_interval_metrics_rejects_missing_columns_and_empty_frames() -> None:
    """Required columns are enforced and an empty frame is an error."""
    with pytest.raises(ValueError):
        interval_metrics(pd.DataFrame({"y": [1.0]}))
    with pytest.raises(ValueError):
        interval_metrics(pd.DataFrame(columns=["y", "y_hat", "lo_85", "hi_85", "lo_90", "hi_90"]))
