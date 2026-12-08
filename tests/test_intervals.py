"""Tests for the interval coverage and pinball metrics."""

from __future__ import annotations

import pandas as pd
import pytest

from fabric_forecast.intervals import (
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
    actual = pd.Series([1.0, 2.0, 3.0, 4.0])
    low = pd.Series([1.0, 1.0, 1.0, 1.0])
    high = pd.Series([3.0, 3.0, 3.0, 3.0])
    assert coverage(actual, low, high) == pytest.approx(0.75)


def test_interval_metrics_and_groups() -> None:
    """The metrics aggregate coverage, width and pinball by group."""
    frame = pd.DataFrame(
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
    overall = interval_metrics(frame)
    assert overall["n"] == 3.0
    assert overall["coverage_85"] == 1.0
    assert overall["coverage_90"] == 1.0
    assert overall["width_85"] == pytest.approx((3.0 + 3.0 + 30.0) / 3.0)
    by = metrics_by(frame, ("level", "series"))
    assert len(by) == 2
    assert set(by["level"]) == {"hour", "day"}
    assert by.loc[by["level"] == "day", "coverage_90"].iloc[0] == 1.0


def test_interval_metrics_rejects_missing_columns_and_empty_frames() -> None:
    """Required columns are enforced and an empty frame is an error."""
    with pytest.raises(ValueError):
        interval_metrics(pd.DataFrame({"y": [1.0]}))
    with pytest.raises(ValueError):
        interval_metrics(pd.DataFrame(columns=["y", "y_hat", "lo_85", "hi_85", "lo_90", "hi_90"]))
