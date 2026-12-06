"""Tests for MASE and WAPE selection metrics."""

from __future__ import annotations

import math

import pandas as pd
import pytest

from fabric_forecast.select import mase, mase_by_series, mase_scale, wape


def test_mase_uses_the_lag_scale() -> None:
    """MASE is mean absolute error divided by the lag-2 scale."""
    actual = pd.Series([1.0, 2.0])
    predicted = pd.Series([1.0, 3.0])
    assert mase(actual, predicted, scale=2.0) == pytest.approx(0.25)


def test_wape_is_a_weighted_ratio() -> None:
    """WAPE sums absolute errors over the actual total."""
    actual = pd.Series([1.0, 2.0])
    predicted = pd.Series([1.0, 3.0])
    assert wape(actual, predicted) == pytest.approx(1.0 / 3.0)


def test_mase_scale_is_per_series() -> None:
    """Each series is normalized by its own naive train error."""
    train = pd.DataFrame(
        {
            "unique_id": ["a"] * 4 + ["b"] * 4,
            "y": [1.0, 3.0, 5.0, 7.0, 10.0, 10.0, 10.0, 10.0],
        }
    )
    scales: pd.Series = mase_scale(train, seasonality=2)
    assert scales["a"] == pytest.approx(4.0)
    assert scales["b"] == pytest.approx(0.0)


def test_mase_by_series_aligns_on_time() -> None:
    """MASE merges actuals and predictions on series and timestamp."""
    times = pd.date_range("2026-01-01", periods=4, freq="h", tz="UTC")
    train = pd.DataFrame({"unique_id": ["a"] * 4, "ds": times, "y": [1.0, 3.0, 5.0, 7.0]})
    actuals = pd.DataFrame({"unique_id": ["a"] * 2, "ds": times[-2:], "y": [5.0, 7.0]})
    predictions = pd.DataFrame({"unique_id": ["a"] * 2, "ds": times[-2:], "y_hat": [5.0, 8.0]})
    result = mase_by_series(actuals, predictions, train, seasonality=2)
    assert math.isclose(float(result.loc[0, "mase"]), 0.125, rel_tol=1e-9)


def test_zero_actual_total_is_rejected() -> None:
    """WAPE is undefined for an all-zero actual window."""
    with pytest.raises(ValueError):
        wape(pd.Series([0.0, 0.0]), pd.Series([1.0, 1.0]))
