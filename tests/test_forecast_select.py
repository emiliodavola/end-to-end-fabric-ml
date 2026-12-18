"""Tests for MASE and WAPE selection metrics."""

from __future__ import annotations

import math
from typing import Any

import pandas as pd
import pytest

from fabric_forecast.select import (
    evaluate_reconciliation_levels,
    mase,
    mase_by_series,
    mase_scale,
    selection_ranking,
    wape,
)


def test_mase_uses_the_lag_scale() -> None:
    """MASE is mean absolute error divided by the lag-2 scale."""
    actual: pd.Series = pd.Series([1.0, 2.0])
    predicted: pd.Series = pd.Series([1.0, 3.0])
    assert mase(actual, predicted, scale=2.0) == pytest.approx(0.25)


def test_wape_is_a_weighted_ratio() -> None:
    """WAPE sums absolute errors over the actual total."""
    actual: pd.Series = pd.Series([1.0, 2.0])
    predicted: pd.Series = pd.Series([1.0, 3.0])
    assert wape(actual, predicted) == pytest.approx(1.0 / 3.0)


def test_mase_scale_is_per_series() -> None:
    """Each series is normalized by its own naive train error."""
    times: pd.DatetimeIndex = pd.date_range("2026-01-01", periods=4, freq="h", tz="UTC")
    train: pd.DataFrame = pd.DataFrame(
        {
            "unique_id": ["a"] * 4 + ["b"] * 4,
            "ds": list(times) * 2,
            "y": [1.0, 3.0, 5.0, 7.0, 10.0, 10.0, 10.0, 10.0],
        }
    )
    scales: pd.Series = mase_scale(train, seasonality=2)
    assert scales["a"] == pytest.approx(4.0)
    assert scales["b"] == pytest.approx(0.0)


def test_mase_scale_is_shuffle_invariant_and_rejects_duplicates() -> None:
    """The lag differences follow time order, not the input row order."""
    times: pd.DatetimeIndex = pd.date_range("2026-01-01", periods=5, freq="h", tz="UTC")
    train: pd.DataFrame = pd.DataFrame(
        {
            "unique_id": ["a"] * 5,
            "ds": list(times),
            "y": [1.0, 4.0, 2.0, 8.0, 5.0],
        }
    )
    expected: pd.Series = mase_scale(train, seasonality=2)
    shuffled: pd.Series = mase_scale(train.sample(frac=1.0, random_state=7), seasonality=2)
    assert shuffled["a"] == pytest.approx(expected["a"])
    duplicated: pd.DataFrame = pd.concat([train, train.iloc[[0]]], ignore_index=True)
    with pytest.raises(ValueError):
        mase_scale(duplicated, seasonality=2)


def test_mase_by_series_aligns_on_time() -> None:
    """MASE merges actuals and predictions on series and timestamp."""
    times: pd.DatetimeIndex = pd.date_range("2026-01-01", periods=4, freq="h", tz="UTC")
    train: pd.DataFrame = pd.DataFrame(
        {"unique_id": ["a"] * 4, "ds": times, "y": [1.0, 3.0, 5.0, 7.0]}
    )
    actuals: pd.DataFrame = pd.DataFrame(
        {"unique_id": ["a"] * 2, "ds": times[-2:], "y": [5.0, 7.0]}
    )
    predictions: pd.DataFrame = pd.DataFrame(
        {"unique_id": ["a"] * 2, "ds": times[-2:], "y_hat": [5.0, 8.0]}
    )
    result: Any = mase_by_series(actuals, predictions, train, seasonality=2)
    assert math.isclose(float(result.loc[0, "mase"]), 0.125, rel_tol=1e-9)


def test_zero_actual_total_is_rejected() -> None:
    """WAPE is undefined for an all-zero actual window."""
    with pytest.raises(ValueError):
        wape(pd.Series([0.0, 0.0]), pd.Series([1.0, 1.0]))


def _metric_frame(hours: int) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Build hourly actuals, channel predictions and train series.

    Args:
        hours: Value passed as ``hours``.

    Returns:
        Result of ``_metric_frame``.
    """
    times: pd.DatetimeIndex = pd.date_range("2026-01-01", periods=hours, freq="h", tz="UTC")
    actual_rows: list[dict[str, object]] = []
    prediction_rows: list[dict[str, object]] = []
    train_rows: list[dict[str, object]] = []
    for series_index, series in enumerate(("yellow", "green")):
        for step, timestamp in enumerate(times):
            actual: float = float(10.0 + series_index + step)
            actual_rows.append({"unique_id": series, "ds": timestamp, "y": actual})
            prediction_rows.append({"unique_id": series, "ds": timestamp, "y_hat": actual + 1.0})
        for step in range(400):
            train_rows.append(
                {
                    "unique_id": series,
                    "ds": pd.Timestamp("2025-01-01", tz="UTC") + pd.Timedelta(hours=step),
                    "y": float(10.0 + series_index + step),
                }
            )
    return pd.DataFrame(actual_rows), pd.DataFrame(prediction_rows), pd.DataFrame(train_rows)


def test_evaluate_reconciliation_levels_reports_metric_per_level() -> None:
    """Primary metric is computed for each configured level with a mean score."""
    actuals: pd.DataFrame
    predictions: pd.DataFrame
    train: pd.DataFrame
    actuals, predictions, train = _metric_frame(168 * 2)
    mase_metrics: Any = evaluate_reconciliation_levels(
        actuals, predictions, train, levels=("hour", "day"), primary_metric="mase"
    )
    assert {"mase_hour", "mase_day", "selection_score"} <= set(mase_metrics)
    assert mase_metrics["selection_score"] == pytest.approx(
        (mase_metrics["mase_hour"] + mase_metrics["mase_day"]) / 2
    )
    wape_metrics: Any = evaluate_reconciliation_levels(
        actuals, predictions, train, levels=("hour", "week"), primary_metric="wape"
    )
    assert {"wape_hour", "wape_week", "selection_score"} <= set(wape_metrics)
    with pytest.raises(ValueError):
        evaluate_reconciliation_levels(
            actuals, predictions, train, levels=("month",), primary_metric="mase"
        )


def test_selection_ranking_changes_winner_with_primary_metric_and_method() -> None:
    """Ranking uses the configured metric across levels and is deterministic."""
    candidates: pd.DataFrame = pd.DataFrame(
        [
            {
                "scheme": "A",
                "family": "lgb",
                "reconciliation": "bottom_up",
                "mase_hour": 0.4,
                "mase_day": 0.6,
                "wape_hour": 0.2,
                "wape_day": 0.4,
            },
            {
                "scheme": "A",
                "family": "lgb",
                "reconciliation": "mint_ols",
                "mase_hour": 0.7,
                "mase_day": 0.5,
                "wape_hour": 0.2,
                "wape_day": 0.2,
            },
        ]
    )
    by_mase: pd.DataFrame = selection_ranking(
        candidates, primary_metric="mase", levels=("hour", "day")
    )
    assert by_mase.loc[0, "reconciliation"] == "bottom_up"
    assert by_mase.loc[0, "selection_score"] == pytest.approx(0.5)
    by_wape: pd.DataFrame = selection_ranking(
        candidates, primary_metric="wape", levels=("hour", "day")
    )
    assert by_wape.loc[0, "reconciliation"] == "mint_ols"
    assert by_wape.loc[0, "selection_score"] == pytest.approx(0.2)
    with pytest.raises(ValueError):
        selection_ranking(candidates, primary_metric="mape", levels=("hour", "day"))
