"""Tests for cross-sectional and temporal reconciliation."""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd
import pytest

import fabric_forecast.reconcile as reconcile_module
from fabric_forecast.reconcile import (
    SERVICES,
    cross_sectional_frame,
    reconcile_cross_temporal,
    summing_matrix,
)

PRODUCT_HOURS: int = 168


def calibration_frame(hours: int = 48) -> pd.DataFrame:
    """Build a synthetic held-out calibration window.

    Args:
        hours: Value passed as ``hours``.

    Returns:
        Result of ``calibration_frame``.
    """
    times: pd.DatetimeIndex = pd.date_range("2026-06-01", periods=hours, freq="h", tz="UTC")
    rows: list[dict[str, object]] = []
    for index, service in enumerate(SERVICES):
        for step, timestamp in enumerate(times):
            actual: float = float((index + 1) * (step + 5))
            rows.append(
                {
                    "unique_id": service,
                    "ds": timestamp,
                    "y": actual,
                    "y_hat": actual * 0.9 + 1.0,
                }
            )
    return pd.DataFrame(rows)


def forecast_frame(hours: int = PRODUCT_HOURS) -> pd.DataFrame:
    """Build a synthetic 168-hour channel forecast.

    Args:
        hours: Value passed as ``hours``.

    Returns:
        Result of ``forecast_frame``.
    """
    times: pd.DatetimeIndex = pd.date_range("2026-08-02", periods=hours, freq="h", tz="UTC")
    rows: list[dict[str, object]] = []
    for index, service in enumerate(SERVICES):
        for step, timestamp in enumerate(times):
            rows.append(
                {
                    "unique_id": service,
                    "ds": timestamp,
                    "y_hat": float((index + 1) * (step + 10)),
                }
            )
    return pd.DataFrame(rows)


def test_summing_matrix_encodes_the_total() -> None:
    """The total row sums the four channels and each channel is itself."""
    matrix: Any
    tags: Any
    matrix, tags = summing_matrix()
    assert list(matrix["unique_id"]) == ["total", *SERVICES]
    total_row: Any = matrix.loc[matrix["unique_id"] == "total", list(SERVICES)]
    assert total_row.to_numpy().sum() == 4.0
    assert set(tags["service"]) == set(SERVICES)


def test_cross_sectional_frame_adds_the_total() -> None:
    """The total is the per-timestamp sum of the channels."""
    frame: Any = cross_sectional_frame(forecast_frame(hours=2), value_cols=("y_hat",))
    totals: Any = frame.loc[frame["unique_id"] == "total", "y_hat"].to_numpy()
    channels: Any = frame.loc[frame["unique_id"] != "total", "y_hat"].to_numpy().reshape(4, 2)
    assert np.allclose(totals, channels.sum(axis=0))


@pytest.mark.parametrize("method", ["bottom_up", "mint_ols"])
def test_cross_temporal_product_is_coherent(method: str) -> None:
    """Points are coherent across channels and across hour/day/week.

    Args:
        method: Value passed as ``method``.
    """
    product: Any = reconcile_cross_temporal(
        forecast_frame(),
        calibration_frame(),
        method=method,
        num_samples=200,
    )
    series_count: Any = len(SERVICES) + 1
    assert len(product) == series_count * (168 + 7 + 1)
    assert set(product["variant"]) == {"reconciled"}
    assert set(product["reconciliation"]) == {method}

    for value_col in ("y_hat", "base_y_hat"):
        hourly: Any = product.loc[product["level"] == "hour"]
        for _, group in hourly.groupby("h"):
            total: Any = group.loc[group["series"] == "total", value_col].iloc[0]
            channels: Any = group.loc[group["series"] != "total", value_col].sum()
            assert total == pytest.approx(channels)
        daily: Any = product.loc[product["level"] == "day"]
        weekly: Any = product.loc[product["level"] == "week"]
        for series in product["series"].unique():
            hourly_series: Any = hourly.loc[hourly["series"] == series].sort_values("h")
            daily_series: Any = daily.loc[daily["series"] == series].sort_values("h")
            weekly_series: Any = weekly.loc[weekly["series"] == series]
            for day in range(7):
                block: Any = hourly_series.iloc[day * 24 : (day + 1) * 24][value_col].sum()
                assert daily_series.iloc[day][value_col] == pytest.approx(block)
            assert weekly_series[value_col].iloc[0] == pytest.approx(hourly_series[value_col].sum())


def test_intervals_contain_the_point() -> None:
    """Every interval pair is ordered and contains its point."""
    product: Any = reconcile_cross_temporal(
        forecast_frame(),
        calibration_frame(),
        method="bottom_up",
        num_samples=200,
    )
    assert (product["lo_85"] <= product["y_hat"]).all()
    assert (product["y_hat"] <= product["hi_85"]).all()
    assert (product["lo_90"] <= product["lo_85"]).all()
    assert (product["hi_85"] <= product["hi_90"]).all()


def test_missing_channel_is_rejected() -> None:
    """A calibration frame without every channel cannot be reconciled."""
    frame: pd.DataFrame = calibration_frame()
    frame = frame.loc[frame["unique_id"] != "fhvhv"]
    with pytest.raises(ValueError):
        reconcile_cross_temporal(forecast_frame(), frame, num_samples=50)


def test_negative_forecasts_are_clamped_coherently() -> None:
    """Non-negativity clipping preserves cross-sectional and temporal coherence."""
    forecasts: pd.DataFrame = forecast_frame()
    forecasts.loc[forecasts.index[:50], "y_hat"] = -10.0
    product: Any = reconcile_cross_temporal(
        forecasts,
        calibration_frame(),
        method="bottom_up",
        num_samples=100,
    )
    assert (product["y_hat"] >= 0).all()
    assert (product["base_y_hat"] >= 0).all()
    assert (product["lo_85"] >= 0).all()
    assert (product["lo_90"] >= 0).all()
    assert (product["lo_90"] <= product["lo_85"] + 1e-9).all()
    assert (product["lo_85"] <= product["y_hat"] + 1e-9).all()
    assert (product["y_hat"] <= product["hi_85"] + 1e-9).all()
    assert (product["hi_85"] <= product["hi_90"] + 1e-9).all()
    hourly: Any = product.loc[product["level"] == "hour"]
    for _, group in hourly.groupby("h"):
        total: Any = group.loc[group["series"] == "total", "y_hat"].iloc[0]
        channels: Any = group.loc[group["series"] != "total", "y_hat"].sum()
        assert total == pytest.approx(channels, abs=1e-6)
        assert group.loc[group["series"] == "total", "base_y_hat"].iloc[0] == pytest.approx(
            group.loc[group["series"] != "total", "base_y_hat"].sum(), abs=1e-6
        )
    daily: Any = product.loc[product["level"] == "day"]
    weekly: Any = product.loc[product["level"] == "week"]
    for series in product["series"].unique():
        hourly_series: Any = hourly.loc[hourly["series"] == series].sort_values("h")
        daily_series: Any = daily.loc[daily["series"] == series].sort_values("h")
        weekly_series: Any = weekly.loc[weekly["series"] == series].sort_values("h")
        for day in range(len(daily_series)):
            block: Any = hourly_series.iloc[day * 24 : (day + 1) * 24]["y_hat"].sum()
            assert daily_series.iloc[day]["y_hat"] == pytest.approx(block, abs=1e-6)
        assert weekly_series.iloc[0]["y_hat"] == pytest.approx(
            hourly_series["y_hat"].sum(), abs=1e-6
        )


def test_temporal_intervals_follow_the_calibration_per_series() -> None:
    """The day/week half-width is one split-conformal value per series."""
    product: Any = reconcile_cross_temporal(
        forecast_frame(hours=672),
        calibration_frame(hours=168 * 8),
        method="bottom_up",
        product_horizon=672,
    )
    for level in ("day", "week"):
        subset: Any = product.loc[product["level"] == level]
        for series in subset["series"].unique():
            rows: Any = subset.loc[subset["series"] == series]
            widths: Any = (rows["hi_85"] - rows["y_hat"]).to_numpy()
            assert np.ptp(widths) == pytest.approx(0.0, abs=1e-9)
    day: Any = product.loc[product["level"] == "day"]
    widths_by_series: Any = {
        series: float((rows["hi_85"] - rows["y_hat"]).iloc[0])
        for series, rows in day.groupby("series")
    }
    assert len(set(widths_by_series.values())) > 1


def test_short_calibration_falls_back_to_the_cross_sectional_samples() -> None:
    """A calibration shorter than a week keeps the sample-based week interval."""
    product: Any = reconcile_cross_temporal(
        forecast_frame(),
        calibration_frame(hours=48),
        method="bottom_up",
        num_samples=100,
    )
    week: Any = product.loc[product["level"] == "week"]
    assert (week["lo_85"] <= week["y_hat"]).all()
    assert (week["y_hat"] <= week["hi_85"]).all()


def _bootstrap_residuals(hours: int = 168) -> pd.DataFrame:
    """Build deterministic channel residuals for the bootstrap path.

    Args:
        hours: Value passed as ``hours``.

    Returns:
        Result of ``_bootstrap_residuals``.
    """
    base: pd.Timestamp = pd.Timestamp("2026-01-01", tz="UTC")
    rows: list[dict[str, object]] = []
    for origin_index in range(3):
        for service_index, service in enumerate(SERVICES):
            for h in range(1, hours + 1):
                rows.append(
                    {
                        "origin": base + pd.Timedelta(weeks=origin_index),
                        "series": service,
                        "h": h,
                        "residual": float(
                            (service_index + 1) * (1.0 if (h + origin_index) % 2 == 0 else -1.0)
                        ),
                    }
                )
    return pd.DataFrame(rows)


def test_bootstrap_reconciles_points_without_conformal_sampler(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """origin_bootstrap_v1 needs no calibration and skips the conformal sampler.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    calls: list[dict[str, Any]] = []
    original: Any = reconcile_module.reconcile_cross_sectional

    def spy(*args: Any, **kwargs: Any) -> Any:
        """Test helper ``spy``.

        Args:
            *args: Arguments forwarded to the helper.
            **kwargs: Value passed as ``kwargs``.

        Returns:
            Result of ``spy``.
        """
        calls.append(dict(kwargs))
        return original(*args, **kwargs)

    monkeypatch.setattr(reconcile_module, "reconcile_cross_sectional", spy)
    residuals: pd.DataFrame = _bootstrap_residuals()
    product: Any = reconcile_cross_temporal(
        forecast_frame(),
        None,
        method="bottom_up",
        interval_method="origin_bootstrap_v1",
        interval_residuals=residuals,
        interval_samples=50,
        interval_seed=7,
        min_origins=1,
    )
    assert calls and calls[0]["with_intervals"] is False
    assert len(product) == 5 * (168 + 7 + 1)
    assert (product["lo_90"] <= product["lo_85"] + 1e-9).all()
    assert (product["lo_85"] <= product["y_hat"] + 1e-9).all()
    assert (product["y_hat"] <= product["hi_85"] + 1e-9).all()
    assert (product["hi_85"] <= product["hi_90"] + 1e-9).all()
    assert (product["lo_90"] >= 0).all()
    again: Any = reconcile_cross_temporal(
        forecast_frame(),
        None,
        method="bottom_up",
        interval_method="origin_bootstrap_v1",
        interval_residuals=residuals,
        interval_samples=50,
        interval_seed=7,
        min_origins=1,
    )
    assert product.equals(again)

    legacy_calls: list[dict[str, Any]] = []

    def legacy_spy(*args: Any, **kwargs: Any) -> Any:
        """Test helper ``legacy_spy``.

        Args:
            *args: Arguments forwarded to the helper.
            **kwargs: Value passed as ``kwargs``.

        Returns:
            Result of ``legacy_spy``.
        """
        legacy_calls.append(dict(kwargs))
        return original(*args, **kwargs)

    monkeypatch.setattr(reconcile_module, "reconcile_cross_sectional", legacy_spy)
    legacy: Any = reconcile_cross_temporal(
        forecast_frame(), calibration_frame(hours=48), method="bottom_up", num_samples=20
    )
    assert legacy_calls and legacy_calls[0]["with_intervals"] is True
    assert {"lo_85", "hi_85", "lo_90", "hi_90"} <= set(legacy.columns)
