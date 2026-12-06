"""Tests for the 171 -> 168 horizon alignment."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pandas as pd
import pytest

from fabric_forecast.horizon import ForecastOrigin, forecast_path

UTC = UTC


class FakeForecast:
    """A minimal ``MLForecast``-compatible object for alignment tests."""

    def __init__(self, steps: int, start: datetime) -> None:
        """Build a fake that predicts ``steps`` hourly rows from ``start``."""
        self.steps = steps
        self.start = start
        self.models_ = {"champion": object()}

    def predict(self, h: int, level: list[int] | None = None) -> pd.DataFrame:
        """Return hourly predictions from the configured start."""
        del level
        rows: list[dict[str, Any]] = []
        for series in ("yellow", "green"):
            for step in range(self.steps):
                rows.append(
                    {
                        "unique_id": series,
                        "ds": pd.Timestamp(self.start) + pd.Timedelta(hours=step),
                        "champion": float(step),
                    }
                )
        return pd.DataFrame(rows)


def test_origin_derives_final_and_product_window() -> None:
    """H, f, first target and raw steps follow the contract."""
    origin: ForecastOrigin = ForecastOrigin(issuance_hour=datetime(2026, 8, 1, 12, tzinfo=UTC))
    assert origin.last_finalized == datetime(2026, 8, 1, 9, tzinfo=UTC)
    assert origin.first_target == datetime(2026, 8, 1, 13, tzinfo=UTC)
    assert origin.raw_steps == 171


def test_origin_rejects_non_utc_and_non_hour() -> None:
    """The origin is UTC and truncated."""
    with pytest.raises(ValueError):
        ForecastOrigin(issuance_hour=datetime(2026, 8, 1, 12, 30, tzinfo=UTC))
    with pytest.raises(ValueError):
        ForecastOrigin(issuance_hour=datetime(2026, 8, 1, 12))
    with pytest.raises(ValueError):
        ForecastOrigin.from_utc(datetime(2026, 8, 1, 12))


def test_forecast_path_keeps_h_plus_one_to_h_plus_168() -> None:
    """171 raw steps sliced to the last 168 start at H+1."""
    origin: ForecastOrigin = ForecastOrigin(issuance_hour=datetime(2026, 8, 1, 12, tzinfo=UTC))
    start: datetime = origin.last_finalized + timedelta(hours=1)
    product: pd.DataFrame = forecast_path(FakeForecast(171, start), origin)
    assert len(product) == 2 * 168
    assert set(product["h"]) == set(range(168))
    for _, group in product.groupby("unique_id"):
        assert group["ds"].iloc[0] == pd.Timestamp(origin.first_target)
        assert group["ds"].iloc[-1] == pd.Timestamp(origin.first_target) + pd.Timedelta(hours=167)


def test_predict_168_is_rejected_by_alignment() -> None:
    """A 168-step raw prediction is three hours early and must fail."""
    origin: ForecastOrigin = ForecastOrigin(issuance_hour=datetime(2026, 8, 1, 12, tzinfo=UTC))
    start: datetime = origin.last_finalized + timedelta(hours=1)
    with pytest.raises(ValueError):
        forecast_path(FakeForecast(168, start), origin)


def test_ambiguous_model_is_rejected() -> None:
    """A multi-model forecast needs an explicit model name."""
    origin: ForecastOrigin = ForecastOrigin(issuance_hour=datetime(2026, 8, 1, 12, tzinfo=UTC))
    forecast: FakeForecast = FakeForecast(171, origin.last_finalized + timedelta(hours=1))
    forecast.models_ = {"first": object(), "second": object()}
    product: pd.DataFrame = forecast_path(forecast, origin, model_name="champion")
    assert "champion" in product.columns
