"""Tests for the deterministic hourly job pipeline."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from fabric_forecast.config import load_forecast_config
from fabric_forecast.horizon import ForecastOrigin
from fabric_forecast.job import run_hourly_job
from fabric_forecast.reconcile import SERVICES
from fabric_forecast.schema import GOLD_PREDICTIONS_COLUMNS

UTC: Any = UTC
ROOT: Path = Path(__file__).resolve().parents[1]
ORIGIN: ForecastOrigin = ForecastOrigin(issuance_hour=datetime(2026, 8, 1, 12, tzinfo=UTC))


class FakeChampion:
    """A minimal fitted model for the job pipeline."""

    def __init__(self) -> None:
        """Declare one model column."""
        self.models_ = {"champion": object()}

    def predict(self, h: int, level: list[int] | None = None) -> pd.DataFrame:
        """Predict ``h`` hourly rows per channel from f+1.

        Args:
            h: Value passed as ``h``.
            level: Value passed as ``level``.

        Returns:
            Result of ``predict``.
        """
        del level
        start: pd.Timestamp = pd.Timestamp(ORIGIN.last_finalized) + pd.Timedelta(hours=1)
        rows: list[dict[str, Any]] = []
        for index, service in enumerate(SERVICES):
            for step in range(h):
                rows.append(
                    {
                        "unique_id": service,
                        "ds": start + pd.Timedelta(hours=step),
                        "champion": float((index + 1) * (step + 10)),
                    }
                )
        return pd.DataFrame(rows)


def observed_series(hours: int = 48) -> pd.DataFrame:
    """Build the observed channel series ending at f.

    Args:
        hours: Value passed as ``hours``.

    Returns:
        Result of ``observed_series``.
    """
    end: pd.Timestamp = pd.Timestamp(ORIGIN.last_finalized)
    times: pd.DatetimeIndex = pd.date_range(end=end, periods=hours, freq="h", tz="UTC")
    rows: list[dict[str, Any]] = []
    for index, service in enumerate(SERVICES):
        for step, timestamp in enumerate(times):
            rows.append(
                {
                    "unique_id": service,
                    "ds": timestamp,
                    "y": float((index + 1) * (step + 5)),
                    "y_hat": float((index + 1) * (step + 5)) * 0.9 + 1.0,
                }
            )
    return pd.DataFrame(rows)


def test_job_produces_the_schema_and_alignment() -> None:
    """The job returns a validated 880-row product aligned at H+1."""
    result: Any = run_hourly_job(
        FakeChampion(),
        observed_series(),
        observed_series(),
        ORIGIN,
        load_forecast_config(ROOT / "conf" / "forecast.json"),
        num_samples=200,
        issued_at=datetime(2026, 8, 1, 12, 5, tzinfo=UTC),
        model_uri="models:/demand@champion",
        run_id="run-1",
    )
    assert len(result.predictions) == 5 * (168 + 7 + 1)
    assert set(GOLD_PREDICTIONS_COLUMNS) <= set(result.predictions.columns)
    first_hour: Any = (
        result.predictions.loc[
            (result.predictions["series"] == "yellow") & (result.predictions["level"] == "hour")
        ]
        .sort_values("h")
        .iloc[0]
    )
    assert first_hour["target_start_utc"] == pd.Timestamp(ORIGIN.first_target)
    assert first_hour["origin"] == pd.Timestamp(ORIGIN.issuance_hour)


def test_job_rejects_a_series_that_is_behind_the_origin() -> None:
    """The observed series must end exactly at f."""
    behind: pd.DataFrame = observed_series()
    behind = behind.loc[behind["ds"] < pd.Timestamp(ORIGIN.last_finalized)]
    with pytest.raises(ValueError):
        run_hourly_job(
            FakeChampion(),
            behind,
            observed_series(),
            ORIGIN,
            load_forecast_config(ROOT / "conf" / "forecast.json"),
            num_samples=50,
            issued_at=datetime(2026, 8, 1, 12, 5, tzinfo=UTC),
        )


def bootstrap_residuals(hours: int = 168) -> pd.DataFrame:
    """Build deterministic channel residuals for the bootstrapped job test.

    Args:
        hours: Value passed as ``hours``.

    Returns:
        Result of ``bootstrap_residuals``.
    """
    base: pd.Timestamp = pd.Timestamp("2026-01-01", tz="UTC")
    rows: list[dict[str, Any]] = []
    for origin_index in range(2):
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


def test_job_origin_bootstrap_intervals_are_valid() -> None:
    """The job can attach coherent origin-bootstrap bounds."""
    result: Any = run_hourly_job(
        FakeChampion(),
        observed_series(),
        observed_series(),
        ORIGIN,
        load_forecast_config(ROOT / "conf" / "forecast.json"),
        num_samples=100,
        interval_method="origin_bootstrap_v1",
        interval_residuals=bootstrap_residuals(),
        interval_samples=100,
        interval_seed=3,
        min_origins=1,
        issued_at=datetime(2026, 8, 1, 12, 5, tzinfo=UTC),
        model_uri="models:/demand@champion",
        run_id="run-1",
    )
    assert len(result.predictions) == 5 * (168 + 7 + 1)
    predictions: pd.DataFrame = result.predictions
    assert (predictions["lo_90"] <= predictions["lo_85"] + 1e-9).all()
    assert (predictions["lo_85"] <= predictions["y_hat"] + 1e-9).all()
    assert (predictions["y_hat"] <= predictions["hi_85"] + 1e-9).all()
    assert (predictions["hi_85"] <= predictions["hi_90"] + 1e-9).all()
    assert (predictions["lo_90"] >= 0).all()


def test_job_rejects_an_ambiguous_model() -> None:
    """The champion must expose exactly one fitted model."""
    champion: FakeChampion = FakeChampion()
    champion.models_ = {"first": object(), "second": object()}
    with pytest.raises(ValueError):
        run_hourly_job(
            champion,
            observed_series(),
            observed_series(),
            ORIGIN,
            load_forecast_config(ROOT / "conf" / "forecast.json"),
            num_samples=50,
            issued_at=datetime(2026, 8, 1, 12, 5, tzinfo=UTC),
        )
