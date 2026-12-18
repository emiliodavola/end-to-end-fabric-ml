"""Tests for the ``gold_predictions`` schema and validator."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pandas as pd
import pytest

from fabric_forecast.horizon import ForecastOrigin
from fabric_forecast.schema import (
    GOLD_PREDICTIONS_COLUMNS,
    attach_origin_columns,
    attach_target_columns,
    level_max_h,
    validate_predictions,
)

UTC: Any = UTC
ORIGIN: ForecastOrigin = ForecastOrigin(issuance_hour=datetime(2026, 8, 1, 12, tzinfo=UTC))
SERIES: tuple[str, ...] = ("total", "yellow", "green", "fhv", "fhvhv")


def test_level_max_h_for_four_weeks() -> None:
    """A 672-hour product exposes 672 hours, 28 days and 4 weeks."""
    assert level_max_h(672) == {"hour": 671, "day": 27, "week": 3}
    with pytest.raises(ValueError):
        level_max_h(200)


def valid_frame() -> pd.DataFrame:
    """Build a complete, coherent valid prediction frame.

    Returns:
        Result of ``valid_frame``.
    """
    channel_base: dict[str, float] = {
        "yellow": 10.0,
        "green": 5.0,
        "fhv": 2.0,
        "fhvhv": 1.0,
    }
    bases: dict[str, float] = {**channel_base, "total": sum(channel_base.values())}
    rows: list[dict[str, object]] = []
    for series in SERIES:
        base: float = bases[series]
        for level, count, block in (("hour", 168, 1), ("day", 7, 24), ("week", 1, 168)):
            for h in range(count):
                point: float = base * block
                rows.append(
                    {
                        "series": series,
                        "level": level,
                        "h": h,
                        "y_hat": point,
                        "base_y_hat": point,
                        "lo_85": point * 0.8,
                        "hi_85": point * 1.2,
                        "lo_90": point * 0.7,
                        "hi_90": point * 1.3,
                        "variant": "reconciled",
                        "reconciliation": "bottom_up",
                    }
                )
    frame: pd.DataFrame = pd.DataFrame(rows)
    frame = attach_target_columns(frame, ORIGIN)
    return attach_origin_columns(
        frame,
        ORIGIN,
        issued_at=datetime(2026, 8, 1, 12, 5, tzinfo=UTC),
        model_uri="models:/demand@champion",
        run_id="run-1",
        created_at=datetime(2026, 8, 1, 12, 6, tzinfo=UTC),
    )


def test_valid_frame_passes() -> None:
    """A coherent frame with every schema column validates."""
    frame: pd.DataFrame = valid_frame()
    assert set(GOLD_PREDICTIONS_COLUMNS) <= set(frame.columns)
    validate_predictions(frame)


def test_missing_column_fails() -> None:
    """A missing schema column is an error."""
    frame: Any = valid_frame().drop(columns=["target_hour_local"])
    with pytest.raises(ValueError):
        validate_predictions(frame)


def test_duplicate_grain_fails() -> None:
    """The declared grain must be unique."""
    frame: pd.DataFrame = valid_frame()
    frame = pd.concat([frame, frame.iloc[[0]]], ignore_index=True)
    with pytest.raises(ValueError):
        validate_predictions(frame)


def test_point_outside_interval_fails() -> None:
    """The point must lie inside each interval pair."""
    frame: pd.DataFrame = valid_frame()
    frame.loc[0, "y_hat"] = 100.0
    with pytest.raises(ValueError):
        validate_predictions(frame)


def test_reconciled_requires_a_method() -> None:
    """Reconciled rows name the method; base rows do not."""
    frame: pd.DataFrame = valid_frame()
    frame.loc[0, "reconciliation"] = None
    with pytest.raises(ValueError):
        validate_predictions(frame)


def test_base_rows_cannot_name_a_method() -> None:
    """Base rows are audit-only and carry no reconciliation method."""
    frame: pd.DataFrame = valid_frame()
    frame.loc[0, "variant"] = "base"
    with pytest.raises(ValueError):
        validate_predictions(frame)


def test_non_finite_interval_values_are_rejected() -> None:
    """NaN or infinite bounds are rejected by the schema validator."""
    frame: pd.DataFrame = valid_frame()
    frame.loc[0, "lo_85"] = float("nan")
    with pytest.raises(ValueError):
        validate_predictions(frame)
    frame = valid_frame()
    frame.loc[0, "hi_90"] = float("inf")
    with pytest.raises(ValueError):
        validate_predictions(frame)


def test_negative_interval_bounds_are_rejected() -> None:
    """Negative lower bounds are invalid."""
    frame: pd.DataFrame = valid_frame()
    frame.loc[0, "lo_85"] = -1.0
    with pytest.raises(ValueError):
        validate_predictions(frame)


def test_cross_interval_ordering_is_enforced() -> None:
    """lo_90 must be <= lo_85 and hi_85 must be <= hi_90."""
    frame: pd.DataFrame = valid_frame()
    row: Any = frame.index[(frame["series"] == "yellow") & (frame["level"] == "hour")][0]
    frame.loc[row, "lo_90"] = float(frame.loc[row, "lo_85"]) + 1.0
    with pytest.raises(ValueError):
        validate_predictions(frame)
    frame = valid_frame()
    frame.loc[row, "hi_85"] = float(frame.loc[row, "hi_90"]) + 1.0
    with pytest.raises(ValueError):
        validate_predictions(frame)


def test_cross_series_coherence_is_enforced() -> None:
    """The total point must equal the sum of the service channels."""
    frame: pd.DataFrame = valid_frame()
    row: Any = frame.index[
        (frame["series"] == "total") & (frame["level"] == "hour") & (frame["h"] == 0)
    ][0]
    frame.loc[row, "y_hat"] = float(frame.loc[row, "y_hat"]) + 1.0
    with pytest.raises(ValueError):
        validate_predictions(frame)


def test_temporal_coherence_is_enforced() -> None:
    """Day and week points must equal the sums of hourly points."""
    frame: pd.DataFrame = valid_frame()
    day_row: Any = frame.index[
        (frame["series"] == "yellow") & (frame["level"] == "day") & (frame["h"] == 0)
    ][0]
    frame.loc[day_row, "y_hat"] = float(frame.loc[day_row, "y_hat"]) + 1.0
    with pytest.raises(ValueError):
        validate_predictions(frame)
    frame = valid_frame()
    week_row: Any = frame.index[(frame["series"] == "green") & (frame["level"] == "week")][0]
    frame.loc[week_row, "y_hat"] = float(frame.loc[week_row, "y_hat"]) + 1.0
    with pytest.raises(ValueError):
        validate_predictions(frame)
