"""Tests for the ``gold_predictions`` schema and validator."""

from __future__ import annotations

from datetime import UTC, datetime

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

UTC = UTC
ORIGIN: ForecastOrigin = ForecastOrigin(issuance_hour=datetime(2026, 8, 1, 12, tzinfo=UTC))
SERIES: tuple[str, ...] = ("total", "yellow", "green", "fhv", "fhvhv")


def test_level_max_h_for_four_weeks() -> None:
    """A 672-hour product exposes 672 hours, 28 days and 4 weeks."""
    assert level_max_h(672) == {"hour": 671, "day": 27, "week": 3}
    with pytest.raises(ValueError):
        level_max_h(200)


def valid_frame() -> pd.DataFrame:
    """Build a complete, valid prediction frame."""
    rows: list[dict[str, object]] = []
    for series in SERIES:
        for level, count in (("hour", 168), ("day", 7), ("week", 1)):
            for h in range(count):
                rows.append(
                    {
                        "series": series,
                        "level": level,
                        "h": h,
                        "y_hat": 10.0,
                        "base_y_hat": 11.0,
                        "lo_85": 8.0,
                        "hi_85": 12.0,
                        "lo_90": 7.0,
                        "hi_90": 13.0,
                        "variant": "reconciled",
                        "reconciliation": "bottom_up",
                    }
                )
    frame = pd.DataFrame(rows)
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
    frame = valid_frame()
    assert set(GOLD_PREDICTIONS_COLUMNS) <= set(frame.columns)
    validate_predictions(frame)


def test_missing_column_fails() -> None:
    """A missing schema column is an error."""
    frame = valid_frame().drop(columns=["target_hour_local"])
    with pytest.raises(ValueError):
        validate_predictions(frame)


def test_duplicate_grain_fails() -> None:
    """The declared grain must be unique."""
    frame = valid_frame()
    frame = pd.concat([frame, frame.iloc[[0]]], ignore_index=True)
    with pytest.raises(ValueError):
        validate_predictions(frame)


def test_point_outside_interval_fails() -> None:
    """The point must lie inside each interval pair."""
    frame = valid_frame()
    frame.loc[0, "y_hat"] = 100.0
    with pytest.raises(ValueError):
        validate_predictions(frame)


def test_reconciled_requires_a_method() -> None:
    """Reconciled rows name the method; base rows do not."""
    frame = valid_frame()
    frame.loc[0, "reconciliation"] = None
    with pytest.raises(ValueError):
        validate_predictions(frame)


def test_base_rows_cannot_name_a_method() -> None:
    """Base rows are audit-only and carry no reconciliation method."""
    frame = valid_frame()
    frame.loc[0, "variant"] = "base"
    with pytest.raises(ValueError):
        validate_predictions(frame)


def test_non_finite_interval_values_are_rejected() -> None:
    """NaN or infinite bounds are rejected by the schema validator."""
    frame = valid_frame()
    frame.loc[0, "lo_85"] = float("nan")
    with pytest.raises(ValueError):
        validate_predictions(frame)
    frame = valid_frame()
    frame.loc[0, "hi_90"] = float("inf")
    with pytest.raises(ValueError):
        validate_predictions(frame)
