"""Tests for the UTC grid and the DST conventions."""

from __future__ import annotations

from typing import Any

import pandas as pd
import pytest

from fabric_forecast.series import (
    assert_missing_hours,
    build_model_series,
    common_last_finalized,
    filter_for_metrics,
    impute_missing_hours,
    missing_hour_counts,
)


def frame_from_local_hours(local_hours: list[str], service: str = "yellow") -> pd.DataFrame:
    """Build a demand frame from naive New York local hour strings.

    Args:
        local_hours: Value passed as ``local_hours``.
        service: Value passed as ``service``.

    Returns:
        Result of ``frame_from_local_hours``.
    """
    return pd.DataFrame(
        {
            "service": [service] * len(local_hours),
            "pickup_hour": pd.to_datetime(local_hours),
            "trips": [1.0] * len(local_hours),
        }
    )


def test_fall_back_inserts_the_second_0100_hour() -> None:
    """The merged fall-back bucket is assigned to the first 01:00."""
    local: list[str] = [f"2026-11-01 {hour:02d}:00" for hour in range(24)]
    series: pd.DataFrame = build_model_series(frame_from_local_hours(local))
    assert len(series) == 25
    assert series["ds"].diff().dropna().eq(pd.Timedelta(hours=1)).all()
    assert int(series["is_dst_missing"].sum()) == 1
    assert int(series["is_dst_fold"].sum()) == 1
    filled: pd.DataFrame = series.loc[series["is_dst_missing"]]
    assert float(filled["y"].iloc[0]) == 0.0
    assert int(filled["hour_local"].iloc[0]) == 1
    assert float(series["y"].sum()) == 24.0


def test_spring_forward_has_no_gap_in_utc() -> None:
    """The skipped local 02:00 is not a UTC gap."""
    local: list[str] = [
        *(f"2026-03-08 {hour:02d}:00" for hour in range(2)),
        *(f"2026-03-08 {hour:02d}:00" for hour in range(3, 24)),
    ]
    series: pd.DataFrame = build_model_series(frame_from_local_hours(local))
    assert len(series) == 23
    assert not series["is_dst_missing"].any()
    assert series["ds"].diff().dropna().eq(pd.Timedelta(hours=1)).all()


def test_generic_gap_is_filled_and_flagged() -> None:
    """A missing hour is filled with zero and excluded from metrics."""
    frame: pd.DataFrame = frame_from_local_hours(["2026-01-01 00:00", "2026-01-01 02:00"])
    series: pd.DataFrame = build_model_series(frame)
    assert len(series) == 3
    assert int(series["is_dst_missing"].sum()) == 1
    assert float(series.loc[series["is_dst_missing"], "y"].iloc[0]) == 0.0
    assert len(filter_for_metrics(series)) == 2


def test_missing_hour_counts_and_threshold_are_explicit() -> None:
    """Interior gaps are counted and can fail the configured threshold."""
    frame: pd.DataFrame = frame_from_local_hours(["2026-01-01 00:00", "2026-01-01 03:00"])
    series: pd.DataFrame = build_model_series(frame)
    assert int(missing_hour_counts(series)["yellow"]) == 2
    assert assert_missing_hours(series, max_missing_hours=2) == {"yellow": 2}
    with pytest.raises(ValueError):
        assert_missing_hours(series, max_missing_hours=1)
    assert len(filter_for_metrics(series)) == 2


def test_impute_missing_hours_interpolates_instead_of_zero_filling() -> None:
    """Model inputs stay gap-free with interpolated neighbours and preserved flags."""
    frame: pd.DataFrame = frame_from_local_hours(["2026-01-01 00:00", "2026-01-01 02:00"])
    series: pd.DataFrame = build_model_series(frame)
    observed_index: Any = series.index[~series["is_dst_missing"]]
    series.loc[observed_index[0], "y"] = 1.0
    series.loc[observed_index[1], "y"] = 3.0
    imputed: pd.DataFrame = impute_missing_hours(series)
    missing_row: pd.Series = imputed.loc[imputed["is_dst_missing"]].iloc[0]
    assert float(missing_row["y"]) == 2.0
    assert bool(missing_row["is_dst_missing"]) is True
    assert len(filter_for_metrics(imputed)) == 2


def test_impute_missing_hours_interpolates_the_fold_hour() -> None:
    """The synthetic fall-back hour gets an interpolated value, not zero demand."""
    local: list[str] = [f"2026-11-01 {hour:02d}:00" for hour in range(24)]
    series: pd.DataFrame = build_model_series(frame_from_local_hours(local))
    imputed: pd.DataFrame = impute_missing_hours(series)
    fold_row: pd.Series = imputed.loc[imputed["is_dst_fold"]].iloc[0]
    assert float(fold_row["y"]) == 1.0
    assert bool(fold_row["is_dst_fold"]) is True
    assert len(filter_for_metrics(imputed)) == 24


def test_fold_hour_is_excluded_without_counting_as_missing() -> None:
    """The synthetic fall-back hour is excluded from training frames and missing counts."""
    local: list[str] = [f"2026-11-01 {hour:02d}:00" for hour in range(24)]
    series: pd.DataFrame = build_model_series(frame_from_local_hours(local))
    assert int(series["is_dst_fold"].sum()) == 1
    assert int(missing_hour_counts(series)["yellow"]) == 0
    observed: pd.DataFrame = filter_for_metrics(series)
    assert len(observed) == 24
    assert not observed["is_dst_fold"].any()
    assert float(observed["y"].sum()) == 24.0


def test_filter_for_metrics_excludes_either_dst_flag() -> None:
    """Rows flagged missing or fold are both excluded from observations."""
    frame: pd.DataFrame = pd.DataFrame(
        {
            "unique_id": ["yellow", "yellow", "yellow"],
            "ds": pd.to_datetime(
                ["2026-01-01 00:00", "2026-01-01 01:00", "2026-01-01 02:00"], utc=True
            ),
            "y": [1.0, 2.0, 3.0],
            "is_dst_missing": [False, True, False],
            "is_dst_fold": [False, False, True],
        }
    )
    observed: pd.DataFrame = filter_for_metrics(frame)
    assert observed["y"].tolist() == [1.0]


def test_local_calendar_features_come_from_new_york() -> None:
    """Weekday and hour are derived from local wall time."""
    series: pd.DataFrame = build_model_series(
        frame_from_local_hours(["2026-01-03 23:00", "2026-01-04 00:00"])
    )
    assert int(series["hour_local"].iloc[0]) == 23
    assert int(series["weekday_local"].iloc[0]) == 6
    assert bool(series["is_weekend"].iloc[0]) is True


def test_missing_column_is_rejected() -> None:
    """A frame without the trip count cannot be normalized."""
    frame: pd.DataFrame = frame_from_local_hours(["2026-01-01 00:00"]).drop(columns=["trips"])
    try:
        build_model_series(frame)
    except ValueError as exc:
        assert "trips" in str(exc)
    else:  # pragma: no cover - defensive
        raise AssertionError("a missing column must raise")


def test_common_last_finalized_uses_the_minimum_of_per_series_maxima() -> None:
    """A lagging channel sets the common frontier so every path aligns."""
    frame: pd.DataFrame = pd.DataFrame(
        {
            "unique_id": ["yellow"] * 3 + ["fhvhv"] * 2,
            "ds": pd.to_datetime(
                [
                    "2026-08-01T10:00:00Z",
                    "2026-08-01T11:00:00Z",
                    "2026-08-01T12:00:00Z",
                    "2026-08-01T10:00:00Z",
                    "2026-08-01T11:00:00Z",
                ],
                utc=True,
            ),
        }
    )
    assert common_last_finalized(frame) == pd.Timestamp("2026-08-01T11:00:00Z")


def test_common_last_finalized_rejects_an_empty_frame() -> None:
    """An empty series frame has no frontier."""
    with pytest.raises(ValueError):
        common_last_finalized(pd.DataFrame({"unique_id": [], "ds": []}))
