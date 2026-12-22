"""Tests for the coherent origin-bootstrap prediction intervals (#70)."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from fabric_forecast.reconcile import (
    SERVICES,
    TOTAL,
    bootstrap_interval_paths,
)

ALL_SERIES: tuple[str, ...] = (TOTAL, *SERVICES)
BASE: dict[str, float] = {"yellow": 100.0, "green": 10.0, "fhv": 50.0, "fhvhv": 300.0}


def hourly_points(hours: int) -> pd.DataFrame:
    """Build reconciled hourly points for the total and the four channels.

    Args:
        hours: Value passed as ``hours``.

    Returns:
        Result of ``hourly_points``.
    """
    start: pd.Timestamp = pd.Timestamp("2026-08-01", tz="UTC")
    rows: list[dict[str, object]] = []
    for service in SERVICES:
        for h in range(hours):
            rows.append(
                {
                    "series": service,
                    "ds": start + pd.Timedelta(hours=h),
                    "y_hat": BASE[service] + float(h % 24),
                }
            )
    frame: pd.DataFrame = pd.DataFrame(rows)
    total: pd.DataFrame = frame.groupby("ds", as_index=False)["y_hat"].sum()
    total["series"] = TOTAL
    return pd.concat([frame, total[["series", "ds", "y_hat"]]], ignore_index=True)


def residual_frame(origins: int, hours: int, *, vary: bool = True) -> pd.DataFrame:
    """Build synthetic origin residuals varying by hour-of-day and horizon.

    Args:
        origins: Value passed as ``origins``.
        hours: Value passed as ``hours``.
        vary: Value passed as ``vary``.

    Returns:
        Result of ``residual_frame``.
    """
    rows: list[dict[str, object]] = []
    base_origin: pd.Timestamp = pd.Timestamp("2026-01-04", tz="UTC")
    for origin in range(origins):
        for service_index, service in enumerate(SERVICES):
            scale: float = 5.0 if service == "fhvhv" else 1.0
            for h in range(1, hours + 1):
                hod: int = (h - 1) % 24
                week: int = (h - 1) // 24
                if vary:
                    amplitude: float = (
                        (3.0 if 8 <= hod <= 20 else 0.5) * (1.0 + 0.2 * week) * (1.0 + 0.3 * origin)
                    )
                else:
                    amplitude = 1.0
                sign: float = 1.0 if (h + origin + service_index) % 2 == 0 else -1.0
                rows.append(
                    {
                        "origin": base_origin + pd.Timedelta(days=7 * origin),
                        "series": service,
                        "h": h,
                        "residual": scale * amplitude * sign,
                    }
                )
    return pd.DataFrame(rows)


def test_bounds_are_ordered_non_negative_and_finite() -> None:
    """Every level is ordered, contains the point and is non-negative and finite."""
    bounds: pd.DataFrame = bootstrap_interval_paths(
        hourly_points(168),
        residual_frame(5, 168),
        samples=300,
        seed=7,
        min_origins=3,
    )
    columns: list[str] = ["y_hat", "lo_85", "hi_85", "lo_90", "hi_90"]
    assert bool(np.isfinite(bounds[columns].to_numpy(dtype=float)).all())
    assert (bounds["lo_90"] <= bounds["lo_85"] + 1e-9).all()
    assert (bounds["lo_85"] <= bounds["y_hat"] + 1e-9).all()
    assert (bounds["y_hat"] <= bounds["hi_85"] + 1e-9).all()
    assert (bounds["hi_85"] <= bounds["hi_90"] + 1e-9).all()
    assert (bounds["lo_90"] >= 0).all()
    counts: dict[str, int] = bounds.groupby("level").size().to_dict()
    assert counts == {"hour": 5 * 168, "day": 5 * 7, "week": 5 * 1}


def test_widths_vary_by_horizon_and_calendar() -> None:
    """Widths are not constant across h or calendar blocks."""
    bounds: pd.DataFrame = bootstrap_interval_paths(
        hourly_points(672),
        residual_frame(5, 672),
        samples=400,
        seed=11,
        min_origins=3,
    )
    hour: pd.DataFrame = bounds.loc[
        (bounds["series"] == "yellow") & (bounds["level"] == "hour")
    ].sort_values("h")
    widths: np.ndarray = (hour["hi_85"] - hour["lo_85"]).to_numpy(dtype=float)
    assert np.ptp(widths) > 0
    assert widths.max() >= 1.2 * widths[widths > 0].min()
    day: pd.DataFrame = bounds.loc[
        (bounds["series"] == "yellow") & (bounds["level"] == "day")
    ].sort_values("h")
    day_widths: np.ndarray = (day["hi_85"] - day["lo_85"]).to_numpy(dtype=float)
    assert np.ptp(day_widths) > 0
    week: pd.DataFrame = bounds.loc[
        (bounds["series"] == "yellow") & (bounds["level"] == "week")
    ].sort_values("h")
    assert len(week) == 4
    week_widths: np.ndarray = (week["hi_85"] - week["lo_85"]).to_numpy(dtype=float)
    assert np.ptp(week_widths) > 0


def test_total_bounds_come_from_summed_channel_paths() -> None:
    """The total bound is the quantile of summed paths, not a sum of bounds."""
    hours: int = 168
    origins: int = 2
    samples: int = 200
    seed: int = 5
    hourly: pd.DataFrame = hourly_points(hours)
    frame: pd.DataFrame = residual_frame(origins, hours, vary=False)
    bounds: pd.DataFrame = bootstrap_interval_paths(
        hourly,
        frame,
        samples=samples,
        seed=seed,
        min_origins=origins,
    )
    wide: pd.DataFrame = hourly.pivot_table(
        index="ds", columns="series", values="y_hat", aggfunc="first"
    ).sort_index()
    order: list[str] = [TOTAL, *SERVICES]
    points: np.ndarray = wide[order].to_numpy(dtype=float).T.copy()
    points[0] = points[1:].sum(axis=0)
    rng: np.random.Generator = np.random.default_rng(seed)
    indices: np.ndarray = rng.integers(0, origins, size=samples)
    channel_paths: list[np.ndarray] = []
    for service in SERVICES:
        table: pd.DataFrame = (
            frame.loc[frame["series"] == service]
            .pivot_table(index="origin", columns="h", values="residual", aggfunc="first")
            .sort_index()
        )
        matrix: np.ndarray = table.to_numpy(dtype=float)
        channel_paths.append(points[order.index(service)][None, :] + matrix[indices, :])
    total_sim: np.ndarray = np.sum(np.stack(channel_paths, axis=0), axis=0)
    point_total: np.ndarray = points[0]
    expected_low: np.ndarray = np.maximum(
        0.0, np.minimum(np.quantile(total_sim, 0.075, axis=0), point_total)
    )
    expected_high: np.ndarray = np.maximum(np.quantile(total_sim, 0.925, axis=0), point_total)
    hour_total: pd.DataFrame = bounds.loc[
        (bounds["series"] == TOTAL) & (bounds["level"] == "hour")
    ].sort_values("h")
    np.testing.assert_allclose(hour_total["lo_85"].to_numpy(dtype=float), expected_low)
    np.testing.assert_allclose(hour_total["hi_85"].to_numpy(dtype=float), expected_high)
    channel_high: np.ndarray = (
        bounds.loc[bounds["series"].isin(SERVICES) & (bounds["level"] == "hour")]
        .groupby("h")["hi_85"]
        .sum()
        .sort_index()
        .to_numpy(dtype=float)
    )
    assert np.max(np.abs(channel_high - hour_total["hi_85"].to_numpy(dtype=float))) > 1e-6


def test_bounds_are_deterministic() -> None:
    """The same residuals and seed produce identical bounds."""
    first: pd.DataFrame = bootstrap_interval_paths(
        hourly_points(168), residual_frame(5, 168), samples=300, seed=42, min_origins=3
    )
    second: pd.DataFrame = bootstrap_interval_paths(
        hourly_points(168), residual_frame(5, 168), samples=300, seed=42, min_origins=3
    )
    pd.testing.assert_frame_equal(first, second)


def test_backoff_is_flagged_when_origins_are_below_the_minimum() -> None:
    """A series with fewer than min_origins is flagged and still bounded."""
    bounds: pd.DataFrame = bootstrap_interval_paths(
        hourly_points(168),
        residual_frame(2, 168),
        samples=100,
        seed=1,
        min_origins=60,
    )
    assert bool(bounds["backoff"].all())


def test_backoff_flags_rows_without_changing_bounds() -> None:
    """Backoff reports the flag but leaves every bootstrap bound unchanged."""
    hourly: pd.DataFrame = hourly_points(168)
    residuals: pd.DataFrame = residual_frame(2, 168)
    backoff: pd.DataFrame = bootstrap_interval_paths(
        hourly,
        residuals,
        samples=100,
        seed=1,
        min_origins=60,
    )
    unflagged: pd.DataFrame = bootstrap_interval_paths(
        hourly,
        residuals,
        samples=100,
        seed=1,
        min_origins=2,
    )
    assert bool(backoff["backoff"].all())
    assert not bool(unflagged["backoff"].any())
    pd.testing.assert_frame_equal(
        backoff.drop(columns=["backoff"]),
        unflagged.drop(columns=["backoff"]),
        check_exact=True,
    )


def test_missing_or_incomplete_residuals_are_rejected() -> None:
    """Missing channels, incomplete horizons or bad horizons raise."""
    partial: pd.DataFrame = residual_frame(2, 168)
    partial = partial.loc[partial["series"] != "green"]
    with pytest.raises(ValueError):
        bootstrap_interval_paths(hourly_points(168), partial, min_origins=1)
    broken: pd.DataFrame = residual_frame(2, 168)
    broken = broken.loc[broken["h"] > 1]
    with pytest.raises(ValueError):
        bootstrap_interval_paths(hourly_points(168), broken, min_origins=1)
    with pytest.raises(ValueError):
        bootstrap_interval_paths(hourly_points(100), residual_frame(2, 100), min_origins=1)
