"""The ``gold_predictions`` schema and its validator.

The grain is ``(origin, series, level, h, variant, reconciliation)``. Points are
coherent across channels and time; intervals are per node. The model axis and
``origin`` stay UTC; the partition and convenience columns are New York local.
"""

from __future__ import annotations

from datetime import datetime

import numpy as np
import pandas as pd

from fabric_forecast.horizon import ForecastOrigin

GOLD_PREDICTIONS_COLUMNS: tuple[str, ...] = (
    "origin",
    "origin_local",
    "origin_date_local",
    "origin_hour_local",
    "issued_at",
    "series",
    "level",
    "h",
    "target_start_utc",
    "target_end_utc",
    "target_start_local",
    "target_end_local",
    "target_hour_local",
    "y_hat",
    "lo_85",
    "hi_85",
    "lo_90",
    "hi_90",
    "base_y_hat",
    "variant",
    "reconciliation",
    "model_uri",
    "run_id",
    "created_at",
)
KEY_COLUMNS: tuple[str, ...] = (
    "origin",
    "series",
    "level",
    "h",
    "variant",
    "reconciliation",
)
VALID_SERIES: tuple[str, ...] = ("total", "yellow", "green", "fhv", "fhvhv")
VALID_LEVELS: tuple[str, ...] = ("hour", "day", "week")
VALID_VARIANTS: tuple[str, ...] = ("base", "reconciled")
VALID_RECONCILIATIONS: tuple[str, ...] = ("bottom_up", "mint_ols")
LEVEL_HOURS: dict[str, int] = {"hour": 1, "day": 24, "week": 168}
DEFAULT_PRODUCT_HORIZON: int = 168


def level_max_h(product_horizon: int = DEFAULT_PRODUCT_HORIZON) -> dict[str, int]:
    """Return the maximum ``h`` per level for a product horizon.

    Args:
        product_horizon: Hourly product length; a positive multiple of 168.

    Returns:
        The maximum ``h`` for ``hour``, ``day`` and ``week``.

    Raises:
        ValueError: If the horizon is not a positive multiple of 168.
    """
    if product_horizon <= 0 or product_horizon % 168 != 0:
        raise ValueError("product_horizon must be a positive multiple of 168")
    return {
        "hour": product_horizon - 1,
        "day": product_horizon // 24 - 1,
        "week": product_horizon // 168 - 1,
    }


NEW_YORK_TIMEZONE: str = "America/New_York"


def attach_target_columns(frame: pd.DataFrame, origin: ForecastOrigin) -> pd.DataFrame:
    """Add the UTC and New York target window columns.

    Args:
        frame: Rows with ``level`` and ``h``.
        origin: Forecast origin.

    Returns:
        A copy with the target columns populated.

    Raises:
        ValueError: If a level or horizon is unknown.
    """
    result: pd.DataFrame = frame.copy()
    starts: list[pd.Timestamp] = []
    ends: list[pd.Timestamp] = []
    first_target: pd.Timestamp = pd.Timestamp(origin.first_target)
    for level, horizon in zip(result["level"], result["h"], strict=True):
        level_name: str = str(level)
        if level_name not in LEVEL_HOURS:
            raise ValueError(f"unknown level: {level_name}")
        hours: int = int(horizon) * LEVEL_HOURS[level_name]
        start: pd.Timestamp = first_target + pd.Timedelta(hours=hours)
        starts.append(start)
        ends.append(start + pd.Timedelta(hours=LEVEL_HOURS[level_name]))
    result["target_start_utc"] = starts
    result["target_end_utc"] = ends
    local_starts: pd.DatetimeIndex = pd.DatetimeIndex(starts).tz_convert(NEW_YORK_TIMEZONE)
    local_ends: pd.DatetimeIndex = pd.DatetimeIndex(ends).tz_convert(NEW_YORK_TIMEZONE)
    result["target_start_local"] = local_starts
    result["target_end_local"] = local_ends
    result["target_hour_local"] = local_starts
    return result


def attach_origin_columns(
    frame: pd.DataFrame,
    origin: ForecastOrigin,
    *,
    issued_at: datetime,
    model_uri: str,
    run_id: str,
    created_at: datetime,
) -> pd.DataFrame:
    """Add the origin, audit and partition columns.

    Args:
        frame: Rows with ``series``, ``level``, ``h`` and the prediction values.
        origin: Forecast origin.
        issued_at: Job issuance timestamp in UTC.
        model_uri: MLflow model URI.
        run_id: MLflow run id.
        created_at: Row creation timestamp in UTC.

    Returns:
        A copy with the metadata columns populated.
    """
    result: pd.DataFrame = frame.copy()
    issuance: pd.Timestamp = pd.Timestamp(origin.issuance_hour)
    issuance_local: pd.Timestamp = issuance.tz_convert(NEW_YORK_TIMEZONE)
    result["origin"] = issuance
    result["origin_local"] = issuance_local
    result["origin_date_local"] = issuance_local.date()
    result["origin_hour_local"] = issuance_local.hour
    result["issued_at"] = pd.Timestamp(issued_at).tz_convert("UTC")
    result["model_uri"] = model_uri
    result["run_id"] = run_id
    result["created_at"] = pd.Timestamp(created_at).tz_convert("UTC")
    return result


def validate_predictions(
    frame: pd.DataFrame, *, product_horizon: int = DEFAULT_PRODUCT_HORIZON
) -> None:
    """Validate a ``gold_predictions`` frame.

    Args:
        frame: Candidate predictions.
        product_horizon: Hourly product length; a positive multiple of 168.

    Raises:
        ValueError: If a column, key, level, value or coherence invariant fails.
    """
    missing: list[str] = [name for name in GOLD_PREDICTIONS_COLUMNS if name not in frame.columns]
    if missing:
        raise ValueError(f"missing columns: {', '.join(missing)}")
    if frame.empty:
        raise ValueError("the predictions frame is empty")
    for column in KEY_COLUMNS:
        if frame[column].isna().any() and column != "reconciliation":
            raise ValueError(f"key column {column!r} has nulls")

    unknown_series: set[str] = set(frame["series"].astype(str)) - set(VALID_SERIES)
    if unknown_series:
        raise ValueError(f"unknown series: {', '.join(sorted(unknown_series))}")
    unknown_levels: set[str] = set(frame["level"].astype(str)) - set(VALID_LEVELS)
    if unknown_levels:
        raise ValueError(f"unknown levels: {', '.join(sorted(unknown_levels))}")
    unknown_variants: set[str] = set(frame["variant"].astype(str)) - set(VALID_VARIANTS)
    if unknown_variants:
        raise ValueError(f"unknown variants: {', '.join(sorted(unknown_variants))}")

    _validate_levels(frame, product_horizon)
    _validate_variants(frame)
    _validate_intervals(frame)
    _validate_windows(frame)
    _validate_keys(frame)


def _validate_levels(frame: pd.DataFrame, product_horizon: int = DEFAULT_PRODUCT_HORIZON) -> None:
    """Check each level's ``h`` range and non-negative points."""
    for level, max_h in level_max_h(product_horizon).items():
        subset: pd.DataFrame = frame.loc[frame["level"] == level]
        if subset.empty:
            continue
        horizons: pd.Series = subset["h"]
        if not horizons.between(0, max_h).all():
            raise ValueError(f"level {level!r} has h outside 0..{max_h}")
        if not (subset["y_hat"] >= 0).all():
            raise ValueError(f"level {level!r} has a negative point forecast")


def _validate_variants(frame: pd.DataFrame) -> None:
    """Check that reconciled rows name a method and base rows do not."""
    reconciled: pd.DataFrame = frame.loc[frame["variant"] == "reconciled"]
    unknown: set[str] = set(reconciled["reconciliation"].dropna().astype(str))
    if not unknown <= set(VALID_RECONCILIATIONS):
        raise ValueError(f"unknown reconciliation methods: {', '.join(sorted(unknown))}")
    if reconciled["reconciliation"].isna().any():
        raise ValueError("reconciled rows must name a reconciliation method")
    base: pd.DataFrame = frame.loc[frame["variant"] == "base"]
    if base["reconciliation"].notna().any():
        raise ValueError("base rows must not name a reconciliation method")


def _validate_intervals(frame: pd.DataFrame) -> None:
    """Check ordering, point containment and finite bounds."""
    point: np.ndarray = frame["y_hat"].to_numpy(dtype=float)
    if not bool(np.isfinite(point).all()):
        raise ValueError("the point forecast has non-finite values")
    for level in (85, 90):
        low: str = f"lo_{level}"
        high: str = f"hi_{level}"
        low_values: np.ndarray = frame[low].to_numpy(dtype=float)
        high_values: np.ndarray = frame[high].to_numpy(dtype=float)
        if not bool(np.isfinite(low_values).all() and np.isfinite(high_values).all()):
            raise ValueError(f"the {level}% interval has non-finite values")
        if (low_values > high_values).any():
            raise ValueError(f"{low} is greater than {high}")
        if ((point < low_values) | (point > high_values)).any():
            raise ValueError(f"the point forecast is outside the {level}% interval")


def _validate_windows(frame: pd.DataFrame) -> None:
    """Check the target window length and timezone awareness."""
    for level, hours in LEVEL_HOURS.items():
        subset: pd.DataFrame = frame.loc[frame["level"] == level]
        if subset.empty:
            continue
        starts: pd.DatetimeIndex = pd.DatetimeIndex(subset["target_start_utc"])
        ends: pd.DatetimeIndex = pd.DatetimeIndex(subset["target_end_utc"])
        if starts.tz is None or ends.tz is None:
            raise ValueError(f"level {level!r} target timestamps must be timezone-aware")
        deltas: pd.TimedeltaIndex = ends - starts
        if not bool((deltas == pd.Timedelta(hours=hours)).all()):
            raise ValueError(f"level {level!r} has a target window other than {hours}h")


def _validate_keys(frame: pd.DataFrame) -> None:
    """Check the declared grain is unique."""
    duplicated: pd.Series = frame.duplicated(subset=list(KEY_COLUMNS), keep=False)
    if duplicated.any():
        raise ValueError("duplicate rows for (origin, series, level, h, variant, reconciliation)")
