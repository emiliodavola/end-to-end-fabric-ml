"""The ``gold_predictions`` schema and its validator.

The grain is ``(origin, series, level, h, variant, reconciliation)``. Every
origin covers the complete ``(series, level, h)`` grid. Points are coherent
across channels (``total = sum(channels)``) and time (``day``/``week`` equal the
sums of hourly points) within :data:`COHERENCE_ATOL`. Intervals satisfy
``0 <= lo_90 <= lo_85 <= y_hat <= hi_85 <= hi_90`` per node, and
``base_y_hat`` is finite and non-negative. The model axis and ``origin`` stay
UTC; the partition and convenience columns are New York local and equal the
UTC columns converted to :data:`NEW_YORK_TIMEZONE` as exact instants.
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
COHERENCE_ATOL: float = 1e-6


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
        ValueError: If a column, key, level, value, metadata or coherence
            invariant fails.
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
    _validate_base_points(frame)
    _validate_windows(frame)
    _validate_local_timestamps(frame)
    _validate_completeness(frame, product_horizon)
    _validate_keys(frame)
    _validate_coherence(frame)


def _validate_levels(frame: pd.DataFrame, product_horizon: int = DEFAULT_PRODUCT_HORIZON) -> None:
    """Check each level's ``h`` range and non-negative points.

    Args:
        frame: Input frame.
        product_horizon: Value passed as ``product_horizon``.
    """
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
    """Check that reconciled rows name a method and base rows do not.

    Args:
        frame: Input frame.
    """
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
    """Check non-negativity, ordering, containment and finite bounds.

    Args:
        frame: Input frame.
    """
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
        if (low_values < 0.0).any() or (high_values < 0.0).any():
            raise ValueError(f"the {level}% interval has negative bounds")
        if (low_values > high_values).any():
            raise ValueError(f"{low} is greater than {high}")
        if ((point < low_values) | (point > high_values)).any():
            raise ValueError(f"the point forecast is outside the {level}% interval")
    low_90: np.ndarray = frame["lo_90"].to_numpy(dtype=float)
    low_85: np.ndarray = frame["lo_85"].to_numpy(dtype=float)
    high_85: np.ndarray = frame["hi_85"].to_numpy(dtype=float)
    high_90: np.ndarray = frame["hi_90"].to_numpy(dtype=float)
    if (low_90 > low_85 + COHERENCE_ATOL).any():
        raise ValueError("lo_90 is greater than lo_85")
    if (high_85 > high_90 + COHERENCE_ATOL).any():
        raise ValueError("hi_85 is greater than hi_90")


def _validate_base_points(frame: pd.DataFrame) -> None:
    """Check the base point forecasts are finite and non-negative.

    Args:
        frame: Input frame.

    Raises:
        ValueError: If ``base_y_hat`` has non-finite or negative values.
    """
    base: np.ndarray = frame["base_y_hat"].to_numpy(dtype=float)
    if not bool(np.isfinite(base).all()):
        raise ValueError("base_y_hat has non-finite values")
    if (base < 0.0).any():
        raise ValueError("base_y_hat has negative values")


def _validate_coherence(frame: pd.DataFrame) -> None:
    """Check cross-sectional and temporal point coherence for reconciled rows.

    Args:
        frame: Input frame.
    """
    reconciled: pd.DataFrame = frame.loc[frame["variant"] == "reconciled"]
    if reconciled.empty:
        return
    channels: tuple[str, ...] = tuple(name for name in VALID_SERIES if name != "total")
    for _, group in reconciled.groupby(["origin", "level", "h", "reconciliation"], sort=False):
        totals: pd.DataFrame = group.loc[group["series"] == "total"]
        if totals.empty:
            continue
        channel_rows: pd.DataFrame = group.loc[group["series"].isin(channels)]
        expected_total: float = float(channel_rows["y_hat"].sum())
        actual_total: float = float(totals["y_hat"].iloc[0])
        if not np.isclose(actual_total, expected_total, atol=COHERENCE_ATOL, rtol=0.0):
            raise ValueError("cross-series incoherence: total does not equal the sum of channels")
    for _, group in reconciled.groupby(["origin", "series", "reconciliation"], sort=False):
        hourly: pd.DataFrame = group.loc[group["level"] == "hour"].sort_values("h")
        if hourly.empty:
            continue
        hourly_values: np.ndarray = hourly["y_hat"].to_numpy(dtype=float)
        for level_name, block_hours in (("day", LEVEL_HOURS["day"]), ("week", LEVEL_HOURS["week"])):
            level_rows: pd.DataFrame = group.loc[group["level"] == level_name].sort_values("h")
            for row in level_rows.itertuples(index=False):
                horizon: int = int(row.h)
                start: int = horizon * block_hours
                block: np.ndarray = hourly_values[start : start + block_hours]
                if len(block) != block_hours:
                    raise ValueError(
                        f"temporal incoherence: {level_name} horizon {horizon} has "
                        "missing hourly points"
                    )
                expected: float = float(block.sum())
                actual: float = float(row.y_hat)
                if not np.isclose(actual, expected, atol=COHERENCE_ATOL, rtol=0.0):
                    raise ValueError(
                        f"temporal incoherence: {level_name} does not equal "
                        "the sum of hourly points"
                    )


def _validate_windows(frame: pd.DataFrame) -> None:
    """Check the target window length and timezone awareness.

    Args:
        frame: Input frame.
    """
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


def _timestamp_index(values: pd.Series, column: str) -> pd.DatetimeIndex:
    """Parse a column as timezone-aware or naive timestamps.

    Args:
        values: Column values.
        column: Column name used in the error message.

    Returns:
        The parsed timestamp index.

    Raises:
        ValueError: If the values cannot be parsed as timestamps.
    """
    try:
        return pd.DatetimeIndex(values)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{column} could not be parsed as timestamps") from exc


def _validate_local_timestamps(frame: pd.DataFrame) -> None:
    """Check New York local columns against the UTC columns.

    Local timestamps must equal the UTC columns converted to
    :data:`NEW_YORK_TIMEZONE` as exact instants carrying the New York wall
    clock.

    Args:
        frame: Input frame.

    Raises:
        ValueError: If a timestamp is not timezone-aware or a local column does
            not match its UTC-derived New York value.
    """
    for utc_column, local_column in (
        ("origin", "origin_local"),
        ("target_start_utc", "target_start_local"),
        ("target_end_utc", "target_end_local"),
        ("target_start_utc", "target_hour_local"),
    ):
        utc_values: pd.DatetimeIndex = _timestamp_index(frame[utc_column], utc_column)
        local_values: pd.DatetimeIndex = _timestamp_index(frame[local_column], local_column)
        if utc_values.tz is None:
            raise ValueError(f"{utc_column} must be timezone-aware")
        if local_values.tz is None:
            raise ValueError(f"{local_column} must be timezone-aware")
        expected: pd.DatetimeIndex = utc_values.tz_convert(NEW_YORK_TIMEZONE)
        matches_instant: bool = bool((local_values == expected).all())
        matches_wall: bool = bool(
            (local_values.tz_localize(None) == expected.tz_localize(None)).all()
        )
        if not (matches_instant and matches_wall):
            raise ValueError(
                f"{local_column} does not match {utc_column} converted to {NEW_YORK_TIMEZONE}"
            )
    origin_values: pd.DatetimeIndex = _timestamp_index(frame["origin"], "origin")
    origin_local: pd.DatetimeIndex = origin_values.tz_convert(NEW_YORK_TIMEZONE)
    dates: pd.DatetimeIndex = _timestamp_index(frame["origin_date_local"], "origin_date_local")
    if not bool((dates.date == origin_local.date).all()):
        raise ValueError(
            f"origin_date_local does not match origin converted to {NEW_YORK_TIMEZONE}"
        )
    hours: pd.Series = pd.to_numeric(frame["origin_hour_local"], errors="coerce")
    expected_hours: np.ndarray = origin_local.hour.to_numpy()
    if hours.isna().any() or not bool((hours.to_numpy(dtype=float) == expected_hours).all()):
        raise ValueError(
            f"origin_hour_local does not match origin converted to {NEW_YORK_TIMEZONE}"
        )


def _validate_completeness(
    frame: pd.DataFrame, product_horizon: int = DEFAULT_PRODUCT_HORIZON
) -> None:
    """Check every origin covers the complete ``(series, level, h)`` grid.

    Args:
        frame: Input frame.
        product_horizon: Value passed as ``product_horizon``.

    Raises:
        ValueError: If an origin is missing any ``(series, level, h)`` row.
    """
    max_h: dict[str, int] = level_max_h(product_horizon)
    expected: set[tuple[str, str, int]] = {
        (series, level, h)
        for series in VALID_SERIES
        for level, maximum in max_h.items()
        for h in range(maximum + 1)
    }
    for origin, group in frame.groupby("origin", sort=False, dropna=False):
        present: set[tuple[str, str, int]] = {
            (str(series), str(level), int(h))
            for series, level, h in zip(group["series"], group["level"], group["h"], strict=True)
        }
        missing: set[tuple[str, str, int]] = expected - present
        if missing:
            sample: list[tuple[str, str, int]] = sorted(missing)[:3]
            preview: str = ", ".join(f"({series}, {level}, {h})" for series, level, h in sample)
            suffix: str = "..." if len(missing) > len(sample) else ""
            raise ValueError(
                f"incomplete grid for origin {origin}: missing {len(missing)} "
                f"(series, level, h) rows such as {preview}{suffix}"
            )


def _validate_keys(frame: pd.DataFrame) -> None:
    """Check the declared grain is unique.

    Args:
        frame: Input frame.
    """
    duplicated: pd.Series = frame.duplicated(subset=list(KEY_COLUMNS), keep=False)
    if duplicated.any():
        raise ValueError("duplicate rows for (origin, series, level, h, variant, reconciliation)")
