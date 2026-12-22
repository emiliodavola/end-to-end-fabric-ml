"""Build the model series on a complete UTC hourly grid.

``gold_demand_hourly`` stores New York local wall time (D19/D36). ``mlforecast``
needs a gap-free series, so the model layer converts to UTC and reindexes each
channel onto an hourly grid. Absent hours are zero-filled to preserve the public
forecast grid shape but are flagged ``is_dst_missing``; the fall-back repeated
01:00 (assigned to the first occurrence, the merged gold bucket) inserts the
second real hour with ``is_dst_missing = True`` and ``is_dst_fold = True``.
Training, refit, interval calibration, August metrics, monitoring and serving
updates exclude flagged rows from observation frames through
:func:`filter_for_metrics`; because ``mlforecast`` needs a gap-free regular
series, model inputs and updates use :func:`impute_missing_hours` to replace
flagged rows with deterministic time interpolation instead of training on
synthetic zeros. :func:`missing_hour_counts` and :func:`assert_missing_hours`
surface the missing-hour count and enforce the configured threshold. Calendar
features come from New York local time.
"""

from __future__ import annotations

import pandas as pd

NEW_YORK_TIMEZONE: str = "America/New_York"
OBSERVATION_FLAG_COLUMNS: tuple[str, ...] = ("is_dst_missing", "is_dst_fold")
REQUIRED_INPUT_COLUMNS: tuple[str, ...] = ("service", "pickup_hour", "trips")
MODEL_COLUMNS: tuple[str, ...] = (
    "unique_id",
    "ds",
    "y",
    "ds_local",
    "hour_local",
    "weekday_local",
    "month_local",
    "is_weekend",
    "is_dst_fold",
    "is_dst_missing",
)


def build_model_series(
    frame: pd.DataFrame,
    *,
    service_col: str = "service",
    time_col: str = "pickup_hour",
    value_col: str = "trips",
    timezone: str = NEW_YORK_TIMEZONE,
) -> pd.DataFrame:
    """Convert gold demand rows into the gap-free model series.

    Args:
        frame: Rows with a service, a naive New York local wall-time hour and
            the trip count.
        service_col: Service column name.
        time_col: Local wall-time column name.
        value_col: Trip count column name.
        timezone: IANA timezone of the source wall time.

    Returns:
        One row per service and UTC hour, with local calendar features.

    Raises:
        ValueError: If a required column is missing or a timestamp is naive-
            invalid for the timezone.
    """
    missing: list[str] = [
        name for name in (service_col, time_col, value_col) if name not in frame.columns
    ]
    if missing:
        raise ValueError(f"missing columns: {', '.join(missing)}")
    if frame.empty:
        raise ValueError("the demand frame is empty")

    local: pd.Series = pd.to_datetime(frame[time_col])
    if getattr(local.dt, "tz", None) is not None:
        raise ValueError("pickup_hour must be naive New York local wall time")
    utc: pd.Series = local.dt.tz_localize(
        timezone, ambiguous=True, nonexistent="shift_forward"
    ).dt.tz_convert("UTC")
    normalized: pd.DataFrame = pd.DataFrame(
        {
            "unique_id": frame[service_col].astype(str).to_numpy(),
            "ds": utc.to_numpy(),
            "y": frame[value_col].astype(float).to_numpy(),
        }
    )

    frames: list[pd.DataFrame] = []
    for series, group in normalized.groupby("unique_id", sort=True):
        frames.append(_complete_series(str(series), group, timezone))
    series_frame: pd.DataFrame = pd.concat(frames, ignore_index=True)
    return series_frame.loc[:, list(MODEL_COLUMNS)]


def _complete_series(series: str, group: pd.DataFrame, timezone: str) -> pd.DataFrame:
    """Reindex one series onto a complete UTC hourly grid.

    Args:
        series: Service identifier.
        group: Rows for the service with UTC ``ds`` and ``y``.
        timezone: IANA timezone for the local calendar features.

    Returns:
        The gap-free series.

    Raises:
        ValueError: If the series has no rows.
    """
    if group.empty:
        raise ValueError(f"series {series!r} has no rows")
    summed: pd.Series = group.groupby("ds", as_index=True)["y"].sum()
    grid: pd.DatetimeIndex = pd.date_range(
        summed.index.min(), summed.index.max(), freq="h", tz="UTC"
    )
    reindexed: pd.Series = summed.reindex(grid)
    filled: pd.Series = reindexed.isna()
    local: pd.DatetimeIndex = reindexed.index.tz_convert(timezone)
    naive_local: pd.DatetimeIndex = local.tz_localize(None)
    ambiguous: pd.Series = pd.Series(
        naive_local.tz_localize(timezone, ambiguous="NaT", nonexistent="NaT").isna()
    )
    result: pd.DataFrame = pd.DataFrame(
        {
            "unique_id": series,
            "ds": reindexed.index,
            "y": reindexed.fillna(0.0).to_numpy(),
            "ds_local": local,
            "hour_local": local.hour,
            "weekday_local": local.dayofweek + 1,
            "month_local": local.month,
            "is_weekend": local.dayofweek >= 5,
            "is_dst_fold": (filled.to_numpy(dtype=bool) & ambiguous.to_numpy(dtype=bool)),
            "is_dst_missing": filled.to_numpy(dtype=bool),
        }
    )
    return result


def filter_for_metrics(frame: pd.DataFrame) -> pd.DataFrame:
    """Drop rows flagged ``is_dst_missing`` or ``is_dst_fold`` from observations.

    Args:
        frame: Observation frame that may carry ``is_dst_missing`` and
            ``is_dst_fold``; absent flag columns count as unflagged.

    Returns:
        The rows that carry a real observation.
    """
    flagged: pd.Series = pd.Series(False, index=frame.index, dtype=bool)
    for column in OBSERVATION_FLAG_COLUMNS:
        if column in frame.columns:
            flagged = flagged | frame[column].fillna(False).astype(bool)
    return frame.loc[~flagged].copy()


def impute_missing_hours(
    frame: pd.DataFrame,
    *,
    id_col: str = "unique_id",
    time_col: str = "ds",
    target_col: str = "y",
) -> pd.DataFrame:
    """Fill flagged synthetic rows by deterministic time interpolation for model inputs.

    ``mlforecast`` requires a gap-free regular series, so training, refit and
    serving-update inputs impute flagged missing/fold hours from their observed
    neighbours (linear interpolation, nearest valid value at the edges) instead
    of training on synthetic zeros. Flags are preserved; calibration, residual,
    August metric and diagnostic observations still use
    :func:`filter_for_metrics`.

    Args:
        frame: Model series with ``is_dst_missing`` and the target column.
        id_col: Series identifier column.
        time_col: Timestamp column.
        target_col: Target value column.

    Returns:
        A copy with flagged values interpolated.
    """
    if "is_dst_missing" not in frame.columns or not bool(frame["is_dst_missing"].any()):
        return frame.copy()
    result: pd.DataFrame = frame.sort_values([id_col, time_col], kind="mergesort").copy()
    for _, group in result.groupby(id_col, sort=False):
        values: pd.Series = group[target_col].astype(float)
        missing: pd.Series = group["is_dst_missing"].astype(bool)
        observed: pd.Series = values.where(~missing)
        if observed.notna().any():
            filled: pd.Series = observed.interpolate(method="linear", limit_direction="both")
        else:
            filled = observed
        result.loc[group.index, target_col] = filled.to_numpy()
    return result


def missing_hour_counts(
    frame: pd.DataFrame,
    *,
    id_col: str = "unique_id",
    include_fold: bool = False,
) -> pd.Series:
    """Count filled missing hours per series.

    The synthetic DST fall-back hour is reported separately and is not a data
    hole unless ``include_fold`` is true.

    Args:
        frame: Model series with ``is_dst_missing`` and ``is_dst_fold``.
        id_col: Series identifier column.
        include_fold: Whether to include ``is_dst_fold`` in the count.

    Returns:
        A series indexed by series id with integer missing-hour counts.
    """
    missing: pd.Series = frame["is_dst_missing"].astype(bool)
    if not include_fold and "is_dst_fold" in frame.columns:
        missing = missing & ~frame["is_dst_fold"].astype(bool)
    counts: pd.Series = missing.groupby(frame[id_col]).sum().astype(int)
    return counts.reindex(sorted(frame[id_col].astype(str).unique()), fill_value=0)


def assert_missing_hours(
    frame: pd.DataFrame,
    *,
    max_missing_hours: int = 24,
    id_col: str = "unique_id",
) -> dict[str, int]:
    """Return per-series missing-hour counts and enforce a configurable threshold.

    Args:
        frame: Model series with the missing/fold flags.
        max_missing_hours: Maximum non-fold missing hours allowed per series.
        id_col: Series identifier column.

    Returns:
        Mapping from series id to missing-hour count.

    Raises:
        ValueError: If ``max_missing_hours`` is negative or a series exceeds it.
    """
    if max_missing_hours < 0:
        raise ValueError("max_missing_hours must be non-negative")
    counts: pd.Series = missing_hour_counts(frame, id_col=id_col)
    offenders: dict[str, int] = {
        str(series): int(count)
        for series, count in counts.items()
        if int(count) > max_missing_hours
    }
    if offenders:
        raise ValueError(f"missing hours exceed the threshold {max_missing_hours}: {offenders}")
    return {str(series): int(count) for series, count in counts.items()}


def common_last_finalized(
    frame: pd.DataFrame,
    *,
    id_col: str = "unique_id",
    time_col: str = "ds",
) -> pd.Timestamp:
    """Return the last hour present for every series.

    The serving product must start from an hour every channel has finalized. The
    replay can leave one channel an hour behind while another advances, so the
    global maximum would build a path for the behind channel before the origin.
    Use the minimum of the per-series maxima (the common frontier); the caller
    truncates the frame to it.

    Args:
        frame: Model series rows with a series id and an hourly timestamp.
        id_col: Series identifier column.
        time_col: Timestamp column.

    Returns:
        The common last hour.

    Raises:
        ValueError: If the frame is empty or a required column is missing.
    """
    missing: set[str] = {id_col, time_col} - set(frame.columns)
    if missing:
        raise ValueError(f"missing columns: {sorted(missing)}")
    if frame.empty:
        raise ValueError("the series frame is empty")
    per_series: pd.Series = frame.groupby(id_col)[time_col].max()
    return pd.Timestamp(per_series.min())
