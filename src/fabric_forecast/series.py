"""Build the model series on a complete UTC hourly grid.

``gold_demand_hourly`` stores New York local wall time (D19/D36). ``mlforecast``
needs a gap-free series, so the model layer converts to UTC and reindexes each
channel onto an hourly grid. The fall-back repeated 01:00 is assigned to the
first occurrence (the merged gold bucket) and the second real hour is inserted
with ``y = 0`` and ``is_dst_fold = True``; it is excluded from metrics.
Calendar features are derived from New York local time.
"""

from __future__ import annotations

import pandas as pd

NEW_YORK_TIMEZONE: str = "America/New_York"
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
    """Drop the inserted fall-back hour from evaluation frames.

    Args:
        frame: Model series with ``is_dst_missing`` and ``is_dst_fold``.

    Returns:
        The rows that carry a real observation.
    """
    return frame.loc[~frame["is_dst_missing"]].copy()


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
