"""Selection metrics: MASE per channel and WAPE per level.

MASE is per channel because the channels differ by ~400x in scale. WAPE is
reported per level. Selection runs on reconciled outputs; base metrics are
logged only for comparison.
"""

from __future__ import annotations

from collections.abc import Sequence

import numpy as np
import pandas as pd

SEASONALITY_HOURS: int = 168
LEVEL_HOURS: dict[str, int] = {"hour": 1, "day": 24, "week": 168}
LEVEL_SEASONALITY: dict[str, int] = {"hour": 168, "day": 7, "week": 1}
VALID_PRIMARY_METRICS: tuple[str, ...] = ("mase", "wape")


def mase_scale(
    train: pd.DataFrame,
    *,
    id_col: str = "unique_id",
    time_col: str = "ds",
    target_col: str = "y",
    seasonality: int = SEASONALITY_HOURS,
) -> pd.Series:
    """Return the lag-``seasonality`` train MAE per series in time order.

    Rows are ordered by ``[id_col, time_col]`` before taking the lag
    differences, independent of the input row order. Duplicate
    ``(id_col, time_col)`` rows are rejected so the scale is deterministic.

    Args:
        train: In-sample rows with ``id_col``, ``time_col`` and ``target_col``.
        id_col: Series identifier column.
        time_col: Timestamp column used to order each series.
        target_col: Target column.
        seasonality: Lag used by the naive scale (168 hours).

    Returns:
        A series indexed by ``id_col`` with the scale.

    Raises:
        ValueError: If a required column is missing, a series has duplicate
            timestamps, or it has fewer than ``seasonality`` observations.
    """
    missing: set[str] = {id_col, time_col, target_col} - set(train.columns)
    if missing:
        raise ValueError(f"missing columns: {sorted(missing)}")
    if train.duplicated(subset=[id_col, time_col]).any():
        raise ValueError("train contains duplicate (series, time) rows")
    scales: dict[str, float] = {}
    ordered: pd.DataFrame = train.sort_values([id_col, time_col], kind="mergesort")
    for series, group in ordered.groupby(id_col, sort=False):
        values: np.ndarray = group[target_col].to_numpy(dtype=float)
        if len(values) <= seasonality:
            raise ValueError(
                f"series {series!r} has {len(values)} rows; MASE needs more than {seasonality}"
            )
        scales[str(series)] = float(np.mean(np.abs(values[seasonality:] - values[:-seasonality])))
    return pd.Series(scales, name="mase_scale")


def mase(
    actual: pd.Series,
    predicted: pd.Series,
    scale: float,
) -> float:
    """Compute MASE from aligned actual and predicted values.

    Args:
        actual: Realized values.
        predicted: Point forecasts.
        scale: Lag-``seasonality`` train MAE for the series.

    Returns:
        The MASE value.

    Raises:
        ValueError: If the vectors differ in length or the scale is not positive.
    """
    if len(actual) != len(predicted):
        raise ValueError("actual and predicted must have the same length")
    if scale <= 0:
        raise ValueError("the MASE scale must be positive")
    return float(np.mean(np.abs(actual.to_numpy(float) - predicted.to_numpy(float))) / scale)


def wape(actual: pd.Series, predicted: pd.Series) -> float:
    """Compute weighted absolute percentage error.

    Args:
        actual: Realized values.
        predicted: Point forecasts.

    Returns:
        ``sum|actual - predicted| / sum(actual)``.

    Raises:
        ValueError: If the vectors differ in length or the actual sum is zero.
    """
    if len(actual) != len(predicted):
        raise ValueError("actual and predicted must have the same length")
    denominator: float = float(np.sum(np.abs(actual.to_numpy(float))))
    if denominator == 0:
        raise ValueError("WAPE is undefined when the actual total is zero")
    return float(np.sum(np.abs(actual.to_numpy(float) - predicted.to_numpy(float))) / denominator)


def mase_by_series(
    actuals: pd.DataFrame,
    predictions: pd.DataFrame,
    train: pd.DataFrame,
    *,
    id_col: str = "unique_id",
    time_col: str = "ds",
    target_col: str = "y",
    prediction_col: str = "y_hat",
    seasonality: int = SEASONALITY_HOURS,
) -> pd.DataFrame:
    """Compute MASE per series on aligned actual and predicted rows.

    Args:
        actuals: Realized rows.
        predictions: Point forecasts.
        train: In-sample rows used for the scale.
        id_col: Series identifier column.
        time_col: Timestamp column.
        target_col: Target column.
        prediction_col: Point forecast column.
        seasonality: Lag used by the naive scale.

    Returns:
        One row per series with ``mase`` and the scale.
    """
    merged: pd.DataFrame = actuals[[id_col, time_col, target_col]].merge(
        predictions[[id_col, time_col, prediction_col]],
        on=[id_col, time_col],
        how="inner",
    )
    scales: pd.Series = mase_scale(
        train,
        id_col=id_col,
        time_col=time_col,
        target_col=target_col,
        seasonality=seasonality,
    )
    rows: list[dict[str, float | str]] = []
    for series, group in merged.groupby(id_col):
        rows.append(
            {
                "series": str(series),
                "mase": mase(group[target_col], group[prediction_col], float(scales[str(series)])),
                "mase_scale": float(scales[str(series)]),
                "rows": float(len(group)),
            }
        )
    return pd.DataFrame(rows).sort_values("series").reset_index(drop=True)


def aggregate_blocks(
    frame: pd.DataFrame,
    *,
    level: str,
    id_col: str = "unique_id",
    time_col: str = "ds",
    value_col: str = "y",
    start: pd.Timestamp | None = None,
) -> pd.DataFrame:
    """Aggregate hourly rows into exact hour/day/week blocks per series.

    Args:
        frame: Hourly series rows.
        level: ``hour``, ``day`` or ``week``.
        id_col: Series identifier column.
        time_col: Timestamp column.
        value_col: Numeric value column to sum into blocks.
        start: Optional block origin; defaults to the frame minimum timestamp.

    Returns:
        Rows with ``id_col``, ``block`` (integer index) and ``value_col``.
    """
    if level not in LEVEL_HOURS:
        raise ValueError(f"unknown level: {level!r}")
    hours: int = LEVEL_HOURS[level]
    result: pd.DataFrame = frame.loc[:, [id_col, time_col, value_col]].copy()
    times: pd.Series = pd.to_datetime(result[time_col], utc=True, errors="raise")
    origin: pd.Timestamp = pd.Timestamp(start) if start is not None else pd.Timestamp(times.min())
    origin = origin.tz_localize("UTC") if origin.tzinfo is None else origin.tz_convert("UTC")
    block: pd.Series = ((times - origin).dt.total_seconds() // (3600 * hours)).astype(int)
    result = result.assign(block=block.to_numpy())
    grouped: pd.DataFrame = (
        result.groupby([id_col, "block"], as_index=False)[value_col]
        .sum()
        .sort_values([id_col, "block"])
        .reset_index(drop=True)
    )
    return grouped


def evaluate_reconciliation_levels(
    actuals: pd.DataFrame,
    predictions: pd.DataFrame,
    train: pd.DataFrame,
    *,
    levels: Sequence[str],
    primary_metric: str = "mase",
    id_col: str = "unique_id",
    time_col: str = "ds",
    target_col: str = "y",
    prediction_col: str = "y_hat",
) -> dict[str, float]:
    """Compute the primary metric at each configured level for reconciled outputs.

    For ``wape`` the city total (sum of channels) is blocked per level and scored
    with :func:`wape`. For ``mase`` each channel is blocked per level, normalized
    by the level-blocked train naive scale (lag 168 hours, 7 days or 1 week), and
    the per-channel values are averaged. The returned ``selection_score`` is the
    mean of the configured levels (lower is better).

    Args:
        actuals: Hourly channel actuals with the target column.
        predictions: Hourly reconciled predictions; channel rows (and optionally
            the total row).
        train: In-sample hourly channel rows used for the MASE scale.
        levels: Configured levels to evaluate.
        primary_metric: ``mase`` or ``wape``.
        id_col: Series identifier column.
        time_col: Timestamp column.
        target_col: Target column.
        prediction_col: Point forecast column.

    Returns:
        Mapping with ``<metric>_<level>`` values plus ``selection_score``.

    Raises:
        ValueError: If a level or metric is unknown or the frames do not overlap.
    """
    if primary_metric not in VALID_PRIMARY_METRICS:
        raise ValueError(f"unknown primary_metric: {primary_metric!r}")
    level_list: list[str] = list(levels)
    if not level_list or any(level not in LEVEL_HOURS for level in level_list):
        raise ValueError(f"levels must be a subset of {tuple(LEVEL_HOURS)}")
    merged: pd.DataFrame = actuals[[id_col, time_col, target_col]].merge(
        predictions[[id_col, time_col, prediction_col]],
        on=[id_col, time_col],
        how="inner",
    )
    if merged.empty:
        raise ValueError("the actual and predicted windows do not overlap")
    channels: pd.DataFrame = merged.loc[merged[id_col].astype(str) != "total"].copy()
    if channels.empty:
        raise ValueError("predictions need channel rows for selection")
    origin: pd.Timestamp = pd.Timestamp(pd.to_datetime(merged[time_col], utc=True).min())
    result: dict[str, float] = {}
    for level in level_list:
        if primary_metric == "wape":
            totals: pd.DataFrame = (
                channels.assign(
                    _y=channels[target_col].astype(float),
                    _y_hat=channels[prediction_col].astype(float),
                )
                .groupby(time_col, as_index=False)[["_y", "_y_hat"]]
                .sum()
            )
            totals = totals.rename(columns={"_y": target_col, "_y_hat": prediction_col})
            blocked: pd.DataFrame = _aggregate_unkeyed(
                totals.rename(columns={target_col: "y", prediction_col: "y_hat"}),
                level=level,
                time_col=time_col,
                start=origin,
            )
            value: float = wape(blocked["y"], blocked["y_hat"])
        else:
            blocked_actual: pd.DataFrame = aggregate_blocks(
                channels,
                level=level,
                id_col=id_col,
                time_col=time_col,
                value_col=target_col,
                start=origin,
            ).rename(columns={target_col: "y"})
            blocked_pred: pd.DataFrame = aggregate_blocks(
                channels,
                level=level,
                id_col=id_col,
                time_col=time_col,
                value_col=prediction_col,
                start=origin,
            ).rename(columns={prediction_col: "y_hat"})
            joined: pd.DataFrame = blocked_actual.merge(
                blocked_pred, on=[id_col, "block"], how="inner"
            )
            scale_frame: pd.DataFrame = _train_scales(
                train, level=level, id_col=id_col, time_col=time_col, target_col=target_col
            )
            scores: list[float] = []
            for series, group in joined.groupby(id_col, sort=True):
                scale: float = float(scale_frame.get(str(series), float("nan")))
                if not np.isfinite(scale) or scale <= 0:
                    raise ValueError(f"series {series!r} has no positive MASE scale at {level}")
                scores.append(mase(group["y"], group["y_hat"], scale))
            if not scores:
                raise ValueError(f"no series available to score at {level}")
            value = float(np.mean(scores))
        result[f"{primary_metric}_{level}"] = float(value)
    result["selection_score"] = float(
        np.mean([result[f"{primary_metric}_{level}"] for level in level_list])
    )
    return result


def _aggregate_unkeyed(
    frame: pd.DataFrame,
    *,
    level: str,
    time_col: str,
    start: pd.Timestamp,
) -> pd.DataFrame:
    """Aggregate one time series into exact blocks.

    Args:
        frame: Rows with the time column and ``y``/``y_hat``.
        level: ``hour``, ``day`` or ``week``.
        time_col: Timestamp column.
        start: Block origin.

    Returns:
        Rows with ``y`` and ``y_hat`` summed per block.
    """
    hours: int = LEVEL_HOURS[level]
    times: pd.Series = pd.to_datetime(frame[time_col], utc=True, errors="raise")
    block: pd.Series = ((times - start).dt.total_seconds() // (3600 * hours)).astype(int)
    return (
        frame.assign(block=block.to_numpy())
        .groupby("block", as_index=False)[["y", "y_hat"]]
        .sum()
        .sort_values("block")
        .reset_index(drop=True)
    )


def _train_scales(
    train: pd.DataFrame,
    *,
    level: str,
    id_col: str,
    time_col: str,
    target_col: str,
) -> pd.Series:
    """Return per-series level-blocked MASE scales from the train frame.

    Args:
        train: In-sample hourly rows.
        level: Configured level.
        id_col: Series identifier column.
        time_col: Timestamp column.
        target_col: Target column.

    Returns:
        Series indexed by series id with the positive MASE scale.
    """
    blocked: pd.DataFrame = aggregate_blocks(
        train,
        level=level,
        id_col=id_col,
        time_col=time_col,
        value_col=target_col,
    ).rename(columns={"block": time_col})
    scales: pd.Series = mase_scale(
        blocked,
        id_col=id_col,
        time_col=time_col,
        target_col=target_col,
        seasonality=LEVEL_SEASONALITY[level],
    )
    return scales.astype(float)


def selection_ranking(
    rows: pd.DataFrame,
    *,
    primary_metric: str,
    levels: Sequence[str],
    candidate_keys: Sequence[str] = ("scheme", "family", "reconciliation"),
) -> pd.DataFrame:
    """Rank candidate combinations by the mean primary metric across levels.

    Args:
        rows: One row per candidate with ``candidate_keys`` and one
            ``<primary_metric>_<level>`` column per configured level.
        primary_metric: ``mase`` or ``wape``.
        levels: Configured levels.
        candidate_keys: Columns identifying a candidate combination.

    Returns:
        Rows with ``selection_score`` added, sorted ascending (lower is better)
        with deterministic tie-breaks.

    Raises:
        ValueError: If the metric, levels or required columns are invalid.
    """
    if primary_metric not in VALID_PRIMARY_METRICS:
        raise ValueError(f"unknown primary_metric: {primary_metric!r}")
    level_list: list[str] = list(levels)
    if not level_list or any(level not in LEVEL_HOURS for level in level_list):
        raise ValueError(f"levels must be a subset of {tuple(LEVEL_HOURS)}")
    key_columns: list[str] = list(candidate_keys)
    required: list[str] = [
        *key_columns,
        *[f"{primary_metric}_{level}" for level in level_list],
    ]
    missing: set[str] = set(required) - set(rows.columns)
    if missing:
        raise ValueError(f"missing candidate columns: {sorted(missing)}")
    ranked: pd.DataFrame = rows.copy()
    metric_columns: list[str] = [f"{primary_metric}_{level}" for level in level_list]
    ranked["selection_score"] = ranked[metric_columns].astype(float).mean(axis=1)
    return ranked.sort_values(["selection_score", *key_columns], kind="mergesort").reset_index(
        drop=True
    )
