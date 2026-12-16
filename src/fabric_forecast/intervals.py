"""Interval evaluation: empirical coverage, width and pinball loss.

The forecast product ships conformal 85/90 intervals for every configured horizon.
These metrics answer whether the intervals are calibrated: empirical coverage should
be close to the nominal level, and the pinball loss should be low. The module is pure;
the SQL read lives in ``scripts/evaluate_intervals.py``.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import numpy as np
import pandas as pd

REQUIRED_COLUMNS: tuple[str, ...] = (
    "y",
    "y_hat",
    "lo_85",
    "hi_85",
    "lo_90",
    "hi_90",
)
PINBALL_QUANTILES: dict[int, tuple[float, float, float]] = {
    85: (0.075, 0.5, 0.925),
    90: (0.05, 0.5, 0.95),
}


def add_calendar_columns(
    frame: pd.DataFrame, *, time_col: str = "target_start_local"
) -> pd.DataFrame:
    """Add the local ``hour_of_day`` and ``weekday_iso`` grouping columns.

    Args:
        frame: Rows with the target local timestamp column.
        time_col: Source timestamp column.

    Returns:
        A copy with ``hour_of_day`` (0-23) and ``weekday_iso`` (1-7) added.

    Raises:
        ValueError: If ``time_col`` is missing.
    """
    if time_col not in frame.columns:
        raise ValueError(f"missing column: {time_col}")
    result: pd.DataFrame = frame.copy()
    local: pd.Series = pd.to_datetime(result[time_col])
    result["hour_of_day"] = local.dt.hour
    result["weekday_iso"] = local.dt.dayofweek + 1
    return result


def pinball_loss(actual: pd.Series, predicted: pd.Series, quantile: float) -> float:
    """Return the mean pinball loss at ``quantile``.

    Args:
        actual: Realized values.
        predicted: Quantile predictions.
        quantile: Target quantile in ``(0, 1)``.

    Returns:
        The mean pinball loss.

    Raises:
        ValueError: If the quantile is outside ``(0, 1)``.
    """
    if not 0 < quantile < 1:
        raise ValueError("quantile must be between 0 and 1")
    error: pd.Series = actual.astype(float) - predicted.astype(float)
    loss: pd.Series = np.maximum(quantile * error, (quantile - 1) * error)
    return float(np.mean(loss))


def coverage(actual: pd.Series, low: pd.Series, high: pd.Series) -> float:
    """Return the empirical coverage of an interval.

    Args:
        actual: Realized values.
        low: Lower bound.
        high: Upper bound.

    Returns:
        The fraction of values inside ``[low, high]``.
    """
    inside: pd.Series = (actual.astype(float) >= low.astype(float)) & (
        actual.astype(float) <= high.astype(float)
    )
    return float(np.mean(inside))


def interval_metrics(frame: pd.DataFrame) -> dict[str, float]:
    """Compute coverage, width and pinball loss for the 85/90 intervals.

    Args:
        frame: Rows with ``y``, ``y_hat``, ``lo_85``, ``hi_85``, ``lo_90``,
            ``hi_90``.

    Returns:
        The metrics.

    Raises:
        ValueError: If a required column is missing or no complete row remains.
    """
    missing: set[str] = set(REQUIRED_COLUMNS) - set(frame.columns)
    if missing:
        raise ValueError(f"missing columns: {sorted(missing)}")
    clean: pd.DataFrame = frame.dropna(subset=list(REQUIRED_COLUMNS))
    if clean.empty:
        raise ValueError("the frame has no complete rows")
    actual: pd.Series = clean["y"].astype(float)
    point: pd.Series = clean["y_hat"].astype(float)
    metrics: dict[str, float] = {"n": float(len(clean))}
    for level, (q_low, q_med, q_high) in PINBALL_QUANTILES.items():
        low: pd.Series = clean[f"lo_{level}"].astype(float)
        high: pd.Series = clean[f"hi_{level}"].astype(float)
        metrics[f"coverage_{level}"] = coverage(actual, low, high)
        metrics[f"width_{level}"] = float((high - low).mean())
        metrics[f"pinball_{level}"] = float(
            np.mean(
                [
                    pinball_loss(actual, low, q_low),
                    pinball_loss(actual, point, q_med),
                    pinball_loss(actual, high, q_high),
                ]
            )
        )
    return metrics


def metrics_by(frame: pd.DataFrame, by: Sequence[str]) -> pd.DataFrame:
    """Compute :func:`interval_metrics` per group.

    Args:
        frame: Rows with the interval columns and the grouping columns.
        by: Grouping columns, for example ``("level", "series")``.

    Returns:
        One row per group with the group columns and the metrics.

    Raises:
        ValueError: If ``by`` is empty or no complete row remains.
    """
    columns: list[str] = list(by)
    if not columns:
        raise ValueError("by must contain at least one column")
    clean: pd.DataFrame = frame.dropna(subset=list(REQUIRED_COLUMNS))
    if clean.empty:
        raise ValueError("the frame has no complete rows")
    rows: list[dict[str, Any]] = []
    for keys, group in clean.groupby(columns, dropna=False):
        values: tuple[Any, ...] = keys if isinstance(keys, tuple) else (keys,)
        row: dict[str, Any] = dict(zip(columns, values, strict=True))
        row.update(interval_metrics(group))
        rows.append(row)
    return pd.DataFrame(rows)
