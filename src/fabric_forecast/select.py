"""Selection metrics: MASE per channel and WAPE per level.

MASE is per channel because the channels differ by ~400x in scale. WAPE is
reported per level. Selection runs on reconciled outputs; base metrics are
logged only for comparison.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

SEASONALITY_HOURS: int = 168


def mase_scale(
    train: pd.DataFrame,
    *,
    id_col: str = "unique_id",
    target_col: str = "y",
    seasonality: int = SEASONALITY_HOURS,
) -> pd.Series:
    """Return the lag-``seasonality`` train MAE per series.

    Args:
        train: In-sample rows with ``id_col`` and ``target_col``.
        id_col: Series identifier column.
        target_col: Target column.
        seasonality: Lag used by the naive scale (168 hours).

    Returns:
        A series indexed by ``id_col`` with the scale.

    Raises:
        ValueError: If a series has fewer than ``seasonality`` observations.
    """
    scales: dict[str, float] = {}
    for series, group in train.sort_values(id_col).groupby(id_col):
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
        train, id_col=id_col, target_col=target_col, seasonality=seasonality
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
