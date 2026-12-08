"""Cross-sectional and temporal reconciliation with conformal intervals.

The hierarchy is ``total -> {yellow, green, fhv, fhvhv}`` and
``hour -> day -> week``. Points are coherent by construction; intervals are
per node.

Cross-sectional reconciliation uses ``hierarchicalforecast`` with a held-out
calibration window (actuals plus fitted values), so the conformal sampler is
fitted on out-of-sample residuals. Temporal points are exact 24 h / 168 h sums
from the origin. Temporal intervals are empirical quantiles of the summed
cross-sectionally reconciled conformal samples: this is still conformal, and it
avoids ``hierarchicalforecast``'s temporal path rejecting ``Y_df`` (which makes
its conformal sampler impossible to fit for the temporal step).
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

import numpy as np
import pandas as pd

SERVICES: tuple[str, ...] = ("yellow", "green", "fhv", "fhvhv")
TOTAL: str = "total"
PRODUCT_HORIZON_HOURS: int = 168
DAY_HOURS: int = 24
WEEK_HOURS: int = 168


def cross_sectional_frame(
    frame: pd.DataFrame,
    *,
    id_col: str = "unique_id",
    time_col: str = "ds",
    value_cols: Sequence[str] = ("y",),
) -> pd.DataFrame:
    """Add the cross-sectional total to a bottom-level frame.

    Args:
        frame: The four channel rows.
        id_col: Series identifier column.
        time_col: Timestamp column.
        value_cols: Columns to sum into the total.

    Returns:
        The total rows followed by the channel rows.
    """
    columns: list[str] = [id_col, time_col, *value_cols]
    bottom: pd.DataFrame = frame.loc[frame[id_col].isin(SERVICES), columns].copy()
    total: pd.DataFrame = bottom.groupby(time_col, as_index=False)[list(value_cols)].sum()
    total[id_col] = TOTAL
    result: pd.DataFrame = pd.concat([total, bottom], ignore_index=True)
    return result.sort_values([id_col, time_col]).reset_index(drop=True)


def summing_matrix() -> tuple[pd.DataFrame, dict[str, np.ndarray]]:
    """Build the cross-sectional summing matrix and tags.

    Returns:
        ``S_df`` with ``unique_id`` plus the four bottom columns, and the tags
        mapping each level to its node ids.
    """
    rows: list[dict[str, float | str]] = [
        {"unique_id": TOTAL, **{service: 1.0 for service in SERVICES}}
    ]
    for service in SERVICES:
        rows.append(
            {
                "unique_id": service,
                **{other: float(other == service) for other in SERVICES},
            }
        )
    matrix: pd.DataFrame = pd.DataFrame(rows)
    tags: dict[str, np.ndarray] = {
        TOTAL: np.array([TOTAL], dtype=object),
        "service": np.array(SERVICES, dtype=object),
    }
    return matrix, tags


def build_reconciler(method: str) -> Any:
    """Build a ``hierarchicalforecast`` reconciler by name.

    Args:
        method: ``bottom_up`` or ``mint_ols``.

    Returns:
        The reconciler instance.

    Raises:
        ValueError: If the method is unknown.
    """
    from hierarchicalforecast.methods import BottomUp, MinTrace

    if method == "bottom_up":
        return BottomUp()
    if method == "mint_ols":
        return MinTrace(method="ols")
    raise ValueError(f"unknown reconciliation method: {method}")


def reconcile_cross_sectional(
    forecasts: pd.DataFrame,
    calibration: pd.DataFrame,
    *,
    method: str = "bottom_up",
    levels: Sequence[int] = (85, 90),
    num_samples: int = 1000,
    id_col: str = "unique_id",
    time_col: str = "ds",
    point_col: str = "y_hat",
) -> tuple[pd.DataFrame, Any, list[str]]:
    """Reconcile the cross-sectional hierarchy with conformal intervals.

    Args:
        forecasts: Channel point forecasts (``unique_id``, ``ds``, ``y_hat``).
        calibration: Held-out rows with ``y`` (actual) and ``y_hat`` (fitted),
            for the same channels; the total is added internally.
        method: ``bottom_up`` or ``mint_ols``.
        levels: Confidence levels.
        num_samples: Conformal samples used for the temporal aggregation.
        id_col: Series identifier column.
        time_col: Timestamp column.
        point_col: Point forecast column.

    Returns:
        The reconciled hourly frame, the fitted conformal sampler and the
        series order used by the sampler.

    Raises:
        ValueError: If the inputs are missing columns or a series is short.
    """
    from hierarchicalforecast.core import HierarchicalReconciliation

    required_forecasts: set[str] = {id_col, time_col, point_col}
    required_calibration: set[str] = {id_col, time_col, point_col, "y"}
    if not required_forecasts <= set(forecasts.columns):
        raise ValueError(f"forecasts need columns: {sorted(required_forecasts)}")
    if not required_calibration <= set(calibration.columns):
        raise ValueError(f"calibration needs columns: {sorted(required_calibration)}")
    _validate_bottom_rows(forecasts, id_col=id_col, time_col=time_col)
    _validate_bottom_rows(calibration, id_col=id_col, time_col=time_col)

    forecast_cs: pd.DataFrame = cross_sectional_frame(
        forecasts[[id_col, time_col, point_col]],
        id_col=id_col,
        time_col=time_col,
        value_cols=(point_col,),
    )
    calibration_cs: pd.DataFrame = cross_sectional_frame(
        calibration[[id_col, time_col, "y", point_col]],
        id_col=id_col,
        time_col=time_col,
        value_cols=("y", point_col),
    )
    matrix, tags = summing_matrix()
    hierarchy = HierarchicalReconciliation(reconcilers=[build_reconciler(method)])
    reconciled: pd.DataFrame = hierarchy.reconcile(
        Y_hat_df=forecast_cs,
        Y_df=calibration_cs,
        S_df=matrix,
        tags=tags,
        level=list(levels),
        intervals_method="conformal",
    )
    sampler: Any = hierarchy.reconcilers[0].sampler
    if sampler is None:
        raise ValueError("the conformal sampler was not fitted")
    series_order: list[str] = list(reconciled[id_col].drop_duplicates())
    return reconciled, sampler, series_order


def reconcile_cross_temporal(
    forecasts: pd.DataFrame,
    calibration: pd.DataFrame,
    *,
    method: str = "bottom_up",
    levels: Sequence[int] = (85, 90),
    num_samples: int = 1000,
    product_horizon: int = PRODUCT_HORIZON_HOURS,
    id_col: str = "unique_id",
    time_col: str = "ds",
    point_col: str = "y_hat",
) -> pd.DataFrame:
    """Produce the coherent hour/day/week product with conformal intervals.

    Args:
        forecasts: Channel point forecasts for the product window.
        calibration: Held-out rows with ``y`` and ``y_hat``.
        method: ``bottom_up`` or ``mint_ols``.
        levels: Confidence levels.
        num_samples: Conformal samples for temporal interval aggregation.
        product_horizon: Hourly product length (a multiple of 168).
        id_col: Series identifier column.
        time_col: Timestamp column.
        point_col: Point forecast column.

    Returns:
        A long frame with ``series``, ``level`` (hour/day/week), ``h``,
        ``y_hat``, ``base_y_hat``, ``lo_85``, ``hi_85``, ``lo_90``, ``hi_90``,
        ``variant`` and ``reconciliation``.
    """
    reconciled, sampler, series_order = reconcile_cross_sectional(
        forecasts,
        calibration,
        method=method,
        levels=levels,
        num_samples=num_samples,
        id_col=id_col,
        time_col=time_col,
        point_col=point_col,
    )
    hourly: pd.DataFrame = _reconciled_hourly(
        reconciled,
        method=method,
        levels=levels,
        id_col=id_col,
        time_col=time_col,
        point_col=point_col,
    )
    if len(hourly) != len(series_order) * product_horizon:
        raise ValueError("the reconciled hourly product has the wrong row count")
    order: list[int] = _sampler_order(
        sampler,
        hourly,
        series_order,
        id_col=id_col,
        time_col=time_col,
    )
    samples: np.ndarray = np.asarray(sampler.get_samples(num_samples=num_samples))[order]
    residuals: np.ndarray = _calibration_residuals(
        calibration,
        series_order,
        id_col=id_col,
        time_col=time_col,
    )
    frames: list[pd.DataFrame] = [hourly]
    for level_name, block_hours in (("day", DAY_HOURS), ("week", WEEK_HOURS)):
        quantiles = _calibration_quantiles(residuals, block_hours, levels)
        frames.append(
            _temporal_level(
                hourly,
                samples,
                series_order,
                level_name=level_name,
                block_hours=block_hours,
                levels=levels,
                quantiles=quantiles,
                id_col=id_col,
                time_col=time_col,
            )
        )
    product: pd.DataFrame = pd.concat(frames, ignore_index=True)
    product = product.rename(columns={id_col: "series"})
    product["variant"] = "reconciled"
    product["reconciliation"] = method
    return product[
        [
            "series",
            "level",
            "h",
            "y_hat",
            "base_y_hat",
            "lo_85",
            "hi_85",
            "lo_90",
            "hi_90",
            "variant",
            "reconciliation",
        ]
    ]


def _validate_bottom_rows(frame: pd.DataFrame, *, id_col: str, time_col: str) -> None:
    """Check the four channels are present and long enough for conformal.

    Args:
        frame: Channel rows.
        id_col: Series identifier column.
        time_col: Timestamp column.

    Raises:
        ValueError: If a channel is missing or has fewer than two rows.
    """
    present: set[str] = set(frame[id_col].astype(str))
    missing: set[str] = set(SERVICES) - present
    if missing:
        raise ValueError(f"missing channels: {', '.join(sorted(missing))}")
    counts: pd.Series = frame.groupby(id_col)[time_col].count()
    if bool((counts < 2).any()):
        raise ValueError("every channel needs at least two calibration rows")


def _reconciled_hourly(
    reconciled: pd.DataFrame,
    *,
    method: str,
    levels: Sequence[int],
    id_col: str,
    time_col: str,
    point_col: str,
) -> pd.DataFrame:
    """Rename the reconciler columns into the product shape.

    Args:
        reconciled: Raw ``HierarchicalReconciliation`` output.
        method: Reconciliation method.
        levels: Confidence levels.
        id_col: Series identifier column.
        time_col: Timestamp column.
        point_col: Base point column.

    Returns:
        One row per series and hour with ``y_hat``, ``base_y_hat`` and the
        interval columns.

    Raises:
        ValueError: If the reconciler output columns are missing.
    """
    prefix: str = f"{point_col}/"
    interval_suffixes: set[str] = {f"-lo-{level}" for level in levels} | {
        f"-hi-{level}" for level in levels
    }
    candidates: list[str] = [
        column
        for column in reconciled.columns
        if column.startswith(prefix)
        and not any(column.endswith(suffix) for suffix in interval_suffixes)
    ]
    if len(candidates) != 1:
        raise ValueError("could not identify the reconciled point column")
    point_column: str = candidates[0]
    rename: dict[str, str] = {
        point_column: "y_hat",
        point_col: "base_y_hat",
    }
    for level in levels:
        rename[f"{point_column}-lo-{level}"] = f"lo_{level}"
        rename[f"{point_column}-hi-{level}"] = f"hi_{level}"
    hourly: pd.DataFrame = reconciled.rename(columns=rename).copy()
    hourly = hourly.sort_values([id_col, time_col]).reset_index(drop=True)
    hourly["_raw_y_hat"] = hourly["y_hat"]
    hourly["y_hat"] = hourly["y_hat"].clip(lower=0)
    hourly["base_y_hat"] = hourly["base_y_hat"].clip(lower=0)
    for level in levels:
        low: str = f"lo_{level}"
        high: str = f"hi_{level}"
        hourly[low] = hourly[[low, "y_hat"]].min(axis=1).clip(lower=0)
        hourly[high] = hourly[[high, "y_hat"]].max(axis=1).clip(lower=0)
    if 85 in levels and 90 in levels:
        hourly["lo_90"] = hourly[["lo_90", "lo_85"]].min(axis=1)
        hourly["hi_90"] = hourly[["hi_90", "hi_85"]].max(axis=1)
    hourly["h"] = hourly.groupby(id_col, group_keys=False).cumcount()
    hourly["level"] = "hour"
    hourly["reconciliation"] = method
    return hourly[
        [
            id_col,
            time_col,
            "level",
            "h",
            "y_hat",
            "base_y_hat",
            "_raw_y_hat",
            *[f"lo_{level}" for level in levels],
            *[f"hi_{level}" for level in levels],
            "reconciliation",
        ]
    ]


def _sampler_order(
    sampler: Any,
    hourly: pd.DataFrame,
    series_order: list[str],
    *,
    id_col: str,
    time_col: str,
) -> list[int]:
    """Return the sampler row order that matches the product series order.

    Args:
        sampler: Fitted ``Conformal`` sampler.
        hourly: Reconciled hourly rows.
        series_order: Series order used by the sampler output.
        id_col: Series identifier column.
        time_col: Timestamp column.

    Returns:
        The sampler row index for each product series in ``series_order``.

    Raises:
        ValueError: If a reconciled mean cannot be matched to a sample row.
    """
    reconciled_mean: np.ndarray = np.asarray(sampler.y_hat_rec)
    point_matrix: np.ndarray = (
        hourly.pivot(index=id_col, columns=time_col, values="_raw_y_hat")
        .loc[series_order]
        .to_numpy()
    )
    order: list[int] = []
    used: set[int] = set()
    for index in range(len(series_order)):
        distances: np.ndarray = np.abs(reconciled_mean - point_matrix[index]).sum(axis=1)
        candidate: int = int(np.argmin(distances))
        if candidate in used:
            raise ValueError("could not align the conformal samples to the series")
        used.add(candidate)
        order.append(candidate)
    if not np.allclose(reconciled_mean[order], point_matrix, atol=1e-6):
        raise ValueError("the conformal sampler mean and the reconciled points disagree")
    return order


def _calibration_residuals(
    calibration: pd.DataFrame,
    series_order: list[str],
    *,
    id_col: str,
    time_col: str,
) -> np.ndarray:
    """Return ``actual - fitted`` calibration residuals per series and hour.

    Args:
        calibration: Held-out channel rows with ``y`` and ``y_hat``.
        series_order: Product series order (the total and the channels).
        id_col: Series identifier column.
        time_col: Timestamp column.

    Returns:
        The residuals ordered like ``series_order``.

    Raises:
        ValueError: If a series or timestamp is missing.
    """
    frame: pd.DataFrame = cross_sectional_frame(
        calibration[[id_col, time_col, "y", "y_hat"]],
        id_col=id_col,
        time_col=time_col,
        value_cols=("y", "y_hat"),
    )
    actual: np.ndarray = (
        frame.pivot(index=id_col, columns=time_col, values="y").loc[series_order].to_numpy()
    )
    fitted: np.ndarray = (
        frame.pivot(index=id_col, columns=time_col, values="y_hat").loc[series_order].to_numpy()
    )
    if actual.shape != fitted.shape:
        raise ValueError("the calibration actuals and fitted values disagree")
    return actual - fitted


def _calibration_quantiles(
    residuals: np.ndarray,
    block_hours: int,
    levels: Sequence[int],
) -> dict[int, np.ndarray] | None:
    """Fit per-node split-conformal half-widths from the calibration residuals.

    Args:
        residuals: Calibration residuals with shape ``(series, hours)``.
        block_hours: 24 (day) or 168 (week).
        levels: Confidence levels.

    Returns:
        The per-series half-width for each level, or ``None`` when the
        calibration window is shorter than one block and the caller must fall
        back to the cross-sectional samples.

    Raises:
        ValueError: If the calibration window is not a multiple of the block.
    """
    horizon: int = int(residuals.shape[1])
    if horizon < block_hours:
        return None
    if horizon % block_hours != 0:
        raise ValueError("the calibration window is not a multiple of the temporal block")
    blocks: int = horizon // block_hours
    block_sums: np.ndarray = residuals.reshape(residuals.shape[0], blocks, block_hours).sum(axis=2)
    absolute_blocks: np.ndarray = np.abs(block_sums)
    quantiles: dict[int, np.ndarray] = {
        level: np.quantile(absolute_blocks, level / 100.0, axis=1) for level in levels
    }
    return quantiles


def _temporal_level(
    hourly: pd.DataFrame,
    samples: np.ndarray,
    series_order: list[str],
    *,
    level_name: str,
    block_hours: int,
    levels: Sequence[int],
    quantiles: dict[int, np.ndarray] | None = None,
    id_col: str,
    time_col: str,
) -> pd.DataFrame:
    """Aggregate the hourly product into a temporal level.

    The day/week intervals use the per-node split-conformal half-widths fitted
    from the calibration residuals when available; otherwise they fall back to
    the cross-sectional conformal samples, which is the historical behaviour.

    Args:
        hourly: Reconciled hourly rows.
        samples: Aligned samples, ``(n_series, horizon, n_samples)``.
        series_order: Series order.
        level_name: ``day`` or ``week``.
        block_hours: 24 or 168.
        levels: Confidence levels.
        quantiles: Per-series half-widths by level; a missing level falls back
            to the sample-based interval.
        id_col: Series identifier column.
        time_col: Timestamp column.

    Returns:
        One row per series and block.

    Raises:
        ValueError: If the horizon is not a multiple of the block size.
    """
    horizon: int = int(samples.shape[1])
    if horizon % block_hours != 0:
        raise ValueError("the product horizon is not a multiple of the temporal block")
    blocks: int = horizon // block_hours
    points: np.ndarray = (
        hourly.pivot(index=id_col, columns=time_col, values="y_hat").loc[series_order].to_numpy()
    )
    base: np.ndarray = (
        hourly.pivot(index=id_col, columns=time_col, values="base_y_hat")
        .loc[series_order]
        .to_numpy()
    )
    point_blocks: np.ndarray = points.reshape(len(series_order), blocks, block_hours).sum(axis=2)
    point_blocks = np.maximum(0.0, point_blocks)
    base_blocks: np.ndarray = base.reshape(len(series_order), blocks, block_hours).sum(axis=2)
    base_blocks = np.maximum(0.0, base_blocks)
    sample_blocks: np.ndarray = samples.reshape(
        len(series_order), blocks, block_hours, samples.shape[2]
    ).sum(axis=2)
    offset: np.ndarray = point_blocks - sample_blocks.mean(axis=-1)
    intervals: dict[int, tuple[np.ndarray, np.ndarray]] = {}
    for level in levels:
        if quantiles is not None and level in quantiles:
            width: np.ndarray = np.asarray(quantiles[level])
            low_split: np.ndarray = point_blocks - width[:, None]
            high_split: np.ndarray = point_blocks + width[:, None]
            intervals[level] = (
                np.maximum(0.0, np.minimum(low_split, point_blocks)),
                np.maximum(high_split, point_blocks),
            )
            continue
        alpha: float = (100 - level) / 200
        low: np.ndarray = np.quantile(sample_blocks, alpha, axis=-1) + offset
        high: np.ndarray = np.quantile(sample_blocks, 1 - alpha, axis=-1) + offset
        intervals[level] = (
            np.maximum(0.0, np.minimum(low, point_blocks)),
            np.maximum(high, point_blocks),
        )
    if 85 in intervals and 90 in intervals:
        low85, high85 = intervals[85]
        low90, high90 = intervals[90]
        intervals[90] = (np.minimum(low90, low85), np.maximum(high90, high85))
    rows: list[dict[str, Any]] = []
    for series_index, series in enumerate(series_order):
        for block in range(blocks):
            row: dict[str, Any] = {
                id_col: series,
                "level": level_name,
                "h": block,
                "y_hat": float(point_blocks[series_index, block]),
                "base_y_hat": float(base_blocks[series_index, block]),
            }
            for level in levels:
                low_arr, high_arr = intervals[level]
                row[f"lo_{level}"] = float(low_arr[series_index, block])
                row[f"hi_{level}"] = float(high_arr[series_index, block])
            rows.append(row)
    return pd.DataFrame(rows)
