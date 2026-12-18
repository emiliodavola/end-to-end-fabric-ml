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
    calibration: pd.DataFrame | None,
    *,
    method: str = "bottom_up",
    levels: Sequence[int] = (85, 90),
    with_intervals: bool = True,
    id_col: str = "unique_id",
    time_col: str = "ds",
    point_col: str = "y_hat",
) -> tuple[pd.DataFrame, Any | None, list[str]]:
    """Reconcile the cross-sectional hierarchy, optionally without conformal intervals.

    When ``with_intervals`` is false the hierarchy is reconciled for points
    only: no calibration frame is required and ``HierarchicalReconciliation``
    is called with ``level=None`` so no conformal sampler is constructed.

    Args:
        forecasts: Channel point forecasts (``unique_id``, ``ds``, ``y_hat``).
        calibration: Held-out rows with ``y`` (actual) and ``y_hat`` (fitted),
            for the same channels; required when ``with_intervals`` is true.
        method: ``bottom_up`` or ``mint_ols``.
        levels: Confidence levels.
        with_intervals: Whether to fit conformal intervals and the sampler.
        id_col: Series identifier column.
        time_col: Timestamp column.
        point_col: Point forecast column.

    Returns:
        The reconciled hourly frame, the fitted conformal sampler (``None``
        for point-only reconciliation) and the series order.

    Raises:
        ValueError: If the inputs are missing columns or a series is short.
    """
    from hierarchicalforecast.core import HierarchicalReconciliation

    required_forecasts: set[str] = {id_col, time_col, point_col}
    if not required_forecasts <= set(forecasts.columns):
        raise ValueError(f"forecasts need columns: {sorted(required_forecasts)}")
    _validate_bottom_rows(forecasts, id_col=id_col, time_col=time_col)
    forecast_cs: pd.DataFrame = cross_sectional_frame(
        forecasts[[id_col, time_col, point_col]],
        id_col=id_col,
        time_col=time_col,
        value_cols=(point_col,),
    )
    calibration_cs: pd.DataFrame | None = None
    if with_intervals:
        if calibration is None:
            raise ValueError("conformal reconciliation needs calibration rows")
        required_calibration: set[str] = {id_col, time_col, point_col, "y"}
        if not required_calibration <= set(calibration.columns):
            raise ValueError(f"calibration needs columns: {sorted(required_calibration)}")
        _validate_bottom_rows(calibration, id_col=id_col, time_col=time_col)
        calibration_cs = cross_sectional_frame(
            calibration[[id_col, time_col, "y", point_col]],
            id_col=id_col,
            time_col=time_col,
            value_cols=("y", point_col),
        )
    matrix: pd.DataFrame
    tags: dict[str, np.ndarray]
    matrix, tags = summing_matrix()
    hierarchy: Any = HierarchicalReconciliation(reconcilers=[build_reconciler(method)])
    if with_intervals:
        reconciled: pd.DataFrame = hierarchy.reconcile(
            Y_hat_df=forecast_cs,
            Y_df=calibration_cs,
            S_df=matrix,
            tags=tags,
            level=list(levels),
            intervals_method="conformal",
        )
        sampler: Any | None = hierarchy.reconcilers[0].sampler
        if sampler is None:
            raise ValueError("the conformal sampler was not fitted")
    else:
        reconciled = hierarchy.reconcile(
            Y_hat_df=forecast_cs,
            Y_df=None,
            S_df=matrix,
            tags=tags,
            level=None,
        )
        sampler = None
    series_order: list[str] = list(reconciled[id_col].drop_duplicates())
    return reconciled, sampler, series_order


def bootstrap_interval_paths(
    hourly: pd.DataFrame,
    residuals: pd.DataFrame,
    *,
    levels: Sequence[int] = (85, 90),
    samples: int = 2000,
    seed: int = 20260801,
    min_origins: int = 60,
    id_col: str = "series",
    time_col: str = "ds",
    point_col: str = "y_hat",
    residual_col: str = "residual",
) -> pd.DataFrame:
    """Build coherent origin-bootstrap interval bounds for the hourly product.

    Args:
        hourly: Reconciled hourly points with the total and the four channels.
        residuals: Long residuals with ``origin``, ``series`` (the four
            channels), ``h`` (1..horizon) and ``residual``; the total residual is
            derived by summing the channels.
        levels: Confidence levels (85 and 90 supported).
        samples: Number of origin paths drawn with replacement.
        seed: Deterministic RNG seed.
        min_origins: Minimum valid origins before a series is marked ``backoff``.
        id_col: Series column name in ``hourly``.
        time_col: Timestamp column name in ``hourly``.
        point_col: Point column name in ``hourly``.
        residual_col: Residual column name in ``residuals``.

    Returns:
        One row per ``(series, level, h)`` with ``y_hat``, the interval bounds
        and a ``backoff`` flag; ``h`` is zero-based per level.

    Raises:
        ValueError: If inputs are incomplete, the horizon is not a positive
            multiple of 168 hours or no common calibration origins exist.
    """
    if samples <= 0:
        raise ValueError("samples must be positive")
    if min_origins <= 0:
        raise ValueError("min_origins must be positive")
    if any(level not in (85, 90) for level in levels):
        raise ValueError("levels must be a subset of [85, 90]")
    if not {id_col, time_col, point_col} <= set(hourly.columns):
        raise ValueError(f"hourly needs columns: {id_col}, {time_col}, {point_col}")
    if not {"origin", "series", "h", residual_col} <= set(residuals.columns):
        raise ValueError("residuals need columns: origin, series, h, residual")
    order: list[str] = [TOTAL, *SERVICES]
    points_wide: pd.DataFrame = hourly.pivot_table(
        index=time_col, columns=id_col, values=point_col, aggfunc="first"
    )
    missing_series: set[str] = set(order) - set(map(str, points_wide.columns))
    if missing_series:
        raise ValueError(f"hourly is missing series: {', '.join(sorted(missing_series))}")
    points_wide = points_wide.sort_index()
    horizon: int = len(points_wide)
    if horizon == 0 or horizon % WEEK_HOURS != 0:
        raise ValueError("the product horizon must be a positive multiple of 168 hours")
    points: np.ndarray = points_wide[order].to_numpy(dtype=float).T.copy()
    if not bool(np.isfinite(points).all()):
        raise ValueError("hourly points have non-finite values")
    points[0] = points[1:].sum(axis=0)

    channel_residuals: pd.DataFrame = residuals.loc[
        residuals["series"].astype(str).isin(SERVICES)
    ].copy()
    expected_hours: set[int] = set(range(1, horizon + 1))
    tables: dict[str, pd.DataFrame] = {}
    for service in SERVICES:
        subset: pd.DataFrame = channel_residuals.loc[
            channel_residuals["series"].astype(str) == service
        ]
        if subset.empty:
            raise ValueError(f"residuals are missing series: {service}")
        table: pd.DataFrame = subset.pivot_table(
            index="origin", columns="h", values=residual_col, aggfunc="first"
        )
        if set(int(column) for column in table.columns) != expected_hours:
            raise ValueError(f"series {service} residuals do not cover h=1..{horizon}")
        tables[service] = table.sort_index()
        if not bool(np.isfinite(table.to_numpy(dtype=float)).all()):
            raise ValueError(f"series {service} residuals have non-finite values")
    common: list[Any] = sorted(
        set.intersection(*(set(tables[service].index) for service in SERVICES))
    )
    if not common:
        raise ValueError("no calibration origins with a full product window")
    origin_count: int = len(common)
    backoff: bool = origin_count < min_origins
    rng: np.random.Generator = np.random.default_rng(seed)
    indices: np.ndarray = rng.integers(0, origin_count, size=samples)
    simulated: dict[str, np.ndarray] = {}
    channel_paths: list[np.ndarray] = []
    for service in SERVICES:
        matrix: np.ndarray = tables[service].loc[common].to_numpy(dtype=float)
        point_row: np.ndarray = points[order.index(service)]
        if backoff:
            scale: np.ndarray = np.median(np.abs(matrix), axis=0)
            scale = np.where(scale > 0, scale, 1.0)
            normalized: np.ndarray = matrix / scale[None, :]
            path: np.ndarray = point_row[None, :] + normalized[indices, :] * scale[None, :]
        else:
            path = point_row[None, :] + matrix[indices, :]
        channel_paths.append(path)
        simulated[service] = path
    simulated[TOTAL] = np.sum(np.stack(channel_paths, axis=0), axis=0)

    rows: list[dict[str, Any]] = []
    for series_index, series in enumerate(order):
        base_point: np.ndarray = points[series_index]
        for level_name, block_hours in (("hour", 1), ("day", DAY_HOURS), ("week", WEEK_HOURS)):
            blocks: int = horizon // block_hours
            path = simulated[series]
            if block_hours == 1:
                values: np.ndarray = path
                point_values: np.ndarray = base_point
            else:
                values = path.reshape(samples, blocks, block_hours).sum(axis=2)
                point_values = base_point.reshape(blocks, block_hours).sum(axis=1)
            point_values = np.maximum(0.0, point_values)
            bounds: dict[int, tuple[np.ndarray, np.ndarray]] = {}
            for level in levels:
                alpha: float = (100 - level) / 200.0
                low: np.ndarray = np.quantile(values, alpha, axis=0)
                high: np.ndarray = np.quantile(values, 1 - alpha, axis=0)
                low = np.maximum(0.0, np.minimum(low, point_values))
                high = np.maximum(high, point_values)
                bounds[level] = (low, high)
            if 85 in bounds and 90 in bounds:
                low85: Any
                high85: Any
                low85, high85 = bounds[85]
                low90: Any
                high90: Any
                low90, high90 = bounds[90]
                bounds[90] = (np.minimum(low90, low85), np.maximum(high90, high85))
            for block in range(blocks):
                row: dict[str, Any] = {
                    id_col: series,
                    "level": level_name,
                    "h": block,
                    "y_hat": float(point_values[block]),
                    "backoff": bool(backoff),
                }
                for level in levels:
                    low_arr: Any
                    high_arr: Any
                    low_arr, high_arr = bounds[level]
                    row[f"lo_{level}"] = float(low_arr[block])
                    row[f"hi_{level}"] = float(high_arr[block])
                rows.append(row)
    result: pd.DataFrame = pd.DataFrame(rows)
    bounds_columns: list[str] = [f"{prefix}_{level}" for prefix in ("lo", "hi") for level in levels]
    if not bool(np.isfinite(result[bounds_columns].to_numpy(dtype=float)).all()):
        raise ValueError("the bootstrap produced non-finite bounds")
    return result


def reconcile_cross_temporal(
    forecasts: pd.DataFrame,
    calibration: pd.DataFrame | None,
    *,
    method: str = "bottom_up",
    levels: Sequence[int] = (85, 90),
    num_samples: int = 1000,
    product_horizon: int = PRODUCT_HORIZON_HOURS,
    interval_method: str = "legacy",
    interval_residuals: pd.DataFrame | None = None,
    interval_samples: int = 2000,
    interval_seed: int = 20260801,
    min_origins: int = 60,
    id_col: str = "unique_id",
    time_col: str = "ds",
    point_col: str = "y_hat",
) -> pd.DataFrame:
    """Produce the coherent hour/day/week product with intervals.

    The ``origin_bootstrap_v1`` method reconciles points without building or
    fitting the conformal sampler and does not require a calibration frame;
    its bounds come directly from the committed residual bootstrap.

    Args:
        forecasts: Channel point forecasts for the product window.
        calibration: Held-out rows with ``y`` and ``y_hat``; required only for
            the legacy conformal method.
        method: ``bottom_up`` or ``mint_ols``.
        levels: Confidence levels.
        num_samples: Conformal samples for temporal interval aggregation.
        product_horizon: Hourly product length (a multiple of 168).
        interval_method: ``legacy`` (conformal) or ``origin_bootstrap_v1``.
        interval_residuals: Long residuals for the origin bootstrap.
        interval_samples: Origin paths drawn for the bootstrap.
        interval_seed: RNG seed for the bootstrap.
        min_origins: Minimum origins before the bootstrap marks ``backoff``.
        id_col: Series identifier column.
        time_col: Timestamp column.
        point_col: Point forecast column.

    Returns:
        A long frame with ``series``, ``level`` (hour/day/week), ``h``,
        ``y_hat``, ``base_y_hat``, ``lo_85``, ``hi_85``, ``lo_90``, ``hi_90``,
        ``variant`` and ``reconciliation``.

    Raises:
        ValueError: If the interval method is unknown, a bootstrap run lacks
            residuals, or the inputs are invalid.
    """
    if interval_method not in ("legacy", "origin_bootstrap_v1"):
        raise ValueError(f"unknown interval method: {interval_method}")
    bootstrap: bool = interval_method == "origin_bootstrap_v1"
    if bootstrap and interval_residuals is None:
        raise ValueError("origin_bootstrap_v1 needs interval_residuals")
    reconciled: pd.DataFrame
    sampler: Any | None
    series_order: list[str]
    reconciled, sampler, series_order = reconcile_cross_sectional(
        forecasts,
        calibration,
        method=method,
        levels=levels,
        with_intervals=not bootstrap,
        id_col=id_col,
        time_col=time_col,
        point_col=point_col,
    )
    active_levels: tuple[int, ...] = () if bootstrap else tuple(levels)
    hourly: pd.DataFrame = _reconciled_hourly(
        reconciled,
        method=method,
        levels=active_levels,
        id_col=id_col,
        time_col=time_col,
        point_col=point_col,
    )
    if len(hourly) != len(series_order) * product_horizon:
        raise ValueError("the reconciled hourly product has the wrong row count")
    samples: np.ndarray | None = None
    residuals: np.ndarray | None = None
    if not bootstrap:
        if sampler is None or calibration is None:
            raise ValueError("the legacy interval method needs the conformal sampler")
        order: list[int] = _sampler_order(
            sampler,
            hourly,
            series_order,
            id_col=id_col,
            time_col=time_col,
        )
        samples = np.asarray(sampler.get_samples(num_samples=num_samples))[order]
        residuals = _calibration_residuals(
            calibration,
            series_order,
            id_col=id_col,
            time_col=time_col,
        )
    frames: list[pd.DataFrame] = [hourly]
    for level_name, block_hours in (("day", DAY_HOURS), ("week", WEEK_HOURS)):
        quantiles: Any = (
            _calibration_quantiles(residuals, block_hours, active_levels)
            if residuals is not None
            else None
        )
        frames.append(
            _temporal_level(
                hourly,
                samples,
                series_order,
                level_name=level_name,
                block_hours=block_hours,
                levels=active_levels,
                quantiles=quantiles,
                id_col=id_col,
                time_col=time_col,
            )
        )
    product: pd.DataFrame = pd.concat(frames, ignore_index=True)
    product = product.rename(columns={id_col: "series"})
    product["variant"] = "reconciled"
    product["reconciliation"] = method
    if bootstrap:
        assert interval_residuals is not None
        bounds: pd.DataFrame = bootstrap_interval_paths(
            hourly.loc[:, [id_col, time_col, "y_hat"]].rename(columns={id_col: "series"}),
            interval_residuals,
            levels=levels,
            samples=interval_samples,
            seed=interval_seed,
            min_origins=min_origins,
            id_col="series",
            time_col=time_col,
            point_col="y_hat",
        )
        bound_columns: list[str] = [
            f"{prefix}_{level}" for prefix in ("lo", "hi") for level in levels
        ]
        bounded: pd.DataFrame = bounds.loc[:, ["series", "level", "h", *bound_columns]].rename(
            columns={column: f"{column}_bootstrap" for column in bound_columns}
        )
        product = product.merge(
            bounded,
            on=["series", "level", "h"],
            how="left",
        )
        boot_columns: list[str] = [f"{column}_bootstrap" for column in bound_columns]
        if product[boot_columns].isna().any().any():
            raise ValueError("the bootstrap bounds do not cover the product rows")
        for column, boot in zip(bound_columns, boot_columns, strict=True):
            product[column] = product[boot]
        product = product.drop(columns=boot_columns)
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
    hourly = _enforce_hourly_coherence(hourly, id_col=id_col, time_col=time_col, levels=levels)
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


def _enforce_hourly_coherence(
    hourly: pd.DataFrame,
    *,
    id_col: str,
    time_col: str,
    levels: Sequence[int],
) -> pd.DataFrame:
    """Clip reconciled channels to non-negative and recompute the coherent total.

    Clipping each node independently breaks ``total = sum(channels)``. The
    bottom channels are clipped first, the total point and base point are
    recomputed as their sums, and interval bounds are re-ordered around the new
    points so ``0 <= lo_90 <= lo_85 <= y_hat <= hi_85 <= hi_90`` holds.

    Args:
        hourly: Renamed reconciled rows with ``y_hat`` and ``base_y_hat``.
        id_col: Series identifier column.
        time_col: Timestamp column.
        levels: Confidence levels.

    Returns:
        A copy with coherent non-negative points and re-ordered bounds.
    """
    result: pd.DataFrame = hourly.copy()
    is_total: pd.Series = result[id_col].astype(str) == TOTAL
    for value_col in ("y_hat", "base_y_hat"):
        result.loc[~is_total, value_col] = result.loc[~is_total, value_col].clip(lower=0.0)
        totals: pd.Series = (
            result.loc[~is_total]
            .groupby(time_col)[value_col]
            .sum()
            .reindex(result.loc[is_total, time_col])
            .to_numpy()
        )
        total_rows: pd.Index = result.index[is_total]
        result.loc[total_rows, value_col] = totals
    for level in levels:
        low: str = f"lo_{level}"
        high: str = f"hi_{level}"
        result[low] = result[[low, "y_hat"]].min(axis=1).clip(lower=0.0)
        result[high] = result[[high, "y_hat"]].max(axis=1).clip(lower=0.0)
    if 85 in levels and 90 in levels:
        result["lo_90"] = result[["lo_90", "lo_85"]].min(axis=1)
        result["hi_90"] = result[["hi_90", "hi_85"]].max(axis=1)
    return result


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
    samples: np.ndarray | None,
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
    points_frame: pd.DataFrame = hourly.pivot(index=id_col, columns=time_col, values="y_hat")
    horizon: int = int(points_frame.shape[1])
    if horizon % block_hours != 0:
        raise ValueError("the product horizon is not a multiple of the temporal block")
    if levels and samples is None:
        raise ValueError("interval levels require conformal samples")
    blocks: int = horizon // block_hours
    points: np.ndarray = points_frame.loc[series_order].to_numpy()
    base: np.ndarray = (
        hourly.pivot(index=id_col, columns=time_col, values="base_y_hat")
        .loc[series_order]
        .to_numpy()
    )
    point_blocks: np.ndarray = points.reshape(len(series_order), blocks, block_hours).sum(axis=2)
    point_blocks = np.maximum(0.0, point_blocks)
    base_blocks: np.ndarray = base.reshape(len(series_order), blocks, block_hours).sum(axis=2)
    base_blocks = np.maximum(0.0, base_blocks)
    intervals: dict[int, tuple[np.ndarray, np.ndarray]] = {}
    if levels and samples is not None:
        sample_blocks: np.ndarray = samples.reshape(
            len(series_order), blocks, block_hours, samples.shape[2]
        ).sum(axis=2)
        offset: np.ndarray = point_blocks - sample_blocks.mean(axis=-1)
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
        low85: Any
        high85: Any
        low85, high85 = intervals[85]
        low90: Any
        high90: Any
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
                low_arr: Any
                high_arr: Any
                low_arr, high_arr = intervals[level]
                row[f"lo_{level}"] = float(low_arr[series_index, block])
                row[f"hi_{level}"] = float(high_arr[series_index, block])
            rows.append(row)
    return pd.DataFrame(rows)
