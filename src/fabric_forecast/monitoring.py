"""Forecast monitoring: relative error windows, alerts and guarded promotion.

The monitoring contract (D10/D22/D32):

- ``R_k`` is the model error divided by the lag-7 error over a non-overlapping
  24-hour window, so a value below 1 means the model beats the seasonal naive.
- The alert threshold is ``(1 + delta) * r0``, where ``r0`` is the median ``R_k``
  of the out-of-sample validation windows, and it fires after ``N`` consecutive
  breached windows.
- Incomplete windows (a pipeline outage, or the current partial UTC day) never
  count towards the alert; they raise a data-quality signal without resetting
  the breach streak or clearing an alert from completed windows.
- A challenger is promoted only when it beats the serving champion on the unseen
  holdout by ``delta``, the Diebold-Mariano gain is significant and at most one
  promotion happened in the previous ``min_days`` days.

The pure functions live here so they can be tested without Fabric; the training
notebook persists the ``forecast_monitoring_baseline`` table and the monitor
notebook writes ``gold_monitoring``.
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import numpy as np
import pandas as pd

WINDOW_HOURS: int = 24
LAG7_HOURS: int = 168
DEFAULT_DELTA: float = 0.20
DEFAULT_CONSECUTIVE: int = 3
DEFAULT_DATA_QUALITY_THRESHOLD: float = 0.05
DEFAULT_MIN_PROMOTION_DAYS: int = 7
DEFAULT_DM_ALPHA: float = 0.05


@dataclass(frozen=True)
class AlertPolicy:
    """The retraining-trigger policy.

    Attributes:
        delta: Relative tolerance above the calibrated baseline.
        consecutive: Consecutive breached windows that raise the alert.
    """

    delta: float = DEFAULT_DELTA
    consecutive: int = DEFAULT_CONSECUTIVE


@dataclass(frozen=True)
class PromotionPolicy:
    """The guarded auto-promotion policy (D22).

    Attributes:
        delta: Required relative improvement over the champion.
        dm_alpha: Significance level of the Diebold-Mariano test.
        min_days: Minimum days between two consecutive promotions.
    """

    delta: float = DEFAULT_DELTA
    dm_alpha: float = DEFAULT_DM_ALPHA
    min_days: int = DEFAULT_MIN_PROMOTION_DAYS


@dataclass(frozen=True)
class PromotionDecision:
    """The guarded promotion outcome.

    Attributes:
        action: ``promote`` or ``retain``.
        reason: The machine-readable reason of the decision.
    """

    action: str
    reason: str


def relative_error(actual: pd.Series, predicted: pd.Series, baseline: pd.Series) -> float:
    """Compute ``R_k = sum |model error| / sum |lag-7 error|``.

    Args:
        actual: Observed values.
        predicted: Model predictions.
        baseline: Lag-7 seasonal naive predictions.

    Returns:
        The relative error; ``inf`` when the baseline error is zero.

    Raises:
        ValueError: If a series is empty or has mismatched lengths.
    """
    if len(actual) != len(predicted) or len(actual) != len(baseline):
        raise ValueError("actual, predicted and baseline must have the same length")
    if len(actual) == 0:
        raise ValueError("the window is empty")
    observed: np.ndarray = actual.to_numpy(dtype=float)
    model_error: float = float(np.abs(observed - predicted.to_numpy(dtype=float)).sum())
    baseline_error: float = float(np.abs(observed - baseline.to_numpy(dtype=float)).sum())
    if baseline_error == 0.0:
        return float("inf") if model_error > 0.0 else 1.0
    return model_error / baseline_error


def attach_lag7_baseline(
    actuals: pd.DataFrame,
    *,
    series_col: str = "series",
    time_col: str = "ds",
    value_col: str = "y",
    lag_hours: int = LAG7_HOURS,
) -> pd.DataFrame:
    """Attach the lag-7 seasonal naive value to every observed hour.

    Args:
        actuals: Observed rows with a series, an hourly timestamp and a value.
        series_col: Series identifier column.
        time_col: Hourly timestamp column.
        value_col: Observed value column.
        lag_hours: Lookback in hours (168 for the weekly naive).

    Returns:
        The input rows plus a ``y_lag7`` column; it is null where the lookback is
        not available.

    Raises:
        ValueError: If a required column is missing.
    """
    required: set[str] = {series_col, time_col, value_col}
    missing: set[str] = required - set(actuals.columns)
    if missing:
        raise ValueError(f"missing columns: {sorted(missing)}")
    base: pd.DataFrame = actuals.drop(columns=["y_lag7"], errors="ignore").copy()
    lagged: pd.DataFrame = base[[series_col, time_col, value_col]].copy()
    lagged[time_col] = pd.to_datetime(lagged[time_col]) + np.timedelta64(lag_hours, "h")
    lagged = lagged.rename(columns={value_col: "y_lag7"})
    return base.merge(lagged, on=[series_col, time_col], how="left")


def window_relative_error(
    frame: pd.DataFrame,
    *,
    level: str = "hour",
    window_hours: int = WINDOW_HOURS,
    series_col: str = "series",
    level_col: str = "level",
    time_col: str = "ds",
    actual_col: str = "y",
    predicted_col: str = "y_hat",
    baseline_col: str = "y_lag7",
) -> pd.DataFrame:
    """Compute ``R_k`` per series and non-overlapping UTC window.

    Only one level is monitored: the hourly level. A day/week window holds a
    single aggregate point, so an ``R_k`` on it is noise; the coherent ``total``
    is kept for context but is never summed with the channels (D21).

    Args:
        frame: Rows with the actual, prediction and lag-7 baseline.
        level: Level to monitor (``hour`` by default).
        window_hours: Window size in hours.
        series_col: Series identifier column.
        level_col: Level column.
        time_col: Hourly timestamp column.
        actual_col: Actual value column.
        predicted_col: Model prediction column.
        baseline_col: Lag-7 baseline column.

    Returns:
        One row per series and window with ``r_k``; ``complete`` is false when
        the window has missing hours and ``r_k`` is then null.

    Raises:
        ValueError: If a required column is missing or a window is over-full.
    """
    required: set[str] = {
        series_col,
        level_col,
        time_col,
        actual_col,
        predicted_col,
        baseline_col,
    }
    missing: set[str] = required - set(frame.columns)
    if missing:
        raise ValueError(f"missing columns: {sorted(missing)}")
    if window_hours <= 0:
        raise ValueError("window_hours must be positive")
    rows: pd.DataFrame = frame.loc[frame[level_col].astype(str) == level].copy()
    if rows.empty:
        return pd.DataFrame(
            columns=[
                series_col,
                level_col,
                "window_start",
                "hours",
                "actual",
                "predicted",
                "baseline",
                "r_k",
                "complete",
            ]
        )
    rows["window_start"] = pd.to_datetime(rows[time_col]).dt.floor(f"{window_hours}h")
    records: list[dict[str, object]] = []
    for (series, window), group in rows.groupby([series_col, "window_start"], sort=True):
        hours: int = len(group)
        if hours > window_hours:
            raise ValueError(f"window {window} for {series} is longer than {window_hours} h")
        complete: bool = hours == window_hours
        records.append(
            {
                series_col: series,
                level_col: level,
                "window_start": window,
                "hours": hours,
                "actual": float(group[actual_col].sum()),
                "predicted": float(group[predicted_col].sum()),
                "baseline": float(group[baseline_col].sum()),
                "r_k": (
                    relative_error(
                        group[actual_col].astype(float),
                        group[predicted_col].astype(float),
                        group[baseline_col].astype(float),
                    )
                    if complete
                    else float("nan")
                ),
                "complete": complete,
            }
        )
    return pd.DataFrame(records).sort_values([series_col, "window_start"]).reset_index(drop=True)


def calibration_r0(
    windows: pd.DataFrame,
    *,
    series_col: str = "series",
    value_col: str = "r_k",
    complete_col: str = "complete",
) -> pd.DataFrame:
    """Compute the per-series ``r0`` from the out-of-sample validation windows.

    Args:
        windows: Calibration windows produced by :func:`window_relative_error`.
        series_col: Series identifier column.
        value_col: ``R_k`` column.
        complete_col: Completeness flag column.

    Returns:
        One row per series with ``r0`` (the median) and the window count.
    """
    columns: list[str] = [series_col, "r0", "calibration_windows"]
    if windows.empty:
        return pd.DataFrame(columns=columns)
    complete: pd.DataFrame = windows.loc[windows[complete_col].astype(bool)].copy()
    complete = complete.loc[complete[value_col].notna()]
    if complete.empty:
        return pd.DataFrame(columns=columns)
    grouped: Any = complete.groupby(series_col)[value_col]
    result: pd.DataFrame = grouped.median().rename("r0").reset_index()
    result["calibration_windows"] = grouped.size().reindex(result[series_col]).to_numpy()
    return result.loc[:, columns]


def data_quality_alert(
    invalid_rate: float,
    *,
    threshold: float = DEFAULT_DATA_QUALITY_THRESHOLD,
) -> bool:
    """Return whether an invalid-row rate breaches the data-quality threshold.

    Args:
        invalid_rate: Fraction of invalid or null rows in the window.
        threshold: Maximum tolerated fraction.

    Returns:
        ``True`` when the rate is above the threshold; a null rate is quiet.

    Raises:
        ValueError: If the rate is negative.
    """
    if invalid_rate < 0.0:
        raise ValueError("invalid_rate must be non-negative")
    if math.isnan(invalid_rate):
        return False
    return invalid_rate > threshold


def evaluate_windows(
    windows: pd.DataFrame,
    baseline: pd.DataFrame | Mapping[str, float],
    policy: AlertPolicy = AlertPolicy(),
    *,
    series_col: str = "series",
    window_col: str = "window_start",
    value_col: str = "r_k",
    complete_col: str = "complete",
    invalid_col: str = "invalid_rate",
    data_quality_threshold: float = DEFAULT_DATA_QUALITY_THRESHOLD,
) -> pd.DataFrame:
    """Compare every window against ``r0`` and flag consecutive breaches.

    Breach streaks and ``alert`` are computed over completed windows only. An
    incomplete window keeps the streak and alert state of the latest completed
    window and raises ``dq_alert`` with an incomplete-window reason instead of
    counting towards or resetting the streak.

    Args:
        windows: Per-series windows from :func:`window_relative_error`.
        baseline: ``r0`` per series, as a frame with ``series``/``r0`` or a map.
        policy: Alert policy.
        series_col: Series identifier column.
        window_col: Window start column.
        value_col: ``R_k`` column.
        complete_col: Completeness flag column.
        invalid_col: Optional per-window invalid-row rate.
        data_quality_threshold: Data-quality tolerance.

    Returns:
        The windows with ``r0``, ``threshold``, ``breach``,
        ``consecutive_breaches``, ``alert``, ``dq_alert`` and ``dq_reason``.

    Raises:
        ValueError: If the policy is invalid or the baseline has no series column.
    """
    if policy.delta < 0.0:
        raise ValueError("delta must be non-negative")
    if policy.consecutive <= 0:
        raise ValueError("consecutive must be positive")
    r0_map: dict[str, float] = _r0_mapping(baseline, series_col)
    evaluated: pd.DataFrame = windows.copy()
    evaluated["r0"] = evaluated[series_col].map(r0_map).astype(float)
    evaluated["threshold"] = (1.0 + policy.delta) * evaluated["r0"]
    complete: pd.Series = evaluated[complete_col].astype(bool)
    evaluated["breach"] = (
        complete
        & evaluated[value_col].notna()
        & evaluated["r0"].notna()
        & (evaluated[value_col] > evaluated["threshold"])
    )
    evaluated["alert"] = False
    evaluated["consecutive_breaches"] = 0
    evaluated = evaluated.sort_values([series_col, window_col]).reset_index(drop=True)
    for _, indices in evaluated.groupby(series_col, sort=False).groups.items():
        streak: int = 0
        for row in indices:
            if bool(evaluated.at[row, complete_col]):
                if bool(evaluated.at[row, "breach"]):
                    streak += 1
                else:
                    streak = 0
            evaluated.at[row, "consecutive_breaches"] = streak
            evaluated.at[row, "alert"] = streak >= policy.consecutive
    evaluated["dq_alert"] = ~complete
    evaluated["dq_reason"] = np.where(~complete, "incomplete-window", "")
    if invalid_col in evaluated.columns:
        rates: pd.Series = pd.to_numeric(evaluated[invalid_col], errors="coerce")
        invalid: pd.Series = rates.map(
            lambda rate: (
                data_quality_alert(float(rate), threshold=data_quality_threshold)
                if pd.notna(rate)
                else False
            )
        )
        evaluated["dq_alert"] = evaluated["dq_alert"] | invalid
        evaluated.loc[invalid, "dq_reason"] = "invalid-rate"
    return evaluated


def retrain_decision(
    evaluated: pd.DataFrame,
    *,
    series_col: str = "series",
    window_col: str = "window_start",
    complete_col: str = "complete",
) -> dict[str, object]:
    """Summarize the retraining trigger from the evaluated windows.

    Args:
        evaluated: Windows from :func:`evaluate_windows`.
        series_col: Series identifier column.
        window_col: Window start column.
        complete_col: Completeness flag column; incomplete windows are ignored
            so the trigger follows the latest completed window per series.

    Returns:
        ``requested`` plus the alerted series and windows as decision context,
        derived from each series' latest completed window so an old breach does
        not keep the trigger active after the latest completed state clears.
    """
    if evaluated.empty:
        return {"requested": False, "series": [], "windows": []}
    completed: pd.DataFrame = (
        evaluated.loc[evaluated[complete_col].astype(bool)]
        if complete_col in evaluated.columns
        else evaluated
    )
    if completed.empty:
        return {"requested": False, "series": [], "windows": []}
    ordered: pd.DataFrame = completed.assign(
        _order=pd.to_datetime(completed[window_col], errors="coerce")
    ).sort_values([series_col, "_order"], kind="mergesort")
    latest: pd.DataFrame = ordered.groupby(series_col, sort=False).tail(1)
    alerted: pd.DataFrame = latest.loc[latest["alert"].astype(bool)]
    series: list[str] = sorted({str(value) for value in alerted[series_col]})
    windows: list[str] = [pd.Timestamp(value).isoformat() for value in alerted[window_col].tolist()]
    return {"requested": bool(series), "series": series, "windows": windows}


def build_monitoring_table(
    evaluated: pd.DataFrame,
    *,
    model_uri: str = "",
    run_id: str = "",
    created_at: datetime | None = None,
    window_hours: int = WINDOW_HOURS,
) -> pd.DataFrame:
    """Build the ``gold_monitoring`` frame from evaluated windows.

    Args:
        evaluated: Windows from :func:`evaluate_windows`.
        model_uri: Physical URI of the monitored champion.
        run_id: Monitor run identifier.
        created_at: Run timestamp; defaults to the current UTC time.
        window_hours: Window size in hours for ``window_end``.

    Returns:
        The frame with the documented ``gold_monitoring`` columns.
    """
    if evaluated.empty:
        return pd.DataFrame(columns=_MONITORING_COLUMNS)
    table: pd.DataFrame = evaluated.copy()
    defaults: dict[str, object] = {
        "hours": window_hours,
        "actual": float("nan"),
        "predicted": float("nan"),
        "baseline": float("nan"),
        "dq_reason": "",
    }
    for column, value in defaults.items():
        if column not in table.columns:
            table[column] = value
    table["window_start"] = pd.to_datetime(table["window_start"])
    table["window_end"] = table["window_start"] + np.timedelta64(window_hours, "h")
    stamp: datetime = created_at or datetime.now(UTC)
    table["model_uri"] = model_uri
    table["run_id"] = run_id
    table["created_at"] = stamp
    for column in ("alert", "breach", "complete", "dq_alert"):
        table[column] = table[column].astype(bool)
    return table.loc[:, _MONITORING_COLUMNS]


_MONITORING_COLUMNS: list[str] = [
    "series",
    "level",
    "window_start",
    "window_end",
    "hours",
    "actual",
    "predicted",
    "baseline",
    "r_k",
    "r0",
    "threshold",
    "breach",
    "consecutive_breaches",
    "alert",
    "complete",
    "dq_alert",
    "dq_reason",
    "model_uri",
    "run_id",
    "created_at",
]


def window_mean_absolute_error(
    frame: pd.DataFrame,
    *,
    level: str = "hour",
    window_hours: int = WINDOW_HOURS,
    series_col: str = "series",
    level_col: str = "level",
    time_col: str = "ds",
    actual_col: str = "y",
    predicted_col: str = "y_hat",
) -> pd.DataFrame:
    """Compute the per-series mean absolute error of each complete window.

    The loss series feeds the Diebold-Mariano test; it is averaged, never summed
    across channels (D21).

    Args:
        frame: Rows with the actual and predicted value.
        level: Level to monitor (``hour`` by default).
        window_hours: Window size in hours.
        series_col: Series identifier column.
        level_col: Level column.
        time_col: Hourly timestamp column.
        actual_col: Actual value column.
        predicted_col: Model prediction column.

    Returns:
        One row per series and window with ``mae`` and ``complete``.

    Raises:
        ValueError: If a required column is missing or a window is over-full.
    """
    required: set[str] = {series_col, level_col, time_col, actual_col, predicted_col}
    missing: set[str] = required - set(frame.columns)
    if missing:
        raise ValueError(f"missing columns: {sorted(missing)}")
    if window_hours <= 0:
        raise ValueError("window_hours must be positive")
    rows: pd.DataFrame = frame.loc[frame[level_col].astype(str) == level].copy()
    if rows.empty:
        return pd.DataFrame(columns=[series_col, level_col, "window_start", "mae", "complete"])
    rows["window_start"] = pd.to_datetime(rows[time_col]).dt.floor(f"{window_hours}h")
    records: list[dict[str, object]] = []
    for (series, window), group in rows.groupby([series_col, "window_start"], sort=True):
        hours: int = len(group)
        if hours > window_hours:
            raise ValueError(f"window {window} for {series} is longer than {window_hours} h")
        complete: bool = hours == window_hours
        error: np.ndarray = np.abs(
            group[actual_col].to_numpy(dtype=float) - group[predicted_col].to_numpy(dtype=float)
        )
        records.append(
            {
                series_col: series,
                level_col: level,
                "window_start": window,
                "mae": float(error.mean()) if complete else float("nan"),
                "complete": complete,
            }
        )
    return pd.DataFrame(records).sort_values([series_col, "window_start"]).reset_index(drop=True)


def window_loss_series(
    losses: pd.DataFrame,
    *,
    window_col: str = "window_start",
    value_col: str = "mae",
    complete_col: str = "complete",
) -> pd.Series:
    """Collapse per-series window losses into one mean loss per window.

    Args:
        losses: Rows from :func:`window_mean_absolute_error`.
        window_col: Window start column.
        value_col: Loss column.
        complete_col: Completeness flag column.

    Returns:
        One loss per complete window, oldest first, indexed by the window start.
    """
    complete: pd.DataFrame = losses.loc[losses[complete_col].astype(bool)]
    collapsed: pd.Series = complete.groupby(window_col)[value_col].mean().sort_index()
    return collapsed.dropna()


def aggregate_r_k(
    windows: pd.DataFrame,
    *,
    series_col: str = "series",
    value_col: str = "r_k",
    complete_col: str = "complete",
) -> float:
    """Return the mean of the per-series median ``R_k``.

    The channels are averaged, never summed (D21), so one noisy high-volume
    channel cannot hide the others.

    Args:
        windows: Windows from :func:`window_relative_error`.
        series_col: Series identifier column.
        value_col: ``R_k`` column.
        complete_col: Completeness flag column.

    Returns:
        The mean relative error; ``nan`` when no complete window exists.
    """
    baseline: pd.DataFrame = calibration_r0(
        windows, series_col=series_col, value_col=value_col, complete_col=complete_col
    )
    if baseline.empty:
        return float("nan")
    return float(baseline["r0"].mean())


def diebold_mariano(
    loss_challenger: Sequence[float],
    loss_champion: Sequence[float],
    *,
    alpha: float = DEFAULT_DM_ALPHA,
) -> float:
    """Return the Diebold-Mariano p-value of a paired loss differential.

    The alternative is that the challenger's loss is lower; a positive mean
    differential (the challenger is worse) or a tie yields ``1.0``. A strictly
    negative differential with zero variance is a deterministic improvement and
    yields ``0.0``. Fewer than two paired windows cannot establish significance
    and also yield ``1.0``.

    Args:
        loss_challenger: Per-window challenger losses, oldest first.
        loss_champion: Per-window champion losses on the same windows.
        alpha: Significance level; it does not change the returned p-value.

    Returns:
        The two-sided p-value with the Harvey-Leybourne-Newbold correction.

    Raises:
        ValueError: If the two sequences differ in length.
    """
    del alpha
    challenger: np.ndarray = np.asarray([float(value) for value in loss_challenger])
    champion: np.ndarray = np.asarray([float(value) for value in loss_champion])
    if challenger.shape != champion.shape:
        raise ValueError("loss sequences must have the same length")
    if challenger.size < 2:
        return 1.0
    differential: np.ndarray = challenger - champion
    mean: float = float(differential.mean())
    if mean >= 0.0:
        return 1.0
    variance: float = float(differential.var(ddof=1))
    if variance <= 0.0:
        return 0.0
    statistic: float = mean / math.sqrt(variance / differential.size)
    corrected: float = statistic * math.sqrt((differential.size - 1) / differential.size)
    return float(math.erfc(abs(corrected) / math.sqrt(2.0)))


def bootstrap_promotion_guard(
    *,
    smoke: bool,
    serving_uri: str,
    holdout_available: bool,
    production_exists: bool,
) -> PromotionDecision | None:
    """Guard the bootstrap promotion path when the training summary is missing.

    Args:
        smoke: Whether this is a smoke run.
        serving_uri: Model URI recorded in the training summary (empty if lost).
        holdout_available: Whether a full August holdout window is available.
        production_exists: Whether the registry currently has a ``Production``
            model version (possibly from a previous run while the summary was lost).

    Returns:
        ``None`` when the normal guarded path should run; otherwise the decision:
        ``retain``/``production-without-summary`` when a Production model exists,
        or ``promote``/``bootstrap`` only when no Production model exists.
    """
    if smoke or serving_uri or not holdout_available:
        return None
    if production_exists:
        return PromotionDecision("retain", "production-without-summary")
    return PromotionDecision("promote", "bootstrap")


def promotion_decision(
    challenger_r: float | None,
    champion_r: float | None,
    *,
    policy: PromotionPolicy = PromotionPolicy(),
    dm_pvalue: float | None = None,
    now: datetime | None = None,
    last_promoted_at: datetime | None = None,
    smoke: bool = False,
    holdout_available: bool = True,
) -> PromotionDecision:
    """Apply the D22 guarded auto-promotion rule.

    Args:
        challenger_r: The challenger's holdout ``R_k`` (lower is better).
        champion_r: The serving champion's holdout ``R_k``.
        policy: Promotion policy.
        dm_pvalue: Diebold-Mariano p-value on the paired holdout losses.
        now: Current UTC timestamp, required with ``last_promoted_at``.
        last_promoted_at: Timestamp of the last promotion, if any.
        smoke: Whether the run is a smoke run.
        holdout_available: Whether an unseen holdout covers a full window.

    Returns:
        The decision; anything other than ``promote`` keeps the champion.

    Raises:
        ValueError: If ``last_promoted_at`` is given without ``now``.
    """
    if smoke:
        return PromotionDecision("retain", "smoke")
    if not holdout_available:
        return PromotionDecision("retain", "holdout-unavailable")
    if champion_r is None or not math.isfinite(float(champion_r)):
        return PromotionDecision("retain", "champion-unavailable")
    if challenger_r is None or not math.isfinite(float(challenger_r)):
        return PromotionDecision("retain", "challenger-unusable")
    if float(challenger_r) > (1.0 - policy.delta) * float(champion_r):
        return PromotionDecision("retain", "margin")
    if dm_pvalue is None:
        return PromotionDecision("retain", "dm-unavailable")
    if float(dm_pvalue) > policy.dm_alpha:
        return PromotionDecision("retain", "insignificant")
    if last_promoted_at is not None:
        if now is None:
            raise ValueError("now is required when last_promoted_at is provided")
        if now - last_promoted_at < timedelta(days=policy.min_days):
            return PromotionDecision("retain", "rate-limit")
    return PromotionDecision("promote", "promoted")


def _r0_mapping(
    baseline: pd.DataFrame | Mapping[str, float],
    series_col: str,
) -> dict[str, float]:
    """Normalize a baseline frame or mapping to a series-to-``r0`` map.

    Args:
        baseline: Baseline frame or mapping.
        series_col: Series identifier column of the frame.

    Returns:
        The series-to-``r0`` mapping.

    Raises:
        ValueError: If the frame has no series or ``r0`` column.
    """
    if isinstance(baseline, Mapping):
        return {str(key): float(value) for key, value in baseline.items()}
    missing: set[str] = {series_col, "r0"} - set(baseline.columns)
    if missing:
        raise ValueError(f"missing baseline columns: {sorted(missing)}")
    return {
        str(row[series_col]): float(row["r0"])
        for _, row in baseline.iterrows()
        if pd.notna(row["r0"])
    }
