"""Tests for forecast monitoring: R_k windows, alerts, faults and promotion."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pandas as pd
import pytest

from fabric_forecast.monitoring import (
    AlertPolicy,
    PromotionPolicy,
    aggregate_r_k,
    attach_lag7_baseline,
    bootstrap_promotion_guard,
    build_monitoring_table,
    calibration_r0,
    data_quality_alert,
    diebold_mariano,
    evaluate_windows,
    promotion_decision,
    relative_error,
    retrain_decision,
    window_loss_series,
    window_mean_absolute_error,
    window_relative_error,
)


def hourly_frame(
    values: dict[str, list[float]],
    *,
    start: str = "2026-08-01",
    predicted_offset: float = 1.0,
    baseline_offset: float = 2.0,
    level: str = "hour",
) -> pd.DataFrame:
    """Build hourly supervision rows for one or more series.

    Args:
        values: Series name to observed values.
        start: First UTC hour.
        predicted_offset: Constant added to the observation for the prediction.
        baseline_offset: Constant added to the observation for the lag-7 baseline.
        level: Level label for every row.

    Returns:
        Rows with ``series``, ``level``, ``ds``, ``y``, ``y_hat`` and ``y_lag7``.
    """
    origin: pd.Timestamp = pd.Timestamp(start, tz="UTC")
    frames: list[pd.DataFrame] = []
    for series, observed in values.items():
        index: pd.DatetimeIndex = pd.date_range(origin, periods=len(observed), freq="h")
        frames.append(
            pd.DataFrame(
                {
                    "series": series,
                    "level": level,
                    "ds": index,
                    "y": [float(value) for value in observed],
                    "y_hat": [float(value) + predicted_offset for value in observed],
                    "y_lag7": [float(value) + baseline_offset for value in observed],
                }
            )
        )
    return pd.concat(frames, ignore_index=True)


def test_relative_error_is_the_model_over_the_lag7() -> None:
    """R_k divides the absolute model error by the absolute lag-7 error."""
    actual: pd.Series = pd.Series([10.0, 20.0, 30.0])
    predicted: pd.Series = pd.Series([9.0, 19.0, 29.0])
    baseline: pd.Series = pd.Series([8.0, 18.0, 28.0])
    assert relative_error(actual, predicted, baseline) == pytest.approx(0.5)


def test_relative_error_rejects_empty_or_mismatched_series() -> None:
    """Empty windows and mismatched lengths are invalid."""
    with pytest.raises(ValueError):
        relative_error(
            pd.Series([], dtype=float),
            pd.Series([], dtype=float),
            pd.Series([], dtype=float),
        )
    with pytest.raises(ValueError):
        relative_error(pd.Series([1.0]), pd.Series([1.0, 2.0]), pd.Series([1.0]))


def test_relative_error_handles_a_zero_baseline() -> None:
    """A zero lag-7 error with a non-zero model error is infinite."""
    assert relative_error(pd.Series([1.0]), pd.Series([2.0]), pd.Series([1.0])) == float("inf")
    assert relative_error(pd.Series([1.0]), pd.Series([1.0]), pd.Series([1.0])) == pytest.approx(
        1.0
    )


def test_attach_lag7_baseline_uses_the_same_hour_one_week_earlier() -> None:
    """The baseline of an hour is the observed value 168 hours earlier."""
    observed: pd.DataFrame = hourly_frame({"yellow": [float(hour) for hour in range(200)]})
    observed = observed.drop(columns=["y_hat", "y_lag7"])
    with_baseline: pd.DataFrame = attach_lag7_baseline(
        observed, series_col="series", time_col="ds", value_col="y"
    )
    target: pd.Series = with_baseline.loc[
        with_baseline["ds"] == pd.Timestamp("2026-08-08 02:00", tz="UTC")
    ]
    early: pd.Series = with_baseline.loc[
        with_baseline["ds"] == pd.Timestamp("2026-08-01 02:00", tz="UTC")
    ]
    assert target["y_lag7"].iloc[0] == pytest.approx(2.0)
    assert pd.isna(early["y_lag7"].iloc[0])


def test_window_relative_error_groups_per_series_and_window() -> None:
    """Each series and 24-hour window gets its own R_k; channels are never pooled."""
    rows: pd.DataFrame = hourly_frame(
        {
            "yellow": [10.0] * 24 + [20.0] * 24,
            "green": [10.0] * 24 + [10.0] * 24,
        },
        predicted_offset=1.0,
        baseline_offset=2.0,
    )
    windows: pd.DataFrame = window_relative_error(rows)
    yellow: pd.Series = windows.loc[windows["series"] == "yellow", "r_k"]
    green: pd.Series = windows.loc[windows["series"] == "green", "r_k"]
    assert len(windows) == 4
    assert yellow.to_numpy() == pytest.approx([0.5, 0.5])
    assert green.to_numpy() == pytest.approx([0.5, 0.5])
    assert windows["complete"].all()


def test_window_relative_error_marks_an_incomplete_window() -> None:
    """A window with missing hours is incomplete and has no R_k."""
    rows: pd.DataFrame = hourly_frame({"yellow": [10.0] * 20})
    windows: pd.DataFrame = window_relative_error(rows)
    assert len(windows) == 1
    assert not bool(windows["complete"].iloc[0])
    assert pd.isna(windows["r_k"].iloc[0])


def test_window_relative_error_rejects_a_duplicated_hour() -> None:
    """Two rows for the same hour make the window over-full and are rejected."""
    rows: pd.DataFrame = hourly_frame({"yellow": [1.0] * 24})
    rows = pd.concat([rows, rows.iloc[[0]]], ignore_index=True)
    with pytest.raises(ValueError):
        window_relative_error(rows, window_hours=24)


def test_calibration_r0_is_the_median_of_complete_val_windows() -> None:
    """r0 is the median R_k of the out-of-sample windows, ignoring incomplete ones."""
    windows: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow"] * 4,
            "level": ["hour"] * 4,
            "window_start": pd.date_range("2026-06-01", periods=4, freq="D", tz="UTC"),
            "r_k": [1.0, 0.8, 1.2, float("nan")],
            "complete": [True, True, True, False],
        }
    )
    baseline: pd.DataFrame = calibration_r0(windows)
    assert baseline.loc[0, "series"] == "yellow"
    assert baseline.loc[0, "r0"] == pytest.approx(1.0)
    assert int(baseline.loc[0, "calibration_windows"]) == 3


def test_alert_uses_the_calibrated_r0_not_the_first_window() -> None:
    """The threshold uses the val calibration, not the first monitored window."""
    rows: pd.DataFrame = hourly_frame({"yellow": [10.0] * 96})
    windows: pd.DataFrame = window_relative_error(rows)
    windows.loc[windows.index[0], "r_k"] = 5.0
    windows.loc[windows.index[1:], "r_k"] = 1.5
    evaluated: pd.DataFrame = evaluate_windows(
        windows,
        pd.DataFrame({"series": ["yellow"], "r0": [1.0]}),
        AlertPolicy(delta=0.20, consecutive=3),
    )
    assert bool(evaluated["alert"].iloc[-1])


def test_retrain_decision_clears_when_latest_window_is_clean() -> None:
    """A historical alert streak does not keep retraining requested after a clean window."""
    windows: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow"] * 5,
            "level": ["hour"] * 5,
            "window_start": pd.date_range("2026-08-01", periods=5, freq="D", tz="UTC"),
            "r_k": [2.5, 2.5, 2.5, 1.0, 1.0],
            "complete": [True] * 5,
        }
    )
    evaluated: pd.DataFrame = evaluate_windows(
        windows, pd.DataFrame({"series": ["yellow"], "r0": [1.0]}), AlertPolicy()
    )
    assert bool(evaluated["alert"].iloc[2]) is True
    decision: dict[str, object] = retrain_decision(evaluated)
    assert decision["requested"] is False
    assert decision["series"] == []


def test_transient_dip_does_not_trigger_retraining() -> None:
    """One bad window is an alert candidate but never a retraining trigger."""
    windows: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow"] * 4,
            "level": ["hour"] * 4,
            "window_start": pd.date_range("2026-08-01", periods=4, freq="D", tz="UTC"),
            "r_k": [1.0, 2.5, 1.1, 1.0],
            "complete": [True] * 4,
        }
    )
    evaluated: pd.DataFrame = evaluate_windows(
        windows, pd.DataFrame({"series": ["yellow"], "r0": [1.0]}), AlertPolicy()
    )
    decision: dict[str, object] = retrain_decision(evaluated)
    assert decision["requested"] is False
    assert decision["series"] == []


def test_sustained_shift_triggers_after_three_windows() -> None:
    """Three consecutive breached windows request retraining with their context."""
    windows: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow"] * 4,
            "level": ["hour"] * 4,
            "window_start": pd.date_range("2026-08-01", periods=4, freq="D", tz="UTC"),
            "r_k": [1.0, 2.5, 2.5, 2.5],
            "complete": [True] * 4,
        }
    )
    evaluated: pd.DataFrame = evaluate_windows(
        windows, pd.DataFrame({"series": ["yellow"], "r0": [1.0]}), AlertPolicy()
    )
    decision: dict[str, object] = retrain_decision(evaluated)
    assert decision["requested"] is True
    assert decision["series"] == ["yellow"]
    assert evaluated["alert"].iloc[-1]


def test_calendar_one_off_does_not_trigger_retraining() -> None:
    """A single calendar deviation with normal neighbours stays quiet."""
    windows: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow"] * 5,
            "level": ["hour"] * 5,
            "window_start": pd.date_range("2026-08-01", periods=5, freq="D", tz="UTC"),
            "r_k": [1.05, 1.6, 1.05, 1.02, 1.03],
            "complete": [True] * 5,
        }
    )
    evaluated: pd.DataFrame = evaluate_windows(
        windows, pd.DataFrame({"series": ["yellow"], "r0": [1.0]}), AlertPolicy()
    )
    assert retrain_decision(evaluated)["requested"] is False


def test_pipeline_outage_does_not_false_alarm() -> None:
    """Incomplete windows break the streak and raise a completeness signal instead."""
    rows: pd.DataFrame = hourly_frame({"yellow": [10.0] * 24 + [10.0] * 20})
    windows: pd.DataFrame = window_relative_error(rows)
    evaluated: pd.DataFrame = evaluate_windows(
        windows,
        pd.DataFrame({"series": ["yellow"], "r0": [1.0]}),
        AlertPolicy(delta=0.20, consecutive=1),
    )
    incomplete: pd.Series = evaluated.loc[~evaluated["complete"]]
    assert len(incomplete) == 1
    assert not bool(incomplete["alert"].iloc[0])
    assert bool(incomplete["dq_alert"].iloc[0])
    assert incomplete["dq_reason"].iloc[0] == "incomplete-window"
    assert retrain_decision(evaluated)["requested"] is False


def test_partial_trailing_window_preserves_breach_streak_and_retrain_trigger() -> None:
    """A trailing incomplete window is a data-quality signal, not a streak reset."""
    windows: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow"] * 4,
            "level": ["hour"] * 4,
            "window_start": pd.date_range("2026-08-01", periods=4, freq="D", tz="UTC"),
            "r_k": [2.5, 2.5, 2.5, float("nan")],
            "complete": [True, True, True, False],
        }
    )
    evaluated: pd.DataFrame = evaluate_windows(
        windows, pd.DataFrame({"series": ["yellow"], "r0": [1.0]}), AlertPolicy()
    )
    trailing: pd.Series = evaluated.loc[~evaluated["complete"]].iloc[0]
    assert bool(trailing["dq_alert"]) is True
    assert trailing["dq_reason"] == "incomplete-window"
    assert int(trailing["consecutive_breaches"]) == 3
    assert bool(trailing["alert"]) is True
    decision: dict[str, object] = retrain_decision(evaluated)
    assert decision["requested"] is True
    assert decision["series"] == ["yellow"]
    assert decision["windows"] == [pd.Timestamp("2026-08-03", tz="UTC").isoformat()]


def test_partial_trailing_window_keeps_trigger_clear_after_clean_window() -> None:
    """A clean latest completed window clears the trigger even with a partial tail."""
    windows: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow"] * 5,
            "level": ["hour"] * 5,
            "window_start": pd.date_range("2026-08-01", periods=5, freq="D", tz="UTC"),
            "r_k": [2.5, 2.5, 2.5, 1.0, float("nan")],
            "complete": [True, True, True, True, False],
        }
    )
    evaluated: pd.DataFrame = evaluate_windows(
        windows, pd.DataFrame({"series": ["yellow"], "r0": [1.0]}), AlertPolicy()
    )
    trailing: pd.Series = evaluated.loc[~evaluated["complete"]].iloc[0]
    assert bool(trailing["dq_alert"]) is True
    assert trailing["dq_reason"] == "incomplete-window"
    assert int(trailing["consecutive_breaches"]) == 0
    assert bool(trailing["alert"]) is False
    decision: dict[str, object] = retrain_decision(evaluated)
    assert decision["requested"] is False
    assert decision["series"] == []
    assert decision["windows"] == []


def test_incomplete_window_between_completed_windows_does_not_break_streak() -> None:
    """Breach streaks count consecutive completed breached windows only."""
    windows: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow"] * 4,
            "level": ["hour"] * 4,
            "window_start": pd.date_range("2026-08-01", periods=4, freq="D", tz="UTC"),
            "r_k": [2.5, 2.5, float("nan"), 2.5],
            "complete": [True, True, False, True],
        }
    )
    evaluated: pd.DataFrame = evaluate_windows(
        windows, pd.DataFrame({"series": ["yellow"], "r0": [1.0]}), AlertPolicy()
    )
    assert int(evaluated["consecutive_breaches"].iloc[-1]) == 3
    assert bool(evaluated["alert"].iloc[-1]) is True
    assert retrain_decision(evaluated)["requested"] is True


def test_data_quality_alert_is_separate_from_the_model_alert() -> None:
    """A high invalid-rate raises data quality without retraining the model."""
    assert data_quality_alert(0.20) is True
    assert data_quality_alert(0.01) is False
    assert data_quality_alert(0.01, threshold=0.01) is False


def test_normal_windows_stay_quiet() -> None:
    """A month of normal windows below the threshold raises no alert."""
    windows: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow"] * 31,
            "level": ["hour"] * 31,
            "window_start": pd.date_range("2026-08-01", periods=31, freq="D", tz="UTC"),
            "r_k": [1.05] * 31,
            "complete": [True] * 31,
        }
    )
    evaluated: pd.DataFrame = evaluate_windows(
        windows, pd.DataFrame({"series": ["yellow"], "r0": [1.0]}), AlertPolicy()
    )
    assert not bool(evaluated["alert"].any())


def test_build_monitoring_table_has_the_gold_schema() -> None:
    """The persisted frame carries the documented gold_monitoring columns."""
    windows: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow"],
            "level": ["hour"],
            "window_start": pd.date_range("2026-08-01", periods=1, freq="D", tz="UTC"),
            "r_k": [1.1],
            "complete": [True],
        }
    )
    evaluated: pd.DataFrame = evaluate_windows(
        windows, pd.DataFrame({"series": ["yellow"], "r0": [1.0]}), AlertPolicy()
    )
    table: pd.DataFrame = build_monitoring_table(
        evaluated, model_uri="models:/demand/Production", run_id="run-1"
    )
    assert set(table.columns) == {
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
    }


def test_window_loss_series_averages_channels_per_window() -> None:
    """The Diebold-Mariano loss series averages channels, never sums them."""
    rows: pd.DataFrame = hourly_frame(
        {
            "yellow": [10.0] * 24,
            "green": [100.0] * 24,
        },
        predicted_offset=1.0,
        baseline_offset=2.0,
    )
    losses: pd.DataFrame = window_mean_absolute_error(rows)
    assert losses["mae"].to_numpy() == pytest.approx([1.0, 1.0])
    series: pd.Series = window_loss_series(losses)
    assert series.to_numpy() == pytest.approx([1.0])


def test_aggregate_r_k_averages_the_channel_medians() -> None:
    """The holdout summary averages channel medians, never sums them."""
    windows: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow", "yellow", "green", "green"],
            "level": ["hour"] * 4,
            "window_start": list(pd.date_range("2026-08-01", periods=2, freq="D", tz="UTC")) * 2,
            "r_k": [0.5, 0.5, 0.25, 0.25],
            "complete": [True] * 4,
        }
    )
    assert aggregate_r_k(windows) == pytest.approx(0.375)


def test_diebold_mariano_is_small_when_the_challenger_always_wins() -> None:
    """A consistent paired advantage yields a significant p-value; a tie yields one."""
    challenger: list[float] = [1.0, 1.2, 0.8, 1.1, 0.9, 1.0, 1.1, 0.9, 1.2, 0.8]
    champion: list[float] = [2.0, 2.4, 1.7, 2.3, 1.8, 2.1, 2.2, 1.9, 2.4, 1.8]
    assert diebold_mariano(challenger, champion) < 0.05
    assert diebold_mariano(champion, champion) == pytest.approx(1.0)


def test_diebold_mariano_zero_variance_strict_improvement_is_significant() -> None:
    """An identical improvement in every window is a deterministic improvement."""
    assert diebold_mariano([0.5, 0.5, 0.5], [1.0, 1.0, 1.0]) == 0.0
    assert diebold_mariano([1.0, 1.0, 1.0], [1.0, 1.0, 1.0]) == 1.0
    assert diebold_mariano([1.0, 1.0, 1.0], [0.5, 0.5, 0.5]) == 1.0
    assert diebold_mariano([0.5], [1.0]) == 1.0


def test_zero_variance_challenger_promotes_unless_other_gates_block() -> None:
    """A deterministic improvement promotes when margin/cooldown/holdout pass."""
    now: datetime = datetime(2026, 9, 1, tzinfo=UTC)
    policy: PromotionPolicy = PromotionPolicy(delta=0.20, dm_alpha=0.05, min_days=7)
    pvalue: float = diebold_mariano([0.5, 0.5, 0.5], [1.0, 1.0, 1.0])
    assert (
        promotion_decision(0.70, 1.00, policy=policy, dm_pvalue=pvalue, now=now).action == "promote"
    )
    assert (
        promotion_decision(0.90, 1.00, policy=policy, dm_pvalue=pvalue, now=now).reason == "margin"
    )
    assert (
        promotion_decision(
            0.70,
            1.00,
            policy=policy,
            dm_pvalue=pvalue,
            now=now,
            last_promoted_at=now - timedelta(days=1),
        ).reason
        == "rate-limit"
    )
    assert (
        promotion_decision(
            0.70,
            1.00,
            policy=policy,
            dm_pvalue=pvalue,
            now=now,
            holdout_available=False,
        ).reason
        == "holdout-unavailable"
    )


def test_bootstrap_promotion_requires_no_existing_production_model() -> None:
    """A lost summary promotes only when the registry has no Production model."""
    promote: Any = bootstrap_promotion_guard(
        smoke=False, serving_uri="", holdout_available=True, production_exists=False
    )
    assert promote is not None
    assert promote.action == "promote"
    assert promote.reason == "bootstrap"
    retain: Any = bootstrap_promotion_guard(
        smoke=False, serving_uri="", holdout_available=True, production_exists=True
    )
    assert retain is not None
    assert retain.action == "retain"
    assert retain.reason == "production-without-summary"
    assert (
        bootstrap_promotion_guard(
            smoke=False,
            serving_uri="models:/demand/Production",
            holdout_available=True,
            production_exists=True,
        )
        is None
    )
    assert (
        bootstrap_promotion_guard(
            smoke=True, serving_uri="", holdout_available=True, production_exists=False
        )
        is None
    )
    assert (
        bootstrap_promotion_guard(
            smoke=False, serving_uri="", holdout_available=False, production_exists=False
        )
        is None
    )


def test_promotion_requires_the_margin() -> None:
    """A challenger promotes only when it beats the champion by the margin."""
    now: datetime = datetime(2026, 9, 1, tzinfo=UTC)
    policy: Any = PromotionPolicy(delta=0.20, dm_alpha=0.05, min_days=7)
    promoted: Any = promotion_decision(0.70, 1.00, policy=policy, dm_pvalue=0.01, now=now)
    retained: Any = promotion_decision(0.85, 1.00, policy=policy, dm_pvalue=0.01, now=now)
    assert promoted.action == "promote"
    assert promoted.reason == "promoted"
    assert retained.action == "retain"
    assert retained.reason == "margin"


def test_promotion_requires_significance_and_ties_retain() -> None:
    """An insignificant or unavailable Diebold-Mariano result retains the champion."""
    now: datetime = datetime(2026, 9, 1, tzinfo=UTC)
    policy: Any = PromotionPolicy()
    assert promotion_decision(0.70, 1.00, policy=policy, dm_pvalue=0.40, now=now).reason == (
        "insignificant"
    )
    assert promotion_decision(0.70, 1.00, policy=policy, dm_pvalue=None, now=now).reason == (
        "dm-unavailable"
    )


def test_promotion_is_rate_limited_to_one_per_week() -> None:
    """A promotion inside the cooldown window is retained with its reason."""
    now: datetime = datetime(2026, 9, 1, tzinfo=UTC)
    policy: Any = PromotionPolicy(min_days=7)
    decision: Any = promotion_decision(
        0.70,
        1.00,
        policy=policy,
        dm_pvalue=0.01,
        now=now,
        last_promoted_at=now - timedelta(days=3),
    )
    assert decision.action == "retain"
    assert decision.reason == "rate-limit"


def test_smoke_and_missing_holdout_never_promote() -> None:
    """Smoke runs and runs without an unseen holdout keep the champion."""
    now: datetime = datetime(2026, 9, 1, tzinfo=UTC)
    assert promotion_decision(0.1, 1.0, smoke=True, now=now).reason == "smoke"
    assert (
        promotion_decision(0.1, 1.0, holdout_available=False, now=now).reason
        == "holdout-unavailable"
    )
    assert promotion_decision(0.1, None, now=now).reason == "champion-unavailable"
