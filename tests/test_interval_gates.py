"""Tests for the documented interval calibration gates and promotion guard."""

from __future__ import annotations

from typing import Any

import pandas as pd

from fabric_forecast.monitoring import PromotionDecision
from fabric_forecast.train import evaluate_interval_gates, promotion_with_interval_gates


def _passing_report(*, n: int = 100) -> pd.DataFrame:
    """Build a report that passes every documented gate.

    Args:
        n: Observation count assigned to every report bucket.

    Returns:
        Result of ``_passing_report``.
    """
    rows: list[dict[str, Any]] = []
    for series in ("yellow", "green"):
        for index in range(10):
            rows.append(
                {
                    "series": series,
                    "level": "hour",
                    "h": index,
                    "hour_of_day": index,
                    "weekday_iso": 1,
                    "n": n,
                    "width_85": float(index + 1),
                    "width_90": float(index + 2),
                    "coverage_85": 0.85,
                    "coverage_90": 0.90,
                    "pinball_85": 10.0,
                    "pinball_90": 12.0,
                    "pinball_legacy_85": 11.0,
                    "pinball_legacy_90": 13.0,
                    "backoff": False,
                }
            )
    return pd.DataFrame(rows)


def _report_with_week_widths(week_widths: list[float]) -> pd.DataFrame:
    """Add week-level rows with the given widths to the passing report.

    Args:
        week_widths: Distinct or repeated ``width_85`` values for the week rows.

    Returns:
        Report with the original hour rows plus four week rows per series.
    """
    base: pd.DataFrame = _passing_report()
    week_rows: list[dict[str, Any]] = []
    for series in ("yellow", "green"):
        for index, width in enumerate(week_widths):
            week_rows.append(
                {
                    "series": series,
                    "level": "week",
                    "h": index,
                    "hour_of_day": index,
                    "weekday_iso": 1,
                    "n": 100,
                    "width_85": float(width),
                    "width_90": float(width + 1.0),
                    "coverage_85": 0.85,
                    "coverage_90": 0.90,
                    "pinball_85": 10.0,
                    "pinball_90": 12.0,
                    "pinball_legacy_85": 11.0,
                    "pinball_legacy_90": 13.0,
                    "backoff": False,
                }
            )
    return pd.concat([base, pd.DataFrame(week_rows)], ignore_index=True)


def test_interval_gates_pass_for_a_balanced_report() -> None:
    """All documented gates pass on a balanced report."""
    result: dict[str, Any] = evaluate_interval_gates(_passing_report())
    assert result["passed"] is True
    assert result["failing"] == []
    assert all(result["gates"].values())
    assert result["thresholds"]["min_distinct_widths"] == 10


def test_bucket_gates_evaluate_achievable_holdout_buckets() -> None:
    """Buckets at the holdout-sized n are evaluated and counted."""
    report: pd.DataFrame = _passing_report(n=21)
    result: dict[str, Any] = evaluate_interval_gates(report)
    assert result["passed"] is True
    assert result["failing"] == []
    assert result["gates"]["bucket_coverage_85_floor"] is True
    assert result["gates"]["bucket_coverage_90_floor"] is True
    assert result["thresholds"]["min_bucket_n"] == 21
    assert result["buckets_evaluated"] == len(report) == 20


def test_bucket_gate_fails_at_achievable_holdout_bucket_size() -> None:
    """A below-floor bucket at the achievable holdout size fails its gate."""
    report_85: pd.DataFrame = _passing_report(n=21)
    report_85.loc[0, "coverage_85"] = 0.70
    result_85: dict[str, Any] = evaluate_interval_gates(report_85)
    assert result_85["passed"] is False
    assert result_85["gates"]["bucket_coverage_85_floor"] is False
    assert "bucket_coverage_85_floor" in result_85["failing"]
    assert result_85["buckets_evaluated"] == len(report_85)

    report_90: pd.DataFrame = _passing_report(n=21)
    report_90.loc[0, "coverage_90"] = 0.70
    result_90: dict[str, Any] = evaluate_interval_gates(report_90)
    assert result_90["passed"] is False
    assert result_90["gates"]["bucket_coverage_90_floor"] is False
    assert "bucket_coverage_90_floor" in result_90["failing"]
    assert result_90["buckets_evaluated"] == len(report_90)


def test_bucket_gates_preserve_large_bucket_floor_and_explicit_threshold() -> None:
    """Large buckets keep the 60 floor; an explicit min_bucket_n still filters."""
    large: pd.DataFrame = _passing_report()
    large.loc[0, "coverage_85"] = 0.70
    large.loc[0, "n"] = 59
    large_result: dict[str, Any] = evaluate_interval_gates(large)
    assert large_result["passed"] is True
    assert large_result["thresholds"]["min_bucket_n"] == 60
    assert large_result["buckets_evaluated"] == len(large) - 1

    explicit: dict[str, Any] = evaluate_interval_gates(_passing_report(n=21), min_bucket_n=15)
    assert explicit["thresholds"]["min_bucket_n"] == 15
    assert explicit["buckets_evaluated"] == 20


def test_interval_gates_each_failure_is_reported() -> None:
    """Every gate fails independently and names itself in ``failing``."""
    cases: list[tuple[str, pd.DataFrame]] = []
    over_cover: pd.DataFrame = _passing_report()
    over_cover["coverage_85"] = 0.95
    cases.append(("overall_coverage_85", over_cover))
    low_90: pd.DataFrame = _passing_report()
    low_90["coverage_90"] = 0.80
    cases.append(("overall_coverage_90", low_90))
    pinball: pd.DataFrame = _passing_report()
    pinball["pinball_85"] = 20.0
    cases.append(("pinball_85_le_legacy", pinball))
    backoff: pd.DataFrame = _passing_report()
    backoff.loc[0, "backoff"] = True
    cases.append(("no_backoff", backoff))
    bucket: pd.DataFrame = _passing_report()
    bucket.loc[0, "coverage_85"] = 0.70
    cases.append(("bucket_coverage_85_floor", bucket))
    bucket_90: pd.DataFrame = _passing_report()
    bucket_90.loc[0, "coverage_90"] = 0.70
    cases.append(("bucket_coverage_90_floor", bucket_90))
    flat: pd.DataFrame = _passing_report()
    flat["width_85"] = 5.0
    cases.append(("width_variation", flat))
    for gate_name, report in cases:
        result: dict[str, Any] = evaluate_interval_gates(report)
        assert result["passed"] is False, gate_name
        assert gate_name in result["failing"], result


def test_width_variation_is_level_aware_for_week() -> None:
    """Four distinct week widths meet the achievable week-level threshold."""
    report: pd.DataFrame = _report_with_week_widths([1.0, 2.0, 3.0, 4.0])
    result: dict[str, Any] = evaluate_interval_gates(report)
    assert result["passed"] is True
    assert result["failing"] == []
    assert result["gates"]["width_variation"] is True


def test_width_variation_still_fails_below_level_threshold() -> None:
    """Insufficient variation fails at week and hour levels."""
    week_report: pd.DataFrame = _report_with_week_widths([5.0, 5.0, 5.0, 5.0])
    week_result: dict[str, Any] = evaluate_interval_gates(week_report)
    assert week_result["passed"] is False
    assert week_result["gates"]["width_variation"] is False
    assert "width_variation" in week_result["failing"]

    hour_report: pd.DataFrame = _passing_report()
    for series in ("yellow", "green"):
        mask: pd.Series = (hour_report["series"] == series) & (hour_report["h"] == 9)
        hour_report.loc[mask, "width_85"] = 9.0
    hour_result: dict[str, Any] = evaluate_interval_gates(hour_report)
    assert hour_result["passed"] is False
    assert hour_result["gates"]["width_variation"] is False
    assert "width_variation" in hour_result["failing"]


def test_width_variation_preserves_default_threshold_without_h_column() -> None:
    """Reports without an ``h`` column keep the default distinct-width threshold."""
    report: pd.DataFrame = _passing_report().drop(columns=["h"])
    assert evaluate_interval_gates(report)["gates"]["width_variation"] is True
    flat: pd.DataFrame = report.copy()
    flat["width_85"] = 5.0
    result: dict[str, Any] = evaluate_interval_gates(flat)
    assert result["passed"] is False
    assert result["gates"]["width_variation"] is False


def test_promotion_refuses_a_failing_interval_gate() -> None:
    """A failing gate blocks promotion while preserving existing retain reasons."""
    report: pd.DataFrame = _passing_report()
    report["coverage_85"] = 0.95
    gates: dict[str, Any] = evaluate_interval_gates(report)
    promote: Any = PromotionDecision("promote", "promoted")
    blocked: PromotionDecision = promotion_with_interval_gates(promote, gates)
    assert blocked.action == "retain"
    assert blocked.reason == "interval-gates"
    assert promotion_with_interval_gates(promote, evaluate_interval_gates(_passing_report())) == (
        promote
    )
    assert promotion_with_interval_gates(promote, None) == promote
    margin: Any = PromotionDecision("retain", "margin")
    assert promotion_with_interval_gates(margin, gates) == margin
