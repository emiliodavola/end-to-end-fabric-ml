"""Tests for the documented interval calibration gates and promotion guard."""

from __future__ import annotations

from typing import Any

import pandas as pd

from fabric_forecast.monitoring import PromotionDecision
from fabric_forecast.train import evaluate_interval_gates, promotion_with_interval_gates


def _passing_report() -> pd.DataFrame:
    """Build a report that passes every documented gate.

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
                    "n": 100,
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


def test_interval_gates_pass_for_a_balanced_report() -> None:
    """All documented gates pass on a balanced report."""
    result: dict[str, Any] = evaluate_interval_gates(_passing_report())
    assert result["passed"] is True
    assert result["failing"] == []
    assert all(result["gates"].values())
    assert result["thresholds"]["min_distinct_widths"] == 10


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
