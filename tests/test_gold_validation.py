"""Behavioral tests for the window-driven Validate_Gold workflow."""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from fabric_forecast import gold_validate


def _write_configs(
    tmp_path: Path,
    *,
    gold: dict[str, Any],
    window: dict[str, Any],
) -> tuple[Path, Path]:
    """Write gold.json and window.json fixtures into a temporary directory.

    Args:
        tmp_path: Temporary directory fixture.
        gold: Gold configuration mapping to serialise.
        window: Window configuration mapping to serialise.

    Returns:
        The ``(gold_path, window_path)`` paths.
    """
    gold_path: Path = tmp_path / "gold.json"
    window_path: Path = tmp_path / "window.json"
    gold_path.write_text(json.dumps(gold), encoding="utf-8")
    window_path.write_text(json.dumps(window), encoding="utf-8")
    return gold_path, window_path


def _record_check(
    calls: dict[str, list[tuple[Any, ...]]],
    name: str,
    payload: dict[str, Any],
    args: tuple[Any, ...],
) -> dict[str, Any]:
    """Record a fake validation-check call and return its payload.

    Args:
        calls: Mapping from check name to recorded argument tuples.
        name: Check name key.
        payload: Payload returned to the validator.
        args: Positional arguments received by the check.

    Returns:
        The supplied payload.
    """
    calls.setdefault(name, []).append(args)
    return payload


def _record_months(
    calls: dict[str, list[tuple[Any, ...]]],
    name: str,
    months: set[str],
    args: tuple[Any, ...],
) -> set[str]:
    """Record a fake coverage-query call and return its month set.

    Args:
        calls: Mapping from check name to recorded argument tuples.
        name: Check name key.
        months: Months returned to the validator.
        args: Positional arguments received by the query.

    Returns:
        The supplied month set.
    """
    calls.setdefault(name, []).append(args)
    return months


def _raise_unexpected(*args: Any) -> Any:
    """Fail a test when a function that must not run is called.

    Args:
        *args: Ignored call arguments.

    Returns:
        Never returns; the function always raises.

    Raises:
        AssertionError: Always, to flag an unexpected call.
    """
    raise AssertionError(f"unexpected call: {args!r}")


def _install_fake_checks(
    monkeypatch: pytest.MonkeyPatch,
    calls: dict[str, list[tuple[Any, ...]]],
    *,
    expected_months: list[str],
    daily_ok: bool = True,
) -> None:
    """Patch Validate_Gold's Spark checks and record their calls.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        calls: Mapping from check name to recorded argument tuples.
        expected_months: Months returned by both coverage queries.
        daily_ok: Whether the fake daily check reports success.
    """
    expected_set: set[str] = set(expected_months)
    monkeypatch.setattr(
        gold_validate,
        "compare_dimension",
        lambda *args: _record_check(calls, "dimension", {"ok": True, "rows": 1}, args),
    )
    monkeypatch.setattr(
        gold_validate,
        "check_hourly",
        lambda *args: _record_check(calls, "hourly", {"ok": True}, args),
    )
    monkeypatch.setattr(
        gold_validate,
        "check_daily",
        lambda *args: _record_check(calls, "daily", {"ok": daily_ok}, args),
    )
    monkeypatch.setattr(
        gold_validate,
        "check_dst",
        lambda *args: _record_check(calls, "dst", {"ok": True}, args),
    )
    monkeypatch.setattr(
        gold_validate,
        "check_features",
        lambda *args: _record_check(calls, "features", {"ok": True}, args),
    )
    monkeypatch.setattr(
        gold_validate,
        "silver_coverage_months",
        lambda *args: _record_months(calls, "silver_months", expected_set, args),
    )
    monkeypatch.setattr(
        gold_validate,
        "gold_coverage_months",
        lambda *args: _record_months(calls, "gold_months", expected_set, args),
    )


def test_resolve_validation_config_uses_window_months() -> None:
    """Window bounds override legacy gold.json months and reject a reversed range."""
    resolved: dict[str, Any] = gold_validate.resolve_validation_config(
        {
            "services": ["yellow"],
            "start_month": "2019-02",
            "end_month": "2026-07",
        },
        {"start_month": "2024-01", "end_month": "2024-03"},
    )
    assert resolved == {
        "services": ["yellow"],
        "horizon_hours": 168,
        "d_max_hours": 2,
        "start_month": "2024-01",
        "end_month": "2024-03",
    }
    with pytest.raises(ValueError):
        gold_validate.resolve_validation_config(
            {},
            {"start_month": "2024-03", "end_month": "2024-01"},
        )


def test_resolve_validation_config_legacy_fallback_warns_without_window() -> None:
    """Absent window config falls back to default months only with a warning."""
    with pytest.warns(RuntimeWarning, match="window.json"):
        defaults: dict[str, Any] = gold_validate.resolve_validation_config({})
    assert (defaults["start_month"], defaults["end_month"]) == (
        gold_validate.DEFAULT_VALIDATION_START_MONTH,
        gold_validate.DEFAULT_VALIDATION_END_MONTH,
    )
    legacy: dict[str, Any] = gold_validate.resolve_validation_config(
        {"start_month": "2024-01", "end_month": "2024-02"}
    )
    assert (legacy["start_month"], legacy["end_month"]) == ("2024-01", "2024-02")


def test_validate_gold_uses_window_and_effective_replay_month(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The effective replay month drives sample month, coverage and daily reconciliation.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
    gold_path: Path
    window_path: Path
    gold_path, window_path = _write_configs(
        tmp_path,
        gold={"services": ["yellow"]},
        window={"start_month": "2026-06", "end_month": "2026-07"},
    )
    result_dir: Path = tmp_path / "_validation"
    result_dir.mkdir()
    calls: dict[str, list[tuple[Any, ...]]] = {}
    expected_months: list[str] = ["2026-06", "2026-07", "2026-08"]
    monkeypatch.setattr(gold_validate, "latest_silver_month", lambda *args: "2026-08")
    _install_fake_checks(monkeypatch, calls, expected_months=expected_months)
    spark: Any = SimpleNamespace(catalog=SimpleNamespace(tableExists=lambda name: True))
    result: dict[str, Any] = gold_validate.run_gold_validation(
        spark,
        config_path=str(gold_path),
        window_path=str(window_path),
        silver_table="ws.lh.dbo.silver_trips",
        reference_dir=str(tmp_path / "reference"),
        result_dir=str(result_dir),
    )
    assert result["status"] == "passed"
    hourly_args: tuple[Any, ...] = calls["hourly"][0]
    assert hourly_args[3:] == (
        "2026-08",
        datetime(2026, 6, 1, 0),
        datetime(2026, 8, 31, 23),
        "2026-06",
        "2026-08",
    )
    daily_args: tuple[Any, ...] = calls["daily"][0]
    assert daily_args[1] == "2026-08"
    assert result["coverage"]["expected_months"] == expected_months
    assert result["coverage"]["ok"] is True


def test_validate_gold_without_replay_uses_configured_window_end(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without a replay month the configured window end stays the sample month.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
    gold_path: Path
    window_path: Path
    gold_path, window_path = _write_configs(
        tmp_path,
        gold={"services": ["yellow"]},
        window={"start_month": "2026-06", "end_month": "2026-07"},
    )
    result_dir: Path = tmp_path / "_validation"
    result_dir.mkdir()
    calls: dict[str, list[tuple[Any, ...]]] = {}
    expected_months: list[str] = ["2026-06", "2026-07"]
    monkeypatch.setattr(gold_validate, "latest_silver_month", lambda *args: "2026-07")
    _install_fake_checks(monkeypatch, calls, expected_months=expected_months)
    spark: Any = SimpleNamespace(catalog=SimpleNamespace(tableExists=lambda name: True))
    result: dict[str, Any] = gold_validate.run_gold_validation(
        spark,
        config_path=str(gold_path),
        window_path=str(window_path),
        silver_table="ws.lh.dbo.silver_trips",
        reference_dir=str(tmp_path / "reference"),
        result_dir=str(result_dir),
    )
    assert result["status"] == "passed"
    assert calls["hourly"][0][3] == "2026-07"
    assert calls["daily"][0][1] is None
    assert result["coverage"]["expected_months"] == expected_months


def test_validate_gold_fails_when_replay_month_daily_reconciliation_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failing replay-month daily check fails the persisted validation result.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
    gold_path: Path
    window_path: Path
    gold_path, window_path = _write_configs(
        tmp_path,
        gold={"services": ["yellow"]},
        window={"start_month": "2026-06", "end_month": "2026-07"},
    )
    result_dir: Path = tmp_path / "_validation"
    result_dir.mkdir()
    calls: dict[str, list[tuple[Any, ...]]] = {}
    expected_months: list[str] = ["2026-06", "2026-07", "2026-08"]
    monkeypatch.setattr(gold_validate, "latest_silver_month", lambda *args: "2026-08")
    _install_fake_checks(monkeypatch, calls, expected_months=expected_months, daily_ok=False)
    spark: Any = SimpleNamespace(catalog=SimpleNamespace(tableExists=lambda name: True))
    with pytest.raises(RuntimeError, match="gold validation failed"):
        gold_validate.run_gold_validation(
            spark,
            config_path=str(gold_path),
            window_path=str(window_path),
            silver_table="ws.lh.dbo.silver_trips",
            reference_dir=str(tmp_path / "reference"),
            result_dir=str(result_dir),
        )
    written: dict[str, Any] = json.loads(
        (result_dir / "gold_validation.json").read_text(encoding="utf-8")
    )
    assert written["status"] == "failed"
    assert written["checks"]["daily"] is False
    assert calls["daily"][0][1] == "2026-08"


def test_validate_gold_requires_window_json(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A missing window.json fails fast before any Spark check runs.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
    gold_path: Path = tmp_path / "gold.json"
    gold_path.write_text(json.dumps({"services": ["yellow"]}), encoding="utf-8")
    result_dir: Path = tmp_path / "_validation"
    result_dir.mkdir()
    monkeypatch.setattr(gold_validate, "latest_silver_month", _raise_unexpected)
    with pytest.raises(FileNotFoundError, match=r"upload conf/window\.json"):
        gold_validate.run_gold_validation(
            SimpleNamespace(),
            config_path=str(gold_path),
            window_path=str(tmp_path / "window.json"),
            silver_table="ws.lh.dbo.silver_trips",
            reference_dir=str(tmp_path / "reference"),
            result_dir=str(result_dir),
        )
