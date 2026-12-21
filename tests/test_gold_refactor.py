"""Offline behavioral tests for the shared Fabric gold-layer modules."""

from __future__ import annotations

import ast
import json
import subprocess
import sys
from collections.abc import Callable
from datetime import datetime, timedelta
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest

from fabric_forecast import gold_build, gold_common, gold_features, gold_validate

ROOT: Path = Path(__file__).resolve().parents[1]
GOLD_CONFIG: Path = ROOT / "conf" / "gold.json"
WINDOW_CONFIG: Path = ROOT / "conf" / "window.json"


def _fail_build(*args: Any) -> dict[str, int]:
    """Raise a deterministic build failure for orchestration tests.

    Args:
        *args: Ignored builder arguments.

    Returns:
        Never returns; the function always raises.

    Raises:
        RuntimeError: Always, with a stable message.
    """
    raise RuntimeError("boom")


def _record_event(events: list[str], event: str, result: Any = None) -> Any:
    """Record an ordering event and return a value for monkeypatched builders.

    Args:
        events: Ordered event log.
        event: Event label.
        result: Value returned to the caller.

    Returns:
        The supplied value.
    """
    events.append(event)
    return result


def _record_args(calls: list[tuple[Any, ...]], args: tuple[Any, ...], result: Any) -> Any:
    """Record call arguments and return a value for monkeypatched functions.

    Args:
        calls: Recorded argument tuples.
        args: Arguments of the current call.
        result: Value returned to the caller.

    Returns:
        The supplied value.
    """
    calls.append(args)
    return result


def _patch_validation_checks(
    monkeypatch: pytest.MonkeyPatch,
    events: list[str],
    expected_set: set[str],
    *,
    daily_ok: bool,
) -> None:
    """Patch Validate_Gold's Spark checks to deterministic offline payloads.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        events: Ordered event log.
        expected_set: Months returned by both coverage queries.
        daily_ok: Whether the daily check reports success.
    """
    monkeypatch.setattr(
        gold_validate,
        "compare_dimension",
        lambda *args: _record_event(events, f"dim:{args[1]}", {"ok": True, "rows": 1}),
    )
    monkeypatch.setattr(
        gold_validate,
        "check_hourly",
        lambda *args: _record_event(events, "hourly", {"ok": True}),
    )
    monkeypatch.setattr(
        gold_validate,
        "check_daily",
        lambda *args: _record_event(events, "daily", {"ok": daily_ok}),
    )
    monkeypatch.setattr(
        gold_validate,
        "check_dst",
        lambda *args: _record_event(events, "dst", {"ok": True}),
    )
    monkeypatch.setattr(
        gold_validate,
        "check_features",
        lambda *args: _record_event(
            events,
            "features",
            {
                "ok": True,
                "expected_origins": 90,
                "missing_origins": 0,
            },
        ),
    )
    monkeypatch.setattr(
        gold_validate,
        "silver_coverage_months",
        lambda *args: _record_event(events, "silver_months", expected_set),
    )
    monkeypatch.setattr(
        gold_validate,
        "gold_coverage_months",
        lambda *args: _record_event(events, "gold_months", expected_set),
    )


def test_gold_modules_import_without_pyspark() -> None:
    """The shared gold modules import in an interpreter without PySpark."""
    script: str = (
        "import sys; "
        "import fabric_forecast.gold_common, fabric_forecast.gold_features, "
        "fabric_forecast.gold_build, fabric_forecast.gold_validate; "
        "assert 'pyspark' not in sys.modules"
    )
    result: subprocess.CompletedProcess[str] = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_gold_notebooks_have_no_local_definitions() -> None:
    """Both gold notebooks are minimal entrypoints with no def or class."""
    for relative in (
        "fabric/dataplatform/gold/Build_Gold.Notebook/notebook-content.py",
        "fabric/dataplatform/ops/Validate_Gold.Notebook/notebook-content.py",
    ):
        path: Path = ROOT / relative
        tree: ast.Module = ast.parse(path.read_text(encoding="utf-8"), filename=relative)
        definitions: list[ast.AST] = [
            node
            for node in ast.walk(tree)
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
        ]
        assert definitions == [], (relative, [type(node).__name__ for node in definitions])


def test_config_and_window_loaders_validate_presence_and_bounds(tmp_path: Path) -> None:
    """Missing files and incomplete window.json fail with stable messages.

    Args:
        tmp_path: Temporary directory fixture.
    """
    config_path: Path = tmp_path / "gold.json"
    window_path: Path = tmp_path / "window.json"
    with pytest.raises(FileNotFoundError) as config_error:
        gold_common.load_gold_config(str(config_path))
    assert str(config_error.value) == (
        f"missing {config_path}; upload conf/gold.json to lh_gold/Files/_config"
    )
    with pytest.raises(FileNotFoundError) as window_error:
        gold_common.load_ingestion_window(str(window_path))
    assert str(window_error.value) == (
        f"missing {window_path}; upload conf/window.json to lh_gold/Files/_config"
    )
    window_path.write_text(json.dumps({"start_month": "2026-07"}), encoding="utf-8")
    with pytest.raises(ValueError, match=r"window\.json requires start_month and end_month"):
        gold_common.load_ingestion_window(str(window_path))
    config_payload: dict[str, Any] = {"services": ["yellow"]}
    config_path.write_text(json.dumps(config_payload), encoding="utf-8")
    window_payload: dict[str, Any] = {
        "start_month": "2026-07",
        "end_month": "2026-07",
        "extra": "kept",
    }
    window_path.write_text(json.dumps(window_payload), encoding="utf-8")
    assert gold_common.load_gold_config(str(config_path)) == config_payload
    assert gold_common.load_ingestion_window(str(window_path)) == window_payload


@pytest.mark.parametrize(
    ("silver_latest", "expected"),
    [
        (None, "2026-07"),
        ("", "2026-07"),
        ("2026-07", "2026-07"),
        ("2026-08", "2026-08"),
        ("2026-06", "2026-07"),
    ],
)
def test_resolve_effective_end_month(silver_latest: Any, expected: str) -> None:
    """The effective end month only extends past the configured end.

    Args:
        silver_latest: Latest silver month value, or ``None``.
        expected: Expected effective end month.
    """
    assert gold_common.resolve_effective_end_month("2026-07", silver_latest) == expected


def test_expected_service_months_preserves_service_then_month_order() -> None:
    """Coverage expectations order each service by every inclusive month."""
    months: list[tuple[str, str]] = gold_build.expected_service_months(
        ["yellow", "fhvhv"], "2026-05", "2026-07"
    )
    assert months == [
        ("yellow", "2026-05"),
        ("yellow", "2026-06"),
        ("yellow", "2026-07"),
        ("fhvhv", "2026-05"),
        ("fhvhv", "2026-06"),
        ("fhvhv", "2026-07"),
    ]
    with pytest.raises(ValueError):
        gold_build.expected_service_months(["yellow"], "2026-07", "2026-06")


def test_reset_gold_tables_drops_each_gold_table_in_order() -> None:
    """Resetting gold targets every gold table with the legacy SQL."""
    queries: list[str] = []
    spark: Any = SimpleNamespace(sql=queries.append)
    gold_build.reset_gold_tables(spark)
    assert queries == [f"DROP TABLE IF EXISTS {name}" for name in gold_common.GOLD_TABLES]


def test_gold_build_summary_payloads_match_contract() -> None:
    """Success and failure summaries keep the existing JSON shape."""
    config: dict[str, Any] = {"services": ["yellow"], "end_month": "2026-08"}
    grid_start: datetime = datetime(2026, 7, 1, 0)
    grid_end: datetime = datetime(2026, 8, 31, 23)
    first_origin: datetime = datetime(2026, 7, 3, 0)
    last_origin: datetime = datetime(2026, 8, 31, 0)
    tables: dict[str, int] = {"gold_demand_hourly": 2}
    summary: dict[str, Any] = gold_build.build_success_summary(
        config,
        grid_start,
        grid_end,
        "2026-08",
        first_origin,
        last_origin,
        tables,
    )
    assert summary["status"] == "ok"
    assert summary["config"] is config
    assert summary["grid"] == {
        "start": "2026-07-01T00:00:00",
        "end": "2026-08-31T23:00:00",
    }
    assert summary["effective_end_month"] == "2026-08"
    assert summary["origins"] == {
        "first": "2026-07-03T00:00:00",
        "last": "2026-08-31T00:00:00",
    }
    assert summary["tables"] == tables
    assert datetime.fromisoformat(str(summary["finished_at"])).tzinfo is not None
    failure: dict[str, Any] = gold_build.build_failure_summary(config, RuntimeError("boom"))
    assert failure["status"] == "failed"
    assert failure["config"] is config
    assert failure["error"] == "boom"
    assert datetime.fromisoformat(str(failure["finished_at"])).tzinfo is not None


def test_assert_silver_coverage_raises_exact_missing_message(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The shared coverage gate reports missing service-months with the legacy message.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    missing_payload: list[dict[str, Any]] = [{"service": "yellow", "year_month": "2026-08"}]
    monkeypatch.setattr(
        gold_build,
        "find_missing_silver_coverage",
        lambda *args: missing_payload,
    )
    with pytest.raises(RuntimeError) as error:
        gold_build.assert_silver_coverage(object(), "silver", ["yellow"], "2026-07", "2026-08")
    assert str(error.value) == f"silver coverage is incomplete for gold: {missing_payload}"
    monkeypatch.setattr(gold_build, "find_missing_silver_coverage", lambda *args: [])
    gold_build.assert_silver_coverage(object(), "silver", ["yellow"], "2026-07", "2026-08")


def test_run_gold_build_preserves_order_and_writes_summary(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The shared builder resolves coverage, resets then builds and writes summary.json.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest capture fixture.
    """
    config_path: Path = tmp_path / "gold.json"
    window_path: Path = tmp_path / "window.json"
    result_dir: Path = tmp_path / "_gold_log"
    result_dir.mkdir()
    config_path.write_text(
        json.dumps(
            {
                "services": ["yellow", "fhvhv"],
                "horizon_hours": 24,
                "d_max_hours": 2,
                "reset_tables": True,
            }
        ),
        encoding="utf-8",
    )
    window_path.write_text(
        json.dumps({"start_month": "2026-07", "end_month": "2026-07"}),
        encoding="utf-8",
    )
    events: list[str] = []
    coverage_calls: list[tuple[Any, ...]] = []
    spark: Any = object()
    monkeypatch.setattr(gold_build, "latest_silver_month", lambda *args: "2026-08")
    monkeypatch.setattr(
        gold_build,
        "find_missing_silver_coverage",
        lambda *args: _record_args(coverage_calls, args, []),
    )
    monkeypatch.setattr(
        gold_build,
        "reset_gold_tables",
        lambda *args: _record_event(events, "reset"),
    )
    monkeypatch.setattr(
        gold_build,
        "build_dimensions",
        lambda *args: _record_event(
            events,
            "dimensions",
            {"gold_code_lookup": 1, "gold_taxi_zone": 1},
        ),
    )
    monkeypatch.setattr(
        gold_build,
        "build_hourly",
        lambda *args: _record_event(events, "hourly", {"gold_demand_hourly": 2}),
    )
    monkeypatch.setattr(
        gold_build,
        "build_daily",
        lambda *args: _record_event(events, "daily", {"gold_demand_daily": 3}),
    )
    monkeypatch.setattr(
        gold_build,
        "build_features",
        lambda *args: _record_event(events, "features", {"gold_features": 4}),
    )
    summary: dict[str, Any] = gold_build.run_gold_build(
        spark,
        config_path=str(config_path),
        window_path=str(window_path),
        reference_dir=str(tmp_path / "reference"),
        result_dir=str(result_dir),
        silver_table="ws.lh.dbo.silver_trips",
    )
    assert events == ["reset", "dimensions", "hourly", "daily", "features"]
    assert len(coverage_calls) == 1
    assert coverage_calls[0][1:] == (
        "ws.lh.dbo.silver_trips",
        ["yellow", "fhvhv"],
        "2026-07",
        "2026-08",
        "2026-07",
    )
    assert summary["status"] == "ok"
    assert summary["config"]["end_month"] == "2026-08"
    assert summary["effective_end_month"] == "2026-08"
    assert summary["grid"] == {
        "start": "2026-07-01T00:00:00",
        "end": "2026-08-31T23:00:00",
    }
    assert summary["origins"] == {
        "first": "2026-07-03T00:00:00",
        "last": "2026-08-31T00:00:00",
    }
    assert summary["tables"] == {
        "gold_code_lookup": 1,
        "gold_taxi_zone": 1,
        "gold_demand_hourly": 2,
        "gold_demand_daily": 3,
        "gold_features": 4,
    }
    written: dict[str, Any] = json.loads((result_dir / "summary.json").read_text(encoding="utf-8"))
    assert written == summary
    printed: dict[str, Any] = json.loads(capsys.readouterr().out)
    assert printed == summary


def test_run_gold_build_failure_writes_failure_summary_and_reraises(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A build failure writes summary.json, prints it and re-raises the error.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest capture fixture.
    """
    config_path: Path = tmp_path / "gold.json"
    window_path: Path = tmp_path / "window.json"
    result_dir: Path = tmp_path / "_gold_log"
    result_dir.mkdir()
    config_path.write_text(json.dumps({"services": ["yellow"]}), encoding="utf-8")
    window_path.write_text(
        json.dumps({"start_month": "2026-07", "end_month": "2026-07"}),
        encoding="utf-8",
    )
    monkeypatch.setattr(gold_build, "latest_silver_month", lambda *args: "2026-07")
    monkeypatch.setattr(gold_build, "find_missing_silver_coverage", lambda *args: [])
    monkeypatch.setattr(gold_build, "build_dimensions", _fail_build)
    with pytest.raises(RuntimeError, match="boom"):
        gold_build.run_gold_build(
            object(),
            config_path=str(config_path),
            window_path=str(window_path),
            reference_dir=str(tmp_path / "reference"),
            result_dir=str(result_dir),
            silver_table="ws.lh.dbo.silver_trips",
        )
    written: dict[str, Any] = json.loads((result_dir / "summary.json").read_text(encoding="utf-8"))
    assert written["status"] == "failed"
    assert written["config"]["end_month"] == "2026-07"
    assert written["error"] == "boom"
    printed: dict[str, Any] = json.loads(capsys.readouterr().out)
    assert printed == written


def test_validate_gold_resolution_preserves_gold_json_fallback_contract() -> None:
    """Validate_Gold keeps its historical gold.json defaults and service filtering."""
    defaults: dict[str, Any] = gold_validate.resolve_validation_config({})
    assert defaults == {
        "services": ["yellow", "green", "fhv", "fhvhv"],
        "horizon_hours": 168,
        "d_max_hours": 2,
        "start_month": "2019-02",
        "end_month": "2026-07",
    }
    custom: dict[str, Any] = gold_validate.resolve_validation_config(
        {
            "services": [" yellow ", "", "tram"],
            "horizon_hours": 24,
            "d_max_hours": 0,
            "start_month": "2024-01",
            "end_month": "2024-02",
        }
    )
    assert custom["services"] == [" yellow ", "tram"]
    assert custom["horizon_hours"] == 24
    assert custom["d_max_hours"] == 0
    assert (custom["start_month"], custom["end_month"]) == ("2024-01", "2024-02")
    committed: dict[str, Any] = json.loads(GOLD_CONFIG.read_text(encoding="utf-8"))
    window: dict[str, Any] = json.loads(WINDOW_CONFIG.read_text(encoding="utf-8"))
    committed_resolved: dict[str, Any] = gold_validate.resolve_validation_config(committed)
    assert "start_month" not in committed and "end_month" not in committed
    assert (committed_resolved["start_month"], committed_resolved["end_month"]) == (
        window["start_month"],
        window["end_month"],
    )


def test_expected_coverage_months_preserves_empty_reversed_contract() -> None:
    """Coverage months are inclusive and a reversed range stays empty."""
    assert gold_validate.expected_coverage_months("2024-11", "2025-02") == [
        "2024-11",
        "2024-12",
        "2025-01",
        "2025-02",
    ]
    assert gold_validate.expected_coverage_months("2025-02", "2025-01") == []


def test_validation_coverage_and_checks_payloads() -> None:
    """Coverage and check maps keep the persisted validation keys."""
    expected: list[str] = ["2026-06", "2026-07"]
    coverage: dict[str, Any] = gold_validate.build_coverage(
        expected,
        {"2026-06"},
        {"2026-06", "2026-07"},
    )
    assert coverage == {
        "ok": False,
        "expected_months": ["2026-06", "2026-07"],
        "missing_silver": ["2026-07"],
        "missing_gold": [],
    }
    ok_coverage: dict[str, Any] = gold_validate.build_coverage(
        expected, set(expected), set(expected)
    )
    assert ok_coverage["ok"] is True
    checks: dict[str, bool] = gold_validate.build_validation_checks(
        dimensions={"gold_code_lookup": {"ok": True}, "gold_taxi_zone": {"ok": True}},
        hourly={"ok": True},
        daily={"ok": True},
        dst={"ok": True},
        features={"ok": True},
        coverage=ok_coverage,
    )
    assert checks == {
        "dimensions": True,
        "hourly": True,
        "daily": True,
        "dst": True,
        "features": True,
        "expected_coverage": True,
    }
    failed_checks: dict[str, bool] = gold_validate.build_validation_checks(
        dimensions={"gold_code_lookup": {"ok": True}, "gold_taxi_zone": {"ok": False}},
        hourly={"ok": True},
        daily={"ok": True},
        dst={"ok": True},
        features={"ok": True},
        coverage=ok_coverage,
    )
    assert failed_checks["dimensions"] is False


def test_validation_result_and_failure_payloads_match_contract() -> None:
    """Validation result and failure payloads keep the existing JSON shape."""
    raw_config: dict[str, Any] = {"services": ["yellow"]}
    dimensions: dict[str, Any] = {"gold_code_lookup": {"ok": True}}
    hourly: dict[str, Any] = {"ok": True, "sample_month": "2026-07"}
    daily: dict[str, Any] = {"ok": True}
    dst: dict[str, Any] = {"ok": True}
    features: dict[str, Any] = {
        "ok": True,
        "expected_origins": 1,
        "missing_origins": 0,
    }
    coverage: dict[str, Any] = {"ok": True}
    checks: dict[str, bool] = {"expected_coverage": True}
    result: dict[str, Any] = gold_validate.build_validation_result(
        config=raw_config,
        services=["yellow"],
        horizon_hours=168,
        d_max_hours=2,
        checks=checks,
        dimensions=dimensions,
        hourly=hourly,
        daily=daily,
        dst=dst,
        features=features,
        coverage=coverage,
    )
    assert result["status"] == "passed"
    assert result["config"] == {
        "services": ["yellow"],
        "start_month": None,
        "end_month": None,
        "horizon_hours": 168,
        "d_max_hours": 2,
    }
    assert result["checks"] is checks
    assert result["dimensions"] is dimensions
    assert result["hourly"] is hourly
    assert result["daily"] is daily
    assert result["dst"] is dst
    assert result["features"] is features
    assert result["coverage"] is coverage
    assert datetime.fromisoformat(str(result["checked_at"])).tzinfo is not None
    failed: dict[str, Any] = gold_validate.build_validation_result(
        config=raw_config,
        services=["yellow"],
        horizon_hours=168,
        d_max_hours=2,
        checks={"expected_coverage": False},
        dimensions=dimensions,
        hourly=hourly,
        daily=daily,
        dst=dst,
        features=features,
        coverage=coverage,
    )
    assert failed["status"] == "failed"
    failure: dict[str, Any] = gold_validate.build_failure_result(
        RuntimeError("missing"), {"partial": True}
    )
    assert failure["status"] == "failed"
    assert failure["error"] == "missing"
    assert failure["details"] == {"partial": True}
    assert datetime.fromisoformat(str(failure["checked_at"])).tzinfo is not None


def test_compare_anchor_rows_flags_missing_null_and_value_mismatches() -> None:
    """Leakage comparison uses tolerance, None equality and missing-service mismatches."""
    origin: datetime = datetime(2026, 7, 5, 0)
    base: dict[str, float] = {column: 1.0 for column in gold_features.ANCHOR_COLUMNS}
    recomputed: dict[str, dict[str, Any]] = {
        "yellow": {**base, "rolling_mean_24": 1.0000005},
        "green": {**base, "lag_1": None},
        "fhv": {**base, "lag_2": None},
    }
    stored: dict[str, dict[str, Any]] = {
        "yellow": {**base, "rolling_mean_24": 1.0},
        "green": {**base, "lag_1": 2.0},
        "fhv": {**base, "lag_2": None},
        "fhvhv": {**base, "lag_3": 3.0},
    }
    compared: int
    mismatches: list[dict[str, Any]]
    compared, mismatches = gold_validate.compare_anchor_rows(origin, recomputed, stored)
    assert compared == 4
    assert mismatches == [
        {"origin": "2026-07-05T00:00:00", "service": "green", "column": "lag_1"},
        {"origin": "2026-07-05T00:00:00", "service": "fhvhv"},
    ]


def test_sample_origins_and_leakage_payload_contract() -> None:
    """Leakage sampling picks at most eight origins and truncates mismatches to 20."""
    origins: list[datetime] = [datetime(2026, 7, day) for day in range(1, 21)]
    sampled: list[datetime] = gold_validate.sample_origins(origins)
    assert sampled == origins[::2][:8]
    assert len(sampled) == 8
    assert gold_validate.sample_origins([]) == []
    mismatches: list[dict[str, Any]] = [
        {"origin": str(index), "service": "yellow"} for index in range(25)
    ]
    payload: dict[str, Any] = gold_validate.build_leakage_payload(len(sampled), 12, mismatches)
    assert payload == {
        "ok": False,
        "sampled": 8,
        "compared": 12,
        "mismatches": mismatches[:20],
    }
    clean: dict[str, Any] = gold_validate.build_leakage_payload(0, 0, [])
    assert clean == {"ok": True, "sampled": 0, "compared": 0, "mismatches": []}


def test_dst_hours_in_range_filters_to_the_grid() -> None:
    """DST fold and skip hours are sorted and filtered to the inclusive grid."""
    folds: list[datetime] = gold_validate.dst_hours_in_range(
        datetime(2025, 1, 1), datetime(2026, 12, 31, 23), fold=True
    )
    assert folds == [datetime(2025, 11, 2, 1), datetime(2026, 11, 1, 1)]
    skips: list[datetime] = gold_validate.dst_hours_in_range(
        datetime(2026, 1, 1), datetime(2026, 12, 31, 23), fold=False
    )
    assert skips == [datetime(2026, 3, 8, 2)]
    assert (
        gold_validate.dst_hours_in_range(
            datetime(2026, 4, 1), datetime(2026, 10, 31, 23), fold=False
        )
        == []
    )


class _FakeDstColumn:
    """Column reference or membership predicate for offline ``check_dst`` tests."""

    def __init__(self, name: str, values: tuple[datetime, ...] | None = None) -> None:
        """Store the column name and optional membership values.

        Args:
            name: Referenced column name.
            values: Membership candidates for an ``isin`` predicate, or ``None``.
        """
        self.name: str = name
        self.values: tuple[datetime, ...] | None = values

    def isin(self, values: list[datetime]) -> _FakeDstColumn:
        """Return an ``isin`` predicate for this column.

        Args:
            values: Candidate values to match.

        Returns:
            A predicate column carrying the candidate values.
        """
        return _FakeDstColumn(self.name, tuple(values))


class _FakeDstFunctions:
    """Fake ``pyspark.sql.functions`` subset used by offline DST tests."""

    @staticmethod
    def col(name: str) -> _FakeDstColumn:
        """Return a fake column reference.

        Args:
            name: Column name.

        Returns:
            The column reference.
        """
        return _FakeDstColumn(name)


class _FakeDstFrame:
    """Minimal Spark DataFrame stand-in supporting the ``check_dst`` queries."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        """Store the rows represented by the frame.

        Args:
            rows: Row mappings keyed by column name.
        """
        self._rows: list[dict[str, Any]] = rows

    def where(self, condition: _FakeDstColumn) -> _FakeDstFrame:
        """Filter rows by a boolean column or ``isin`` predicate.

        Args:
            condition: Column reference or membership predicate.

        Returns:
            A frame with the matching rows.
        """
        rows: list[dict[str, Any]] = []
        for row in self._rows:
            keep: bool
            if condition.values is None:
                keep = bool(row[condition.name])
            else:
                keep = row[condition.name] in condition.values
            if keep:
                rows.append(row)
        return _FakeDstFrame(rows)

    def select(self, column: str) -> _FakeDstFrame:
        """Project the frame to a single column.

        Args:
            column: Column name to keep.

        Returns:
            A frame with one-column rows.
        """
        return _FakeDstFrame([{column: row[column]} for row in self._rows])

    def distinct(self) -> _FakeDstFrame:
        """Remove duplicate rows.

        Returns:
            A frame with unique rows in first-seen order.
        """
        rows: list[dict[str, Any]] = []
        for row in self._rows:
            if row not in rows:
                rows.append(row)
        return _FakeDstFrame(rows)

    def count(self) -> int:
        """Count the rows in the frame.

        Returns:
            The row count.
        """
        return len(self._rows)

    def collect(self) -> list[dict[str, Any]]:
        """Return the frame rows.

        Returns:
            A copy of the row mappings.
        """
        return list(self._rows)


def _install_fake_dst_pyspark(monkeypatch: pytest.MonkeyPatch) -> None:
    """Install a minimal fake ``pyspark.sql.functions`` import for DST tests.

    Args:
        monkeypatch: Pytest monkeypatch fixture restoring ``sys.modules``.
    """
    pyspark_module: Any = ModuleType("pyspark")
    sql_module: Any = ModuleType("pyspark.sql")
    functions_module: Any = ModuleType("pyspark.sql.functions")
    functions_module.col = _FakeDstFunctions.col
    sql_module.functions = functions_module
    pyspark_module.sql = sql_module
    monkeypatch.setitem(sys.modules, "pyspark", pyspark_module)
    monkeypatch.setitem(sys.modules, "pyspark.sql", sql_module)
    monkeypatch.setitem(sys.modules, "pyspark.sql.functions", functions_module)


def _dst_rows() -> list[dict[str, Any]]:
    """Build hourly rows satisfying the 2026 DST fold and skip invariants.

    Returns:
        One fall-back fold row and one ordinary row for one service.
    """
    return [
        {"service": "yellow", "pickup_hour": datetime(2026, 11, 1, 1), "is_dst_fold": True},
        {"service": "yellow", "pickup_hour": datetime(2026, 11, 1, 0), "is_dst_fold": False},
    ]


def test_check_dst_fails_validation_when_dst_gap_logic_regresses(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A wrong spring-gap result makes ``check_dst`` and validation fail.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
    _install_fake_dst_pyspark(monkeypatch)
    monkeypatch.setattr(gold_validate, "is_dst_skip", lambda *args: False)
    config_path: Path = tmp_path / "gold.json"
    result_dir: Path = tmp_path / "_validation"
    result_dir.mkdir()
    config_path.write_text(
        json.dumps({"services": ["yellow"], "start_month": "2026-01", "end_month": "2026-12"}),
        encoding="utf-8",
    )
    expected_months: list[str] = gold_validate.expected_coverage_months("2026-01", "2026-12")
    expected_set: set[str] = set(expected_months)
    events: list[str] = []
    real_check_dst: Any = gold_validate.check_dst
    spark: Any = SimpleNamespace(
        catalog=SimpleNamespace(tableExists=lambda name: True),
        table=lambda *args: _FakeDstFrame(_dst_rows()),
    )
    monkeypatch.setattr(gold_validate, "latest_silver_month", lambda *args: "2026-12")
    _patch_validation_checks(monkeypatch, events, expected_set, daily_ok=True)
    monkeypatch.setattr(
        gold_validate,
        "check_dst",
        lambda *args: _record_event(events, "dst", real_check_dst(*args)),
    )
    expected_checks: dict[str, bool] = {
        "dimensions": True,
        "hourly": True,
        "daily": True,
        "dst": False,
        "features": True,
        "expected_coverage": True,
    }
    with pytest.raises(RuntimeError) as error:
        gold_validate.run_gold_validation(
            spark,
            config_path=str(config_path),
            silver_table="ws.lh.dbo.silver_trips",
            reference_dir=str(tmp_path / "reference"),
            result_dir=str(result_dir),
        )
    assert str(error.value) == f"gold validation failed: {expected_checks}"
    written: dict[str, Any] = json.loads(
        (result_dir / "gold_validation.json").read_text(encoding="utf-8")
    )
    assert written["status"] == "failed"
    assert written["checks"] == expected_checks
    assert written["dst"]["ok"] is False
    assert written["dst"]["logic_2026_03_08_gap"] is False


def test_check_dst_passes_with_correct_dst_gap_logic(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Correct spring-gap logic and fold rows keep the DST check green.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    _install_fake_dst_pyspark(monkeypatch)
    spark: Any = SimpleNamespace(table=lambda *args: _FakeDstFrame(_dst_rows()))
    payload: dict[str, Any] = gold_validate.check_dst(
        spark, datetime(2026, 1, 1), datetime(2026, 12, 31, 23)
    )
    assert payload == {
        "ok": True,
        "fold_hours_in_range": 1,
        "fold_rows": 1,
        "expected_fold_rows": 1,
        "fold_flags_match": True,
        "skip_hours_in_range": 1,
        "skip_rows_present": 0,
        "logic_2026_11_01_fold": True,
        "logic_2026_03_08_gap": True,
    }


def test_run_gold_validation_preserves_gold_json_contract_and_writes_result(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The shared validator writes and prints its result using the preserved defaults.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest capture fixture.
    """
    config_path: Path = tmp_path / "gold.json"
    result_dir: Path = tmp_path / "_validation"
    result_dir.mkdir()
    config_path.write_text(json.dumps({"services": ["yellow"]}), encoding="utf-8")
    expected_months: list[str] = gold_validate.expected_coverage_months("2019-02", "2026-07")
    expected_set: set[str] = set(expected_months)
    events: list[str] = []
    latest_calls: list[tuple[Any, ...]] = []
    spark: Any = SimpleNamespace(catalog=SimpleNamespace(tableExists=lambda name: True))
    monkeypatch.setattr(
        gold_validate,
        "latest_silver_month",
        lambda *args: _record_args(latest_calls, args, "2026-07"),
    )
    _patch_validation_checks(monkeypatch, events, expected_set, daily_ok=True)
    result: dict[str, Any] = gold_validate.run_gold_validation(
        spark,
        config_path=str(config_path),
        silver_table="ws.lh.dbo.silver_trips",
        reference_dir=str(tmp_path / "reference"),
        result_dir=str(result_dir),
    )
    assert latest_calls == [(spark, "ws.lh.dbo.silver_trips")]
    assert events == [
        "dim:gold_code_lookup",
        "dim:gold_taxi_zone",
        "hourly",
        "daily",
        "dst",
        "features",
        "silver_months",
        "gold_months",
    ]
    assert result["status"] == "passed"
    assert result["checks"] == {
        "dimensions": True,
        "hourly": True,
        "daily": True,
        "dst": True,
        "features": True,
        "expected_coverage": True,
    }
    assert result["config"] == {
        "services": ["yellow"],
        "start_month": None,
        "end_month": None,
        "horizon_hours": 168,
        "d_max_hours": 2,
    }
    assert result["coverage"] == {
        "ok": True,
        "expected_months": expected_months,
        "missing_silver": [],
        "missing_gold": [],
    }
    assert datetime.fromisoformat(str(result["checked_at"])).tzinfo is not None
    written: dict[str, Any] = json.loads(
        (result_dir / "gold_validation.json").read_text(encoding="utf-8")
    )
    assert written == result
    printed: dict[str, Any] = json.loads(capsys.readouterr().out)
    assert printed == result


def test_run_gold_validation_missing_tables_writes_failure_and_reraises(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A missing gold table writes failure details, prints them and re-raises.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest capture fixture.
    """
    config_path: Path = tmp_path / "gold.json"
    result_dir: Path = tmp_path / "_validation"
    result_dir.mkdir()
    config_path.write_text(json.dumps({"services": ["yellow"]}), encoding="utf-8")
    spark: Any = SimpleNamespace(catalog=SimpleNamespace(tableExists=lambda name: False))
    monkeypatch.setattr(gold_validate, "latest_silver_month", lambda *args: "2026-07")
    with pytest.raises(RuntimeError, match="missing gold tables: gold_code_lookup"):
        gold_validate.run_gold_validation(
            spark,
            config_path=str(config_path),
            silver_table="ws.lh.dbo.silver_trips",
            reference_dir=str(tmp_path / "reference"),
            result_dir=str(result_dir),
        )
    written: dict[str, Any] = json.loads(
        (result_dir / "gold_validation.json").read_text(encoding="utf-8")
    )
    assert written["status"] == "failed"
    assert written["details"] == {}
    assert "missing gold tables" in str(written["error"])
    assert datetime.fromisoformat(str(written["checked_at"])).tzinfo is not None
    printed: dict[str, Any] = json.loads(capsys.readouterr().out)
    assert printed == written


def test_run_gold_validation_failed_checks_write_result_and_raise(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A failed check writes the failed result, prints it and raises with checks.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest capture fixture.
    """
    config_path: Path = tmp_path / "gold.json"
    result_dir: Path = tmp_path / "_validation"
    result_dir.mkdir()
    config_path.write_text(json.dumps({"services": ["yellow"]}), encoding="utf-8")
    expected_months: list[str] = gold_validate.expected_coverage_months("2019-02", "2026-07")
    expected_set: set[str] = set(expected_months)
    events: list[str] = []
    spark: Any = SimpleNamespace(catalog=SimpleNamespace(tableExists=lambda name: True))
    monkeypatch.setattr(gold_validate, "latest_silver_month", lambda *args: "2026-07")
    _patch_validation_checks(monkeypatch, events, expected_set, daily_ok=False)
    expected_checks: dict[str, bool] = {
        "dimensions": True,
        "hourly": True,
        "daily": False,
        "dst": True,
        "features": True,
        "expected_coverage": True,
    }
    with pytest.raises(RuntimeError) as error:
        gold_validate.run_gold_validation(
            spark,
            config_path=str(config_path),
            silver_table="ws.lh.dbo.silver_trips",
            reference_dir=str(tmp_path / "reference"),
            result_dir=str(result_dir),
        )
    assert str(error.value) == f"gold validation failed: {expected_checks}"
    written: dict[str, Any] = json.loads(
        (result_dir / "gold_validation.json").read_text(encoding="utf-8")
    )
    assert written["status"] == "failed"
    assert written["checks"] == expected_checks
    printed: dict[str, Any] = json.loads(capsys.readouterr().out)
    assert printed == written


class _FakeGoldPredicate:
    """Boolean predicate evaluated against one fake gold row."""

    def __init__(self, evaluator: Callable[[dict[str, Any]], bool]) -> None:
        """Store the row predicate.

        Args:
            evaluator: Function returning whether a row matches.
        """
        self._evaluator: Callable[[dict[str, Any]], bool] = evaluator

    def matches(self, row: dict[str, Any]) -> bool:
        """Return whether ``row`` satisfies the predicate.

        Args:
            row: Row mapping.

        Returns:
            The predicate result.
        """
        return bool(self._evaluator(row))


class _FakeGoldValue:
    """Column value or expression evaluated against one fake gold row."""

    def __init__(
        self,
        evaluator: Callable[[dict[str, Any]], Any],
        output_name: str | None = None,
    ) -> None:
        """Store the value evaluator and optional output name.

        Args:
            evaluator: Function reading one row.
            output_name: Output column name when selected, or ``None``.
        """
        self._evaluator: Callable[[dict[str, Any]], Any] = evaluator
        self.output_name: str | None = output_name

    def evaluate(self, row: dict[str, Any]) -> Any:
        """Return the value for ``row``.

        Args:
            row: Row mapping.

        Returns:
            The evaluated value.
        """
        return self._evaluator(row)

    def alias(self, name: str) -> _FakeGoldValue:
        """Return a copy selected under ``name``.

        Args:
            name: Output column name.

        Returns:
            The aliased expression.
        """
        return _FakeGoldValue(self._evaluator, name)

    def isin(self, values: list[Any]) -> _FakeGoldPredicate:
        """Return a predicate matching when the value is in ``values``.

        Args:
            values: Candidate values.

        Returns:
            The membership predicate.
        """
        return _FakeGoldPredicate(lambda row: self.evaluate(row) in values)

    def isNotNull(self) -> _FakeGoldPredicate:
        """Return a predicate matching when the value is not ``None``.

        Returns:
            The non-null predicate.
        """
        return _FakeGoldPredicate(lambda row: self.evaluate(row) is not None)


class _FakeGoldRow(dict[str, Any]):
    """Row mapping supporting the PySpark ``asDict`` accessor."""

    def asDict(self) -> dict[str, Any]:
        """Return a plain mapping copy.

        Returns:
            The row as a plain dictionary.
        """
        return dict(self)


class _FakeGoldFrame:
    """Minimal Spark DataFrame stand-in for offline gold coverage tests."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        """Store the frame rows.

        Args:
            rows: Row mappings keyed by column name.
        """
        self._rows: list[dict[str, Any]] = [dict(row) for row in rows]

    def where(self, condition: Any) -> _FakeGoldFrame:
        """Filter rows by a predicate or boolean expression.

        Args:
            condition: Predicate or boolean value expression.

        Returns:
            A frame with matching rows.

        Raises:
            TypeError: If the condition type is unsupported.
        """
        if isinstance(condition, _FakeGoldPredicate):
            rows: list[dict[str, Any]] = [row for row in self._rows if condition.matches(row)]
        elif isinstance(condition, _FakeGoldValue):
            rows = [row for row in self._rows if bool(condition.evaluate(row))]
        else:
            raise TypeError(f"unsupported condition: {type(condition).__name__}")
        return _FakeGoldFrame(rows)

    def select(self, *columns: Any) -> _FakeGoldFrame:
        """Project columns or expressions into a new frame.

        Args:
            *columns: Column names or value expressions.

        Returns:
            The projected frame.

        Raises:
            TypeError: If a column type is unsupported.
            ValueError: If a selected expression has no alias.
        """
        rows: list[dict[str, Any]] = []
        for row in self._rows:
            selected: dict[str, Any] = {}
            for column in columns:
                if isinstance(column, str):
                    selected[column] = row[column]
                elif isinstance(column, _FakeGoldValue):
                    if column.output_name is None:
                        raise ValueError("selected expression requires an alias")
                    selected[column.output_name] = column.evaluate(row)
                else:
                    raise TypeError(f"unsupported column: {type(column).__name__}")
            rows.append(selected)
        return _FakeGoldFrame(rows)

    def distinct(self) -> _FakeGoldFrame:
        """Remove duplicate rows preserving first-seen order.

        Returns:
            The deduplicated frame.
        """
        seen: set[tuple[tuple[str, Any], ...]] = set()
        rows: list[dict[str, Any]] = []
        for row in self._rows:
            key: tuple[tuple[str, Any], ...] = tuple(sorted(row.items()))
            if key not in seen:
                seen.add(key)
                rows.append(row)
        return _FakeGoldFrame(rows)

    def join(self, other: _FakeGoldFrame, on: list[str], how: str) -> _FakeGoldFrame:
        """Join with a left-anti key match.

        Args:
            other: Right-hand frame.
            on: Key column names.
            how: Join type; only ``left_anti`` is supported.

        Returns:
            The joined frame.

        Raises:
            ValueError: If ``how`` is not supported.
        """
        if how != "left_anti":
            raise ValueError(f"unsupported join type: {how}")
        right_keys: set[tuple[Any, ...]] = {
            tuple(row[column] for column in on) for row in other._rows
        }
        rows: list[dict[str, Any]] = [
            row for row in self._rows if tuple(row[column] for column in on) not in right_keys
        ]
        return _FakeGoldFrame(rows)

    def orderBy(self, *columns: str) -> _FakeGoldFrame:
        """Sort rows by the given columns.

        Args:
            *columns: Sort keys.

        Returns:
            The sorted frame.
        """
        rows: list[dict[str, Any]] = sorted(
            self._rows, key=lambda row: tuple(row[column] for column in columns)
        )
        return _FakeGoldFrame(rows)

    def limit(self, count: int) -> _FakeGoldFrame:
        """Keep at most ``count`` rows.

        Args:
            count: Maximum row count.

        Returns:
            The limited frame.
        """
        return _FakeGoldFrame(self._rows[:count])

    def collect(self) -> list[_FakeGoldRow]:
        """Return the frame rows.

        Returns:
            Row mappings supporting ``asDict``.
        """
        return [_FakeGoldRow(row) for row in self._rows]


class _FakeGoldFunctions:
    """Fake ``pyspark.sql.functions`` subset for offline gold coverage tests."""

    @staticmethod
    def col(name: str) -> _FakeGoldValue:
        """Return a fake column reference.

        Args:
            name: Column name.

        Returns:
            The column expression.
        """
        return _FakeGoldValue(lambda row: row.get(name))

    @staticmethod
    def date_trunc(format_name: str, column: _FakeGoldValue) -> _FakeGoldValue:
        """Return an expression truncating a timestamp column to the hour.

        Args:
            format_name: Truncation unit; only ``hour`` is supported.
            column: Timestamp expression.

        Returns:
            The hour-truncated expression.

        Raises:
            ValueError: If ``format_name`` is not ``hour``.
        """
        if format_name != "hour":
            raise ValueError(f"unsupported truncation: {format_name}")

        def truncate(row: dict[str, Any]) -> Any:
            """Truncate one row timestamp to the hour.

            Args:
                row: Row mapping.

            Returns:
                The truncated datetime, or the original value.
            """
            value: Any = column.evaluate(row)
            if isinstance(value, datetime):
                return value.replace(minute=0, second=0, microsecond=0)
            return value

        return _FakeGoldValue(truncate)


class _FakeGoldSpark:
    """Minimal Spark session stand-in for offline gold coverage tests."""

    def __init__(self, tables: dict[str, list[dict[str, Any]]]) -> None:
        """Store the available tables.

        Args:
            tables: Table name to row-list mapping.
        """
        self.tables: dict[str, list[dict[str, Any]]] = tables
        self.catalog: Any = SimpleNamespace(tableExists=lambda name: name in tables)

    def table(self, name: str) -> _FakeGoldFrame:
        """Return a table as a frame.

        Args:
            name: Table name.

        Returns:
            The table frame.

        Raises:
            KeyError: If the table is not registered.
        """
        if name not in self.tables:
            raise KeyError(name)
        return _FakeGoldFrame(self.tables[name])

    def createDataFrame(self, rows: list[tuple[Any, ...]], schema: str) -> _FakeGoldFrame:
        """Build a frame from tuples and a simple schema string.

        Args:
            rows: Tuple rows.
            schema: Comma-separated ``name type`` schema declaration.

        Returns:
            The created frame.
        """
        names: list[str] = [part.strip().split()[0] for part in schema.split(",")]
        return _FakeGoldFrame([dict(zip(names, row, strict=False)) for row in rows])


def _install_fake_gold_pyspark(monkeypatch: pytest.MonkeyPatch) -> None:
    """Install the fake ``pyspark.sql.functions`` module for coverage tests.

    Args:
        monkeypatch: Pytest monkeypatch fixture restoring ``sys.modules``.
    """
    pyspark_module: Any = ModuleType("pyspark")
    sql_module: Any = ModuleType("pyspark.sql")
    functions_module: Any = ModuleType("pyspark.sql.functions")
    functions_module.col = _FakeGoldFunctions.col
    functions_module.date_trunc = _FakeGoldFunctions.date_trunc
    sql_module.functions = functions_module
    pyspark_module.sql = sql_module
    monkeypatch.setitem(sys.modules, "pyspark", pyspark_module)
    monkeypatch.setitem(sys.modules, "pyspark.sql", sql_module)
    monkeypatch.setitem(sys.modules, "pyspark.sql.functions", functions_module)


def _silver_rows(
    months: list[str],
    hours: list[datetime],
    services: list[str] | None = None,
) -> list[dict[str, Any]]:
    """Build silver trip rows for each service, month and pickup hour.

    Args:
        months: ``year_month`` values to tag rows with.
        hours: Pickup timestamps to emit.
        services: Services to emit, defaulting to ``["yellow"]``.

    Returns:
        Silver row mappings with service, year_month and pickup_ts.
    """
    names: list[str] = list(services) if services is not None else ["yellow"]
    rows: list[dict[str, Any]] = [
        {"service": service, "year_month": month, "pickup_ts": hour}
        for service in names
        for month in months
        for hour in hours
    ]
    return rows


def _gold_build_events(monkeypatch: pytest.MonkeyPatch, events: list[str]) -> None:
    """Patch the gold build phases to record ordering without Spark writes.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        events: Ordered event log appended by the patched phases.
    """
    monkeypatch.setattr(gold_build, "reset_gold_tables", lambda *args: events.append("reset"))
    monkeypatch.setattr(
        gold_build,
        "build_dimensions",
        lambda *args: _record_event(
            events, "dimensions", {"gold_code_lookup": 1, "gold_taxi_zone": 1}
        ),
    )
    monkeypatch.setattr(
        gold_build,
        "build_hourly",
        lambda *args: _record_event(events, "hourly", {"gold_demand_hourly": 2}),
    )
    monkeypatch.setattr(
        gold_build,
        "build_daily",
        lambda *args: _record_event(events, "daily", {"gold_demand_daily": 3}),
    )
    monkeypatch.setattr(
        gold_build,
        "build_features",
        lambda *args: _record_event(events, "features", {"gold_features": 4}),
    )


def _write_gold_build_configs(tmp_path: Path) -> tuple[Path, Path]:
    """Write a July subset config and window for offline build tests.

    Args:
        tmp_path: Temporary directory fixture.

    Returns:
        The ``gold.json`` and ``window.json`` paths.
    """
    config_path: Path = tmp_path / "gold.json"
    window_path: Path = tmp_path / "window.json"
    config_path.write_text(
        json.dumps(
            {
                "services": ["yellow"],
                "horizon_hours": 24,
                "d_max_hours": 2,
                "reset_tables": True,
            }
        ),
        encoding="utf-8",
    )
    window_path.write_text(
        json.dumps({"start_month": "2026-07", "end_month": "2026-07"}),
        encoding="utf-8",
    )
    return config_path, window_path


def test_run_gold_build_rejects_partial_replay_month(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A partially replayed August fails coverage before any gold overwrite.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest capture fixture.
    """
    _install_fake_gold_pyspark(monkeypatch)
    config_path: Path
    window_path: Path
    config_path, window_path = _write_gold_build_configs(tmp_path)
    result_dir: Path = tmp_path / "_gold_log"
    result_dir.mkdir()
    silver_rows: list[dict[str, Any]] = [
        {"service": "yellow", "year_month": "2026-07", "pickup_ts": datetime(2026, 7, 15, 12)},
        {"service": "yellow", "year_month": "2026-08", "pickup_ts": datetime(2026, 8, 15, 12)},
    ]
    spark: Any = _FakeGoldSpark(
        {
            "ws.lh.dbo.silver_trips": silver_rows,
            "gold_replay_watermark": [
                {"service": "yellow", "last_hour": datetime(2026, 8, 15, 12)},
            ],
        }
    )
    events: list[str] = []
    monkeypatch.setattr(gold_build, "latest_silver_month", lambda *args: "2026-08")
    _gold_build_events(monkeypatch, events)
    with pytest.raises(RuntimeError, match="silver coverage is incomplete for gold") as error:
        gold_build.run_gold_build(
            spark,
            config_path=str(config_path),
            window_path=str(window_path),
            reference_dir=str(tmp_path / "reference"),
            result_dir=str(result_dir),
            silver_table="ws.lh.dbo.silver_trips",
        )
    assert "2026-08" in str(error.value)
    assert "replay watermark before month end" in str(error.value)
    assert events == []
    assert not (result_dir / "summary.json").exists()
    assert capsys.readouterr().out == ""


def test_run_gold_build_includes_complete_replay_month(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A complete August watermark still extends and rebuilds the gold grid.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
    _install_fake_gold_pyspark(monkeypatch)
    config_path: Path
    window_path: Path
    config_path, window_path = _write_gold_build_configs(tmp_path)
    result_dir: Path = tmp_path / "_gold_log"
    result_dir.mkdir()
    silver_rows: list[dict[str, Any]] = [
        {"service": "yellow", "year_month": "2026-07", "pickup_ts": datetime(2026, 7, 15, 12)},
        {"service": "yellow", "year_month": "2026-08", "pickup_ts": datetime(2026, 8, 15, 12)},
    ]
    spark: Any = _FakeGoldSpark(
        {
            "ws.lh.dbo.silver_trips": silver_rows,
            "gold_replay_watermark": [
                {"service": "yellow", "last_hour": datetime(2026, 8, 31, 23)},
            ],
        }
    )
    events: list[str] = []
    monkeypatch.setattr(gold_build, "latest_silver_month", lambda *args: "2026-08")
    _gold_build_events(monkeypatch, events)
    summary: dict[str, Any] = gold_build.run_gold_build(
        spark,
        config_path=str(config_path),
        window_path=str(window_path),
        reference_dir=str(tmp_path / "reference"),
        result_dir=str(result_dir),
        silver_table="ws.lh.dbo.silver_trips",
    )
    assert events == ["reset", "dimensions", "hourly", "daily", "features"]
    assert summary["status"] == "ok"
    assert summary["effective_end_month"] == "2026-08"
    assert summary["grid"] == {
        "start": "2026-07-01T00:00:00",
        "end": "2026-08-31T23:00:00",
    }
    written: dict[str, Any] = json.loads((result_dir / "summary.json").read_text(encoding="utf-8"))
    assert written == summary


def test_find_missing_silver_coverage_detects_partial_replay_hours(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A partial August without a watermark fails the hour-grid check.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    _install_fake_gold_pyspark(monkeypatch)
    partial_hours: list[datetime] = [
        datetime(2026, 8, 1) + timedelta(hours=offset) for offset in range(12)
    ]
    silver_rows: list[dict[str, Any]] = [
        {"service": "yellow", "year_month": "2026-07", "pickup_ts": datetime(2026, 7, 15, 12)},
        *_silver_rows(["2026-08"], partial_hours),
    ]
    spark: Any = _FakeGoldSpark({"ws.lh.dbo.silver_trips": silver_rows})
    missing: list[dict[str, Any]] = gold_build.find_missing_silver_coverage(
        spark,
        "ws.lh.dbo.silver_trips",
        ["yellow"],
        "2026-07",
        "2026-08",
        "2026-07",
    )
    assert missing == [
        {
            "service": "yellow",
            "year_month": "2026-08",
            "reason": "incomplete replay month",
            "covered_hours": 12,
            "expected_hours": 744,
        }
    ]
    with pytest.raises(RuntimeError, match="silver coverage is incomplete for gold"):
        gold_build.assert_silver_coverage(
            spark,
            "ws.lh.dbo.silver_trips",
            ["yellow"],
            "2026-07",
            "2026-08",
            "2026-07",
        )


def test_find_missing_silver_coverage_accepts_complete_replay_hours(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A complete August without a watermark passes the hour-grid check.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    _install_fake_gold_pyspark(monkeypatch)
    full_hours: list[datetime] = [
        datetime(2026, 8, 1) + timedelta(hours=offset) for offset in range(744)
    ]
    silver_rows: list[dict[str, Any]] = [
        {"service": "yellow", "year_month": "2026-07", "pickup_ts": datetime(2026, 7, 15, 12)},
        *_silver_rows(["2026-08"], full_hours),
    ]
    spark: Any = _FakeGoldSpark({"ws.lh.dbo.silver_trips": silver_rows})
    missing: list[dict[str, Any]] = gold_build.find_missing_silver_coverage(
        spark,
        "ws.lh.dbo.silver_trips",
        ["yellow"],
        "2026-07",
        "2026-08",
        "2026-07",
    )
    assert missing == []
    gold_build.assert_silver_coverage(
        spark,
        "ws.lh.dbo.silver_trips",
        ["yellow"],
        "2026-07",
        "2026-08",
        "2026-07",
    )
