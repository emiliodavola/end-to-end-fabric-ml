"""Offline behavioral contracts for the refactored replay notebooks and shared modules."""

from __future__ import annotations

import ast
import json
import math
import subprocess
import sys
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType
from typing import Any

import pandas as pd
import pytest
import replay
import replay_gold
import replay_silver
import replay_split

from fabric_forecast import replay as shared_replay
from fabric_forecast import replay_gold as shared_gold
from fabric_forecast import replay_month as shared_month
from fabric_forecast import replay_prepare as shared_prepare
from fabric_forecast import replay_silver as shared_silver
from fabric_forecast import replay_split as shared_split
from fabric_forecast import replay_validate as shared_validate
from fabric_forecast import silver, silver_spark, timegrid

ROOT: Path = Path(__file__).resolve().parents[1]
OPS: Path = ROOT / "fabric" / "dataplatform" / "ops"
NOTEBOOKS: dict[str, Path] = {
    "Prepare_Replay": OPS / "Prepare_Replay.Notebook" / "notebook-content.py",
    "Replay_Month": OPS / "Replay_Month.Notebook" / "notebook-content.py",
    "Validate_Replay": OPS / "Validate_Replay.Notebook" / "notebook-content.py",
}
SHARED: Path = ROOT / "src" / "fabric_forecast"
REPLAY_TABLES: dict[str, Any] = {
    "silver_table": "ws_dataplatform_dev.lh_silver.dbo.silver_trips",
    "gold_table": "ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly",
    "daily_table": "ws_dataplatform_dev.lh_gold.dbo.gold_demand_daily",
    "ledger_table": "ws_dataplatform_dev.lh_gold.dbo.gold_replay_ledger",
    "watermark_table": "ws_dataplatform_dev.lh_gold.dbo.gold_replay_watermark",
    "clock_table": "ws_dataplatform_dev.lh_gold.dbo.gold_replay_clock",
}


def _shared_text(name: str) -> str:
    """Read one shared replay module source.

    Args:
        name: Module file name under ``src/fabric_forecast``.

    Returns:
        The module source text.
    """
    return (SHARED / name).read_text(encoding="utf-8")


def test_script_shims_reexport_the_shared_contracts() -> None:
    """Compatibility scripts keep their public API backed by the shared modules."""
    assert replay.ReplayPlan is shared_replay.ReplayPlan
    assert replay.ReplayStatus is shared_replay.ReplayStatus
    assert replay.LedgerRow is shared_replay.LedgerRow
    assert replay.next_actionable is shared_replay.next_actionable
    assert replay.ledger_payload is shared_replay.ledger_payload
    assert replay_gold.finalized_hour is shared_gold.finalized_hour
    assert replay_gold.gold_hour_row is shared_gold.gold_hour_row
    assert replay_gold.hours_from_watermark is shared_gold.hours_from_watermark
    assert replay_split.slot_label is shared_split.slot_label
    assert replay_split.finalized_local_hours is shared_split.finalized_local_hours
    assert replay_split.month_bounds is timegrid.month_bounds
    assert replay_split.previous_month is timegrid.previous_month
    assert replay_silver.silver_delete_sql is shared_silver.silver_delete_sql
    assert replay_silver.is_valid_for_count is shared_silver.is_valid_for_count
    assert replay_split.PICKUP_COLUMNS == shared_split.PICKUP_COLUMNS
    assert replay_gold.GOLD_COLUMNS == shared_gold.GOLD_COLUMNS


def test_shared_replay_modules_import_without_pyspark() -> None:
    """The extracted replay modules import in an interpreter without PySpark."""
    script: str = (
        "import sys; "
        "import fabric_forecast.replay, fabric_forecast.replay_gold, "
        "fabric_forecast.replay_split, fabric_forecast.replay_silver, "
        "fabric_forecast.replay_prepare, fabric_forecast.replay_month, "
        "fabric_forecast.replay_validate; "
        "assert 'pyspark' not in sys.modules"
    )
    result: subprocess.CompletedProcess[str] = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_notebooks_are_minimal_and_keep_required_metadata() -> None:
    """The replay notebooks have no local defs/classes and keep their config blocks."""
    for name, path in NOTEBOOKS.items():
        source: str = path.read_text(encoding="utf-8")
        tree: ast.Module = ast.parse(source, filename=str(path))
        local_defs: list[str] = [
            node.name
            for node in ast.walk(tree)
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
        ]
        assert local_defs == [], (name, local_defs)
        assert '"environment": {' in source, name
        assert '"environmentId": "00000000-0000-0000-0000-000000000000"' in source, name
        assert '"workspaceId": "00000000-0000-0000-0000-000000000000"' in source, name
        assert "from fabric_forecast.replay" in source, name
        assert "spark." in source, name


def test_notebooks_keep_parameters_tables_and_entrypoints() -> None:
    """Parameters, table names and top-level orchestration calls stay in the notebooks."""
    prepare_source: str = NOTEBOOKS["Prepare_Replay"].read_text(encoding="utf-8")
    assert 'MONTH: str = "2026-08"' in prepare_source
    assert 'REPLAY_ROOT: str = "Files/_replay"' in prepare_source
    assert "run_prepare(" in prepare_source
    assert "validate_month(MONTH)" in prepare_source
    replay_source: str = NOTEBOOKS["Replay_Month"].read_text(encoding="utf-8")
    for token in (
        'SERVICE: str = ""',
        'SLICE_LABEL: str = ""',
        'REPLAY_END: str = "2026-09-01T0245"',
        'MODE: str = "accelerated"',
        "LEASE_MINUTES: int = 15",
        'TABLE_SUFFIX: str = ""',
        "ws_dataplatform_dev.lh_silver.dbo.silver_trips",
        "ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly",
        "gold_replay_ledger",
        "gold_replay_watermark",
        "gold_replay_clock",
        "gold_demand_daily",
        "TABLE_SUFFIX: str = validate_table_suffix(TABLE_SUFFIX)",
        "REPLAY_ROOT: str = validate_relative_path(REPLAY_ROOT)",
        "main(spark, CONFIG)",
    ):
        assert token in replay_source, token
    validate_source: str = NOTEBOOKS["Validate_Replay"].read_text(encoding="utf-8")
    for token in (
        'DAY: str = "2026-07-01"',
        "HOURS: int = 24",
        'TABLE_SUFFIX: str = "_replay_test"',
        'SOURCE_WORKSPACE: str = "ws_dataplatform_dev"',
        'PROD_GOLD: str = f"{SOURCE_WORKSPACE}.lh_gold.dbo.gold_demand_hourly"',
        'PROD_SILVER: str = f"{SOURCE_WORKSPACE}.lh_silver.dbo.silver_trips"',
        "run_validate(",
        "validate_table_suffix(TABLE_SUFFIX)",
    ):
        assert token in validate_source, token


def test_shared_dst_guards_and_build_plan() -> None:
    """DST-free windows pass; crossing windows fail before any slice work."""
    aware_start: datetime = shared_split.slot_aware("2026-08-01T0000")
    aware_end: datetime = shared_split.slot_aware("2026-08-01T0030")
    shared_replay.assert_dst_free_window(aware_start, aware_end)
    spring: datetime = shared_split.slot_aware("2026-03-08T0000")
    with pytest.raises(ValueError) as error:
        shared_replay.assert_dst_free_window(spring, spring.replace(hour=12))
    assert "DST transition" in str(error.value)
    plan: shared_replay.ReplayPlan = shared_month.build_plan(
        shared_month.ReplayConfig(
            replay_start="2026-08-01T0000",
            replay_end="2026-08-01T0030",
            services="yellow",
            **REPLAY_TABLES,
        )
    )
    assert plan.slot_count() == 3
    assert plan.services == ("yellow",)
    with pytest.raises(ValueError):
        shared_month.build_plan(
            shared_month.ReplayConfig(
                replay_start="2026-03-08T0000",
                replay_end="2026-03-08T1200",
                services="yellow",
                **REPLAY_TABLES,
            )
        )


def test_replay_config_requires_explicit_table_names() -> None:
    """S27: ReplayConfig rejects omitted or blank table names with a clear error."""
    missing_arguments: dict[str, Any] = {
        "replay_start": "2026-08-01T0000",
        "replay_end": "2026-08-01T0030",
    }
    with pytest.raises(TypeError) as missing_error:
        shared_month.ReplayConfig(**missing_arguments)
    message: str = str(missing_error.value)
    for field_name in (
        "silver_table",
        "gold_table",
        "daily_table",
        "ledger_table",
        "watermark_table",
        "clock_table",
    ):
        assert field_name in message
    with pytest.raises(ValueError, match="silver_table"):
        shared_month.ReplayConfig(
            replay_start="2026-08-01T0000",
            replay_end="2026-08-01T0030",
            **{**REPLAY_TABLES, "silver_table": "  "},
        )


def test_replay_config_keeps_explicit_table_names() -> None:
    """S27: explicit table names remain accepted and preserved on ReplayConfig."""
    config: Any = shared_month.ReplayConfig(
        replay_start="2026-08-01T0000",
        replay_end="2026-08-01T0030",
        **REPLAY_TABLES,
    )
    assert config.silver_table == REPLAY_TABLES["silver_table"]
    assert config.gold_table == REPLAY_TABLES["gold_table"]
    assert config.daily_table == REPLAY_TABLES["daily_table"]
    assert config.ledger_table == REPLAY_TABLES["ledger_table"]
    assert config.watermark_table == REPLAY_TABLES["watermark_table"]
    assert config.clock_table == REPLAY_TABLES["clock_table"]


def test_replay_month_source_embeds_no_workspace_default() -> None:
    """S27: the replay library module contains no workspace-specific default."""
    source: str = _shared_text("replay_month.py")
    for identifier in ("ws_dataplatform_dev", "lh_silver", "lh_gold"):
        assert identifier not in source, identifier


def test_replay_split_reuses_timegrid_and_exposes_month_helpers() -> None:
    """Replay split adds local labels, month bounds and clock-only detection."""
    assert shared_split.month_bounds is timegrid.month_bounds
    assert shared_split.previous_month is timegrid.previous_month
    assert shared_split.replay_month_bounds("2026-08-01T0000") == (
        datetime(2026, 8, 1),
        datetime(2026, 8, 31, 23),
    )
    assert shared_split.is_clock_only("2026-08-31T2345", start_label="2026-08-01T0000") is False
    assert shared_split.is_clock_only("2026-09-01T0000", start_label="2026-08-01T0000") is True
    assertive: datetime = shared_split.slot_to_aware("2026-08-01T0015")
    assert shared_split.local_label(assertive) == "2026-08-01T0015"
    assert shared_split.finalized_local_hour("2026-08-01T1000") == datetime(2026, 8, 1, 7, 0)
    assert shared_split.slot_aware("2026-08-01T0015") == assertive


def test_prepare_pure_helpers_keep_validation_and_manifest_contract() -> None:
    """Preparation validation, URLs, provenance and manifest expectations stay stable."""
    assert shared_prepare.validate_month(" 2026-08 ") == "2026-08"
    with pytest.raises(ValueError):
        shared_prepare.validate_month("2026-13")
    assert shared_prepare.source_url("yellow", "2026-08") == (
        "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-08.parquet"
    )
    assert shared_prepare.provenance_path("/x/y.parquet") == "/x/y.parquet.provenance.json"
    assert shared_prepare.written_matches(10, 10) is True
    assert shared_prepare.written_matches(10, 0) is True
    assert shared_prepare.written_matches(10, 11) is False
    manifest: Path = OPS.parent / "missing-manifest.csv"
    assert shared_prepare.manifest_expectation(
        "yellow", "2026-08", manifest_path=str(manifest)
    ) == {"size": "", "etag": ""}


def test_prepare_manifest_expectation_reads_rows(tmp_path: Path) -> None:
    """The manifest lookup matches service and month and strips ETag quotes.

    Args:
        tmp_path: Temporary directory for the manifest file.
    """
    manifest: Path = tmp_path / "manifest.csv"
    manifest.write_text(
        'service,year_month,size,etag\nyellow,2026-08,123,"abc"\ngreen,2026-08,456,def\n',
        encoding="utf-8",
    )
    found: dict[str, str] = shared_prepare.manifest_expectation(
        "yellow", "2026-08", manifest_path=str(manifest)
    )
    assert found == {"size": "123", "etag": "abc"}
    assert shared_prepare.manifest_expectation("fhv", "2026-08", manifest_path=str(manifest)) == {
        "size": "",
        "etag": "",
    }


class _PrepareExpr:
    """Symbolic Spark column expression evaluated over row mappings."""

    def __init__(self, evaluator: Callable[[dict[str, Any]], Any]) -> None:
        """Store the per-row evaluator.

        Args:
            evaluator: Function returning the expression value for one row.
        """
        self._evaluator: Callable[[dict[str, Any]], Any] = evaluator

    def evaluate(self, row: dict[str, Any]) -> Any:
        """Evaluate the expression for one row.

        Args:
            row: Row values keyed by column name.

        Returns:
            The evaluated expression value.
        """
        return self._evaluator(row)

    def isNull(self) -> _PrepareExpr:
        """Return whether this expression evaluates to a null value.

        Returns:
            The null predicate expression.
        """
        return _PrepareExpr(lambda row: self.evaluate(row) is None)

    def isNotNull(self) -> _PrepareExpr:
        """Return whether this expression evaluates to a non-null value.

        Returns:
            The not-null predicate expression.
        """
        return _PrepareExpr(lambda row: self.evaluate(row) is not None)

    def __ge__(self, other: object) -> _PrepareExpr:
        """Return whether this expression is at least another value.

        Args:
            other: Right operand as an expression or literal.

        Returns:
            The greater-than-or-equal predicate expression.
        """
        return _PrepareExpr(lambda row: _prepare_operand(self, row) >= _prepare_operand(other, row))

    def __lt__(self, other: object) -> _PrepareExpr:
        """Return whether this expression is less than another value.

        Args:
            other: Right operand as an expression or literal.

        Returns:
            The less-than predicate expression.
        """
        return _PrepareExpr(lambda row: _prepare_operand(self, row) < _prepare_operand(other, row))

    def __and__(self, other: object) -> _PrepareExpr:
        """Return the logical conjunction with another predicate.

        Args:
            other: Right predicate as an expression or literal.

        Returns:
            The conjunction expression.
        """
        return _PrepareExpr(
            lambda row: bool(_prepare_operand(self, row)) and bool(_prepare_operand(other, row))
        )

    def __truediv__(self, other: object) -> _PrepareExpr:
        """Return the quotient of this expression and another value.

        Args:
            other: Divisor as an expression or literal.

        Returns:
            The division expression.
        """
        return _PrepareExpr(lambda row: _prepare_operand(self, row) / _prepare_operand(other, row))

    def __mul__(self, other: object) -> _PrepareExpr:
        """Return the product of this expression and another value.

        Args:
            other: Multiplier as an expression or literal.

        Returns:
            The multiplication expression.
        """
        return _PrepareExpr(lambda row: _prepare_operand(self, row) * _prepare_operand(other, row))


def _prepare_operand(value: Any, row: dict[str, Any]) -> Any:
    """Evaluate an expression operand for one row.

    Args:
        value: Expression or literal operand.
        row: Row values keyed by column name.

    Returns:
        The evaluated operand value.
    """
    if isinstance(value, _PrepareExpr):
        return value.evaluate(row)
    return value


def _prepare_epoch_seconds(value: Any) -> int:
    """Convert a naive timestamp or numeric epoch value to epoch seconds.

    Args:
        value: Naive timestamp or numeric epoch value.

    Returns:
        Integer seconds since the UTC epoch.
    """
    if isinstance(value, datetime):
        return int(value.replace(tzinfo=UTC).timestamp())
    return int(value)


class _PrepareFunctions:
    """Fake ``pyspark.sql.functions`` subset for preparation tests."""

    @staticmethod
    def col(name: str) -> _PrepareExpr:
        """Reference a source column.

        Args:
            name: Source column name.

        Returns:
            The column expression.
        """
        return _PrepareExpr(lambda row: row.get(name))

    @staticmethod
    def lit(value: Any) -> _PrepareExpr:
        """Wrap a literal as an expression.

        Args:
            value: Literal value.

        Returns:
            The literal expression.
        """
        return _PrepareExpr(lambda _row: value)

    @staticmethod
    def floor(column: _PrepareExpr) -> _PrepareExpr:
        """Return the largest integer not greater than the value.

        Args:
            column: Numeric expression.

        Returns:
            The floor expression.
        """
        return _PrepareExpr(lambda row: math.floor(_prepare_operand(column, row)))

    @staticmethod
    def unix_timestamp(column: _PrepareExpr) -> _PrepareExpr:
        """Return epoch seconds for a timestamp expression.

        Args:
            column: Timestamp expression.

        Returns:
            The epoch-seconds expression.
        """
        return _PrepareExpr(lambda row: _prepare_epoch_seconds(_prepare_operand(column, row)))

    @staticmethod
    def to_timestamp(column: _PrepareExpr) -> _PrepareExpr:
        """Return a timestamp expression unchanged.

        Args:
            column: Timestamp expression.

        Returns:
            The same timestamp expression.
        """
        return _PrepareExpr(lambda row: _prepare_operand(column, row))

    @staticmethod
    def from_unixtime(column: _PrepareExpr) -> _PrepareExpr:
        """Return a naive UTC timestamp for epoch seconds.

        Args:
            column: Epoch-seconds expression.

        Returns:
            The timestamp expression.
        """
        return _PrepareExpr(
            lambda row: datetime.fromtimestamp(int(_prepare_operand(column, row)), tz=UTC).replace(
                tzinfo=None
            )
        )

    @staticmethod
    def concat(*columns: _PrepareExpr) -> _PrepareExpr:
        """Concatenate expressions as text.

        Args:
            *columns: Expressions to concatenate.

        Returns:
            The concatenated text expression.
        """
        return _PrepareExpr(
            lambda row: "".join(str(_prepare_operand(column, row)) for column in columns)
        )

    @staticmethod
    def substring(column: _PrepareExpr, start: int, length: int) -> _PrepareExpr:
        """Return a one-based substring of a text expression.

        Args:
            column: Text expression.
            start: One-based starting position.
            length: Maximum character count.

        Returns:
            The substring expression.
        """
        return _PrepareExpr(
            lambda row: str(_prepare_operand(column, row))[start - 1 : start - 1 + length]
        )

    @staticmethod
    def date_format(column: _PrepareExpr, pattern: str) -> _PrepareExpr:
        """Format a timestamp expression with a Spark date pattern.

        Args:
            column: Timestamp expression.
            pattern: Spark date format pattern.

        Returns:
            The formatted text expression.
        """
        python_pattern: str = (
            pattern.replace("yyyy", "%Y")
            .replace("MM", "%m")
            .replace("dd", "%d")
            .replace("HH", "%H")
            .replace("mm", "%M")
        )
        return _PrepareExpr(lambda row: _prepare_operand(column, row).strftime(python_pattern))


class _PrepareWriter:
    """Capture prepared parquet writes for assertions."""

    def __init__(
        self,
        rows: list[dict[str, Any]],
        sink: list[tuple[str, list[dict[str, Any]]]],
    ) -> None:
        """Store the rows to write and the shared write log.

        Args:
            rows: Row mappings of the frame being written.
            sink: Shared list recording ``(target, rows)`` writes.
        """
        self._rows: list[dict[str, Any]] = rows
        self._sink: list[tuple[str, list[dict[str, Any]]]] = sink
        self._mode: str = ""

    def mode(self, value: str) -> _PrepareWriter:
        """Set the write mode.

        Args:
            value: Spark write mode.

        Returns:
            The writer itself.
        """
        self._mode = value
        return self

    def partitionBy(self, *columns: str) -> _PrepareWriter:
        """Set the partition columns.

        Args:
            *columns: Partition column names.

        Returns:
            The writer itself.
        """
        return self

    def parquet(self, target: str) -> None:
        """Record the written rows for the target path.

        Args:
            target: Destination parquet path.
        """
        self._sink.append((target, [dict(row) for row in self._rows]))


class _PrepareFrame:
    """Minimal Spark DataFrame double for preparation provenance tests."""

    def __init__(
        self,
        rows: list[dict[str, Any]],
        sink: list[tuple[str, list[dict[str, Any]]]],
    ) -> None:
        """Store the row mappings and shared write log.

        Args:
            rows: Row mappings.
            sink: Shared list recording parquet writes.
        """
        self._rows: list[dict[str, Any]] = [dict(row) for row in rows]
        self._sink: list[tuple[str, list[dict[str, Any]]]] = sink

    def where(self, predicate: _PrepareExpr) -> _PrepareFrame:
        """Filter rows by a predicate expression.

        Args:
            predicate: Predicate evaluated per row.

        Returns:
            A frame with the matching rows.
        """
        return _PrepareFrame([row for row in self._rows if predicate.evaluate(row)], self._sink)

    def withColumn(self, name: str, expression: _PrepareExpr) -> _PrepareFrame:
        """Add or replace a column evaluated per row.

        Args:
            name: Output column name.
            expression: Expression evaluated per row.

        Returns:
            A frame with the new column.
        """
        updated: list[dict[str, Any]] = []
        for row in self._rows:
            copy: dict[str, Any] = dict(row)
            copy[name] = expression.evaluate(row)
            updated.append(copy)
        return _PrepareFrame(updated, self._sink)

    def unionByName(
        self, other: _PrepareFrame, *, allowMissingColumns: bool = False
    ) -> _PrepareFrame:
        """Union rows with another frame, ignoring absent columns.

        Args:
            other: Frame whose rows are appended.
            allowMissingColumns: Accepted for Spark call compatibility.

        Returns:
            The combined frame.
        """
        return _PrepareFrame([*self._rows, *other._rows], self._sink)

    def repartition(self, *expressions: _PrepareExpr) -> _PrepareFrame:
        """Return the frame unchanged for partitioning.

        Args:
            *expressions: Partition expressions.

        Returns:
            The same frame.
        """
        return self

    def select(self, *columns: str) -> _PrepareFrame:
        """Project the requested columns in order.

        Args:
            *columns: Column names.

        Returns:
            The projected frame.
        """
        return _PrepareFrame(
            [{column: row.get(column) for column in columns} for row in self._rows],
            self._sink,
        )

    def distinct(self) -> _PrepareFrame:
        """Remove duplicate rows.

        Returns:
            A frame with distinct rows.
        """
        seen: set[tuple[tuple[str, Any], ...]] = set()
        unique: list[dict[str, Any]] = []
        for row in self._rows:
            key: tuple[tuple[str, Any], ...] = tuple(sorted(row.items()))
            if key not in seen:
                seen.add(key)
                unique.append(row)
        return _PrepareFrame(unique, self._sink)

    def count(self) -> int:
        """Return the row count.

        Returns:
            The number of rows.
        """
        return len(self._rows)

    @property
    def write(self) -> _PrepareWriter:
        """Return a writer capturing the frame rows.

        Returns:
            The fake parquet writer.
        """
        return _PrepareWriter(self._rows, self._sink)


def _install_fake_prepare_pyspark(monkeypatch: pytest.MonkeyPatch) -> None:
    """Install a fake ``pyspark.sql.functions`` module for preparation tests.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    pyspark_module: Any = ModuleType("pyspark")
    sql_module: Any = ModuleType("pyspark.sql")
    functions_module: Any = ModuleType("pyspark.sql.functions")
    functions_module.col = _PrepareFunctions.col
    functions_module.lit = _PrepareFunctions.lit
    functions_module.floor = _PrepareFunctions.floor
    functions_module.unix_timestamp = _PrepareFunctions.unix_timestamp
    functions_module.to_timestamp = _PrepareFunctions.to_timestamp
    functions_module.from_unixtime = _PrepareFunctions.from_unixtime
    functions_module.concat = _PrepareFunctions.concat
    functions_module.substring = _PrepareFunctions.substring
    functions_module.date_format = _PrepareFunctions.date_format
    sql_module.functions = functions_module
    pyspark_module.sql = sql_module
    monkeypatch.setitem(sys.modules, "pyspark", pyspark_module)
    monkeypatch.setitem(sys.modules, "pyspark.sql", sql_module)
    monkeypatch.setitem(sys.modules, "pyspark.sql.functions", functions_module)


def _write_landing_provenance(
    landing_dir: Path,
    service: str,
    month: str,
    *,
    etag: str,
    downloaded_at: str,
) -> str:
    """Write a landing parquet stub and provenance sidecar for a test month.

    Args:
        landing_dir: Temporary landing directory.
        service: Channel name.
        month: ``YYYY-MM`` month.
        etag: Source-file ETag recorded in the sidecar.
        downloaded_at: Source-file download timestamp recorded in the sidecar.

    Returns:
        The source URL recorded in the sidecar.
    """
    url: str = shared_prepare.source_url(service, month)
    (landing_dir / f"{service}_{month}.parquet").write_bytes(b"parquet-placeholder")
    payload: dict[str, Any] = {
        "url": url,
        "size": 19,
        "etag": etag,
        "last_modified": "Mon, 01 Jun 2026 00:00:00 GMT",
        "downloaded_at": downloaded_at,
    }
    (landing_dir / f"{service}_{month}.parquet.provenance.json").write_text(
        json.dumps(payload), encoding="utf-8"
    )
    return url


def test_prepare_service_keeps_per_source_provenance_for_boundary_strays(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """S37: boundary strays keep their own source file's ETag, URL and ingest time.

    Args:
        tmp_path: Temporary directory for landing files.
        monkeypatch: Pytest monkeypatch fixture.
    """
    _install_fake_prepare_pyspark(monkeypatch)
    landing_dir: Path = tmp_path / "landing"
    landing_dir.mkdir()
    current_downloaded: str = "2026-09-02T01:02:03+00:00"
    previous_downloaded: str = "2026-08-02T04:05:06+00:00"
    current_url: str = _write_landing_provenance(
        landing_dir,
        "yellow",
        "2026-08",
        etag="etag-current",
        downloaded_at=current_downloaded,
    )
    previous_url: str = _write_landing_provenance(
        landing_dir,
        "yellow",
        "2026-07",
        etag="etag-previous",
        downloaded_at=previous_downloaded,
    )
    _write_landing_provenance(
        landing_dir,
        "yellow",
        "2026-09",
        etag="etag-next-month",
        downloaded_at="2026-10-02T07:08:09+00:00",
    )
    sink: list[tuple[str, list[dict[str, Any]]]] = []
    frames: dict[str, _PrepareFrame] = {
        "2026-08": _PrepareFrame(
            [
                {
                    "tpep_pickup_datetime": datetime(2026, 8, 15, 12, 7),
                    "fare_amount": 10.0,
                },
                {"tpep_pickup_datetime": None, "fare_amount": 0.0},
            ],
            sink,
        ),
        "2026-07": _PrepareFrame(
            [
                {
                    "tpep_pickup_datetime": datetime(2026, 8, 1, 0, 7),
                    "fare_amount": 5.0,
                },
                {
                    "tpep_pickup_datetime": datetime(2026, 7, 31, 23, 55),
                    "fare_amount": 6.0,
                },
            ],
            sink,
        ),
    }
    loaded: list[tuple[str, str, str]] = []

    def fake_load_month_file(
        spark: Any,
        service: str,
        month: str,
        url: str,
        *,
        landing_dir: str = "",
    ) -> _PrepareFrame:
        """Return the configured synthetic frame and record the request.

        Args:
            spark: Unused fake Spark session.
            service: Channel name.
            month: Requested ``YYYY-MM`` month.
            url: Requested official source URL.
            landing_dir: Mounted landing directory.

        Returns:
            The synthetic raw frame for ``month``.

        Raises:
            AssertionError: If the code requests a month outside the test.
        """
        loaded.append((service, month, url))
        if month not in frames:
            raise AssertionError(f"unexpected month requested: {month}")
        return frames[month]

    monkeypatch.setattr(shared_prepare, "load_month_file", fake_load_month_file)
    summary: dict[str, Any] = shared_prepare.prepare_service(
        object(),
        "yellow",
        month="2026-08",
        replay_root="Files/_replay",
        landing_dir=str(landing_dir),
    )
    assert loaded == [
        ("yellow", "2026-08", current_url),
        ("yellow", "2026-07", previous_url),
    ]
    assert summary["boundary_rows"] == 1
    assert summary["rows"] == 2
    assert summary["slots"] == 2
    assert summary["dropped_null_pickup"] == 1
    assert summary["etag"] == "etag-current"
    assert summary["source_url"] == current_url
    assert summary["previous_month"] == "2026-07"
    assert summary["previous_url"] == previous_url
    assert summary["target"] == "Files/_replay/yellow"
    assert len(sink) == 1
    target: str
    written: list[dict[str, Any]]
    target, written = sink[0]
    assert target == "Files/_replay/yellow"
    by_fare: dict[float, dict[str, Any]] = {row["fare_amount"]: row for row in written}
    assert sorted(by_fare) == [5.0, 10.0]
    current_row: dict[str, Any] = by_fare[10.0]
    assert current_row["service"] == "yellow"
    assert current_row["year_month"] == "2026-08"
    assert current_row["_source_url"] == current_url
    assert current_row["_etag"] == "etag-current"
    assert current_row["_ingested_at"] == current_downloaded
    assert current_row["slice_label"] == "2026-08-15T1200"
    assert current_row["slice_day"] == "2026-08-15"
    boundary_row: dict[str, Any] = by_fare[5.0]
    assert boundary_row["service"] == "yellow"
    assert boundary_row["year_month"] == "2026-07"
    assert boundary_row["_source_url"] == previous_url
    assert boundary_row["_etag"] == "etag-previous"
    assert boundary_row["_ingested_at"] == previous_downloaded
    assert boundary_row["slice_label"] == "2026-08-01T0000"
    assert boundary_row["slice_day"] == "2026-08-01"


def test_prepare_service_keeps_current_only_rows_without_boundary_strays(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Existing prep behavior holds when the previous month has no in-month pickups.

    Args:
        tmp_path: Temporary directory for landing files.
        monkeypatch: Pytest monkeypatch fixture.
    """
    _install_fake_prepare_pyspark(monkeypatch)
    landing_dir: Path = tmp_path / "landing"
    landing_dir.mkdir()
    current_url: str = _write_landing_provenance(
        landing_dir,
        "yellow",
        "2026-08",
        etag="etag-current",
        downloaded_at="2026-09-02T01:02:03+00:00",
    )
    _write_landing_provenance(
        landing_dir,
        "yellow",
        "2026-07",
        etag="etag-previous",
        downloaded_at="2026-08-02T04:05:06+00:00",
    )
    sink: list[tuple[str, list[dict[str, Any]]]] = []
    frames: dict[str, _PrepareFrame] = {
        "2026-08": _PrepareFrame(
            [
                {
                    "tpep_pickup_datetime": datetime(2026, 8, 15, 12, 7),
                    "fare_amount": 10.0,
                }
            ],
            sink,
        ),
        "2026-07": _PrepareFrame(
            [
                {
                    "tpep_pickup_datetime": datetime(2026, 7, 31, 23, 55),
                    "fare_amount": 6.0,
                }
            ],
            sink,
        ),
    }
    loaded: list[str] = []

    def fake_load_month_file(
        spark: Any,
        service: str,
        month: str,
        url: str,
        *,
        landing_dir: str = "",
    ) -> _PrepareFrame:
        """Return the configured synthetic frame and record the month.

        Args:
            spark: Unused fake Spark session.
            service: Channel name.
            month: Requested ``YYYY-MM`` month.
            url: Requested official source URL.
            landing_dir: Mounted landing directory.

        Returns:
            The synthetic raw frame for ``month``.

        Raises:
            AssertionError: If the code requests a month outside the test.
        """
        loaded.append(month)
        if month not in frames:
            raise AssertionError(f"unexpected month requested: {month}")
        return frames[month]

    monkeypatch.setattr(shared_prepare, "load_month_file", fake_load_month_file)
    summary: dict[str, Any] = shared_prepare.prepare_service(
        object(),
        "yellow",
        month="2026-08",
        replay_root="Files/_replay",
        landing_dir=str(landing_dir),
    )
    assert loaded == ["2026-08", "2026-07"]
    assert summary["boundary_rows"] == 0
    assert summary["rows"] == 1
    assert summary["slots"] == 1
    assert summary["target"] == "Files/_replay/yellow"
    assert len(sink) == 1
    target: str
    written: list[dict[str, Any]]
    target, written = sink[0]
    assert target == "Files/_replay/yellow"
    assert len(written) == 1
    row: dict[str, Any] = written[0]
    assert row["service"] == "yellow"
    assert row["year_month"] == "2026-08"
    assert row["_source_url"] == current_url
    assert row["_etag"] == "etag-current"
    assert row["slice_label"] == "2026-08-15T1200"


def test_validate_pure_helpers_keep_day_and_status_contract() -> None:
    """Validation day bounds and status aggregation are pure and deterministic."""
    start: datetime
    end: datetime
    start, end = shared_validate.day_bounds("2026-07-01", 24)
    assert (start, end) == (datetime(2026, 7, 1), datetime(2026, 7, 2))
    with pytest.raises(ValueError):
        shared_validate.day_bounds("not-a-day", 24)
    assert shared_validate.comparison_status(0, 0, 0, 0) == "ok"
    assert shared_validate.comparison_status(1, 0, 0, 0) == "mismatch"
    assert shared_validate.comparison_status(0, 0, 0, 1) == "mismatch"


def test_shared_service_list_and_actionable_guards() -> None:
    """Shared service parsing and actionable-row guards match the tested contract."""
    assert shared_replay.service_list("") == ["yellow", "green", "fhv", "fhvhv"]
    assert shared_replay.service_list("yellow, fhv") == ["yellow", "fhv"]
    with pytest.raises(ValueError) as service_error:
        shared_replay.service_list("tram")
    assert str(service_error.value) == "unknown services: ['tram']"
    rows: list[shared_replay.LedgerRow] = shared_replay.initial_ledger(
        shared_replay.ReplayPlan(
            replay_start=datetime(2026, 8, 1, tzinfo=UTC),
            replay_end=datetime(2026, 8, 1, 0, 15, tzinfo=UTC),
            services=("yellow",),
        )
    )
    with pytest.raises(ValueError):
        shared_replay.next_actionable(rows, now=datetime(2026, 8, 1))
    with pytest.raises(ValueError):
        shared_replay.next_actionable(rows, now=datetime(2026, 8, 1, tzinfo=UTC), retry_cap=0)


def test_ledger_payload_normalizes_timestamps() -> None:
    """Persisted ledger payloads preserve keys and normalize every timestamp."""
    start: datetime = datetime(2026, 8, 1, 0, 0, tzinfo=UTC)
    row: shared_replay.LedgerRow = shared_replay.mark_running(
        shared_replay.LedgerRow(slice_id=start, service="yellow", slice_start=start),
        run_id="run-1",
        now=start,
    )
    payload: dict[str, Any] = shared_replay.ledger_payload(row)
    assert list(payload) == [
        "slice_id",
        "service",
        "slice_start",
        "status",
        "attempts",
        "started_at",
        "ended_at",
        "run_id",
    ]
    assert payload["status"] == "running"
    assert payload["attempts"] == 1
    assert payload["started_at"] == start
    assert payload["ended_at"] is None


def test_shared_schemas_and_sql_builders_pin_replay_semantics() -> None:
    """Schema fields and MERGE/DELETE guards keep their persisted contracts."""
    assert shared_month.LEDGER_FIELDS == (
        ("slice_id", "timestamp"),
        ("service", "string"),
        ("slice_start", "timestamp"),
        ("status", "string"),
        ("attempts", "int"),
        ("started_at", "timestamp"),
        ("ended_at", "timestamp"),
        ("run_id", "string"),
    )
    assert shared_month.WATERMARK_FIELDS == (
        ("service", "string"),
        ("last_hour", "timestamp"),
        ("updated_at", "timestamp"),
        ("run_id", "string"),
    )
    assert shared_month.CLOCK_FIELDS == (
        ("mode", "string"),
        ("simulated_now", "timestamp"),
        ("updated_at", "timestamp"),
        ("run_id", "string"),
    )
    assert shared_month.ledger_write_sql("tbl", "view") == (
        "MERGE INTO tbl AS target USING view AS source "
        "ON target.slice_id = source.slice_id "
        "AND target.service = source.service "
        "WHEN MATCHED AND target.run_id = source.run_id THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *"
    )
    claim: str = shared_month.ledger_claim_sql("tbl", "view", 15)
    assert "MERGE INTO tbl AS target USING view AS source" in claim
    assert "target.status <> 'done'" in claim
    assert "target.status <> 'running'" in claim
    assert "target.started_at IS NULL" in claim
    assert "INTERVAL 15 MINUTES" in claim
    assert "THEN UPDATE SET *" in claim
    assert "WHEN NOT MATCHED THEN INSERT *" in claim
    watermark: str = shared_month.watermark_merge_sql("tbl", "view")
    assert "ON target.service = source.service" in watermark
    assert "source.last_hour >= target.last_hour" in watermark
    assert "(target.run_id = source.run_id) OR (source.updated_at > target.updated_at)" in watermark
    clock: str = shared_month.clock_merge_sql("tbl", "view")
    assert "ON target.mode = source.mode" in clock
    assert "source.simulated_now >= target.simulated_now" in clock
    assert "(target.run_id = source.run_id) OR (source.updated_at > target.updated_at)" in clock
    daily: str = shared_month.daily_merge_sql("tbl", "view")
    assert "ON target.service = source.service AND target.date = source.date" in daily
    assert "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *" in daily
    assert shared_gold.hourly_merge_sql("tbl", "view") == (
        "MERGE INTO tbl AS target USING view AS source "
        "ON target.service = source.service "
        "AND target.pickup_hour = source.pickup_hour "
        "WHEN MATCHED THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *"
    )


def test_progress_and_summary_files_use_the_configured_result_dir(tmp_path: Path) -> None:
    """Progress and summary writers persist their documented files in the result dir.

    Args:
        tmp_path: Temporary directory for the result files.
    """
    start: datetime = datetime(2026, 8, 1, 0, 0, tzinfo=UTC)
    ledger: list[shared_replay.LedgerRow] = shared_replay.initial_ledger(
        shared_replay.ReplayPlan(
            replay_start=start,
            replay_end=start + timedelta(minutes=15),
            services=("yellow",),
        )
    )
    shared_month.write_progress(
        "run-1",
        "accelerated",
        10,
        [
            {
                "slice_id": "2026-08-01T00:00:00+00:00",
                "silver_rows": 3,
                "gold_rows": 2,
            }
        ],
        ledger,
        [],
        result_dir=str(tmp_path),
    )
    progress: dict[str, Any] = json.loads((tmp_path / "progress.json").read_text(encoding="utf-8"))
    assert progress["processed"] == 1
    assert progress["last_slice"] == "2026-08-01T00:00:00+00:00"
    assert progress["silver_rows"] == 3
    assert progress["gold_rows"] == 2
    assert progress["ledger"]["pending"] == 2
    summary: dict[str, Any] = {
        "status": "ok",
        "mode": "manual",
        "service": "yellow",
        "slice_label": "2026-08-01T0000",
    }
    shared_month.write_summary(summary, result_dir=str(tmp_path))
    assert json.loads((tmp_path / "summary.json").read_text(encoding="utf-8")) == summary
    assert (tmp_path / "slice_yellow_2026-08-01T0000.json").is_file()
    shared_month.write_summary(summary, result_dir=str(tmp_path), filename="blocked.json")
    assert (tmp_path / "blocked.json").is_file()


def test_gold_fold_flag_reuses_the_timegrid_rule() -> None:
    """The replay gold row flags only the shared fall-back hour."""
    fall: dict[str, object] = shared_gold.gold_hour_row("yellow", datetime(2026, 11, 1, 1, 0), 1)
    normal: dict[str, object] = shared_gold.gold_hour_row("yellow", datetime(2026, 8, 1, 1, 0), 1)
    assert fall["is_dst_fold"] is True
    assert normal["is_dst_fold"] is False
    assert timegrid.is_dst_fold(datetime(2026, 11, 1, 1, 0)) is True


def test_gold_hour_row_honors_explicit_timezone() -> None:
    """The DST fold flag uses the requested IANA timezone."""
    utc_row: dict[str, object] = shared_gold.gold_hour_row(
        "yellow", datetime(2026, 11, 1, 1, 0), 1, timezone="UTC"
    )
    london_row: dict[str, object] = shared_gold.gold_hour_row(
        "yellow", datetime(2026, 10, 25, 1, 0), 1, timezone="Europe/London"
    )
    assert utc_row["is_dst_fold"] is False
    assert london_row["is_dst_fold"] is True


def test_slot_from_label_rejects_noncanonical_labels() -> None:
    """Malformed slot labels are rejected before replay planning."""
    for label in ("2026-8-1T0000", "2026-08-01T015"):
        with pytest.raises(ValueError):
            shared_split.slot_from_label(label)


def test_shared_modules_keep_the_replay_io_tokens() -> None:
    """Moved Spark-IO and split tokens live in the shared modules, not notebooks."""
    prepare_text: str = _shared_text("replay_prepare.py")
    for token in (
        "d37ci6vzurychx.cloudfront.net/trip-data",
        'partitionBy("slice_day")',
        'repartition(F.col("slice_day"))',
        "unionByName",
        "allowMissingColumns",
        "boundary_rows",
        "previous_error",
    ):
        if token == "previous_error":
            assert token not in prepare_text
        else:
            assert token in prepare_text, token
    month_text: str = _shared_text("replay_month.py")
    for token in (
        "canonical_frame",
        "silver_delete_sql",
        'canonical.select("year_month").distinct()',
        'canonical.write.mode("append")',
        "MERGE INTO {table}",
        "write_daily",
        "unfinished_horizon",
        "source.last_hour >= target.last_hour",
        "source.simulated_now >= target.simulated_now",
        "validate_replay_window",
        "post_run_validation",
        "write_progress",
        "write_summary",
        "progress.json",
        "blocked.json",
        "target.run_id = source.run_id",
    ):
        assert token in month_text, token
    validate_text: str = _shared_text("replay_validate.py")
    for token in ("exceptAll", "silver_rows", "def silver_rows"):
        assert token in validate_text, token
    assert "silver_aggregate" not in validate_text
    split_text: str = _shared_text("replay_split.py")
    for token in ("is_clock_only", "replay_month_bounds", "finalized_local_hours"):
        assert token in split_text, token
    gold_text: str = _shared_text("replay_gold.py")
    for token in ("hours_from_watermark", "gold_hour_row", "is_dst_fold"):
        assert token in gold_text, token
    silver_text: str = _shared_text("replay_silver.py")
    for token in ("YEAR_MONTH_PATTERN", "AND year_month IN (", "def silver_delete_sql"):
        assert token in silver_text, token


class _CanonicalColumn:
    """Symbolic Spark column expression evaluated over row mappings."""

    def __init__(self, op: str, args: tuple[Any, ...], name: str | None = None) -> None:
        """Store one expression node.

        Args:
            op: Expression kind understood by ``_evaluate_canonical``.
            args: Child expressions or literal arguments.
            name: Output column name when selected directly.
        """
        self.op: str = op
        self.args: tuple[Any, ...] = args
        self.name: str | None = name

    def alias(self, name: str) -> _CanonicalColumn:
        """Return the same expression renamed for selection.

        Args:
            name: Output column name.

        Returns:
            A renamed expression.
        """
        return _CanonicalColumn(self.op, self.args, name)

    def cast(self, data_type: str) -> _CanonicalColumn:
        """Return an explicit cast expression.

        Args:
            data_type: Spark SQL type name.

        Returns:
            The cast expression.
        """
        return _CanonicalColumn("cast", (self, data_type))

    def isNull(self) -> _CanonicalColumn:
        """Return whether this expression evaluates to null.

        Returns:
            The null predicate expression.
        """
        return _CanonicalColumn("is_null", (self,))

    def isNotNull(self) -> _CanonicalColumn:
        """Return whether this expression evaluates to a non-null value.

        Returns:
            The not-null predicate expression.
        """
        return _CanonicalColumn("is_not_null", (self,))

    def __add__(self, other: object) -> Any:
        """Return the addition of this expression and another.

        Args:
            other: Right operand.

        Returns:
            The addition expression.
        """
        return _CanonicalColumn("add", (self, _as_column(other)))

    def __sub__(self, other: object) -> Any:
        """Return the subtraction of another expression from this one.

        Args:
            other: Right operand.

        Returns:
            The subtraction expression.
        """
        return _CanonicalColumn("sub", (self, _as_column(other)))

    def __le__(self, other: object) -> Any:
        """Return whether this expression is less than or equal to another.

        Args:
            other: Right operand.

        Returns:
            The less-than-or-equal predicate.
        """
        return _CanonicalColumn("le", (self, _as_column(other)))

    def __gt__(self, other: object) -> Any:
        """Return whether this expression is greater than another.

        Args:
            other: Right operand.

        Returns:
            The greater-than predicate.
        """
        return _CanonicalColumn("gt", (self, _as_column(other)))

    def __and__(self, other: object) -> Any:
        """Return the logical conjunction of two predicates.

        Args:
            other: Right operand.

        Returns:
            The conjunction expression.
        """
        return _CanonicalColumn("and", (self, _as_column(other)))

    def __or__(self, other: object) -> Any:
        """Return the logical disjunction of two predicates.

        Args:
            other: Right operand.

        Returns:
            The disjunction expression.
        """
        return _CanonicalColumn("or", (self, _as_column(other)))


def _as_column(value: Any) -> _CanonicalColumn:
    """Wrap a plain value as a literal column expression.

    Args:
        value: Column expression or literal value.

    Returns:
        The value as a ``_CanonicalColumn``.
    """
    if isinstance(value, _CanonicalColumn):
        return value
    return _CanonicalColumn("lit", (value,))


def _cast_value(value: Any, data_type: str) -> Any:
    """Cast one evaluated value to the requested Spark SQL type.

    Args:
        value: Evaluated value or ``None``.
        data_type: Spark SQL type name.

    Returns:
        The cast value.

    Raises:
        AssertionError: If the cast target is unsupported.
    """
    if value is None:
        return None
    if data_type == "double":
        return float(value)
    if data_type == "int":
        return int(value)
    if data_type == "string":
        return str(value)
    if data_type == "timestamp":
        return value
    raise AssertionError(f"unexpected cast target: {data_type}")


def _evaluate_canonical(expr: _CanonicalColumn, row: dict[str, Any]) -> Any:
    """Evaluate one symbolic canonical expression against a row mapping.

    Args:
        expr: Expression node.
        row: Row values keyed by column name.

    Returns:
        The evaluated value.

    Raises:
        AssertionError: If the expression kind is unknown.
    """
    op: str = expr.op
    args: tuple[Any, ...] = expr.args
    if op == "col":
        return row.get(str(args[0]))
    if op == "lit":
        return args[0]
    if op == "cast":
        return _cast_value(_evaluate_canonical(args[0], row), str(args[1]))
    if op == "coalesce":
        for candidate in args:
            candidate_value: Any = _evaluate_canonical(candidate, row)
            if candidate_value is not None:
                return candidate_value
        return None
    if op == "unix_timestamp":
        timestamp: Any = _evaluate_canonical(args[0], row)
        if timestamp is None:
            return None
        if isinstance(timestamp, datetime):
            return int(timestamp.replace(tzinfo=UTC).timestamp())
        return int(timestamp)
    if op == "array":
        return [_evaluate_canonical(item, row) for item in args]
    if op == "when":
        condition: Any = _evaluate_canonical(args[0], row)
        return _evaluate_canonical(args[1], row) if condition else None
    if op == "filter":
        values: list[Any] = list(_evaluate_canonical(args[0], row))
        predicate: _CanonicalColumn = args[1]
        kept: list[Any] = []
        for value in values:
            scoped: dict[str, Any] = dict(row)
            scoped["__element__"] = value
            if _evaluate_canonical(predicate, scoped):
                kept.append(value)
        return kept
    if op == "is_null":
        return _evaluate_canonical(args[0], row) is None
    if op == "is_not_null":
        return _evaluate_canonical(args[0], row) is not None
    if op in {"add", "sub"}:
        left: Any = _evaluate_canonical(args[0], row)
        right: Any = _evaluate_canonical(args[1], row)
        if left is None or right is None:
            return None
        return left + right if op == "add" else left - right
    if op in {"le", "gt"}:
        left = _evaluate_canonical(args[0], row)
        right = _evaluate_canonical(args[1], row)
        if left is None or right is None:
            return None
        return bool(left <= right) if op == "le" else bool(left > right)
    if op in {"and", "or"}:
        left = _evaluate_canonical(args[0], row)
        right = _evaluate_canonical(args[1], row)
        if op == "and":
            if left is False or right is False:
                return False
        elif left is True or right is True:
            return True
        if left is None or right is None:
            return None
        return bool(left and right) if op == "and" else bool(left or right)
    raise AssertionError(f"unknown canonical expression op: {op}")


class _CanonicalFunctions:
    """Fake ``pyspark.sql.functions`` subset for canonicalization parity tests."""

    @staticmethod
    def col(name: str) -> _CanonicalColumn:
        """Return a source column reference.

        Args:
            name: Source column name.

        Returns:
            The column expression.
        """
        return _CanonicalColumn("col", (name,), name)

    @staticmethod
    def lit(value: Any) -> _CanonicalColumn:
        """Return a literal expression.

        Args:
            value: Literal value.

        Returns:
            The literal expression.
        """
        return _CanonicalColumn("lit", (value,))

    @staticmethod
    def coalesce(*columns: _CanonicalColumn) -> _CanonicalColumn:
        """Return the first non-null argument.

        Args:
            *columns: Candidate expressions.

        Returns:
            The coalesce expression.
        """
        return _CanonicalColumn("coalesce", columns)

    @staticmethod
    def unix_timestamp(column: _CanonicalColumn) -> _CanonicalColumn:
        """Return seconds since the epoch for a timestamp expression.

        Args:
            column: Timestamp expression.

        Returns:
            The epoch-seconds expression.
        """
        return _CanonicalColumn("unix_timestamp", (column,))

    @staticmethod
    def array(*columns: _CanonicalColumn) -> _CanonicalColumn:
        """Build an array expression from element expressions.

        Args:
            *columns: Element expressions.

        Returns:
            The array expression.
        """
        return _CanonicalColumn("array", columns)

    @staticmethod
    def when(condition: _CanonicalColumn, value: _CanonicalColumn) -> _CanonicalColumn:
        """Return a conditional expression valued at ``value`` when true.

        Args:
            condition: Boolean expression.
            value: Result expression when the condition holds.

        Returns:
            The conditional expression.
        """
        return _CanonicalColumn("when", (condition, value))

    @staticmethod
    def filter(
        array: _CanonicalColumn,
        predicate: Callable[[_CanonicalColumn], _CanonicalColumn],
    ) -> _CanonicalColumn:
        """Return an array filtered by a predicate over its element column.

        Args:
            array: Array expression.
            predicate: Callable building the predicate for the element column.

        Returns:
            The filtered-array expression.
        """
        element: _CanonicalColumn = _CanonicalColumn("col", ("__element__",), "__element__")
        return _CanonicalColumn("filter", (array, predicate(element)))


def _install_fake_canonical_pyspark(monkeypatch: pytest.MonkeyPatch) -> None:
    """Install a fake ``pyspark.sql.functions`` module for canonicalization.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    pyspark_module: Any = ModuleType("pyspark")
    sql_module: Any = ModuleType("pyspark.sql")
    functions_module: Any = ModuleType("pyspark.sql.functions")
    functions_module.col = _CanonicalFunctions.col
    functions_module.lit = _CanonicalFunctions.lit
    functions_module.coalesce = _CanonicalFunctions.coalesce
    functions_module.unix_timestamp = _CanonicalFunctions.unix_timestamp
    functions_module.array = _CanonicalFunctions.array
    functions_module.when = _CanonicalFunctions.when
    functions_module.filter = _CanonicalFunctions.filter
    sql_module.functions = functions_module
    pyspark_module.sql = sql_module
    monkeypatch.setitem(sys.modules, "pyspark", pyspark_module)
    monkeypatch.setitem(sys.modules, "pyspark.sql", sql_module)
    monkeypatch.setitem(sys.modules, "pyspark.sql.functions", functions_module)


class _CanonicalFrame:
    """Minimal Spark DataFrame double for canonicalization parity tests."""

    def __init__(self, columns: list[str], rows: list[dict[str, Any]]) -> None:
        """Store the schema columns and row values.

        Args:
            columns: Schema column names.
            rows: Row mappings.
        """
        self.columns: list[str] = list(columns)
        self.rows: list[dict[str, Any]] = [dict(row) for row in rows]

    def select(self, *items: Any) -> _CanonicalFrame:
        """Select columns or expressions over every row, preserving order.

        Args:
            *items: Column names or ``_CanonicalColumn`` expressions.

        Returns:
            The projected frame.
        """
        resolved: list[tuple[str, _CanonicalColumn]] = []
        output_columns: list[str] = []
        for item in items:
            if isinstance(item, str):
                column: _CanonicalColumn = _CanonicalColumn("col", (item,), item)
                name: str = item
            else:
                column = item
                assert item.name is not None, "selected expression has no output name"
                name = item.name
            resolved.append((name, column))
            output_columns.append(name)
        selected: list[dict[str, Any]] = [
            {name: _evaluate_canonical(column, row) for name, column in resolved}
            for row in self.rows
        ]
        return _CanonicalFrame(output_columns, selected)


def _canonical_sample_frames() -> dict[str, _CanonicalFrame]:
    """Build representative raw frames for every service channel.

    Returns:
        Raw frames keyed by service name, with valid, invalid and sparse rows.
    """
    pickup: datetime = datetime(2026, 8, 1, 0, 0)
    metadata: dict[str, Any] = {
        "_source_url": "https://example.test/source.parquet",
        "_etag": "etag-1",
        "_ingested_at": datetime(2026, 8, 1, 0, 5),
        "_batch_id": "batch-1",
    }
    metadata_columns: list[str] = list(metadata)
    yellow_columns: list[str] = [
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "PULocationID",
        "DOLocationID",
        "trip_distance",
        "fare_amount",
        "tip_amount",
        "total_amount",
        "payment_type",
        "Airport_fee",
        "cbd_congestion_fee",
        "VendorID",
        "RatecodeID",
        "year_month",
        *metadata_columns,
    ]
    yellow_rows: list[dict[str, Any]] = [
        {
            "tpep_pickup_datetime": pickup,
            "tpep_dropoff_datetime": pickup + timedelta(minutes=10),
            "PULocationID": 7,
            "DOLocationID": 8,
            "trip_distance": 2.5,
            "fare_amount": 10.0,
            "tip_amount": 2.0,
            "total_amount": 14.0,
            "payment_type": 1,
            "Airport_fee": 0.5,
            "cbd_congestion_fee": 0.25,
            "VendorID": 1,
            "RatecodeID": 1,
            "year_month": "2026-08",
            **metadata,
        },
        {
            "tpep_pickup_datetime": pickup,
            "tpep_dropoff_datetime": pickup,
            "PULocationID": 7,
            "DOLocationID": 8,
            "year_month": "2026-08",
            **metadata,
        },
        {
            "tpep_pickup_datetime": pickup,
            "tpep_dropoff_datetime": pickup + timedelta(hours=3),
            "PULocationID": 7,
            "DOLocationID": 8,
            "year_month": "2026-08",
            **metadata,
        },
        {
            "tpep_pickup_datetime": None,
            "tpep_dropoff_datetime": pickup + timedelta(minutes=5),
            "PULocationID": 7,
            "DOLocationID": 8,
            "year_month": "2026-08",
            **metadata,
        },
    ]
    green_columns: list[str] = [
        "lpep_pickup_datetime",
        "lpep_dropoff_datetime",
        "PULocationID",
        "DOLocationID",
        "trip_distance",
        "fare_amount",
        "tip_amount",
        "total_amount",
        "payment_type",
        "cbd_congestion_fee",
        "VendorID",
        "RatecodeID",
        "trip_type",
        "year_month",
        *metadata_columns,
    ]
    green_rows: list[dict[str, Any]] = [
        {
            "lpep_pickup_datetime": pickup,
            "lpep_dropoff_datetime": pickup + timedelta(minutes=5),
            "PULocationID": 3,
            "DOLocationID": 4,
            "trip_distance": 1.5,
            "fare_amount": 9.0,
            "tip_amount": 1.0,
            "total_amount": 12.0,
            "payment_type": 1,
            "cbd_congestion_fee": 0.25,
            "VendorID": 2,
            "RatecodeID": 1,
            "trip_type": 2,
            "year_month": "2026-08",
            **metadata,
        }
    ]
    fhv_columns: list[str] = [
        "pickup_datetime",
        "dropOff_datetime",
        "PUlocationID",
        "DOlocationID",
        "SR_Flag",
        "year_month",
        *metadata_columns,
    ]
    fhv_rows: list[dict[str, Any]] = [
        {
            "pickup_datetime": pickup,
            "dropOff_datetime": pickup + timedelta(minutes=5),
            "PUlocationID": 10,
            "DOlocationID": 20,
            "SR_Flag": 1,
            "year_month": "2026-08",
            **metadata,
        }
    ]
    fhvhv_columns: list[str] = [
        "pickup_datetime",
        "dropoff_datetime",
        "request_datetime",
        "on_scene_datetime",
        "PULocationID",
        "DOLocationID",
        "trip_miles",
        "base_passenger_fare",
        "tips",
        "tolls",
        "bcf",
        "sales_tax",
        "congestion_surcharge",
        "airport_fee",
        "cbd_congestion_fee",
        "hvfhs_license_num",
        "year_month",
        *metadata_columns,
    ]
    fhvhv_rows: list[dict[str, Any]] = [
        {
            "pickup_datetime": pickup,
            "dropoff_datetime": pickup + timedelta(minutes=8),
            "request_datetime": pickup - timedelta(minutes=5),
            "on_scene_datetime": pickup - timedelta(minutes=1),
            "PULocationID": 3,
            "DOLocationID": 4,
            "trip_miles": 4.2,
            "base_passenger_fare": 10.0,
            "tips": 2.0,
            "tolls": 1.0,
            "bcf": 0.5,
            "sales_tax": 0.8,
            "congestion_surcharge": 2.5,
            "airport_fee": 1.25,
            "cbd_congestion_fee": 0.3,
            "hvfhs_license_num": "HV0003",
            "year_month": "2026-08",
            **metadata,
        },
        {
            "pickup_datetime": pickup,
            "dropoff_datetime": pickup + timedelta(minutes=8),
            "PULocationID": 3,
            "DOLocationID": 4,
            "base_passenger_fare": 5.0,
            "tips": None,
            "year_month": "2026-08",
            **metadata,
        },
    ]
    return {
        "yellow": _CanonicalFrame(yellow_columns, yellow_rows),
        "green": _CanonicalFrame(green_columns, green_rows),
        "fhv": _CanonicalFrame(fhv_columns, fhv_rows),
        "fhvhv": _CanonicalFrame(fhvhv_columns, fhvhv_rows),
    }


def test_replay_canonicalization_delegates_to_shared_silver_adapter(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """S17: replay canonicalization calls the shared bulk implementation.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    sentinel: object = object()
    calls: list[tuple[object, str, int]] = []

    def fake_shared_canonical(df: Any, service: str, *, d_max_seconds: int = 0) -> object:
        """Record the delegated call and return a sentinel frame.

        Args:
            df: Raw frame passed by replay.
            service: Channel name.
            d_max_seconds: Maximum valid duration in seconds.

        Returns:
            The sentinel frame.
        """
        calls.append((df, service, d_max_seconds))
        return sentinel

    raw: _CanonicalFrame = _CanonicalFrame(["year_month"], [{"year_month": "2026-08"}])
    monkeypatch.setattr(silver_spark, "canonical_frame", fake_shared_canonical)
    result: Any = shared_month.canonical_frame(raw, "yellow")
    assert result is sentinel
    assert calls == [(raw, "yellow", shared_month.D_MAX_SECONDS)]


def test_replay_canonicalization_follows_the_shared_service_mappings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """S17: replay canonicalization is driven by the shared service mappings.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    _install_fake_canonical_pyspark(monkeypatch)
    yellow: silver.ServiceMapping = silver.service_mapping("yellow")
    fields: dict[str, silver.FieldSpec] = dict(yellow.fields)
    fields["pu_zone"] = silver.FieldSpec(("SharedZone",), "int")
    updated: silver.ServiceMapping = silver.ServiceMapping(
        pickup=yellow.pickup,
        dropoff=yellow.dropoff,
        fields=fields,
        total_components=yellow.total_components,
    )
    monkeypatch.setitem(silver.SERVICE_MAPPINGS, "yellow", updated)
    raw: _CanonicalFrame = _CanonicalFrame(
        columns=[
            "tpep_pickup_datetime",
            "tpep_dropoff_datetime",
            "SharedZone",
            "year_month",
            "_source_url",
            "_etag",
            "_ingested_at",
            "_batch_id",
        ],
        rows=[
            {
                "tpep_pickup_datetime": datetime(2026, 8, 1, 0, 0),
                "tpep_dropoff_datetime": datetime(2026, 8, 1, 0, 10),
                "SharedZone": 77,
                "year_month": "2026-07",
                "_source_url": "https://example.test/source.parquet",
                "_etag": "etag-1",
                "_ingested_at": datetime(2026, 8, 1, 0, 5),
                "_batch_id": "batch-1",
            }
        ],
    )
    replay_rows: list[dict[str, Any]] = shared_month.canonical_frame(raw, "yellow").rows
    bulk_rows: list[dict[str, Any]] = silver_spark.canonical_frame(raw, "yellow").rows
    assert replay_rows == bulk_rows
    assert replay_rows[0]["pu_zone"] == 77
    assert replay_rows[0]["duration_seconds"] == 600
    assert replay_rows[0]["valid_for_count"] is True


def test_bulk_and_replay_canonicalization_match_for_every_service(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """S17: bulk and replay produce identical canonical rows and column order.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    _install_fake_canonical_pyspark(monkeypatch)
    frames: dict[str, _CanonicalFrame] = _canonical_sample_frames()
    for service, raw in frames.items():
        bulk: _CanonicalFrame = silver_spark.canonical_frame(raw, service)
        replay_frame: _CanonicalFrame = shared_month.canonical_frame(raw, service)
        assert replay_frame.columns == shared_month.CANONICAL_COLUMNS
        assert bulk.columns == shared_month.CANONICAL_COLUMNS
        assert replay_frame.rows == bulk.rows
    yellow_rows: list[dict[str, Any]] = shared_month.canonical_frame(
        frames["yellow"], "yellow"
    ).rows
    assert [row["valid_for_count"] for row in yellow_rows] == [True, False, False, False]
    assert yellow_rows[0]["duration_seconds"] == 600
    assert yellow_rows[0]["airport_fee"] == 0.5
    assert yellow_rows[0]["rejection_reasons"] == []
    assert yellow_rows[1]["rejection_reasons"] == ["duration<=0"]
    assert yellow_rows[2]["rejection_reasons"] == ["duration>D_max"]
    assert yellow_rows[3]["rejection_reasons"] == ["missing_timestamp"]
    green_rows: list[dict[str, Any]] = shared_month.canonical_frame(frames["green"], "green").rows
    assert green_rows[0]["trip_type"] == 2
    assert green_rows[0]["airport_fee"] is None
    fhv_rows: list[dict[str, Any]] = shared_month.canonical_frame(frames["fhv"], "fhv").rows
    assert fhv_rows[0]["pu_zone"] == 10
    assert fhv_rows[0]["do_zone"] == 20
    assert fhv_rows[0]["sr_flag"] == 1
    fhvhv_rows: list[dict[str, Any]] = shared_month.canonical_frame(frames["fhvhv"], "fhvhv").rows
    assert fhvhv_rows[0]["total_amount"] == pytest.approx(18.35)
    assert fhvhv_rows[0]["hvfhs_license_num"] == "HV0003"
    assert fhvhv_rows[1]["total_amount"] == pytest.approx(5.0)


_VALIDATION_PROD_GOLD: str = "ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly"
_VALIDATION_PROD_SILVER: str = "ws_dataplatform_dev.lh_silver.dbo.silver_trips"
_VALIDATION_TABLE_SUFFIX: str = "_replay_test"


class _ValidationPredicate:
    """Predicate evaluated over a row mapping."""

    def __init__(self, matcher: Callable[[dict[str, Any]], bool]) -> None:
        """Store the predicate callable.

        Args:
            matcher: Function returning whether a row matches.
        """
        self._matcher: Callable[[dict[str, Any]], bool] = matcher

    def matches(self, row: dict[str, Any]) -> bool:
        """Evaluate the predicate for one row.

        Args:
            row: Row mapping.

        Returns:
            Whether the row matches.
        """
        return self._matcher(row)


class _ValidationColumn:
    """Column reference supporting the comparisons used by replay validation."""

    def __init__(self, name: str) -> None:
        """Store the referenced column name.

        Args:
            name: Column name.
        """
        self.name: str = name

    def value(self, row: dict[str, Any]) -> Any:
        """Return this column's value for one row.

        Args:
            row: Row mapping.

        Returns:
            The column value, or ``None`` when absent.
        """
        return row.get(self.name)

    def __ge__(self, other: Any) -> _ValidationPredicate:
        """Build a greater-than-or-equal predicate.

        Args:
            other: Literal or column expression to compare against.

        Returns:
            The comparison predicate.
        """
        return _ValidationPredicate(
            lambda row: _validation_operand(self, row) >= _validation_operand(other, row)
        )

    def __lt__(self, other: Any) -> _ValidationPredicate:
        """Build a less-than predicate.

        Args:
            other: Literal or column expression to compare against.

        Returns:
            The comparison predicate.
        """
        return _ValidationPredicate(
            lambda row: _validation_operand(self, row) < _validation_operand(other, row)
        )

    def isin(self, values: list[Any]) -> _ValidationPredicate:
        """Build a membership predicate.

        Args:
            values: Candidate values.

        Returns:
            The membership predicate.
        """
        return _ValidationPredicate(lambda row: _validation_operand(self, row) in values)


def _validation_operand(value: Any, row: dict[str, Any]) -> Any:
    """Evaluate a literal or column operand for one row.

    Args:
        value: Literal value or ``_ValidationColumn``.
        row: Row mapping.

    Returns:
        The evaluated operand value.
    """
    if isinstance(value, _ValidationColumn):
        return value.value(row)
    return value


class _ValidationFunctions:
    """Fake ``pyspark.sql.functions`` subset for replay validation tests."""

    @staticmethod
    def col(name: str) -> _ValidationColumn:
        """Return a column reference.

        Args:
            name: Column name.

        Returns:
            The column reference.
        """
        return _ValidationColumn(name)

    @staticmethod
    def lit(value: Any) -> Any:
        """Return a literal expression value.

        Args:
            value: Literal value.

        Returns:
            The literal value itself.
        """
        return value


class _ValidationFrame:
    """Minimal Spark DataFrame double for replay validation tests."""

    def __init__(self, columns: list[str], rows: list[dict[str, Any]]) -> None:
        """Store the schema columns and row mappings.

        Args:
            columns: Column names in schema order.
            rows: Row mappings.
        """
        self._columns: list[str] = list(columns)
        self._rows: list[dict[str, Any]] = [dict(row) for row in rows]

    def where(self, predicate: _ValidationPredicate) -> _ValidationFrame:
        """Filter rows by a predicate.

        Args:
            predicate: Predicate to evaluate per row.

        Returns:
            A frame with the matching rows.
        """
        matching: list[dict[str, Any]] = [row for row in self._rows if predicate.matches(row)]
        return _ValidationFrame(self._columns, matching)

    def select(self, *columns: str) -> _ValidationFrame:
        """Project the requested columns in order.

        Args:
            *columns: Column names to keep.

        Returns:
            A frame with only the selected columns.

        Raises:
            AssertionError: If a requested column is not in the schema.
        """
        missing: list[str] = [column for column in columns if column not in self._columns]
        if missing:
            raise AssertionError(f"unknown columns: {missing}")
        rows: list[dict[str, Any]] = [
            {column: row.get(column) for column in columns} for row in self._rows
        ]
        return _ValidationFrame(list(columns), rows)

    def count(self) -> int:
        """Return the row count.

        Returns:
            The number of rows.
        """
        return len(self._rows)

    def exceptAll(self, other: _ValidationFrame) -> _ValidationFrame:
        """Return the multiset difference of this frame and another.

        Args:
            other: Frame whose rows are subtracted from this frame.

        Returns:
            A frame with rows that have no matching row in ``other``.

        Raises:
            AssertionError: If the two frames have different column schemas.
        """
        if self._columns != other._columns:
            raise AssertionError(f"exceptAll column mismatch: {self._columns} != {other._columns}")
        remaining: list[tuple[Any, ...]] = [
            tuple(row.get(column) for column in other._columns) for row in other._rows
        ]
        missing: list[dict[str, Any]] = []
        for row in self._rows:
            key: tuple[Any, ...] = tuple(row.get(column) for column in self._columns)
            if key in remaining:
                remaining.remove(key)
            else:
                missing.append(dict(row))
        return _ValidationFrame(self._columns, missing)

    def limit(self, count: int) -> _ValidationFrame:
        """Return at most ``count`` rows.

        Args:
            count: Maximum number of rows.

        Returns:
            A frame with at most ``count`` rows.
        """
        return _ValidationFrame(self._columns, self._rows[:count])

    def toPandas(self) -> pd.DataFrame:
        """Return the rows as a pandas DataFrame.

        Returns:
            A DataFrame with the frame schema and rows.
        """
        return pd.DataFrame(self._rows, columns=self._columns)


class _ValidationReader:
    """Fake Spark reader returning configured table frames."""

    def __init__(self, tables: dict[str, list[dict[str, Any]]]) -> None:
        """Store the table rows.

        Args:
            tables: Row mappings keyed by qualified table name.
        """
        self._tables: dict[str, list[dict[str, Any]]] = tables

    def table(self, name: str) -> _ValidationFrame:
        """Return a frame for one configured table.

        Args:
            name: Qualified table name.

        Returns:
            The table frame.

        Raises:
            AssertionError: If the table is not configured.
        """
        if name not in self._tables:
            raise AssertionError(f"unexpected table: {name}")
        rows: list[dict[str, Any]] = self._tables[name]
        columns: list[str] = []
        for row in rows:
            for column in row:
                if column not in columns:
                    columns.append(column)
        return _ValidationFrame(columns, rows)


class _ValidationSpark:
    """Minimal Spark session double for replay validation tests."""

    def __init__(self, tables: dict[str, list[dict[str, Any]]]) -> None:
        """Configure the table reader.

        Args:
            tables: Row mappings keyed by qualified table name.
        """
        self.read: _ValidationReader = _ValidationReader(tables)


def _install_fake_validation_pyspark(monkeypatch: pytest.MonkeyPatch) -> None:
    """Install a fake ``pyspark.sql.functions`` module for validation tests.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    pyspark_module: Any = ModuleType("pyspark")
    sql_module: Any = ModuleType("pyspark.sql")
    functions_module: Any = ModuleType("pyspark.sql.functions")
    functions_module.col = _ValidationFunctions.col
    functions_module.lit = _ValidationFunctions.lit
    sql_module.functions = functions_module
    pyspark_module.sql = sql_module
    monkeypatch.setitem(sys.modules, "pyspark", pyspark_module)
    monkeypatch.setitem(sys.modules, "pyspark.sql", sql_module)
    monkeypatch.setitem(sys.modules, "pyspark.sql.functions", functions_module)


def _validation_silver_row(**overrides: Any) -> dict[str, Any]:
    """Build a canonical silver row for replay equivalence tests.

    Args:
        **overrides: Column values replacing the defaults.

    Returns:
        A row mapping covering every canonical silver column.
    """
    row: dict[str, Any] = {column: None for column in silver.CANONICAL_COLUMNS}
    row.update(
        {
            "service": "yellow",
            "year_month": "2026-07",
            "pickup_ts": datetime(2026, 7, 1, 0, 30),
            "dropoff_ts": datetime(2026, 7, 1, 0, 40),
            "pu_zone": 7,
            "do_zone": 8,
            "trip_miles": 2.5,
            "duration_seconds": 600,
            "fare_amount": 10.0,
            "tip_amount": 2.0,
            "total_amount": 14.0,
            "payment_type": 1,
            "airport_fee": 0.5,
            "cbd_fee": 0.25,
            "vendor_id": 1,
            "ratecode_id": 1,
            "valid_for_count": True,
            "rejection_reasons": [],
            "_source_url": "https://example.test/yellow_tripdata_2026-07.parquet",
            "_etag": "etag-yellow-2026-07",
            "_ingested_at": "2026-12-01T00:05:00+00:00",
            "_batch_id": "yellow-2026-07-bulk",
        }
    )
    row.update(overrides)
    return row


def _validation_gold_row(**overrides: Any) -> dict[str, Any]:
    """Build a canonical gold hourly row for replay equivalence tests.

    Args:
        **overrides: Column values replacing the defaults.

    Returns:
        A row mapping covering every canonical gold column.
    """
    row: dict[str, Any] = {column: None for column in shared_gold.GOLD_COLUMNS}
    row.update(
        {
            "service": "yellow",
            "pickup_hour": datetime(2026, 7, 1, 0, 0),
            "trips": 12,
            "year_month": "2026-07",
            "hour_of_day": 0,
            "weekday_iso": 3,
            "iso_year": 2026,
            "iso_week": 27,
            "is_dst_fold": False,
        }
    )
    row.update(overrides)
    return row


def _validation_tables(
    *,
    bulk_gold: list[dict[str, Any]],
    replay_gold: list[dict[str, Any]],
    bulk_silver: list[dict[str, Any]],
    replay_silver: list[dict[str, Any]],
) -> dict[str, list[dict[str, Any]]]:
    """Build the qualified table mapping consumed by the fake Spark reader.

    Args:
        bulk_gold: Bulk gold rows.
        replay_gold: Replay gold rows.
        bulk_silver: Bulk silver rows.
        replay_silver: Replay silver rows.

    Returns:
        Row lists keyed by qualified table name.
    """
    return {
        _VALIDATION_PROD_GOLD: bulk_gold,
        f"{_VALIDATION_PROD_GOLD}{_VALIDATION_TABLE_SUFFIX}": replay_gold,
        _VALIDATION_PROD_SILVER: bulk_silver,
        f"{_VALIDATION_PROD_SILVER}{_VALIDATION_TABLE_SUFFIX}": replay_silver,
    }


def _run_validation(spark: _ValidationSpark, result_dir: Path) -> dict[str, Any]:
    """Run Validate_Replay equivalence against a fake Spark session.

    Args:
        spark: Fake Spark session configured with bulk and replay tables.
        result_dir: Directory for the validation summary artifact.

    Returns:
        The validation summary.
    """
    return shared_validate.run_validate(
        spark,
        day="2026-07-01",
        hours=24,
        table_suffix=_VALIDATION_TABLE_SUFFIX,
        services_raw="yellow",
        prod_gold=_VALIDATION_PROD_GOLD,
        prod_silver=_VALIDATION_PROD_SILVER,
        result_dir=str(result_dir),
    )


def test_validate_replay_silver_equivalence_ignores_ingest_metadata(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """S24: equivalent silver data passes despite differing ingest metadata.

    Args:
        tmp_path: Temporary result directory.
        monkeypatch: Pytest monkeypatch fixture.
    """
    _install_fake_validation_pyspark(monkeypatch)
    bulk_silver: dict[str, Any] = _validation_silver_row()
    replay_silver: dict[str, Any] = _validation_silver_row(
        _ingested_at="2026-12-02T03:04:05+00:00",
        _batch_id="yellow-2026-07-replay",
    )
    spark: _ValidationSpark = _ValidationSpark(
        _validation_tables(
            bulk_gold=[_validation_gold_row()],
            replay_gold=[_validation_gold_row()],
            bulk_silver=[bulk_silver],
            replay_silver=[replay_silver],
        )
    )
    summary: dict[str, Any] = _run_validation(spark, tmp_path)
    assert summary["status"] == "ok"
    assert summary["silver"] == {
        "bulk_rows": 1,
        "replay_rows": 1,
        "missing": 0,
        "extra": 0,
        "missing_sample": [],
        "extra_sample": [],
    }
    assert summary["gold"]["missing"] == 0
    assert summary["gold"]["extra"] == 0
    written: dict[str, Any] = json.loads(
        (tmp_path / "validate_summary.json").read_text(encoding="utf-8")
    )
    assert written["status"] == "ok"


def test_validate_replay_silver_equivalence_fails_on_canonical_difference(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """S24: a canonical silver data difference still fails equivalence.

    Args:
        tmp_path: Temporary result directory.
        monkeypatch: Pytest monkeypatch fixture.
    """
    _install_fake_validation_pyspark(monkeypatch)
    bulk_silver: dict[str, Any] = _validation_silver_row()
    replay_silver: dict[str, Any] = _validation_silver_row(
        trip_miles=9.5,
        _ingested_at="2026-12-02T03:04:05+00:00",
        _batch_id="yellow-2026-07-replay",
    )
    spark: _ValidationSpark = _ValidationSpark(
        _validation_tables(
            bulk_gold=[_validation_gold_row()],
            replay_gold=[_validation_gold_row()],
            bulk_silver=[bulk_silver],
            replay_silver=[replay_silver],
        )
    )
    summary: dict[str, Any] = _run_validation(spark, tmp_path)
    assert summary["status"] == "mismatch"
    assert summary["silver"]["missing"] == 1
    assert summary["silver"]["extra"] == 1
    assert summary["silver"]["missing_sample"][0]["trip_miles"] == 2.5
    assert summary["silver"]["extra_sample"][0]["trip_miles"] == 9.5
    assert summary["gold"]["missing"] == 0
    assert summary["gold"]["extra"] == 0


def test_validate_replay_gold_equivalence_still_compares_gold_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """S24: gold equivalence still fails when a gold row differs.

    Args:
        tmp_path: Temporary result directory.
        monkeypatch: Pytest monkeypatch fixture.
    """
    _install_fake_validation_pyspark(monkeypatch)
    bulk_silver: dict[str, Any] = _validation_silver_row()
    spark: _ValidationSpark = _ValidationSpark(
        _validation_tables(
            bulk_gold=[_validation_gold_row()],
            replay_gold=[_validation_gold_row(trips=13)],
            bulk_silver=[bulk_silver],
            replay_silver=[dict(bulk_silver)],
        )
    )
    summary: dict[str, Any] = _run_validation(spark, tmp_path)
    assert summary["status"] == "mismatch"
    assert summary["gold"]["missing"] == 1
    assert summary["gold"]["extra"] == 1
    assert summary["silver"]["missing"] == 0
    assert summary["silver"]["extra"] == 0
