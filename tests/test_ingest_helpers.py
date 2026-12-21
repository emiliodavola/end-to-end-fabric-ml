"""Tests for the bronze ingestion audit-log helpers."""

from __future__ import annotations

import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import ingest_helpers
import pandas as pd
import pytest

from fabric_forecast import ingest, ingest_spark

ROOT: Path = Path(__file__).resolve().parents[1]
VALID_YELLOW_URL: str = (
    "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-07.parquet"
)
VALID_GREEN_URL: str = (
    "https://d37ci6vzurychx.cloudfront.net/trip-data/green_tripdata_2026-07.parquet"
)
INVALID_MANIFEST_CASES: list[tuple[str, str, str, str]] = [
    ("yellow", "2026-07' OR '1'='1", VALID_YELLOW_URL, "invalid month"),
    ("yellow'; DROP TABLE bronze_yellow; --", "2026-07", VALID_YELLOW_URL, "invalid service"),
    (
        "yellow",
        "2026-07",
        "https://evil.example/trip-data/yellow_tripdata_2026-07.parquet",
        "invalid manifest url",
    ),
    (
        "yellow",
        "2026-07",
        "https://d37ci6vzurychx.cloudfront.net/other/yellow_tripdata_2026-07.parquet",
        "invalid manifest url",
    ),
    (
        "yellow",
        "2026-07",
        "https://d37ci6vzurychx.cloudfront.net/trip-data/../../yellow_tripdata_2026-07.parquet",
        "invalid manifest url",
    ),
    (
        "yellow",
        "2026-07",
        "http://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-07.parquet",
        "invalid manifest url",
    ),
    (
        "yellow",
        "2026-07",
        "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-07.parquet?x=1",
        "invalid manifest url",
    ),
]


def _field(name: str, type_name: str) -> SimpleNamespace:
    """Build a fake Spark schema field.

    Args:
        name: Column name.
        type_name: Spark type name returned by ``typeName()``.

    Returns:
        A namespace with ``name`` and ``dataType.typeName()``.
    """
    return SimpleNamespace(name=name, dataType=SimpleNamespace(typeName=lambda: type_name))


class _ColumnsFrame:
    """Minimal frame that records dropped columns."""

    def __init__(self, columns: list[str], fields: list[SimpleNamespace]) -> None:
        """Store the frame columns and schema fields.

        Args:
            columns: Present column names.
            fields: Fake Spark schema fields.
        """
        self.columns: list[str] = columns
        self.schema: SimpleNamespace = SimpleNamespace(fields=fields)

    def drop(self, column: str) -> _ColumnsFrame:
        """Remove one column from the frame.

        Args:
            column: Column name to remove.

        Returns:
            This frame after the column is removed.
        """
        self.columns = [name for name in self.columns if name != column]
        return self


def test_success_log_row_has_present_status_and_no_reason() -> None:
    """A successful ingestion builds a complete present row."""
    row: tuple[object, ...] = ingest_helpers.success_log_row(
        service="yellow",
        year_month="2026-07",
        url="https://example.test/yellow.parquet",
        size_bytes=123,
        etag="abc",
        last_modified="Tue",
        row_count=7,
        ingested_at="2026-12-18T00:00:00+00:00",
        batch_id="yellow-2026-07-12345678",
    )
    data: dict[str, Any] = ingest_helpers.row_as_dict(row)
    assert data["status"] == "present"
    assert data["reason"] == ""
    assert data["row_count"] == 7
    assert len(row) == len(ingest_helpers.LOG_COLUMNS)


def test_failure_log_row_persists_status_and_reason() -> None:
    """A failed attempt is represented as a failed Delta log row."""
    row: tuple[object, ...] = ingest_helpers.failure_log_row(
        service="fhvhv",
        year_month="2026-07",
        url="https://example.test/fhvhv.parquet",
        size_bytes=-1,
        etag="",
        last_modified="",
        ingested_at="2026-12-18T00:00:00+00:00",
        batch_id="fhvhv-2026-07-abcdef12",
        reason="size mismatch",
    )
    data: dict[str, Any] = ingest_helpers.row_as_dict(row)
    assert data["status"] == "failed"
    assert data["reason"] == "size mismatch"
    assert data["size_bytes"] == 0
    assert data["row_count"] == 0
    assert ingest_helpers.keys_replaced_by([row]) == {("fhvhv", "2026-07")}
    with pytest.raises(ValueError):
        ingest_helpers.row_as_dict(row[:-1])


def test_ingest_notebook_delegates_batching_and_failures_to_shared_adapter() -> None:
    """The notebook delegates batched log writes and failure rows to shared code."""
    text: str = (
        ROOT / "fabric/dataplatform/bronze/Ingest_Bronze.Notebook/notebook-content.py"
    ).read_text(encoding="utf-8")
    adapter_text: str = (ROOT / "src/fabric_forecast/ingest_spark.py").read_text(encoding="utf-8")
    assert "run_bronze_ingest" in text
    assert "select_manifest" in text
    assert "manifest coverage is incomplete" in text
    assert "def " not in text
    assert "LOG_SCHEMA" in adapter_text
    assert "failure_log_row" in adapter_text
    assert ".limit(1).count() > 0" in adapter_text
    assert ".limit(src_count + 1)" in adapter_text
    assert adapter_text.count("saveAsTable(log_table)") == 1


def test_missing_target_columns_reports_required_columns_only() -> None:
    """Void target columns are optional; missing required columns are sorted."""
    target_fields: dict[str, Any] = {
        "zeta": SimpleNamespace(typeName=lambda: "double"),
        "alpha": SimpleNamespace(typeName=lambda: "string"),
        "legacy": SimpleNamespace(typeName=lambda: "void"),
        "present": SimpleNamespace(typeName=lambda: "int"),
    }
    assert ingest_spark.missing_target_columns(["present"], target_fields) == ["alpha", "zeta"]
    assert ingest_spark.missing_target_columns(["present", "alpha", "zeta"], target_fields) == []


def test_missing_target_column_fails_instead_of_null_filling() -> None:
    """A source missing a target column raises a clear ingestion failure."""
    fields: list[SimpleNamespace] = [
        _field("service", "string"),
        _field("fare_amount", "double"),
        _field("airport_fee", "double"),
        _field("legacy_void", "void"),
    ]
    spark: SimpleNamespace = SimpleNamespace(
        catalog=SimpleNamespace(tableExists=lambda table: True),
        table=lambda table: SimpleNamespace(schema=SimpleNamespace(fields=fields)),
    )
    enriched: SimpleNamespace = SimpleNamespace(columns=["service", "fare_amount"])
    with pytest.raises(
        ValueError, match=r"missing target columns in source for bronze_yellow: airport_fee"
    ):
        ingest_spark._align_to_target_schema(
            spark, enriched, "bronze_yellow", 10, 0.01, SimpleNamespace()
        )


def test_align_without_existing_table_still_drops_void_columns() -> None:
    """The create-table alignment path keeps its void-column cleanup."""
    frame: _ColumnsFrame = _ColumnsFrame(
        ["service", "legacy_void"],
        [_field("service", "string"), _field("legacy_void", "void")],
    )
    spark: SimpleNamespace = SimpleNamespace(
        catalog=SimpleNamespace(tableExists=lambda table: False)
    )
    aligned: Any = ingest_spark._align_to_target_schema(
        spark, frame, "bronze_yellow", 3, 0.01, SimpleNamespace()
    )
    assert aligned is frame
    assert aligned.columns == ["service"]


class _FakeSparkLiteral:
    """Literal wrapper returned by the fake Spark functions module."""

    def __init__(self, value: Any) -> None:
        """Store the literal value.

        Args:
            value: Literal value.
        """
        self.value: Any = value


def _fake_lit(value: Any) -> _FakeSparkLiteral:
    """Return a fake Spark literal.

    Args:
        value: Literal value.

    Returns:
        The literal wrapper.
    """
    return _FakeSparkLiteral(value)


class _FakeSparkCondition:
    """Recorded equality condition for Spark filter-expression tests."""

    def __init__(self, column: str, value: Any) -> None:
        """Store the compared column name and value.

        Args:
            column: Column name in the comparison.
            value: Value compared against the column.
        """
        self.column: str = column
        self.value: Any = value


class _FakeSparkColumn:
    """Column reference returned by the fake Spark functions module."""

    def __init__(self, name: str) -> None:
        """Store the referenced column name.

        Args:
            name: Column name.
        """
        self.name: str = name

    def __eq__(self, other: object) -> Any:
        """Build a fake equality condition for a column comparison.

        Args:
            other: Value compared against the column.

        Returns:
            The fake condition capturing the column and value.
        """
        return _FakeSparkCondition(self.name, other)


def _fake_col(name: str) -> _FakeSparkColumn:
    """Return a fake Spark column reference.

    Args:
        name: Column name.

    Returns:
        The column double.
    """
    return _FakeSparkColumn(name)


class _FakeLogWriter:
    """Writer double recording audit-log overwrites."""

    def __init__(
        self,
        rows: list[dict[str, Any]],
        tables: dict[str, list[dict[str, Any]]],
    ) -> None:
        """Store the rows and shared fake table state.

        Args:
            rows: Rows to persist.
            tables: Shared fake tables keyed by table name.
        """
        self.rows: list[dict[str, Any]] = [dict(row) for row in rows]
        self.tables: dict[str, list[dict[str, Any]]] = tables
        self.mode_name: str = "overwrite"

    def mode(self, mode: str) -> _FakeLogWriter:
        """Record the Spark write mode.

        Args:
            mode: Spark write mode.

        Returns:
            This writer.
        """
        self.mode_name = mode
        return self

    def partitionBy(self, *columns: str) -> _FakeLogWriter:
        """Accept the partition columns.

        Args:
            *columns: Partition column names.

        Returns:
            This writer.
        """
        return self

    def format(self, format_name: str) -> _FakeLogWriter:
        """Accept the output format name.

        Args:
            format_name: Format name.

        Returns:
            This writer.
        """
        return self

    def saveAsTable(self, table: str) -> None:
        """Persist the rows into shared fake table state.

        Args:
            table: Target table name.
        """
        if self.mode_name == "overwrite":
            self.tables[table] = [dict(row) for row in self.rows]
        else:
            self.tables.setdefault(table, []).extend(dict(row) for row in self.rows)


class _FakeLogFrame:
    """Frame double supporting audit-log selection, merge and writes."""

    def __init__(
        self,
        rows: list[dict[str, Any]],
        columns: list[str],
        tables: dict[str, list[dict[str, Any]]],
        where_conditions: list[Any] | None = None,
    ) -> None:
        """Store rows, column names and shared fake table state.

        Args:
            rows: Row mappings in the frame.
            columns: Frame column names.
            tables: Shared fake tables keyed by table name.
            where_conditions: Optional shared list collecting ``where`` arguments.
        """
        self.rows: list[dict[str, Any]] = [dict(row) for row in rows]
        self.columns: list[str] = list(columns)
        self.tables: dict[str, list[dict[str, Any]]] = tables
        self.where_conditions: list[Any] = where_conditions if where_conditions is not None else []

    def select(self, *columns: str) -> _FakeLogFrame:
        """Return a frame projected to the requested columns.

        Args:
            *columns: Column names to keep.

        Returns:
            The projected frame.
        """
        return _FakeLogFrame(
            [{column: row.get(column) for column in columns} for row in self.rows],
            list(columns),
            self.tables,
            self.where_conditions,
        )

    def withColumn(self, name: str, value: Any) -> _FakeLogFrame:
        """Return a frame with one added or replaced column.

        Args:
            name: Column name to add or replace.
            value: Literal-like column value.

        Returns:
            The updated frame.
        """
        literal: Any = value.value if isinstance(value, _FakeSparkLiteral) else value
        rows: list[dict[str, Any]] = [{**row, name: literal} for row in self.rows]
        columns: list[str] = list(self.columns)
        if name not in columns:
            columns.append(name)
        return _FakeLogFrame(rows, columns, self.tables, self.where_conditions)

    def where(self, condition: Any) -> _FakeLogFrame:
        """Record a filter condition and return the same frame.

        Args:
            condition: Filter condition passed by the adapter.

        Returns:
            This frame.
        """
        self.where_conditions.append(condition)
        return self

    def limit(self, count: int) -> _FakeLogFrame:
        """Accept a row limit without changing the frame.

        Args:
            count: Maximum number of rows requested.

        Returns:
            This frame.
        """
        return self

    def count(self) -> int:
        """Return the number of stored rows.

        Returns:
            Row count of the frame.
        """
        return len(self.rows)

    def join(self, other: _FakeLogFrame, columns: list[str], how: str) -> _FakeLogFrame:
        """Apply the left-anti key exclusion used by the audit-log merge.

        Args:
            other: Right frame providing keys to exclude.
            columns: Join key column names.
            how: Join type; only ``left_anti`` is supported.

        Returns:
            The filtered frame.

        Raises:
            AssertionError: If another join type is requested.
        """
        if how != "left_anti":
            raise AssertionError(f"unexpected join type: {how}")
        excluded: set[tuple[Any, ...]] = {
            tuple(row.get(column) for column in columns) for row in other.rows
        }
        return _FakeLogFrame(
            [
                row
                for row in self.rows
                if tuple(row.get(column) for column in columns) not in excluded
            ],
            self.columns,
            self.tables,
            self.where_conditions,
        )

    def unionByName(self, other: _FakeLogFrame) -> _FakeLogFrame:
        """Append another frame's rows.

        Args:
            other: Frame whose rows are appended.

        Returns:
            The combined frame.
        """
        return _FakeLogFrame(
            self.rows + other.rows, self.columns, self.tables, self.where_conditions
        )

    def collect(self) -> list[dict[str, Any]]:
        """Return the frame rows.

        Returns:
            Row mappings.
        """
        return [dict(row) for row in self.rows]

    @property
    def write(self) -> _FakeLogWriter:
        """Return a writer bound to this frame and its shared table state.

        Returns:
            The writer double.
        """
        return _FakeLogWriter(self.rows, self.tables)


class _FakeIngestSpark:
    """Spark session double for the bronze ingestion loop and audit writes."""

    def __init__(self, tables: dict[str, list[dict[str, Any]]] | None = None) -> None:
        """Store shared fake table state and minimal config/catalog doubles.

        Args:
            tables: Initial fake tables keyed by table name.
        """
        self.tables: dict[str, list[dict[str, Any]]] = {
            name: [dict(row) for row in rows] for name, rows in (tables or {}).items()
        }
        self.conf: SimpleNamespace = SimpleNamespace(set=lambda key, value: None)
        self.catalog: SimpleNamespace = SimpleNamespace(
            tableExists=lambda name: name in self.tables
        )
        self.where_conditions: list[Any] = []
        self.sql_statements: list[str] = []

    def table(self, name: str) -> _FakeLogFrame:
        """Return a frame over the stored table rows.

        Args:
            name: Table name.

        Returns:
            A frame over the table's rows.
        """
        rows: list[dict[str, Any]] = self.tables.get(name, [])
        columns: list[str] = list(rows[0].keys()) if rows else list(ingest_helpers.LOG_COLUMNS)
        return _FakeLogFrame(rows, columns, self.tables, self.where_conditions)

    def sql(self, statement: str) -> None:
        """Record a SQL statement executed by the adapter.

        Args:
            statement: SQL statement text.
        """
        self.sql_statements.append(statement)

    def createDataFrame(
        self,
        data: list[tuple[object, ...]],
        schema: str = "",
    ) -> _FakeLogFrame:
        """Create a frame from audit row tuples and a schema string.

        Args:
            data: Row tuples in schema order.
            schema: Comma-separated Spark schema fields.

        Returns:
            A frame with tuple rows mapped to column names.
        """
        columns: list[str] = [part.strip().split()[0] for part in schema.split(",") if part.strip()]
        rows: list[dict[str, Any]] = [dict(zip(columns, row, strict=True)) for row in data]
        return _FakeLogFrame(rows, columns, self.tables)


def _install_fake_ingest_pyspark(monkeypatch: pytest.MonkeyPatch) -> None:
    """Install a minimal fake ``pyspark.sql.functions`` module.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    pyspark_module: Any = ModuleType("pyspark")
    sql_module: Any = ModuleType("pyspark.sql")
    functions_module: Any = ModuleType("pyspark.sql.functions")
    functions_module.lit = _fake_lit
    functions_module.col = _fake_col
    sql_module.functions = functions_module
    pyspark_module.sql = sql_module
    monkeypatch.setitem(sys.modules, "pyspark", pyspark_module)
    monkeypatch.setitem(sys.modules, "pyspark.sql", sql_module)
    monkeypatch.setitem(sys.modules, "pyspark.sql.functions", functions_module)


def _failing_urlopen(request: Any, timeout: Any = 300) -> Any:
    """Raise a deterministic download failure for ingest tests.

    Args:
        request: URL request passed by the ingester.
        timeout: Ignored request timeout.

    Returns:
        Never returns; the function always raises.

    Raises:
        OSError: Always, to simulate a failed download attempt.
    """
    raise OSError("simulated download failure")


def _forbidden_urlopen(request: Any, timeout: Any = 300) -> Any:
    """Fail the test if validation allowed a network request.

    Args:
        request: URL request passed by the ingester.
        timeout: Ignored request timeout.

    Returns:
        Never returns; the function always raises.

    Raises:
        AssertionError: Always, to prove no network operation occurred.
    """
    raise AssertionError(f"unexpected network request: {request!r}")


class _CrashAfterFirstProgress:
    """Progress writer double that crashes on the second row."""

    def __init__(self, writer: Any) -> None:
        """Store the real progress writer.

        Args:
            writer: Function used for the first progress write.
        """
        self.writer: Any = writer
        self.calls: int = 0

    def __call__(self, result_dir: str, payload: dict[str, object]) -> None:
        """Forward the first progress write and crash on the second.

        Args:
            result_dir: Result directory passed to the writer.
            payload: Progress payload.

        Raises:
            RuntimeError: On the second call to simulate a crash after a failure.
        """
        self.calls += 1
        if self.calls >= 2:
            raise RuntimeError("simulated crash after failure")
        self.writer(result_dir, payload)


def test_failure_row_is_persisted_before_a_later_crash(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """A failure row is written before a crash aborts the remaining manifest.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        tmp_path: Temporary directory for ingestion output files.
    """
    _install_fake_ingest_pyspark(monkeypatch)
    monkeypatch.setattr(ingest_spark, "urlopen", _failing_urlopen)
    monkeypatch.setattr(ingest_spark.time, "sleep", lambda seconds: None)
    result_dir: Path = tmp_path / "ingest_log"
    result_dir.mkdir()
    crashing_progress: _CrashAfterFirstProgress = _CrashAfterFirstProgress(
        ingest_spark._write_progress
    )
    monkeypatch.setattr(ingest_spark, "_write_progress", crashing_progress)
    manifest: pd.DataFrame = pd.DataFrame(
        [
            {
                "service": "yellow",
                "year_month": "2026-07",
                "url": VALID_YELLOW_URL,
                "size": "10",
                "etag": "etag-yellow",
            },
            {
                "service": "green",
                "year_month": "2026-07",
                "url": VALID_GREEN_URL,
                "size": "10",
                "etag": "etag-green",
            },
        ]
    )
    spark: _FakeIngestSpark = _FakeIngestSpark()
    with pytest.raises(RuntimeError, match="simulated crash after failure"):
        ingest_spark.run_bronze_ingest(
            spark,
            manifest=manifest,
            config={"services": ["yellow", "green"]},
            max_cast_null_drift=0.01,
            keep_landing=False,
            landing_dir=str(tmp_path / "landing"),
            result_dir=str(result_dir),
            log_table="bronze_ingest_log",
        )
    rows: list[dict[str, Any]] = spark.tables.get("bronze_ingest_log", [])
    assert len(rows) == 1
    assert (rows[0]["service"], rows[0]["status"]) == ("yellow", "failed")
    assert rows[0]["reason"] == "simulated download failure"
    assert str(rows[0]["batch_id"]).startswith("yellow-2026-07-")


def test_failed_rerun_preserves_previous_successful_audit_history(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """A failed rerun appends its failure without deleting the earlier success.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        tmp_path: Temporary directory for ingestion output files.
    """
    _install_fake_ingest_pyspark(monkeypatch)
    monkeypatch.setattr(ingest_spark, "urlopen", _failing_urlopen)
    monkeypatch.setattr(ingest_spark.time, "sleep", lambda seconds: None)
    result_dir: Path = tmp_path / "ingest_log"
    result_dir.mkdir()
    previous_row: tuple[object, ...] = ingest_helpers.success_log_row(
        service="yellow",
        year_month="2026-07",
        url=VALID_YELLOW_URL,
        size_bytes=10,
        etag="etag-old",
        last_modified="Mon, 01 Jul 2026 00:00:00 GMT",
        row_count=5,
        ingested_at="2026-12-01T00:00:00+00:00",
        batch_id="yellow-2026-07-aaaaaaaa",
    )
    previous: dict[str, Any] = ingest_helpers.row_as_dict(previous_row)
    spark: _FakeIngestSpark = _FakeIngestSpark({"bronze_ingest_log": [previous]})
    manifest: pd.DataFrame = pd.DataFrame(
        [
            {
                "service": "yellow",
                "year_month": "2026-07",
                "url": VALID_YELLOW_URL,
                "size": "10",
                "etag": "etag-new",
            }
        ]
    )
    with pytest.raises(RuntimeError, match="1 files failed"):
        ingest_spark.run_bronze_ingest(
            spark,
            manifest=manifest,
            config={"services": ["yellow"]},
            max_cast_null_drift=0.01,
            keep_landing=False,
            landing_dir=str(tmp_path / "landing"),
            result_dir=str(result_dir),
            log_table="bronze_ingest_log",
        )
    rows: list[dict[str, Any]] = spark.tables["bronze_ingest_log"]
    assert len(rows) == 2
    assert rows[0] == previous
    assert rows[1]["service"] == "yellow"
    assert rows[1]["year_month"] == "2026-07"
    assert rows[1]["status"] == "failed"
    assert rows[1]["reason"] == "simulated download failure"
    assert rows[1]["batch_id"] != previous["batch_id"]


def test_audit_write_upgrades_legacy_log_columns_and_keeps_history() -> None:
    """A legacy log table missing columns is migrated without dropping old rows."""
    previous_row: tuple[object, ...] = ingest_helpers.failure_log_row(
        service="yellow",
        year_month="2026-06",
        url="https://example.test/yellow-2026-06.parquet",
        size_bytes=0,
        etag="",
        last_modified="",
        ingested_at="2026-12-01T00:00:00+00:00",
        batch_id="yellow-2026-06-legacy01",
        reason="old failure",
    )
    legacy: dict[str, Any] = ingest_helpers.row_as_dict(previous_row)
    legacy.pop("reason")
    new_row: tuple[object, ...] = ingest_helpers.failure_log_row(
        service="yellow",
        year_month="2026-07",
        url="https://example.test/yellow-2026-07.parquet",
        size_bytes=0,
        etag="",
        last_modified="",
        ingested_at="2026-12-02T00:00:00+00:00",
        batch_id="yellow-2026-07-new00001",
        reason="new failure",
    )
    spark: _FakeIngestSpark = _FakeIngestSpark({"bronze_ingest_log": [legacy]})
    fake_functions: SimpleNamespace = SimpleNamespace(lit=_fake_lit)
    ingest_spark._write_log_rows(spark, "bronze_ingest_log", [new_row], fake_functions)
    rows: list[dict[str, Any]] = spark.tables["bronze_ingest_log"]
    assert len(rows) == 2
    assert rows[0]["reason"] == ""
    assert rows[0]["batch_id"] == "yellow-2026-06-legacy01"
    assert rows[0]["status"] == "failed"
    assert rows[1]["reason"] == "new failure"
    assert rows[1]["batch_id"] == "yellow-2026-07-new00001"


def _manifest_frame(service: str, year_month: str, url: str) -> pd.DataFrame:
    """Build a one-row manifest frame for validation tests.

    Args:
        service: Manifest service value.
        year_month: Manifest month value.
        url: Manifest URL value.

    Returns:
        A one-row manifest DataFrame with all manifest columns.
    """
    return pd.DataFrame(
        [
            {
                "service": service,
                "year_month": year_month,
                "url": url,
                "size": "10",
                "etag": "etag-yellow",
                "last_modified": "Tue",
                "status": "present",
            }
        ]
    )


def test_load_manifest_keeps_valid_rows_unchanged(tmp_path: Path) -> None:
    """A valid manifest CSV loads with its values intact.

    Args:
        tmp_path: Temporary directory fixture.
    """
    manifest_path: Path = tmp_path / "manifest.csv"
    _manifest_frame("yellow", "2026-07", VALID_YELLOW_URL).to_csv(manifest_path, index=False)
    loaded: pd.DataFrame = ingest.load_manifest(str(manifest_path))
    assert list(loaded["service"]) == ["yellow"]
    assert list(loaded["year_month"]) == ["2026-07"]
    assert list(loaded["url"]) == [VALID_YELLOW_URL]


@pytest.mark.parametrize(("service", "year_month", "url", "match"), INVALID_MANIFEST_CASES)
def test_load_manifest_rejects_invalid_rows(
    tmp_path: Path,
    service: str,
    year_month: str,
    url: str,
    match: str,
) -> None:
    """The loader rejects invalid service, month and URL values.

    Args:
        tmp_path: Temporary directory fixture.
        service: Manifest service value.
        year_month: Manifest month value.
        url: Manifest URL value.
        match: Expected error substring.
    """
    manifest_path: Path = tmp_path / "manifest.csv"
    _manifest_frame(service, year_month, url).to_csv(manifest_path, index=False)
    with pytest.raises(ValueError, match=match):
        ingest.load_manifest(str(manifest_path))


@pytest.mark.parametrize(("service", "year_month", "url", "match"), INVALID_MANIFEST_CASES)
def test_run_bronze_ingest_rejects_invalid_rows_before_operations(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    service: str,
    year_month: str,
    url: str,
    match: str,
) -> None:
    """The Spark adapter rejects invalid manifest rows before I/O or SQL.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        tmp_path: Temporary directory fixture.
        service: Manifest service value.
        year_month: Manifest month value.
        url: Manifest URL value.
        match: Expected error substring.
    """
    _install_fake_ingest_pyspark(monkeypatch)
    monkeypatch.setattr(ingest_spark, "urlopen", _forbidden_urlopen)
    monkeypatch.setattr(ingest_spark.time, "sleep", lambda seconds: None)
    result_dir: Path = tmp_path / "ingest_log"
    result_dir.mkdir()
    landing_dir: Path = tmp_path / "landing"
    spark: _FakeIngestSpark = _FakeIngestSpark()
    with pytest.raises(ValueError, match=match):
        ingest_spark.run_bronze_ingest(
            spark,
            manifest=_manifest_frame(service, year_month, url),
            config={"services": ["yellow"]},
            max_cast_null_drift=0.01,
            keep_landing=False,
            landing_dir=str(landing_dir),
            result_dir=str(result_dir),
            log_table="bronze_ingest_log",
        )
    assert list(result_dir.iterdir()) == []
    assert not landing_dir.exists()
    assert spark.sql_statements == []
    assert spark.where_conditions == []


def test_run_bronze_ingest_filters_with_column_expression(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Year-month filtering uses a DataFrame column expression, not raw SQL.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        tmp_path: Temporary directory fixture.
    """
    _install_fake_ingest_pyspark(monkeypatch)
    monkeypatch.setattr(ingest_spark, "urlopen", _forbidden_urlopen)
    monkeypatch.setattr(ingest_spark.time, "sleep", lambda seconds: None)
    result_dir: Path = tmp_path / "ingest_log"
    result_dir.mkdir()
    previous_row: tuple[object, ...] = ingest.success_log_row(
        service="yellow",
        year_month="2026-07",
        url=VALID_YELLOW_URL,
        size_bytes=10,
        etag="etag-yellow",
        last_modified="Tue",
        row_count=5,
        ingested_at="2026-12-01T00:00:00+00:00",
        batch_id="yellow-2026-07-aaaaaaaa",
    )
    previous: dict[str, Any] = ingest.row_as_dict(previous_row)
    spark: _FakeIngestSpark = _FakeIngestSpark(
        {
            "bronze_ingest_log": [previous],
            "bronze_yellow": [{"year_month": "2026-07"}],
        }
    )
    summary: dict[str, object] = ingest_spark.run_bronze_ingest(
        spark,
        manifest=_manifest_frame("yellow", "2026-07", VALID_YELLOW_URL),
        config={"services": ["yellow"]},
        max_cast_null_drift=0.01,
        keep_landing=False,
        landing_dir=str(tmp_path / "landing"),
        result_dir=str(result_dir),
        log_table="bronze_ingest_log",
    )
    assert summary["skipped"] == 1
    assert len(spark.where_conditions) == 1
    condition: Any = spark.where_conditions[0]
    assert not isinstance(condition, str)
    assert isinstance(condition, _FakeSparkCondition)
    assert condition.column == "year_month"
    assert condition.value == "2026-07"
