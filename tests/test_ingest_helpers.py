"""Tests for the bronze ingestion audit-log helpers."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any

import ingest_helpers
import pytest

from fabric_forecast import ingest_spark

ROOT: Path = Path(__file__).resolve().parents[1]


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
