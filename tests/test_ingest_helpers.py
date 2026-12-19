"""Tests for the bronze ingestion audit-log helpers."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import ingest_helpers
import pytest

ROOT: Path = Path(__file__).resolve().parents[1]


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
