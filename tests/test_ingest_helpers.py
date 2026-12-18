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


def test_ingest_notebook_batches_log_and_records_failures() -> None:
    """The notebook keeps bounded reads, one batched log write and failure rows."""
    text: str = (
        ROOT / "fabric/dataplatform/bronze/Ingest_Bronze.Notebook/notebook-content.py"
    ).read_text(encoding="utf-8")
    assert "def write_log_rows()" in text
    assert "log_rows: list[tuple[object, ...]] = []" in text
    assert "write_log_rows()" in text
    assert ".limit(1).count() > 0" in text
    assert ".limit(src_count + 1).count()" in text
    assert "reason string" in text
    assert '"failed"' in text
    assert text.count("saveAsTable(LOG_TABLE)") == 1
