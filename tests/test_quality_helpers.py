"""Tests for silver quality gates and config-derived validation settings."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
import quality_helpers

from fabric_forecast import quality, silver, silver_spark

ROOT: Path = Path(__file__).resolve().parents[1]


class _FakeDuplicateFrame:
    """Minimal DataFrame double for canonical duplicate counting."""

    def __init__(self, rows: list[dict[str, object]]) -> None:
        """Store the frame rows.

        Args:
            rows: Row mappings.
        """
        self._rows: list[dict[str, object]] = rows

    def count(self) -> int:
        """Return the row count.

        Returns:
            The number of rows.
        """
        return len(self._rows)

    def select(self, *columns: str) -> _FakeDuplicateFrame:
        """Project rows to the requested columns.

        Args:
            *columns: Column names to keep.

        Returns:
            A frame containing only the selected columns.
        """
        return _FakeDuplicateFrame(
            [{column: row[column] for column in columns} for row in self._rows]
        )

    def distinct(self) -> _FakeDuplicateFrame:
        """Remove duplicate row mappings.

        Returns:
            A frame with unique rows in first-seen order.
        """
        unique: list[dict[str, object]] = []
        for row in self._rows:
            if row not in unique:
                unique.append(row)
        return _FakeDuplicateFrame(unique)


def _canonical_row(**overrides: object) -> dict[str, object]:
    """Build a canonical silver row with deterministic defaults.

    Args:
        **overrides: Column values replacing the defaults.

    Returns:
        A row mapping covering every canonical column.
    """
    row: dict[str, object] = {column: None for column in silver.CANONICAL_COLUMNS}
    row.update(
        {
            "service": "green",
            "year_month": "2026-07",
            "pickup_ts": "2026-07-01 00:00:00",
            "fare_amount": 10.0,
            "valid_for_count": True,
            "_batch_id": "green-2026-07-aaaaaaaa",
            "_ingested_at": "2026-12-01T00:00:00+00:00",
            "_source_url": "https://example.test/green",
            "_etag": "etag-a",
        }
    )
    row.update(overrides)
    return row


def test_committed_silver_config_drives_sample_and_thresholds() -> None:
    """The validation sample and thresholds come from conf/silver.json."""
    config: dict[str, Any] = json.loads((ROOT / "conf" / "silver.json").read_text(encoding="utf-8"))
    settings: quality_helpers.ValidationSettings = quality_helpers.load_validation_settings(config)
    assert settings.sample_month == "2026-07"
    assert settings.duplicate_service == "green"
    assert settings.thresholds == quality_helpers.QualityThresholds(
        min_valid_rate=0.95,
        max_unknown_zone_rate=0.10,
        max_duplicate_rate=0.001,
    )


def test_validation_settings_reject_missing_or_invalid_values() -> None:
    """Missing sample values or bad rates fail loudly."""
    with pytest.raises(ValueError):
        quality_helpers.load_validation_settings({})
    with pytest.raises(ValueError):
        quality_helpers.load_validation_settings(
            {"validation": {"sample_month": "bad", "duplicate_service": "green", "thresholds": {}}}
        )
    with pytest.raises(ValueError):
        quality_helpers.load_validation_settings(
            {
                "validation": {
                    "sample_month": "2026-07",
                    "duplicate_service": "green",
                    "thresholds": {
                        "min_valid_rate": 1.2,
                        "max_unknown_zone_rate": 0.1,
                        "max_duplicate_rate": 0.0,
                    },
                }
            }
        )


def test_quality_threshold_checks_gate_each_metric() -> None:
    """Validity, both unknown-zone rates and duplicates are independently gated."""
    thresholds: quality_helpers.QualityThresholds = quality_helpers.QualityThresholds(
        min_valid_rate=0.95,
        max_unknown_zone_rate=0.10,
        max_duplicate_rate=0.001,
    )
    good: dict[str, bool] = thresholds.checks(
        valid_rate=0.99,
        pu_zone_unknown_rate=0.01,
        do_zone_unknown_rate=0.05,
        duplicate_rate=0.0,
    )
    assert all(good.values())
    assert not thresholds.checks(
        valid_rate=0.94,
        pu_zone_unknown_rate=0.01,
        do_zone_unknown_rate=0.05,
        duplicate_rate=0.0,
    )["validity_ok"]
    assert not thresholds.checks(
        valid_rate=0.99,
        pu_zone_unknown_rate=0.11,
        do_zone_unknown_rate=0.01,
        duplicate_rate=0.0,
    )["pu_zone_quality_ok"]
    assert not thresholds.checks(
        valid_rate=0.99,
        pu_zone_unknown_rate=0.01,
        do_zone_unknown_rate=0.11,
        duplicate_rate=0.0,
    )["do_zone_quality_ok"]
    assert not thresholds.checks(
        valid_rate=0.99,
        pu_zone_unknown_rate=0.01,
        do_zone_unknown_rate=0.01,
        duplicate_rate=0.01,
    )["duplicates_ok"]


def test_cast_null_drift_uses_source_non_null_denominator() -> None:
    """Cast-null drift compares new nulls against source non-null values."""
    assert quality_helpers.cast_null_drift_rate(10, 10, 100) == 0.0
    assert quality_helpers.cast_null_drift_rate(10, 15, 100) == pytest.approx(5 / 90)
    assert quality_helpers.cast_null_drift_rate(100, 100, 100) == 0.0
    assert quality_helpers.cast_null_drift_rate(0, 5, 0) == 0.0
    assert quality_helpers.cast_null_drift_ok(10, 11, 100, 0.02)
    assert not quality_helpers.cast_null_drift_ok(10, 13, 100, 0.02)
    with pytest.raises(ValueError):
        quality_helpers.cast_null_drift_rate(-1, 0, 100)


def test_notebooks_wire_the_configured_gates() -> None:
    """The notebooks delegate configured thresholds and quality gates to shared code."""
    ingest_text: str = (
        ROOT / "fabric/dataplatform/bronze/Ingest_Bronze.Notebook/notebook-content.py"
    ).read_text(encoding="utf-8")
    silver_text: str = (
        ROOT / "fabric/dataplatform/silver/Build_Silver.Notebook/notebook-content.py"
    ).read_text(encoding="utf-8")
    validate_text: str = (
        ROOT / "fabric/dataplatform/ops/Validate_Silver.Notebook/notebook-content.py"
    ).read_text(encoding="utf-8")
    shared_ingest_spark: str = (ROOT / "src/fabric_forecast/ingest_spark.py").read_text(
        encoding="utf-8"
    )
    shared_silver_spark: str = (ROOT / "src/fabric_forecast/silver_spark.py").read_text(
        encoding="utf-8"
    )
    shared_silver: str = (ROOT / "src/fabric_forecast/silver.py").read_text(encoding="utf-8")
    shared_quality: str = (ROOT / "src/fabric_forecast/quality.py").read_text(encoding="utf-8")
    assert "parse_ingest_config" in ingest_text
    assert "run_bronze_ingest" in ingest_text
    assert "max_cast_null_drift" in ingest_text
    assert "cast-null drift" in shared_ingest_spark
    assert "parse_silver_build_config" in silver_text
    assert "run_silver_build" in silver_text
    assert "min_valid_rate" in shared_quality
    assert "max_unknown_zone_rate" in shared_quality
    assert "silver quality gate failed" in shared_quality
    assert 'SAMPLE_MONTH = "2026-07"' not in validate_text
    assert 'DUPLICATE_SERVICE = "green"' not in validate_text
    assert "parse_silver_validation_config" in validate_text
    assert "run_silver_validation" in validate_text
    assert "duplicate_service" in shared_silver
    assert "duplicate_service" in shared_silver_spark
    for check_name in ("validity_ok", "zone_quality_ok", "duplicates_ok"):
        assert check_name in shared_silver
    assert "missing_target_columns" in shared_ingest_spark
    assert "duplicate_counts" in shared_silver_spark
    assert "replay_reconciliation" in shared_silver_spark


def test_duplicate_detection_uses_canonical_data_columns_across_batches() -> None:
    """The same canonical rows written by two batches count as duplicates."""
    first: dict[str, object] = _canonical_row()
    second: dict[str, object] = _canonical_row(
        _batch_id="green-2026-07-bbbbbbbb",
        _ingested_at="2026-12-02T00:00:00+00:00",
        _source_url="https://example.test/green-replay",
        _etag="etag-b",
    )
    other: dict[str, object] = _canonical_row(
        _batch_id="green-2026-07-cccccccc",
        fare_amount=25.0,
    )
    frame: _FakeDuplicateFrame = _FakeDuplicateFrame([first, second, other])
    rows: int
    distinct_rows: int
    rows, distinct_rows = silver_spark.duplicate_counts(frame)
    assert (rows, distinct_rows) == (3, 2)
    assert quality.duplicate_rate(rows, distinct_rows) == pytest.approx(1 / 3)


def test_duplicate_detection_still_flags_exact_duplicates() -> None:
    """An identical canonical row repeated in the sample remains a duplicate."""
    first: dict[str, object] = _canonical_row()
    frame: _FakeDuplicateFrame = _FakeDuplicateFrame([first, dict(first)])
    assert silver_spark.duplicate_counts(frame) == (2, 1)
