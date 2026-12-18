"""Tests for silver quality gates and config-derived validation settings."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
import quality_helpers

ROOT: Path = Path(__file__).resolve().parents[1]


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
    """The notebooks mirror the configured thresholds and remove sample literals."""
    ingest_text: str = (
        ROOT / "fabric/dataplatform/bronze/Ingest_Bronze.Notebook/notebook-content.py"
    ).read_text(encoding="utf-8")
    silver_text: str = (
        ROOT / "fabric/dataplatform/silver/Build_Silver.Notebook/notebook-content.py"
    ).read_text(encoding="utf-8")
    validate_text: str = (
        ROOT / "fabric/dataplatform/ops/Validate_Silver.Notebook/notebook-content.py"
    ).read_text(encoding="utf-8")
    assert "max_cast_null_drift" in ingest_text
    assert "cast-null drift" in ingest_text
    assert "min_valid_rate" in silver_text
    assert "max_unknown_zone_rate" in silver_text
    assert "silver quality gate failed" in silver_text
    assert 'SAMPLE_MONTH = "2026-07"' not in validate_text
    assert 'DUPLICATE_SERVICE = "green"' not in validate_text
    assert 'validation.get("sample_month"' in validate_text
    assert "duplicate_service" in validate_text
    assert "validity_ok" in validate_text
    assert "zone_quality_ok" in validate_text
    assert "duplicates_ok" in validate_text
