"""Tests for the canonical ingestion-window configuration."""

from __future__ import annotations

import csv
import json
from pathlib import Path
from typing import Any

import gold_helpers
import manifest
import pytest
import window_config

from fabric_forecast import gold_common, gold_validate, validation

ROOT: Path = Path(__file__).resolve().parents[1]


def test_window_is_defined_once_and_consumed_without_divergent_defaults() -> None:
    """The canonical window drives gold helpers and notebooks read window.json."""
    window: window_config.IngestionWindow = window_config.load_window()
    assert (window.start_month, window.end_month) == ("2019-02", "2026-07")
    for name in ("ingest.json", "silver.json", "gold.json"):
        config: dict[str, Any] = json.loads((ROOT / "conf" / name).read_text(encoding="utf-8"))
        assert "start_month" not in config, name
        assert "end_month" not in config, name
    normalized: dict[str, Any] = gold_helpers.validate_gold_config({})
    assert normalized["start_month"] == window.start_month
    assert normalized["end_month"] == window.end_month
    for notebook in (
        "fabric/dataplatform/bronze/Ingest_Bronze.Notebook/notebook-content.py",
        "fabric/dataplatform/silver/Build_Silver.Notebook/notebook-content.py",
        "fabric/dataplatform/ops/Validate_Silver.Notebook/notebook-content.py",
        "fabric/dataplatform/gold/Build_Gold.Notebook/notebook-content.py",
        "fabric/dataplatform/ops/Validate_Gold.Notebook/notebook-content.py",
    ):
        text: str = (ROOT / notebook).read_text(encoding="utf-8")
        assert "window.json" in text, notebook
        assert 'config.get("start_month"' not in text, notebook
    validate_gold: str = (
        ROOT / "fabric/dataplatform/ops/Validate_Gold.Notebook/notebook-content.py"
    ).read_text(encoding="utf-8")
    assert "window_path=WINDOW_PATH" in validate_gold


def test_window_config_rejects_missing_bounds(tmp_path: Path) -> None:
    """Incomplete window configurations are rejected.

    Args:
        tmp_path: Temporary directory fixture.
    """
    path: Path = tmp_path / "window.json"
    path.write_text('{"start_month": "2019-02"}\n', encoding="utf-8")
    with pytest.raises(ValueError):
        window_config.load_window(path)


def test_committed_manifest_covers_the_canonical_window_with_present_rows() -> None:
    """Every service-month in conf/window.json is present in conf/manifest.csv."""
    window: window_config.IngestionWindow = window_config.load_window()
    with (ROOT / "conf" / "manifest.csv").open(newline="", encoding="utf-8") as handle:
        rows: list[dict[str, str]] = list(csv.DictReader(handle))
    present: set[tuple[str, str]] = {
        (row["service"], row["year_month"]) for row in rows if row["status"] == "present"
    }
    expected: set[tuple[str, str]] = {
        (service, month)
        for service in manifest.DEFAULT_SERVICES
        for month in manifest.month_range(window.start_month, window.end_month)
    }
    assert expected <= present
    assert all(row["status"] == "present" for row in rows)


def test_manifest_refuses_missing_rows_unless_overridden(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Missing expected rows block replacement; --allow-missing writes them.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest capture fixture.
    """
    output: Path = tmp_path / "manifest.csv"
    output.write_text("existing\n", encoding="utf-8")
    row: manifest.ManifestRow = manifest.ManifestRow(
        service="yellow",
        year_month="2019-02",
        url="u",
        size="",
        etag="",
        last_modified="",
        status="missing",
    )
    monkeypatch.setattr(manifest, "build_rows", lambda *args: [row])
    assert manifest.main(["--out", str(output)]) == 1
    assert output.read_text(encoding="utf-8") == "existing\n"
    assert "Refusing to replace" in capsys.readouterr().out
    assert manifest.main(["--out", str(output), "--allow-missing"]) == 1
    assert "missing" in output.read_text(encoding="utf-8")
    assert "missing=1" in capsys.readouterr().out


def test_shared_gold_builder_reads_window_json_without_gold_json_months(
    tmp_path: Path,
) -> None:
    """The migrated gold builder validates months from window.json, not gold.json.

    Args:
        tmp_path: Temporary directory fixture.
    """
    window_path: Path = tmp_path / "window.json"
    window_path.write_text('{"start_month": "2024-01", "end_month": "2024-02"}\n', encoding="utf-8")
    loaded: dict[str, Any] = gold_common.load_ingestion_window(str(window_path))
    normalized: dict[str, Any] = validation.validate_gold_config({}, loaded)
    assert (normalized["start_month"], normalized["end_month"]) == ("2024-01", "2024-02")
    gold: dict[str, Any] = json.loads((ROOT / "conf" / "gold.json").read_text(encoding="utf-8"))
    assert "start_month" not in gold
    assert "end_month" not in gold


def test_validate_gold_reads_window_json_for_its_month_range(tmp_path: Path) -> None:
    """Validate_Gold resolves its month range from window.json like Build_Gold.

    Args:
        tmp_path: Temporary directory fixture.
    """
    window_path: Path = tmp_path / "window.json"
    window_path.write_text('{"start_month": "2024-01", "end_month": "2024-02"}\n', encoding="utf-8")
    gold: dict[str, Any] = json.loads((ROOT / "conf" / "gold.json").read_text(encoding="utf-8"))
    loaded: dict[str, Any] = gold_common.load_ingestion_window(str(window_path))
    resolved: dict[str, Any] = gold_validate.resolve_validation_config(gold, loaded)
    assert (resolved["start_month"], resolved["end_month"]) == ("2024-01", "2024-02")
