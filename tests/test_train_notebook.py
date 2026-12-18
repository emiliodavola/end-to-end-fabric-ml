"""Structural tests for the training notebook item."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

ROOT: Path = Path(__file__).resolve().parents[1]
ITEM: Path = ROOT / "fabric" / "analytics" / "ml" / "Train_Forecast.Notebook"


def test_train_notebook_platform() -> None:
    """The item is a Notebook with a logical id."""
    platform: dict[str, Any] = json.loads((ITEM / ".platform").read_text(encoding="utf-8"))
    assert platform["metadata"]["type"] == "Notebook"
    assert platform["metadata"]["displayName"] == "Train_Forecast"
    assert platform["config"]["logicalId"]


def test_train_notebook_uses_the_library_and_the_gold_table() -> None:
    """The notebook calls the orchestration library for selection and promotion."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "from fabric_forecast" in text
    assert "gold_demand_hourly" in text
    assert "run_selection" in text
    assert "register_champion" in text
    assert "apply_promotion_guard" in text
    assert '"champion"' in text


def test_train_notebook_declares_the_environment_block() -> None:
    """The metadata carries the Environment attachment placeholders."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert '"environmentId": "00000000-0000-0000-0000-000000000000"' in text
    assert '"workspaceId": "00000000-0000-0000-0000-000000000000"' in text


def test_train_notebook_delegates_calibration_persistence() -> None:
    """The notebook delegates the schema-overwriting calibration write to the library."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "forecast_calibration" in text
    assert "CALIBRATION_TABLE" in text
    assert "persist_interval_artifacts" in text


def test_train_notebook_writes_interval_residuals_and_report() -> None:
    """The notebook delegates the interval backtest, report and gate wiring."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "forecast_interval_residuals" in text
    assert "build_interval_calibration" in text
    assert "persist_interval_artifacts" in text
    assert "interval.gates" in text
    assert "apply_promotion_guard" in text


def test_train_notebook_records_selection_winner_and_refit_source() -> None:
    """The training candidate block persists the selected configuration and refit source."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "run_selection" in text
    assert "fit_champion" in text
    assert '"reconciliation": best_reconciliation' in text
    assert '"selected_configuration": best_selected' in text
    assert '"final_refit_source": "selected_configuration"' in text


def test_train_notebook_persists_the_baseline_and_guards_promotion() -> None:
    """The notebook stores the val baseline and delegates the D22 guards."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "forecast_monitoring_baseline" in text
    assert "build_baseline_rows" in text
    assert "write_baseline_table" in text
    assert "apply_promotion_guard" in text
    assert "champion_prev=promotion.champion_prev" in text
    assert "calibration_written=artifacts.calibration_written" in text


def test_train_notebook_load_check_uses_the_configured_horizon() -> None:
    """The load check is delegated to the library with the configured horizon."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "register_champion" in text
    assert "loaded.predict(171)" not in text
