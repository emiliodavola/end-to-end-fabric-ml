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
    """The notebook imports the package and reads gold_demand_hourly."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "from fabric_forecast" in text
    assert "gold_demand_hourly" in text
    assert "set_registered_model_alias" in text
    assert '"champion"' in text


def test_train_notebook_declares_the_environment_block() -> None:
    """The metadata carries the Environment attachment placeholders."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert '"environmentId": "00000000-0000-0000-0000-000000000000"' in text
    assert '"workspaceId": "00000000-0000-0000-0000-000000000000"' in text


def test_train_notebook_overwrites_the_calibration_schema() -> None:
    """The calibration write forces a schema overwrite for a stable table."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert '"forecast_calibration"' in text
    assert "overwriteSchema" in text


def test_train_notebook_writes_interval_residuals_and_report() -> None:
    """The backtest persists the residuals, report and enforced gate results."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "forecast_interval_residuals" in text
    assert "build_interval_residuals" in text
    assert "build_interval_report" in text
    assert "evaluate_interval_gates" in text
    assert "promotion_with_interval_gates" in text
    assert "interval_gates_passed" in text
    assert "interval_report.json" in text
    assert "interval_method" in text


def test_train_notebook_records_selection_winner_and_refit_source() -> None:
    """The training summary persists the selected configuration and refit source."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "selection_ranking" in text
    assert "evaluate_reconciliation_levels" in text
    assert '"reconciliation": best_reconciliation' in text
    assert '"selected_configuration": best_selected' in text
    assert '"final_refit_source": "selected_configuration"' in text


def test_train_notebook_persists_the_baseline_and_guards_promotion() -> None:
    """The run stores the val baseline and applies the D22 guards."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "forecast_monitoring_baseline" in text
    assert "calibration_r0" in text
    assert "promotion_decision" in text
    assert "champion_prev" in text
    assert '"Staging"' in text
    assert "calibration_written" in text


def test_train_notebook_load_check_uses_the_configured_horizon() -> None:
    """The load check predicts config.raw_steps, not a stale hardcoded horizon."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "loaded.predict(config.raw_steps)" in text
    assert "loaded.predict(171)" not in text
