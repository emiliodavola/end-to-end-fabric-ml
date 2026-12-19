"""Structural tests for the training notebook item."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

ROOT: Path = Path(__file__).resolve().parents[1]
ITEM: Path = ROOT / "fabric" / "analytics" / "ml" / "Train_Forecast.Notebook"
DEFINITION_PATTERN: re.Pattern[str] = re.compile(r"(?m)^\s*(?:async\s+)?(?:def|class)\s+\w+")


def test_train_notebook_platform() -> None:
    """The item is a Notebook with a logical id."""
    platform: dict[str, Any] = json.loads((ITEM / ".platform").read_text(encoding="utf-8"))
    assert platform["metadata"]["type"] == "Notebook"
    assert platform["metadata"]["displayName"] == "Train_Forecast"
    assert platform["config"]["logicalId"]


def test_train_notebook_has_no_local_definitions() -> None:
    """The notebook is a minimal entrypoint over the shared training runner."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert DEFINITION_PATTERN.search(text) is None


def test_train_notebook_uses_the_library_and_the_gold_table() -> None:
    """The notebook calls the orchestration runner for selection and promotion."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "from fabric_forecast.orchestration import run_train_forecast" in text
    assert "gold_demand_hourly" in text
    assert "run_train_forecast(" in text
    assert "HOURLY_TABLE: str" in text


def test_train_notebook_declares_the_environment_block() -> None:
    """The metadata carries the Environment attachment placeholders."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert '"environmentId": "00000000-0000-0000-0000-000000000000"' in text
    assert '"workspaceId": "00000000-0000-0000-0000-000000000000"' in text


def test_train_notebook_delegates_calibration_persistence() -> None:
    """The notebook delegates the schema-overwriting calibration write to the library."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "forecast_calibration" in text
    assert "CALIBRATION_TABLE: str" in text
    assert "calibration_table=CALIBRATION_TABLE" in text
    assert "persist_interval_artifacts" not in text


def test_train_notebook_writes_interval_residuals_and_report() -> None:
    """The notebook delegates the interval backtest, report and gate wiring."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "forecast_interval_residuals" in text
    assert "INTERVAL_RESIDUALS_TABLE: str" in text
    assert "interval_residuals_table=INTERVAL_RESIDUALS_TABLE" in text
    assert "build_interval_calibration" not in text
    assert "run_train_forecast(" in text


def test_train_notebook_records_selection_winner_and_refit_source() -> None:
    """The notebook wires the selection experiment, registry and smoke switch."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "run_train_forecast(" in text
    assert "experiment=EXPERIMENT" in text
    assert "registered_model=REGISTERED_MODEL" in text
    assert "smoke=SMOKE" in text


def test_train_notebook_persists_the_baseline_and_guards_promotion() -> None:
    """The notebook stores the baseline and delegates the D22 guards."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "forecast_monitoring_baseline" in text
    assert "baseline_table=BASELINE_TABLE" in text
    assert "champion_alias=CHAMPION_ALIAS" in text
    assert "apply_promotion_guard" not in text


def test_train_notebook_load_check_uses_the_configured_horizon() -> None:
    """The load check is delegated to the library with the configured horizon."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "run_train_forecast(" in text
    assert "loaded.predict(171)" not in text
