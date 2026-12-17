"""Structural tests for the monitoring notebook item."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

ROOT: Path = Path(__file__).resolve().parents[1]
ITEM: Path = ROOT / "fabric" / "analytics" / "ml" / "Monitor_Forecast.Notebook"


def test_monitor_notebook_platform() -> None:
    """The item is a Notebook with a logical id."""
    platform: dict[str, Any] = json.loads((ITEM / ".platform").read_text(encoding="utf-8"))
    assert platform["metadata"]["type"] == "Notebook"
    assert platform["metadata"]["displayName"] == "Monitor_Forecast"
    assert platform["config"]["logicalId"]


def test_monitor_notebook_uses_the_library_and_the_tables() -> None:
    """The notebook imports the monitoring layer and persists the windows."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "from fabric_forecast.monitoring import" in text
    assert "gold_predictions" in text
    assert "gold_monitoring" in text
    assert "forecast_monitoring_baseline" in text
    assert "AlertPolicy" in text
    assert "retrain_decision" in text
    assert "MONITORING_SCHEMA" in text


def test_monitor_notebook_declares_the_environment_block() -> None:
    """The metadata carries the Environment attachment placeholders."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert '"environmentId": "00000000-0000-0000-0000-000000000000"' in text
    assert '"workspaceId": "00000000-0000-0000-0000-000000000000"' in text


def test_monitor_notebook_appends_windows_without_rewriting_history() -> None:
    """The MERGE inserts new windows only and keeps historical alert rows unchanged."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "WHEN NOT MATCHED THEN INSERT *" in text
    assert "WHEN MATCHED THEN UPDATE SET *" not in text
    assert "latest_evaluated" in text
