"""Structural tests for the monitoring notebook item."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

ROOT: Path = Path(__file__).resolve().parents[1]
ITEM: Path = ROOT / "fabric" / "analytics" / "ml" / "Monitor_Forecast.Notebook"
DEFINITION_PATTERN: re.Pattern[str] = re.compile(r"(?m)^\s*(?:async\s+)?(?:def|class)\s+\w+")


def test_monitor_notebook_platform() -> None:
    """The item is a Notebook with a logical id."""
    platform: dict[str, Any] = json.loads((ITEM / ".platform").read_text(encoding="utf-8"))
    assert platform["metadata"]["type"] == "Notebook"
    assert platform["metadata"]["displayName"] == "Monitor_Forecast"
    assert platform["config"]["logicalId"]


def test_monitor_notebook_has_no_local_definitions() -> None:
    """The notebook is a minimal entrypoint over the shared orchestration runner."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert DEFINITION_PATTERN.search(text) is None


def test_monitor_notebook_uses_the_library_and_the_tables() -> None:
    """The notebook imports the monitoring runner and persists the windows."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "from fabric_forecast.orchestration import run_monitor_forecast" in text
    assert "gold_predictions" in text
    assert "gold_monitoring" in text
    assert "forecast_monitoring_baseline" in text
    assert "MONITORING_SCHEMA" in text
    assert "run_monitor_forecast(" in text
    assert "monitoring_schema=MONITORING_SCHEMA" in text


def test_monitor_notebook_declares_the_environment_block() -> None:
    """The metadata carries the Environment attachment placeholders."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert '"environmentId": "00000000-0000-0000-0000-000000000000"' in text
    assert '"workspaceId": "00000000-0000-0000-0000-000000000000"' in text


def test_monitor_notebook_appends_windows_without_rewriting_history() -> None:
    """The notebook delegates the insert-only MERGE to the library."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "write_monitoring_table" not in text
    assert "WHEN MATCHED THEN UPDATE SET *" not in text
    assert "run_monitor_forecast(" in text
