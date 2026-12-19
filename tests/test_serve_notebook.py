"""Structural tests for the serving notebook item."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

ROOT: Path = Path(__file__).resolve().parents[1]
ITEM: Path = ROOT / "fabric" / "analytics" / "ml" / "Serve_Forecast.Notebook"
DEFINITION_PATTERN: re.Pattern[str] = re.compile(r"(?m)^\s*(?:async\s+)?(?:def|class)\s+\w+")


def test_serve_notebook_platform() -> None:
    """The item is a Notebook with a logical id."""
    platform: dict[str, Any] = json.loads((ITEM / ".platform").read_text(encoding="utf-8"))
    assert platform["metadata"]["type"] == "Notebook"
    assert platform["metadata"]["displayName"] == "Serve_Forecast"
    assert platform["config"]["logicalId"]


def test_serve_notebook_has_no_local_definitions() -> None:
    """The notebook is a minimal entrypoint over the shared serving store."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert DEFINITION_PATTERN.search(text) is None


def test_serve_notebook_wires_the_pipeline() -> None:
    """The notebook delegates the job, watermark and predictions pipeline."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "from fabric_forecast.serving_store import run_serve_forecast" in text
    assert "run_serve_forecast(" in text
    assert "forecast_watermark" in text
    assert "forecast_calibration" in text
    assert "gold_predictions" in text
    assert "watermark_table=WATERMARK_TABLE" in text


def test_serve_notebook_loads_the_interval_residuals() -> None:
    """Serving delegates the filtered residual read and interval wiring to the library."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "forecast_interval_residuals" in text
    assert "INTERVAL_RESIDUALS_TABLE: str" in text
    assert "interval_residuals_table=INTERVAL_RESIDUALS_TABLE" in text
    assert "calibration_table=CALIBRATION_TABLE" in text


def test_serve_notebook_declares_the_environment_block() -> None:
    """The metadata carries the Environment attachment placeholders."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert '"environmentId": "00000000-0000-0000-0000-000000000000"' in text
    assert '"workspaceId": "00000000-0000-0000-0000-000000000000"' in text


def test_serve_notebook_can_force_a_reissue() -> None:
    """A manual run can override the idempotent watermark skip through the runner."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "# PARAMETERS CELL" in text
    assert "FORCE_REISSUE: bool = False" in text
    assert "force_reissue=FORCE_REISSUE" in text


def test_serve_notebook_uses_the_replay_clock() -> None:
    """S9: the replay clock table is passed to the shared serving runner."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "gold_replay_clock" in text
    assert "replay_clock_table=REPLAY_CLOCK_TABLE" in text


def test_serve_notebook_uses_the_persisted_reconciliation_winner() -> None:
    """Serving delegates the selection resolution instead of hardcoding bottom_up."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert 'DEFAULT_RECONCILIATION: str = "bottom_up"' in text
    assert "default_reconciliation=DEFAULT_RECONCILIATION" in text
    assert "run_serve_forecast(" in text
    assert "reconciliation_method" not in text


def test_serve_notebook_skips_calibration_for_origin_bootstrap() -> None:
    """The bootstrap path is delegated to the library and never fits conformal."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "run_serve_forecast(" in text
    assert "calibration_table=CALIBRATION_TABLE" in text
    assert "reconcile_cross_temporal" not in text


def test_serve_notebook_claims_the_watermark_atomically() -> None:
    """The atomic claim is delegated to the shared serving store."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "from fabric_forecast.serving_store import run_serve_forecast" in text
    assert "claim_watermark" not in text
    assert "WHEN NOT MATCHED THEN INSERT *" not in text
    assert "watermark_table=WATERMARK_TABLE" in text
