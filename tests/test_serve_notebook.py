"""Structural tests for the serving notebook item."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

ROOT: Path = Path(__file__).resolve().parents[1]
ITEM: Path = ROOT / "fabric" / "analytics" / "ml" / "Serve_Forecast.Notebook"


def test_serve_notebook_platform() -> None:
    """The item is a Notebook with a logical id."""
    platform: dict[str, Any] = json.loads((ITEM / ".platform").read_text(encoding="utf-8"))
    assert platform["metadata"]["type"] == "Notebook"
    assert platform["metadata"]["displayName"] == "Serve_Forecast"
    assert platform["config"]["logicalId"]


def test_serve_notebook_wires_the_pipeline() -> None:
    """The notebook runs the job, the watermark and the predictions table."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "run_hourly_job" in text
    assert "forecast_watermark" in text
    assert "forecast_calibration" in text
    assert "common_last_finalized" in text
    assert "gold_predictions" in text
    assert "select_serving_configuration" in text


def test_serve_notebook_loads_the_interval_residuals() -> None:
    """Serving delegates the filtered residual read and interval wiring to the library."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "forecast_interval_residuals" in text
    assert "load_serving_calibration" in text
    assert "interval_residuals" in text
    assert "interval_method" in text
    assert "calibration_run_id" in text


def test_serve_notebook_declares_the_environment_block() -> None:
    """The metadata carries the Environment attachment placeholders."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert '"environmentId": "00000000-0000-0000-0000-000000000000"' in text
    assert '"workspaceId": "00000000-0000-0000-0000-000000000000"' in text


def test_serve_notebook_can_force_a_reissue() -> None:
    """A manual run can override the idempotent watermark skip."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "# PARAMETERS CELL" in text
    assert "FORCE_REISSUE: bool = False" in text
    assert "not FORCE_REISSUE" in text


def test_serve_notebook_uses_the_replay_clock() -> None:
    """S9: lag and leasing follow the simulated slot while the replay is active."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "gold_replay_clock" in text
    assert "resolve_clock" in text
    assert "clock_source" in text


def test_serve_notebook_uses_the_persisted_reconciliation_winner() -> None:
    """Serving delegates the selection resolution instead of hardcoding bottom_up."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert 'DEFAULT_RECONCILIATION: str = "bottom_up"' in text
    assert "select_serving_configuration" in text
    assert "default_reconciliation=DEFAULT_RECONCILIATION" in text
    assert "reconciliation=reconciliation_method" in text
    assert (
        "write_predictions(result.predictions, origin.issuance_hour, reconciliation_method)" in text
    )


def test_serve_notebook_skips_calibration_for_origin_bootstrap() -> None:
    """The bootstrap path is delegated to the library and never fits conformal."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "load_serving_calibration" in text
    assert "reconcile_cross_temporal" not in text


def test_serve_notebook_claims_the_watermark_atomically() -> None:
    """The lease claim is a conditional MERGE and the wall clock is persisted."""
    text: str = (ITEM / "notebook-content.py").read_text(encoding="utf-8")
    assert "def claim_watermark(" in text
    assert "claim_watermark(running" in text
    assert "require_owner=True" in text
    assert "issued_wall_at" in text
    assert "created_at=wall_now" in text
    assert "WHEN NOT MATCHED THEN INSERT *" in text
