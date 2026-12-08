"""Structural tests for the replay preparation and slice notebooks."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

ROOT: Path = Path(__file__).resolve().parents[1]
OPS: Path = ROOT / "fabric" / "dataplatform" / "ops"


def item(name: str) -> Path:
    """Return the notebook item directory.

    Args:
        name: Notebook display name.

    Returns:
        The item directory.
    """
    return OPS / f"{name}.Notebook"


def text(name: str) -> str:
    """Return the notebook content.

    Args:
        name: Notebook display name.

    Returns:
        The notebook source.
    """
    return (item(name) / "notebook-content.py").read_text(encoding="utf-8")


def platform(name: str) -> dict[str, Any]:
    """Return the parsed platform file.

    Args:
        name: Notebook display name.

    Returns:
        The platform metadata.
    """
    return json.loads((item(name) / ".platform").read_text(encoding="utf-8"))


def test_prepare_replay_platform() -> None:
    """The item is a Notebook with a logical id."""
    metadata = platform("Prepare_Replay")
    assert metadata["metadata"]["type"] == "Notebook"
    assert metadata["metadata"]["displayName"] == "Prepare_Replay"
    assert metadata["config"]["logicalId"]


def test_prepare_replay_splits_the_month_into_slot_chunks() -> None:
    """The notebook downloads the official files and partitions by slot label."""
    source: str = text("Prepare_Replay")
    assert "d37ci6vzurychx.cloudfront.net/trip-data" in source
    assert 'partitionBy("slice_label")' in source
    assert "Files/_replay" in source
    assert "prepare_summary.json" in source


def test_prepare_replay_declares_the_bronze_lakehouse() -> None:
    """The default lakehouse is lh_bronze with parameterizable ids."""
    source: str = text("Prepare_Replay")
    assert '"default_lakehouse_name": "lh_bronze"' in source
    assert '"default_lakehouse": "00000000-0000-0000-0000-000000000000"' in source


def test_replay_notebook_platform() -> None:
    """The item is a Notebook with a logical id."""
    metadata = platform("Replay_August")
    assert metadata["metadata"]["type"] == "Notebook"
    assert metadata["metadata"]["displayName"] == "Replay_August"
    assert metadata["config"]["logicalId"]


def test_replay_notebook_writes_silver_and_gold_idempotently() -> None:
    """The slice deletes its silver range, appends canonical rows and MERGEs gold."""
    source: str = text("Replay_August")
    assert "ws_dataplatform_dev.lh_silver.dbo.silver_trips" in source
    assert "ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly" in source
    assert "canonical_frame" in source
    assert "DELETE FROM" in source
    assert "MERGE INTO" in source


def test_replay_notebook_has_slice_parameters() -> None:
    """A manual run selects one service and slot, with an optional previous slot."""
    source: str = text("Replay_August")
    assert 'SERVICE: str = ""' in source
    assert 'SLICE_LABEL: str = ""' in source
    assert 'PREVIOUS_SLICE: str = ""' in source
    assert "D_MAX_SECONDS" in source
    assert "slice_" in source


def test_replay_notebook_wires_the_ledger_and_lease() -> None:
    """The cycle claims ordered slices, leases them and quarantines after the cap."""
    source: str = text("Replay_August")
    assert "gold_replay_ledger" in source
    assert "class ReplayStatus" in source
    assert "next_actionable" in source
    assert "mark_running" in source
    assert "quarantine" in source
    assert "MAX_SLICES: int = 1" in source
    assert "LEDGER_SCHEMA" in source
    assert "MERGE INTO {LEDGER_TABLE}" in source
