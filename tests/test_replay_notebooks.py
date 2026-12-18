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
    metadata: dict[str, Any] = platform("Prepare_Replay")
    assert metadata["metadata"]["type"] == "Notebook"
    assert metadata["metadata"]["displayName"] == "Prepare_Replay"
    assert metadata["config"]["logicalId"]


def test_prepare_replay_splits_the_month_into_slot_chunks() -> None:
    """The notebook downloads the official files and partitions by slot label."""
    source: str = text("Prepare_Replay")
    assert "d37ci6vzurychx.cloudfront.net/trip-data" in source
    assert 'partitionBy("slice_day")' in source
    assert "slice_day" in source
    assert "Files/_replay" in source
    assert "prepare_summary_" in source


def test_prepare_replay_includes_boundary_strays_from_the_previous_month() -> None:
    """The pre-split is pickup-month complete, not just current-file complete."""
    source: str = text("Prepare_Replay")
    assert "def previous_month(" in source
    assert "def month_bounds(" in source
    assert "def load_month_file(" in source
    assert "def select_month(" in source
    assert "unionByName" in source
    assert "allowMissingColumns" in source
    assert "boundary_rows" in source


def test_prepare_replay_tags_previous_rows_with_their_source_month() -> None:
    """The current file keeps MONTH; the previous file keeps its own month."""
    collapsed: str = " ".join(text("Prepare_Replay").split())
    assert "select_month(raw_current, pickup, MONTH, month_start, month_end" in collapsed
    assert "select_month( raw_previous, pickup, previous, month_start, month_end" in collapsed


def test_prepare_replay_fails_when_the_previous_month_is_unavailable() -> None:
    """A missing previous file fails the prep instead of omitting strays."""
    source: str = text("Prepare_Replay")
    assert "previous_error" not in source


def test_prepare_replay_declares_the_bronze_lakehouse() -> None:
    """The default lakehouse is lh_bronze with parameterizable ids."""
    source: str = text("Prepare_Replay")
    assert '"default_lakehouse_name": "lh_bronze"' in source
    assert '"default_lakehouse": "00000000-0000-0000-0000-000000000000"' in source


def test_replay_notebook_platform() -> None:
    """The item is a Notebook with a logical id."""
    metadata: dict[str, Any] = platform("Replay_Month")
    assert metadata["metadata"]["type"] == "Notebook"
    assert metadata["metadata"]["displayName"] == "Replay_Month"
    assert metadata["config"]["logicalId"]


def test_replay_notebook_writes_silver_and_gold_idempotently() -> None:
    """The slice deletes its silver range, appends canonical rows and MERGEs gold."""
    source: str = text("Replay_Month")
    assert "ws_dataplatform_dev.lh_silver.dbo.silver_trips" in source
    assert "ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly" in source
    assert "canonical_frame" in source
    assert "DELETE FROM" in source
    assert "MERGE INTO" in source


def test_replay_notebook_scopes_the_silver_delete_by_year_month() -> None:
    """The delete only clears the year months the slice re-inserts (#72)."""
    source: str = text("Replay_Month")
    assert "AND year_month IN (" in source
    assert "year_months" in source
    assert "def silver_delete_sql(service: str, label: str, year_months" in source


def test_replay_delete_uses_the_chunk_year_months_then_appends() -> None:
    """The delete is keyed on the chunk's months, then the same rows are appended."""
    source: str = text("Replay_Month")
    assert 'canonical.select("year_month").distinct()' in source
    assert "spark.sql(silver_delete_sql(service, label, year_months))" in source
    assert 'canonical.write.mode("append")' in source
    assert "YEAR_MONTH_PATTERN" in source


def test_replay_notebook_has_slice_parameters() -> None:
    """A manual run selects one service and slot; the cycle uses the ledger."""
    source: str = text("Replay_Month")
    assert 'SERVICE: str = ""' in source
    assert 'SLICE_LABEL: str = ""' in source
    assert 'REPLAY_END: str = "2026-09-01T0245"' in source
    assert 'REPLAY_ROOT: str = "Files/_replay"' in source
    assert 'TABLE_SUFFIX: str = ""' in source
    assert "D_MAX_SECONDS" in source
    assert "slice_" in source


def test_replay_notebook_wires_the_ledger_and_lease() -> None:
    """The cycle claims ordered slices, leases them and quarantines after the cap."""
    source: str = text("Replay_Month")
    assert "gold_replay_ledger" in source
    assert "class ReplayStatus" in source
    assert "next_actionable" in source
    assert "claim_ledger" in source
    assert "target.run_id = source.run_id" in source
    assert "quarantine" in source
    assert 'MODE: str = "accelerated"' in source
    assert "LEDGER_SCHEMA" in source
    assert "MERGE INTO {LEDGER_TABLE}" in source


def test_replay_notebook_writes_gold_from_a_service_watermark() -> None:
    """Gold is watermark-driven so a leading quarantine cannot drop an hour."""
    source: str = text("Replay_Month")
    assert "gold_replay_watermark" in source
    assert "hours_from_watermark" in source
    assert "read_watermark" in source
    assert "write_watermark" in source
    assert "is_clock_only" in source
    assert "replay_month_bounds" in source
    assert "gold_replay_clock" in source
    assert "write_clock" in source
    assert "previous_done_label" not in source


def test_validate_replay_platform() -> None:
    """The equivalence notebook is a Notebook with a logical id."""
    metadata: dict[str, Any] = platform("Validate_Replay")
    assert metadata["metadata"]["type"] == "Notebook"
    assert metadata["metadata"]["displayName"] == "Validate_Replay"
    assert metadata["config"]["logicalId"]


def test_validate_replay_compares_gold_and_silver() -> None:
    """The equivalence test diffs the replay tables against the bulk ones."""
    source: str = text("Validate_Replay")
    assert "exceptAll" in source
    assert "gold_demand_hourly" in source
    assert "silver_trips" in source
    assert "TABLE_SUFFIX" in source
    assert "validate_summary.json" in source


def test_replay_notebook_publishes_progress_and_periodic_clock() -> None:
    """Long accelerated batches expose a heartbeat and keep the serving clock fresh."""
    source: str = text("Replay_Month")
    assert "progress.json" in source
    assert "write_progress" in source
    assert "CLOCK_EVERY_ROWS" in source
    assert "PROGRESS_EVERY_ROWS" in source

    assert "blocked.json" in source


def test_replay_and_prepare_validate_identifiers_and_integrity() -> None:
    """Replay identifiers, DST windows, landing provenance and daily updates are guarded."""
    replay_source: str = text("Replay_Month")
    for token in (
        "validate_service",
        "validate_slice_label",
        "validate_table_suffix",
        "validate_relative_path",
        "assert_dst_free_window",
        "def mark_missing(",
        "gold_demand_daily",
        "def write_daily(",
        "unfinished_horizon",
        "source.last_hour >= target.last_hour",
        "source.simulated_now >= target.simulated_now",
        "validate_replay_window",
        "post_run_validation",
        "quarantined",
        "target.run_id = source.run_id",
    ):
        assert token in replay_source, token
    prepare_source: str = text("Prepare_Replay")
    for token in (
        "def manifest_expectation(",
        "def provenance_path(",
        "os.replace(temporary, destination)",
        "provenance.json",
        "etag",
        "size_bytes",
        "reused",
    ):
        assert token in prepare_source, token


def test_validate_replay_compares_canonical_rows_without_rounding() -> None:
    """Replay silver validation is row-level on all canonical columns."""
    source: str = text("Validate_Replay")
    assert "def silver_rows(" in source
    assert "exceptAll" in source
    assert "silver_aggregate" not in source
    assert "validate_table_suffix" in source
    assert "SOURCE_WORKSPACE" in source
