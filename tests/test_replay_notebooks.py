"""Structural tests for the replay preparation and slice notebooks."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

ROOT: Path = Path(__file__).resolve().parents[1]
OPS: Path = ROOT / "fabric" / "dataplatform" / "ops"
SHARED: Path = ROOT / "src" / "fabric_forecast"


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


def shared_text(name: str) -> str:
    """Return one shared replay module source.

    Args:
        name: Module file name under ``src/fabric_forecast``.

    Returns:
        The module source.
    """
    return (SHARED / name).read_text(encoding="utf-8")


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
    """The shared preparation downloads the official files and partitions by slot day."""
    source: str = text("Prepare_Replay")
    shared: str = shared_text("replay_prepare.py")
    assert "Files/_replay" in source
    assert "run_prepare" in source
    assert "d37ci6vzurychx.cloudfront.net/trip-data" in shared
    assert 'partitionBy("slice_day")' in shared
    assert "slice_day" in shared
    assert "prepare_summary_" in shared
    assert "replay_prepare" in source


def test_prepare_replay_includes_boundary_strays_from_the_previous_month() -> None:
    """The pre-split is pickup-month complete, not just current-file complete."""
    shared: str = shared_text("replay_prepare.py")
    assert "def load_month_file(" in shared
    assert "def select_month(" in shared
    assert "unionByName" in shared
    assert "allowMissingColumns" in shared
    assert "boundary_rows" in shared
    assert "run_prepare" in text("Prepare_Replay")


def test_prepare_replay_tags_previous_rows_with_their_source_month() -> None:
    """The current file keeps MONTH; the previous file keeps its own month."""
    collapsed: str = " ".join(shared_text("replay_prepare.py").split())
    assert "select_month(raw_current, pickup, month, month_start, month_end" in collapsed
    assert "select_month( raw_previous, pickup, previous, month_start, month_end" in collapsed


def test_prepare_replay_fails_when_the_previous_month_is_unavailable() -> None:
    """A missing previous file fails the prep instead of omitting strays."""
    source: str = text("Prepare_Replay")
    shared: str = shared_text("replay_prepare.py")
    assert "previous_error" not in source
    assert "previous_error" not in shared
    assert "load_month_file(" in shared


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
    """The shared adapters delete the silver range, append canonical rows and MERGE gold."""
    source: str = text("Replay_Month")
    month_shared: str = shared_text("replay_month.py")
    silver_shared: str = shared_text("replay_silver.py")
    assert "ws_dataplatform_dev.lh_silver.dbo.silver_trips" in source
    assert "ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly" in source
    assert "main(spark, CONFIG)" in source
    assert "canonical_frame" in month_shared
    assert "DELETE FROM" in silver_shared
    assert "MERGE INTO" in month_shared


def test_replay_notebook_scopes_the_silver_delete_by_year_month() -> None:
    """The delete only clears the year months the slice re-inserts (#72)."""
    source: str = text("Replay_Month")
    silver_shared: str = shared_text("replay_silver.py")
    month_shared: str = shared_text("replay_month.py")
    assert "silver_trips" in source
    assert "AND year_month IN (" in silver_shared
    assert "year_months" in silver_shared
    assert "def silver_delete_sql(" in silver_shared
    assert "silver_delete_sql(" in month_shared


def test_replay_delete_uses_the_chunk_year_months_then_appends() -> None:
    """The delete is keyed on the chunk's months, then the same rows are appended."""
    month_shared: str = shared_text("replay_month.py")
    silver_shared: str = shared_text("replay_silver.py")
    assert 'canonical.select("year_month").distinct()' in month_shared
    assert "silver_delete_sql(" in month_shared
    assert 'canonical.write.mode("append")' in month_shared
    assert "YEAR_MONTH_PATTERN" in silver_shared


def test_replay_notebook_has_slice_parameters() -> None:
    """A manual run selects one service and slot; the cycle uses the ledger."""
    source: str = text("Replay_Month")
    silver_shared: str = shared_text("replay_silver.py")
    assert 'SERVICE: str = ""' in source
    assert 'SLICE_LABEL: str = ""' in source
    assert 'REPLAY_END: str = "2026-09-01T0245"' in source
    assert 'REPLAY_ROOT: str = "Files/_replay"' in source
    assert 'TABLE_SUFFIX: str = ""' in source
    assert "D_MAX_SECONDS" in silver_shared
    assert "slice_" in source


def test_replay_notebook_wires_the_ledger_and_lease() -> None:
    """The cycle claims ordered slices, leases them and quarantines after the cap."""
    source: str = text("Replay_Month")
    replay_shared: str = shared_text("replay.py")
    month_shared: str = shared_text("replay_month.py")
    assert "gold_replay_ledger" in source
    assert "class ReplayStatus" in replay_shared
    assert "next_actionable" in month_shared
    assert "claim_ledger" in month_shared
    assert "target.run_id = source.run_id" in month_shared
    assert "quarantine" in month_shared
    assert 'MODE: str = "accelerated"' in source
    assert "LEDGER_FIELDS" in month_shared
    assert "MERGE INTO {table}" in month_shared


def test_replay_notebook_writes_gold_from_a_service_watermark() -> None:
    """Gold is watermark-driven so a leading quarantine cannot drop an hour."""
    source: str = text("Replay_Month")
    gold_shared: str = shared_text("replay_gold.py")
    split_shared: str = shared_text("replay_split.py")
    month_shared: str = shared_text("replay_month.py")
    assert "gold_replay_watermark" in source
    assert "hours_from_watermark" in gold_shared
    assert "read_watermark" in month_shared
    assert "write_watermark" in month_shared
    assert "is_clock_only" in split_shared
    assert "replay_month_bounds" in split_shared
    assert "gold_replay_clock" in source
    assert "write_clock" in month_shared
    assert "previous_done_label" not in source
    assert "previous_done_label" not in month_shared


def test_validate_replay_platform() -> None:
    """The equivalence notebook is a Notebook with a logical id."""
    metadata: dict[str, Any] = platform("Validate_Replay")
    assert metadata["metadata"]["type"] == "Notebook"
    assert metadata["metadata"]["displayName"] == "Validate_Replay"
    assert metadata["config"]["logicalId"]


def test_validate_replay_compares_gold_and_silver() -> None:
    """The equivalence test diffs the replay tables against the bulk ones."""
    source: str = text("Validate_Replay")
    validate_shared: str = shared_text("replay_validate.py")
    assert "exceptAll" in validate_shared
    assert "gold_demand_hourly" in source
    assert "silver_trips" in source
    assert "TABLE_SUFFIX" in source
    assert "validate_summary.json" in source
    assert "run_validate(" in source


def test_replay_notebook_publishes_progress_and_periodic_clock() -> None:
    """Long accelerated batches expose a heartbeat and keep the serving clock fresh."""
    source: str = text("Replay_Month")
    month_shared: str = shared_text("replay_month.py")
    assert "progress.json" in month_shared
    assert "write_progress" in month_shared
    assert "CLOCK_EVERY_ROWS" in source
    assert "PROGRESS_EVERY_ROWS" in source
    assert "blocked.json" in month_shared


def test_replay_and_prepare_validate_identifiers_and_integrity() -> None:
    """Replay identifiers, DST windows, landing provenance and daily updates are guarded."""
    replay_source: str = text("Replay_Month")
    month_shared: str = shared_text("replay_month.py")
    replay_shared: str = shared_text("replay.py")
    for token in (
        "validate_service",
        "validate_slice_label",
        "validate_table_suffix",
        "validate_relative_path",
    ):
        assert token in month_shared, token
    for token in (
        "assert_dst_free_window",
        "gold_demand_daily",
        "write_daily",
        "unfinished_horizon",
        "source.last_hour >= target.last_hour",
        "source.simulated_now >= target.simulated_now",
        "validate_replay_window",
        "post_run_validation",
        "quarantined",
        "target.run_id = source.run_id",
    ):
        assert token in month_shared, token
    assert "def mark_missing(" in replay_shared
    assert "main(spark, CONFIG)" in replay_source
    prepare_source: str = text("Prepare_Replay")
    prepare_shared: str = shared_text("replay_prepare.py")
    for token in (
        "manifest_expectation",
        "provenance_path",
        "os.replace(temporary, destination)",
        "provenance.json",
        "etag",
        "size_bytes",
        "reused",
    ):
        assert token in prepare_shared, token
    assert "run_prepare(" in prepare_source


def test_validate_replay_compares_canonical_rows_without_rounding() -> None:
    """Replay silver validation is row-level on all canonical columns."""
    source: str = text("Validate_Replay")
    validate_shared: str = shared_text("replay_validate.py")
    assert "def silver_rows(" in validate_shared
    assert "exceptAll" in validate_shared
    assert "silver_aggregate" not in validate_shared
    assert "validate_table_suffix" in source
    assert "SOURCE_WORKSPACE" in source
