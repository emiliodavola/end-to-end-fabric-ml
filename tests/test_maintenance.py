"""Tests for maintenance SQL, replay batching and workspace maintenance wiring."""

from __future__ import annotations

from pathlib import Path

import maintenance
import maintenance_helpers
import pytest

ROOT: Path = Path(__file__).resolve().parents[1]


def test_maintenance_plan_uses_explicit_retention_and_order() -> None:
    """Every table plans OPTIMIZE then VACUUM with the explicit retention."""
    plan: list[tuple[str, list[str]]] = maintenance_helpers.maintenance_plan(
        ["silver_trips", "gold_demand_hourly"], 168
    )
    assert plan == [
        ("silver_trips", ["OPTIMIZE silver_trips", "VACUUM silver_trips RETAIN 168 HOURS"]),
        (
            "gold_demand_hourly",
            [
                "OPTIMIZE gold_demand_hourly",
                "VACUUM gold_demand_hourly RETAIN 168 HOURS",
            ],
        ),
    ]
    no_vacuum: list[tuple[str, list[str]]] = maintenance_helpers.maintenance_plan(
        ["silver_trips"], 168, run_vacuum=False
    )
    assert no_vacuum == [("silver_trips", ["OPTIMIZE silver_trips"])]


def test_retention_floor_and_table_validation() -> None:
    """Retention below Delta's 168-hour floor and unsafe tables are refused."""
    assert maintenance_helpers.validate_retention_hours(168) == 168
    assert maintenance_helpers.validate_retention_hours(720) == 720
    with pytest.raises(ValueError):
        maintenance_helpers.validate_retention_hours(24)
    with pytest.raises(ValueError):
        maintenance_helpers.validate_table_name("silver_trips; DROP TABLE x")
    with pytest.raises(ValueError):
        maintenance_helpers.parse_tables(" , ")
    assert maintenance_helpers.parse_tables("silver_trips, gold_demand_hourly, silver_trips") == [
        "silver_trips",
        "gold_demand_hourly",
    ]


def test_maintenance_plan_requires_explicit_tables() -> None:
    """S27: maintenance planning rejects an empty table list with a clear error."""
    with pytest.raises(ValueError, match="at least one maintenance table is required"):
        maintenance_helpers.maintenance_plan([], 168)
    with pytest.raises(ValueError, match="at least one maintenance table is required"):
        maintenance_helpers.maintenance_plan((), 168)


def test_maintenance_layer_embeds_no_workspace_default() -> None:
    """S27: the maintenance library and shim embed no workspace default symbol."""
    source: str = (ROOT / "src/fabric_forecast/maintenance.py").read_text(encoding="utf-8")
    shim: str = (ROOT / "scripts/maintenance_helpers.py").read_text(encoding="utf-8")
    for identifier in (
        "ws_dataplatform_dev",
        "lh_silver",
        "lh_gold",
        "DEFAULT_MAINTENANCE_TABLES",
    ):
        assert identifier not in source, identifier
    assert "DEFAULT_MAINTENANCE_TABLES" not in shim
    assert not hasattr(maintenance_helpers, "DEFAULT_MAINTENANCE_TABLES")


def test_replay_slice_day_batches_slot_labels_by_day() -> None:
    """Replay slots map to day partitions while preserving their label."""
    assert maintenance_helpers.replay_slice_day("2026-08-01T0015") == "2026-08-01"
    assert maintenance_helpers.replay_slice_day("2026-08-31T2345") == "2026-08-31"
    with pytest.raises(ValueError):
        maintenance_helpers.replay_slice_day("2026-08-01 00:15")


def test_maintenance_notebook_and_replay_wiring() -> None:
    """The Maintenance notebook and replay/silver/gold writes use the controls."""
    maintenance_text: str = (
        ROOT / "fabric/dataplatform/ops/Maintenance.Notebook/notebook-content.py"
    ).read_text(encoding="utf-8")
    maintenance_adapter: str = (ROOT / "src/fabric_forecast/maintenance_spark.py").read_text(
        encoding="utf-8"
    )
    maintenance_helpers_source: str = (ROOT / "src/fabric_forecast/maintenance.py").read_text(
        encoding="utf-8"
    )
    assert "run_maintenance" in maintenance_text
    assert "RETENTION_HOURS: int = 168" in maintenance_text
    for token in (
        "DESCRIBE DETAIL",
        "numFiles",
        "sizeInBytes",
        "summary.json",
    ):
        assert token in maintenance_adapter, token
    assert "OPTIMIZE " in maintenance_helpers_source
    assert "VACUUM " in maintenance_helpers_source
    assert "RETAIN " in maintenance_helpers_source
    prepare_text: str = (ROOT / "src/fabric_forecast/replay_prepare.py").read_text(encoding="utf-8")
    assert 'partitionBy("slice_day")' in prepare_text
    assert 'repartition(F.col("slice_day"))' in prepare_text
    replay_text: str = (ROOT / "src/fabric_forecast/replay_month.py").read_text(encoding="utf-8")
    assert "slice_day" in replay_text
    assert "canonical_frame(frame, service_name).coalesce(1)" in replay_text
    assert ".coalesce(1)" in replay_text
    assert "def command(workspace: str" in (ROOT / "scripts/maintenance.py").read_text(
        encoding="utf-8"
    )


def test_maintenance_command_builds_job_start() -> None:
    """The CLI wrapper targets the Maintenance notebook."""
    assert maintenance.command("ws_dataplatform_dev") == [
        "job",
        "start",
        "ws_dataplatform_dev.Workspace/ops.Folder/Maintenance.Notebook",
    ]
