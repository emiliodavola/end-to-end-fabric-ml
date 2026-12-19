"""Offline behavioral contracts for the refactored replay notebooks and shared modules."""

from __future__ import annotations

import ast
import json
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import replay
import replay_gold
import replay_silver
import replay_split

from fabric_forecast import replay as shared_replay
from fabric_forecast import replay_gold as shared_gold
from fabric_forecast import replay_month as shared_month
from fabric_forecast import replay_prepare as shared_prepare
from fabric_forecast import replay_silver as shared_silver
from fabric_forecast import replay_split as shared_split
from fabric_forecast import replay_validate as shared_validate
from fabric_forecast import timegrid

ROOT: Path = Path(__file__).resolve().parents[1]
OPS: Path = ROOT / "fabric" / "dataplatform" / "ops"
NOTEBOOKS: dict[str, Path] = {
    "Prepare_Replay": OPS / "Prepare_Replay.Notebook" / "notebook-content.py",
    "Replay_Month": OPS / "Replay_Month.Notebook" / "notebook-content.py",
    "Validate_Replay": OPS / "Validate_Replay.Notebook" / "notebook-content.py",
}
SHARED: Path = ROOT / "src" / "fabric_forecast"


def _shared_text(name: str) -> str:
    """Read one shared replay module source.

    Args:
        name: Module file name under ``src/fabric_forecast``.

    Returns:
        The module source text.
    """
    return (SHARED / name).read_text(encoding="utf-8")


def test_script_shims_reexport_the_shared_contracts() -> None:
    """Compatibility scripts keep their public API backed by the shared modules."""
    assert replay.ReplayPlan is shared_replay.ReplayPlan
    assert replay.ReplayStatus is shared_replay.ReplayStatus
    assert replay.LedgerRow is shared_replay.LedgerRow
    assert replay.next_actionable is shared_replay.next_actionable
    assert replay.ledger_payload is shared_replay.ledger_payload
    assert replay_gold.finalized_hour is shared_gold.finalized_hour
    assert replay_gold.gold_hour_row is shared_gold.gold_hour_row
    assert replay_gold.hours_from_watermark is shared_gold.hours_from_watermark
    assert replay_split.slot_label is shared_split.slot_label
    assert replay_split.finalized_local_hours is shared_split.finalized_local_hours
    assert replay_split.month_bounds is timegrid.month_bounds
    assert replay_split.previous_month is timegrid.previous_month
    assert replay_silver.silver_delete_sql is shared_silver.silver_delete_sql
    assert replay_silver.is_valid_for_count is shared_silver.is_valid_for_count
    assert replay_split.PICKUP_COLUMNS == shared_split.PICKUP_COLUMNS
    assert replay_gold.GOLD_COLUMNS == shared_gold.GOLD_COLUMNS


def test_shared_replay_modules_import_without_pyspark() -> None:
    """The extracted replay modules import in an interpreter without PySpark."""
    script: str = (
        "import sys; "
        "import fabric_forecast.replay, fabric_forecast.replay_gold, "
        "fabric_forecast.replay_split, fabric_forecast.replay_silver, "
        "fabric_forecast.replay_prepare, fabric_forecast.replay_month, "
        "fabric_forecast.replay_validate; "
        "assert 'pyspark' not in sys.modules"
    )
    result: subprocess.CompletedProcess[str] = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_notebooks_are_minimal_and_keep_required_metadata() -> None:
    """The replay notebooks have no local defs/classes and keep their config blocks."""
    for name, path in NOTEBOOKS.items():
        source: str = path.read_text(encoding="utf-8")
        tree: ast.Module = ast.parse(source, filename=str(path))
        local_defs: list[str] = [
            node.name
            for node in ast.walk(tree)
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
        ]
        assert local_defs == [], (name, local_defs)
        assert '"environment": {' in source, name
        assert '"environmentId": "00000000-0000-0000-0000-000000000000"' in source, name
        assert '"workspaceId": "00000000-0000-0000-0000-000000000000"' in source, name
        assert "from fabric_forecast.replay" in source, name
        assert "spark." in source, name


def test_notebooks_keep_parameters_tables_and_entrypoints() -> None:
    """Parameters, table names and top-level orchestration calls stay in the notebooks."""
    prepare_source: str = NOTEBOOKS["Prepare_Replay"].read_text(encoding="utf-8")
    assert 'MONTH: str = "2026-08"' in prepare_source
    assert 'REPLAY_ROOT: str = "Files/_replay"' in prepare_source
    assert "run_prepare(" in prepare_source
    assert "validate_month(MONTH)" in prepare_source
    replay_source: str = NOTEBOOKS["Replay_Month"].read_text(encoding="utf-8")
    for token in (
        'SERVICE: str = ""',
        'SLICE_LABEL: str = ""',
        'REPLAY_END: str = "2026-09-01T0245"',
        'MODE: str = "accelerated"',
        "LEASE_MINUTES: int = 15",
        'TABLE_SUFFIX: str = ""',
        "ws_dataplatform_dev.lh_silver.dbo.silver_trips",
        "ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly",
        "gold_replay_ledger",
        "gold_replay_watermark",
        "gold_replay_clock",
        "gold_demand_daily",
        "TABLE_SUFFIX: str = validate_table_suffix(TABLE_SUFFIX)",
        "REPLAY_ROOT: str = validate_relative_path(REPLAY_ROOT)",
        "main(spark, CONFIG)",
    ):
        assert token in replay_source, token
    validate_source: str = NOTEBOOKS["Validate_Replay"].read_text(encoding="utf-8")
    for token in (
        'DAY: str = "2026-07-01"',
        "HOURS: int = 24",
        'TABLE_SUFFIX: str = "_replay_test"',
        'SOURCE_WORKSPACE: str = "ws_dataplatform_dev"',
        'PROD_GOLD: str = f"{SOURCE_WORKSPACE}.lh_gold.dbo.gold_demand_hourly"',
        'PROD_SILVER: str = f"{SOURCE_WORKSPACE}.lh_silver.dbo.silver_trips"',
        "run_validate(",
        "validate_table_suffix(TABLE_SUFFIX)",
    ):
        assert token in validate_source, token


def test_shared_dst_guards_and_build_plan() -> None:
    """DST-free windows pass; crossing windows fail before any slice work."""
    aware_start: datetime = shared_split.slot_aware("2026-08-01T0000")
    aware_end: datetime = shared_split.slot_aware("2026-08-01T0030")
    shared_replay.assert_dst_free_window(aware_start, aware_end)
    spring: datetime = shared_split.slot_aware("2026-03-08T0000")
    with pytest.raises(ValueError) as error:
        shared_replay.assert_dst_free_window(spring, spring.replace(hour=12))
    assert "DST transition" in str(error.value)
    plan: shared_replay.ReplayPlan = shared_month.build_plan(
        shared_month.ReplayConfig(
            replay_start="2026-08-01T0000",
            replay_end="2026-08-01T0030",
            services="yellow",
        )
    )
    assert plan.slot_count() == 3
    assert plan.services == ("yellow",)
    with pytest.raises(ValueError):
        shared_month.build_plan(
            shared_month.ReplayConfig(
                replay_start="2026-03-08T0000",
                replay_end="2026-03-08T1200",
                services="yellow",
            )
        )


def test_replay_split_reuses_timegrid_and_exposes_month_helpers() -> None:
    """Replay split adds local labels, month bounds and clock-only detection."""
    assert shared_split.month_bounds is timegrid.month_bounds
    assert shared_split.previous_month is timegrid.previous_month
    assert shared_split.replay_month_bounds("2026-08-01T0000") == (
        datetime(2026, 8, 1),
        datetime(2026, 8, 31, 23),
    )
    assert shared_split.is_clock_only("2026-08-31T2345", start_label="2026-08-01T0000") is False
    assert shared_split.is_clock_only("2026-09-01T0000", start_label="2026-08-01T0000") is True
    assertive: datetime = shared_split.slot_to_aware("2026-08-01T0015")
    assert shared_split.local_label(assertive) == "2026-08-01T0015"
    assert shared_split.finalized_local_hour("2026-08-01T1000") == datetime(2026, 8, 1, 7, 0)
    assert shared_split.slot_aware("2026-08-01T0015") == assertive


def test_prepare_pure_helpers_keep_validation_and_manifest_contract() -> None:
    """Preparation validation, URLs, provenance and manifest expectations stay stable."""
    assert shared_prepare.validate_month(" 2026-08 ") == "2026-08"
    with pytest.raises(ValueError):
        shared_prepare.validate_month("2026-13")
    assert shared_prepare.source_url("yellow", "2026-08") == (
        "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-08.parquet"
    )
    assert shared_prepare.provenance_path("/x/y.parquet") == "/x/y.parquet.provenance.json"
    assert shared_prepare.written_matches(10, 10) is True
    assert shared_prepare.written_matches(10, 0) is True
    assert shared_prepare.written_matches(10, 11) is False
    manifest: Path = OPS.parent / "missing-manifest.csv"
    assert shared_prepare.manifest_expectation(
        "yellow", "2026-08", manifest_path=str(manifest)
    ) == {"size": "", "etag": ""}


def test_prepare_manifest_expectation_reads_rows(tmp_path: Path) -> None:
    """The manifest lookup matches service and month and strips ETag quotes.

    Args:
        tmp_path: Temporary directory for the manifest file.
    """
    manifest: Path = tmp_path / "manifest.csv"
    manifest.write_text(
        'service,year_month,size,etag\nyellow,2026-08,123,"abc"\ngreen,2026-08,456,def\n',
        encoding="utf-8",
    )
    found: dict[str, str] = shared_prepare.manifest_expectation(
        "yellow", "2026-08", manifest_path=str(manifest)
    )
    assert found == {"size": "123", "etag": "abc"}
    assert shared_prepare.manifest_expectation("fhv", "2026-08", manifest_path=str(manifest)) == {
        "size": "",
        "etag": "",
    }


def test_validate_pure_helpers_keep_day_and_status_contract() -> None:
    """Validation day bounds and status aggregation are pure and deterministic."""
    start: datetime
    end: datetime
    start, end = shared_validate.day_bounds("2026-07-01", 24)
    assert (start, end) == (datetime(2026, 7, 1), datetime(2026, 7, 2))
    with pytest.raises(ValueError):
        shared_validate.day_bounds("not-a-day", 24)
    assert shared_validate.comparison_status(0, 0, 0, 0) == "ok"
    assert shared_validate.comparison_status(1, 0, 0, 0) == "mismatch"
    assert shared_validate.comparison_status(0, 0, 0, 1) == "mismatch"


def test_shared_service_list_and_actionable_guards() -> None:
    """Shared service parsing and actionable-row guards match the tested contract."""
    assert shared_replay.service_list("") == ["yellow", "green", "fhv", "fhvhv"]
    assert shared_replay.service_list("yellow, fhv") == ["yellow", "fhv"]
    with pytest.raises(ValueError) as service_error:
        shared_replay.service_list("tram")
    assert str(service_error.value) == "unknown services: ['tram']"
    rows: list[shared_replay.LedgerRow] = shared_replay.initial_ledger(
        shared_replay.ReplayPlan(
            replay_start=datetime(2026, 8, 1, tzinfo=UTC),
            replay_end=datetime(2026, 8, 1, 0, 15, tzinfo=UTC),
            services=("yellow",),
        )
    )
    with pytest.raises(ValueError):
        shared_replay.next_actionable(rows, now=datetime(2026, 8, 1))
    with pytest.raises(ValueError):
        shared_replay.next_actionable(rows, now=datetime(2026, 8, 1, tzinfo=UTC), retry_cap=0)


def test_ledger_payload_normalizes_timestamps() -> None:
    """Persisted ledger payloads preserve keys and normalize every timestamp."""
    start: datetime = datetime(2026, 8, 1, 0, 0, tzinfo=UTC)
    row: shared_replay.LedgerRow = shared_replay.mark_running(
        shared_replay.LedgerRow(slice_id=start, service="yellow", slice_start=start),
        run_id="run-1",
        now=start,
    )
    payload: dict[str, Any] = shared_replay.ledger_payload(row)
    assert list(payload) == [
        "slice_id",
        "service",
        "slice_start",
        "status",
        "attempts",
        "started_at",
        "ended_at",
        "run_id",
    ]
    assert payload["status"] == "running"
    assert payload["attempts"] == 1
    assert payload["started_at"] == start
    assert payload["ended_at"] is None


def test_shared_schemas_and_sql_builders_pin_replay_semantics() -> None:
    """Schema fields and MERGE/DELETE guards keep their persisted contracts."""
    assert shared_month.LEDGER_FIELDS == (
        ("slice_id", "timestamp"),
        ("service", "string"),
        ("slice_start", "timestamp"),
        ("status", "string"),
        ("attempts", "int"),
        ("started_at", "timestamp"),
        ("ended_at", "timestamp"),
        ("run_id", "string"),
    )
    assert shared_month.WATERMARK_FIELDS == (
        ("service", "string"),
        ("last_hour", "timestamp"),
        ("updated_at", "timestamp"),
        ("run_id", "string"),
    )
    assert shared_month.CLOCK_FIELDS == (
        ("mode", "string"),
        ("simulated_now", "timestamp"),
        ("updated_at", "timestamp"),
        ("run_id", "string"),
    )
    assert shared_month.ledger_write_sql("tbl", "view") == (
        "MERGE INTO tbl AS target USING view AS source "
        "ON target.slice_id = source.slice_id "
        "AND target.service = source.service "
        "WHEN MATCHED AND target.run_id = source.run_id THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *"
    )
    claim: str = shared_month.ledger_claim_sql("tbl", "view", 15)
    assert "MERGE INTO tbl AS target USING view AS source" in claim
    assert "target.status <> 'done'" in claim
    assert "target.status <> 'running'" in claim
    assert "target.started_at IS NULL" in claim
    assert "INTERVAL 15 MINUTES" in claim
    assert "THEN UPDATE SET *" in claim
    assert "WHEN NOT MATCHED THEN INSERT *" in claim
    watermark: str = shared_month.watermark_merge_sql("tbl", "view")
    assert "ON target.service = source.service" in watermark
    assert "source.last_hour >= target.last_hour" in watermark
    assert "(target.run_id = source.run_id) OR (source.updated_at > target.updated_at)" in watermark
    clock: str = shared_month.clock_merge_sql("tbl", "view")
    assert "ON target.mode = source.mode" in clock
    assert "source.simulated_now >= target.simulated_now" in clock
    assert "(target.run_id = source.run_id) OR (source.updated_at > target.updated_at)" in clock
    daily: str = shared_month.daily_merge_sql("tbl", "view")
    assert "ON target.service = source.service AND target.date = source.date" in daily
    assert "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *" in daily
    assert shared_gold.hourly_merge_sql("tbl", "view") == (
        "MERGE INTO tbl AS target USING view AS source "
        "ON target.service = source.service "
        "AND target.pickup_hour = source.pickup_hour "
        "WHEN MATCHED THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *"
    )


def test_progress_and_summary_files_use_the_configured_result_dir(tmp_path: Path) -> None:
    """Progress and summary writers persist their documented files in the result dir.

    Args:
        tmp_path: Temporary directory for the result files.
    """
    start: datetime = datetime(2026, 8, 1, 0, 0, tzinfo=UTC)
    ledger: list[shared_replay.LedgerRow] = shared_replay.initial_ledger(
        shared_replay.ReplayPlan(
            replay_start=start,
            replay_end=start + timedelta(minutes=15),
            services=("yellow",),
        )
    )
    shared_month.write_progress(
        "run-1",
        "accelerated",
        10,
        [
            {
                "slice_id": "2026-08-01T00:00:00+00:00",
                "silver_rows": 3,
                "gold_rows": 2,
            }
        ],
        ledger,
        [],
        result_dir=str(tmp_path),
    )
    progress: dict[str, Any] = json.loads((tmp_path / "progress.json").read_text(encoding="utf-8"))
    assert progress["processed"] == 1
    assert progress["last_slice"] == "2026-08-01T00:00:00+00:00"
    assert progress["silver_rows"] == 3
    assert progress["gold_rows"] == 2
    assert progress["ledger"]["pending"] == 2
    summary: dict[str, Any] = {
        "status": "ok",
        "mode": "manual",
        "service": "yellow",
        "slice_label": "2026-08-01T0000",
    }
    shared_month.write_summary(summary, result_dir=str(tmp_path))
    assert json.loads((tmp_path / "summary.json").read_text(encoding="utf-8")) == summary
    assert (tmp_path / "slice_yellow_2026-08-01T0000.json").is_file()
    shared_month.write_summary(summary, result_dir=str(tmp_path), filename="blocked.json")
    assert (tmp_path / "blocked.json").is_file()


def test_gold_fold_flag_reuses_the_timegrid_rule() -> None:
    """The replay gold row flags only the shared fall-back hour."""
    fall: dict[str, object] = shared_gold.gold_hour_row("yellow", datetime(2026, 11, 1, 1, 0), 1)
    normal: dict[str, object] = shared_gold.gold_hour_row("yellow", datetime(2026, 8, 1, 1, 0), 1)
    assert fall["is_dst_fold"] is True
    assert normal["is_dst_fold"] is False
    assert timegrid.is_dst_fold(datetime(2026, 11, 1, 1, 0)) is True


def test_gold_hour_row_honors_explicit_timezone() -> None:
    """The DST fold flag uses the requested IANA timezone."""
    utc_row: dict[str, object] = shared_gold.gold_hour_row(
        "yellow", datetime(2026, 11, 1, 1, 0), 1, timezone="UTC"
    )
    london_row: dict[str, object] = shared_gold.gold_hour_row(
        "yellow", datetime(2026, 10, 25, 1, 0), 1, timezone="Europe/London"
    )
    assert utc_row["is_dst_fold"] is False
    assert london_row["is_dst_fold"] is True


def test_slot_from_label_rejects_noncanonical_labels() -> None:
    """Malformed slot labels are rejected before replay planning."""
    for label in ("2026-8-1T0000", "2026-08-01T015"):
        with pytest.raises(ValueError):
            shared_split.slot_from_label(label)


def test_shared_modules_keep_the_replay_io_tokens() -> None:
    """Moved Spark-IO and split tokens live in the shared modules, not notebooks."""
    prepare_text: str = _shared_text("replay_prepare.py")
    for token in (
        "d37ci6vzurychx.cloudfront.net/trip-data",
        'partitionBy("slice_day")',
        'repartition(F.col("slice_day"))',
        "unionByName",
        "allowMissingColumns",
        "boundary_rows",
        "previous_error",
    ):
        if token == "previous_error":
            assert token not in prepare_text
        else:
            assert token in prepare_text, token
    month_text: str = _shared_text("replay_month.py")
    for token in (
        "canonical_frame",
        "silver_delete_sql",
        'canonical.select("year_month").distinct()',
        'canonical.write.mode("append")',
        "MERGE INTO {table}",
        "gold_demand_daily",
        "unfinished_horizon",
        "source.last_hour >= target.last_hour",
        "source.simulated_now >= target.simulated_now",
        "validate_replay_window",
        "post_run_validation",
        "write_progress",
        "write_summary",
        "progress.json",
        "blocked.json",
        "target.run_id = source.run_id",
    ):
        assert token in month_text, token
    validate_text: str = _shared_text("replay_validate.py")
    for token in ("exceptAll", "silver_rows", "def silver_rows"):
        assert token in validate_text, token
    assert "silver_aggregate" not in validate_text
    split_text: str = _shared_text("replay_split.py")
    for token in ("is_clock_only", "replay_month_bounds", "finalized_local_hours"):
        assert token in split_text, token
    gold_text: str = _shared_text("replay_gold.py")
    for token in ("hours_from_watermark", "gold_hour_row", "is_dst_fold"):
        assert token in gold_text, token
    silver_text: str = _shared_text("replay_silver.py")
    for token in ("YEAR_MONTH_PATTERN", "AND year_month IN (", "def silver_delete_sql"):
        assert token in silver_text, token
