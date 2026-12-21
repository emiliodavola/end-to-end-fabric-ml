"""Offline behavioral tests for the Data Platform notebook refactor."""

from __future__ import annotations

import ast
import inspect
import json
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import ingest_helpers
import maintenance_helpers
import pandas as pd
import pytest
import quality_helpers
import silver_ledger

from fabric_forecast import (
    cdf,
    cdf_spark,
    ingest,
    maintenance,
    maintenance_spark,
    quality,
    silver,
    silver_spark,
    validation,
)

ROOT: Path = Path(__file__).resolve().parents[1]
REPLAY_LEDGER_TABLE: str = "ws.lh_gold.dbo.gold_replay_ledger"
NOTEBOOKS: dict[str, Path] = {
    "Ingest_Bronze": ROOT / "fabric/dataplatform/bronze/Ingest_Bronze.Notebook/notebook-content.py",
    "Build_Silver": ROOT / "fabric/dataplatform/silver/Build_Silver.Notebook/notebook-content.py",
    "Validate_Silver": ROOT
    / "fabric/dataplatform/ops/Validate_Silver.Notebook/notebook-content.py",
    "Enable_Bronze_CDF": ROOT
    / "fabric/dataplatform/ops/Enable_Bronze_CDF.Notebook/notebook-content.py",
    "Maintenance": ROOT / "fabric/dataplatform/ops/Maintenance.Notebook/notebook-content.py",
}


class _FakeRows:
    """Minimal Spark result double exposing ``collect`` and ``first``."""

    def __init__(self, rows: list[dict[str, object]]) -> None:
        """Store result rows.

        Args:
            rows: Row mappings returned to the caller.
        """
        self.rows: list[dict[str, object]] = rows

    def collect(self) -> list[dict[str, object]]:
        """Return every stored row.

        Returns:
            The stored rows.
        """
        return list(self.rows)

    def first(self) -> dict[str, object]:
        """Return the first stored row.

        Returns:
            The first row mapping.
        """
        return self.rows[0]


class _MaintenanceSpark:
    """Spark double recording maintenance SQL and returning detail rows."""

    def __init__(self, details: list[dict[str, object]]) -> None:
        """Store sequential ``DESCRIBE DETAIL`` rows.

        Args:
            details: Detail mappings returned in call order.
        """
        self.details: list[dict[str, object]] = details
        self.statements: list[str] = []
        self._detail_index: int = 0

    def sql(self, statement: str) -> _FakeRows:
        """Record a SQL statement and emulate ``DESCRIBE DETAIL``.

        Args:
            statement: SQL text executed by the runner.

        Returns:
            A result double with the next detail row for ``DESCRIBE DETAIL``.
        """
        self.statements.append(statement)
        if statement.startswith("DESCRIBE DETAIL "):
            row: dict[str, object] = self.details[self._detail_index]
            self._detail_index += 1
            return _FakeRows([row])
        return _FakeRows([])


class _FakeCatalog:
    """Minimal Spark catalog double for CDF tests."""

    def __init__(self, names: list[str], existing: set[str]) -> None:
        """Store raw table names and existing qualified names.

        Args:
            names: Raw table names returned by ``listTables``.
            existing: Fully qualified names considered present by ``tableExists``.
        """
        self._names: list[str] = names
        self._existing: set[str] = existing

    def listTables(self, schema: str) -> list[Any]:
        """Return table objects whose ``name`` is the configured raw name.

        Args:
            schema: Schema name requested by the notebook adapter.

        Returns:
            Table doubles with a ``name`` attribute.
        """
        return [SimpleNamespace(name=name) for name in self._names]

    def tableExists(self, table: str) -> bool:
        """Return whether a table is configured as present.

        Args:
            table: Fully qualified table name.

        Returns:
            True when the table is in the configured existing set.
        """
        return table in self._existing


class _CdfSpark:
    """Spark double recording CDF statements and table properties."""

    def __init__(
        self,
        names: list[str],
        existing: set[str],
        properties: dict[str, str] | None = None,
    ) -> None:
        """Configure catalog names, existing tables and table properties.

        Args:
            names: Raw catalog table names.
            existing: Existing fully qualified table names.
            properties: ``SHOW TBLPROPERTIES`` key/value pairs.
        """
        self.catalog: _FakeCatalog = _FakeCatalog(names, existing)
        self.statements: list[str] = []
        self._properties: dict[str, str] = (
            properties if properties is not None else {"delta.enableChangeDataFeed": "true"}
        )

    def sql(self, statement: str) -> _FakeRows:
        """Record a SQL statement and emulate ``SHOW TBLPROPERTIES``.

        Args:
            statement: SQL text executed by the adapter.

        Returns:
            A result double with the configured properties for ``SHOW``.
        """
        self.statements.append(statement)
        if statement.startswith("SHOW TBLPROPERTIES "):
            rows: list[dict[str, object]] = [
                {"key": key, "value": value} for key, value in self._properties.items()
            ]
            return _FakeRows(rows)
        return _FakeRows([])


def test_shared_dataplatform_modules_import_without_pyspark() -> None:
    """The new Data Platform modules import in an interpreter without PySpark."""
    script: str = (
        "import sys; "
        "import fabric_forecast.ingest, fabric_forecast.ingest_spark, "
        "fabric_forecast.quality, fabric_forecast.silver, fabric_forecast.silver_spark, "
        "fabric_forecast.maintenance, fabric_forecast.maintenance_spark, "
        "fabric_forecast.cdf, fabric_forecast.cdf_spark; "
        "assert 'pyspark' not in sys.modules"
    )
    result: subprocess.CompletedProcess[str] = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_script_shims_reexport_shared_dataplatform_contracts() -> None:
    """Script shims keep their public API backed by the shared implementations."""
    assert ingest_helpers.LOG_COLUMNS is ingest.LOG_COLUMNS
    assert ingest_helpers.LOG_SCHEMA is ingest.LOG_SCHEMA
    assert ingest_helpers.success_log_row is ingest.success_log_row
    assert ingest_helpers.failure_log_row is ingest.failure_log_row
    assert ingest_helpers.keys_replaced_by is ingest.keys_replaced_by
    assert ingest_helpers.row_as_dict is ingest.row_as_dict
    assert quality_helpers.QualityThresholds is quality.QualityThresholds
    assert quality_helpers.ValidationSettings is quality.ValidationSettings
    assert quality_helpers.load_validation_settings is quality.load_validation_settings
    assert quality_helpers.cast_null_drift_rate is quality.cast_null_drift_rate
    assert quality_helpers.cast_null_drift_ok is quality.cast_null_drift_ok
    assert silver_ledger.LedgerEntry is silver.LedgerEntry
    assert silver_ledger.source_fingerprint is silver.source_fingerprint
    assert silver_ledger.can_skip_service is silver.can_skip_service
    assert silver_ledger.can_skip_month is silver.can_skip_month
    assert maintenance_helpers.validate_table_name is validation.validate_table_name
    assert maintenance_helpers.TABLE_NAME_PATTERN is validation.TABLE_NAME_PATTERN
    assert maintenance_helpers.SLICE_LABEL_PATTERN is validation.SLICE_LABEL_PATTERN
    assert maintenance_helpers.validate_retention_hours is maintenance.validate_retention_hours
    assert maintenance_helpers.parse_tables is maintenance.parse_tables
    assert maintenance_helpers.maintenance_plan is maintenance.maintenance_plan
    assert maintenance_helpers.optimize_sql is maintenance.optimize_sql
    assert maintenance_helpers.vacuum_sql is maintenance.vacuum_sql
    assert maintenance_helpers.replay_slice_day is maintenance.replay_slice_day
    assert not hasattr(maintenance_helpers, "DEFAULT_MAINTENANCE_TABLES")
    assert not hasattr(maintenance, "DEFAULT_MAINTENANCE_TABLES")


def test_target_notebooks_are_minimal_and_keep_serialized_parameters() -> None:
    """The five notebooks are entrypoints with no def/class and shared imports."""
    for name, path in NOTEBOOKS.items():
        text: str = path.read_text(encoding="utf-8")
        tree: ast.Module = ast.parse(text, filename=str(path))
        declarations: list[ast.AST] = [
            node
            for node in ast.walk(tree)
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))
        ]
        assert declarations == [], name
        assert '"environmentId": "00000000-0000-0000-0000-000000000000"' in text, name
        assert '"workspaceId": "00000000-0000-0000-0000-000000000000"' in text, name

    ingest_text: str = NOTEBOOKS["Ingest_Bronze"].read_text(encoding="utf-8")
    assert "run_bronze_ingest" in ingest_text
    assert "select_manifest" in ingest_text
    assert "validate_reset_table" in ingest_text
    assert "manifest coverage is incomplete" in ingest_text
    assert 'CONFIG_PATH: str = "/lakehouse/default/Files/_config/ingest.json"' in ingest_text
    assert 'LOG_TABLE: str = "bronze_ingest_log"' in ingest_text

    silver_build_text: str = NOTEBOOKS["Build_Silver"].read_text(encoding="utf-8")
    assert "run_silver_build" in silver_build_text
    assert 'validate_table_name(str(config.get("target_table"' in silver_build_text
    assert "DROP TABLE IF EXISTS {target_table}" in silver_build_text
    assert "missing bronze rows for" in silver_build_text
    assert 'BRONZE_PREFIX: str = "ws_dataplatform_dev.lh_bronze.dbo"' in silver_build_text
    assert "D_MAX_SECONDS: int = 2 * 60 * 60" in silver_build_text

    validate_silver_text: str = NOTEBOOKS["Validate_Silver"].read_text(encoding="utf-8")
    assert "run_silver_validation" in validate_silver_text
    assert "expected_coverage_ok" in validate_silver_text
    assert "left_anti" in validate_silver_text
    assert 'BRONZE_PREFIX: str = "ws_dataplatform_dev.lh_bronze.dbo"' in validate_silver_text
    assert "FH_HV_TOTAL_TOLERANCE: float = 1.0" in validate_silver_text
    assert (
        'REPLAY_LEDGER_TABLE: str = "ws_dataplatform_dev.lh_gold.dbo.gold_replay_ledger"'
        in validate_silver_text
    )
    assert "replay_ledger_table=REPLAY_LEDGER_TABLE" in validate_silver_text

    cdf_text: str = NOTEBOOKS["Enable_Bronze_CDF"].read_text(encoding="utf-8")
    assert "mssparkutils.notebook.exit" in cdf_text
    assert "run_enable_bronze_cdf" in cdf_text
    assert 'SCHEMA: str = "dbo"' in cdf_text
    assert 'EXTRA_TABLES: str = ""' in cdf_text

    maintenance_text: str = NOTEBOOKS["Maintenance"].read_text(encoding="utf-8")
    assert "# PARAMETERS CELL ********************" in maintenance_text
    assert "RETENTION_HOURS: int = 168" in maintenance_text
    assert "RUN_VACUUM: bool = True" in maintenance_text
    assert "DRY_RUN: bool = False" in maintenance_text
    assert "ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly" in maintenance_text
    assert "run_maintenance" in maintenance_text


def test_ingest_config_and_manifest_contracts() -> None:
    """Ingest settings, manifest coverage and payload builders stay deterministic."""
    settings: ingest.IngestSettings = ingest.parse_ingest_config(
        {"quality": {"max_cast_null_drift": 0.05}, "keep_landing": True}
    )
    assert settings.services == ("yellow", "green", "fhv", "fhvhv")
    assert settings.keep_landing is True
    assert settings.max_cast_null_drift == 0.05
    custom: ingest.IngestSettings = ingest.parse_ingest_config(
        {"quality": {"max_cast_null_drift": "0.01"}, "services": [" yellow ", "", "green"]}
    )
    assert custom.services == ("yellow", "green")
    with pytest.raises(ValueError, match="unknown services"):
        ingest.parse_ingest_config({"quality": {"max_cast_null_drift": 0.01}, "services": ["tram"]})
    with pytest.raises(ValueError, match=r"ingest\.json quality must be an object"):
        ingest.parse_ingest_config({"quality": []})
    with pytest.raises(ValueError, match=r"ingest\.json quality requires max_cast_null_drift"):
        ingest.parse_ingest_config({"quality": {}})
    with pytest.raises(ValueError, match="max_cast_null_drift must be between 0 and 1"):
        ingest.parse_ingest_config({"quality": {"max_cast_null_drift": 1.5}})

    manifest: pd.DataFrame = pd.DataFrame(
        [
            {"service": "yellow", "year_month": "2026-06", "status": "present"},
            {"service": "yellow", "year_month": "2026-07", "status": "present"},
            {"service": "green", "year_month": "2026-07", "status": "missing"},
            {"service": "fhv", "year_month": "2026-08", "status": "present"},
            {"service": "other", "year_month": "2026-07", "status": "present"},
        ]
    )
    selection: ingest.ManifestSelection = ingest.select_manifest(
        manifest, {"start_month": "2026-07", "end_month": "2026-07"}, ["yellow", "green"]
    )
    assert selection.missing_pairs == []
    assert selection.not_present == [("green", "2026-07", "missing")]
    assert list(selection.manifest["service"]) == ["yellow"]
    assert list(selection.manifest["year_month"]) == ["2026-07"]
    incomplete: ingest.ManifestSelection = ingest.select_manifest(
        manifest, {"start_month": "2026-06", "end_month": "2026-07"}, ["yellow", "green", "fhv"]
    )
    assert incomplete.missing_pairs == [
        ("fhv", "2026-06"),
        ("fhv", "2026-07"),
        ("green", "2026-06"),
    ]
    assert incomplete.not_present == [("green", "2026-07", "missing")]
    with pytest.raises(ValueError, match="manifest is missing columns"):
        ingest.select_manifest(
            pd.DataFrame([{"service": "yellow"}]),
            {"start_month": "2026-07", "end_month": "2026-07"},
            ["yellow"],
        )
    with pytest.raises(ValueError, match=r"window\.json requires start_month and end_month"):
        ingest.select_manifest(manifest, {"start_month": ""}, ["yellow"])

    progress: dict[str, object] = ingest.build_progress_payload(
        processed=1,
        skipped=2,
        failed=[{"service": "green", "year_month": "2026-07", "error": "boom"}],
        current="yellow 2026-07",
        per_service={"yellow": 1},
        updated_at="2026-12-19T00:00:00+00:00",
    )
    assert list(progress) == [
        "processed",
        "skipped",
        "failed",
        "last_error",
        "current",
        "per_service",
        "updated_at",
    ]
    assert progress["failed"] == 1
    assert progress["last_error"] == {"service": "green", "year_month": "2026-07", "error": "boom"}
    summary: dict[str, object] = ingest.build_ingest_summary(
        manifest_rows=3,
        processed=1,
        skipped=2,
        failed=[],
        per_service={"yellow": 1},
        config={"services": []},
        finished_at="2026-12-19T00:00:00+00:00",
    )
    assert list(summary) == [
        "manifest_rows",
        "processed",
        "skipped",
        "failed",
        "per_service",
        "config",
        "finished_at",
    ]


def test_quality_month_gate_and_validation_gates() -> None:
    """Quality gates report the exact messages and boolean checks."""
    rows: list[dict[str, Any]] = [
        {
            "service": "yellow",
            "rows": 100,
            "valid_rows": 90,
            "pu_zone_unknown_rate": 0.2,
            "do_zone_unknown_rate": 0.25,
        }
    ]
    violations: list[str] = quality.silver_month_quality_violations(
        rows, min_valid_rate=0.95, max_unknown_zone_rate=0.1
    )
    assert violations == [
        "yellow validity 0.9000 < 0.95",
        "yellow pu_zone_unknown_rate 0.2000 > 0.1",
        "yellow do_zone_unknown_rate 0.2500 > 0.1",
    ]
    with pytest.raises(ValueError, match="silver quality gate failed for 2026-07"):
        quality.assert_silver_month_quality(
            "2026-07", rows, min_valid_rate=0.95, max_unknown_zone_rate=0.1
        )
    empty_rows: list[dict[str, Any]] = [{"service": "yellow", "rows": 0, "valid_rows": 0}]
    assert quality.silver_month_quality_violations(
        empty_rows, min_valid_rate=0.95, max_unknown_zone_rate=0.1
    ) == ["yellow validity 0.0000 < 0.95"]
    assert quality.validity_gate_ok([{"rows": 10, "valid_for_count": 9}], 0.9)
    assert not quality.validity_gate_ok([], 0.9)
    assert not quality.validity_gate_ok([{"rows": 10, "valid_for_count": 8}], 0.9)
    assert not quality.validity_gate_ok([{"rows": 0, "valid_for_count": 0}], 0.9)
    assert quality.zone_quality_gate_ok(
        [{"pu_zone_unknown_rate": 0.1, "do_zone_unknown_rate": 0.05}], 0.1
    )
    assert not quality.zone_quality_gate_ok(
        [{"pu_zone_unknown_rate": 0.11, "do_zone_unknown_rate": 0.05}], 0.1
    )
    assert not quality.zone_quality_gate_ok([], 0.1)
    assert quality.duplicates_gate_ok(0.001, 0.001)
    assert not quality.duplicates_gate_ok(0.002, 0.001)
    assert quality.duplicate_rate(0, 0) == 0.0
    assert quality.duplicate_rate(100, 99) == 0.01


def test_silver_mapping_canonical_columns_and_config_parsing() -> None:
    """Silver mappings, canonical columns and parsed config preserve contracts."""
    assert silver.D_MAX_SECONDS == 2 * 60 * 60
    assert silver.FH_HV_TOTAL_COMPONENTS == (
        "base_passenger_fare",
        "tolls",
        "bcf",
        "sales_tax",
        "congestion_surcharge",
        "airport_fee",
        "tips",
        "cbd_congestion_fee",
    )
    assert silver.CANONICAL_COLUMNS[0:3] == ["service", "year_month", "pickup_ts"]
    assert silver.CANONICAL_COLUMNS[-4:] == [
        "_source_url",
        "_etag",
        "_ingested_at",
        "_batch_id",
    ]
    assert len(silver.CANONICAL_COLUMNS) == 27
    assert frozenset(silver.CANONICAL_COLUMNS) == silver.CANONICAL_COLUMN_SET

    yellow_mapping: silver.ServiceMapping = silver.service_mapping("yellow")
    assert yellow_mapping.pickup == "tpep_pickup_datetime"
    assert yellow_mapping.dropoff == "tpep_dropoff_datetime"
    assert yellow_mapping.fields["airport_fee"].candidates == ("Airport_fee", "airport_fee")
    assert yellow_mapping.fields["airport_fee"].data_type == "double"
    assert yellow_mapping.fields["request_ts"].candidates == ()
    assert yellow_mapping.fields["request_ts"].data_type == "timestamp"
    assert yellow_mapping.fields["trip_type"].candidates == ()
    assert yellow_mapping.fields["trip_type"].data_type == "int"
    assert yellow_mapping.total_components == ()

    green_mapping: silver.ServiceMapping = silver.service_mapping("green")
    assert green_mapping.pickup == "lpep_pickup_datetime"
    assert green_mapping.fields["trip_type"].candidates == ("trip_type",)
    assert green_mapping.fields["airport_fee"].candidates == ()

    fhv_mapping: silver.ServiceMapping = silver.service_mapping("fhv")
    assert fhv_mapping.pickup == "pickup_datetime"
    assert fhv_mapping.dropoff == "dropOff_datetime"
    assert fhv_mapping.fields["pu_zone"].candidates == ("PUlocationID",)
    assert fhv_mapping.fields["do_zone"].candidates == ("DOlocationID",)
    assert fhv_mapping.fields["sr_flag"].candidates == ("SR_Flag",)

    fhvhv_mapping: silver.ServiceMapping = silver.service_mapping("fhvhv")
    assert fhvhv_mapping.fields["request_ts"].candidates == ("request_datetime",)
    assert fhvhv_mapping.fields["on_scene_ts"].candidates == ("on_scene_datetime",)
    assert fhvhv_mapping.fields["fare_amount"].candidates == ("base_passenger_fare",)
    assert fhvhv_mapping.fields["total_amount"].candidates == ()
    assert fhvhv_mapping.fields["total_amount"].data_type == "double"
    assert fhvhv_mapping.total_components == silver.FH_HV_TOTAL_COMPONENTS
    with pytest.raises(ValueError, match="unknown service: tram"):
        silver.service_mapping("tram")

    config: dict[str, Any] = json.loads((ROOT / "conf" / "silver.json").read_text(encoding="utf-8"))
    window: dict[str, Any] = json.loads((ROOT / "conf" / "window.json").read_text(encoding="utf-8"))
    build_settings: silver.SilverBuildSettings = silver.parse_silver_build_config(
        config, window, target_table="silver_trips"
    )
    assert build_settings.services == ["yellow", "green", "fhv", "fhvhv"]
    assert build_settings.target_table == "silver_trips"
    assert build_settings.start_month == "2019-02"
    assert build_settings.end_month == "2026-07"
    assert build_settings.months[0] == "2019-02"
    assert build_settings.months[-1] == "2026-07"
    assert build_settings.thresholds.min_valid_rate == 0.95
    assert build_settings.thresholds.max_unknown_zone_rate == 0.1
    assert build_settings.ledger_table == "silver_build_ledger"
    assert build_settings.skip_unchanged is True
    assert build_settings.reset_table is False
    assert build_settings.reset_months == set()
    invalid_reset: dict[str, Any] = dict(config)
    invalid_reset["reset_months"] = ["2026-7"]
    with pytest.raises(ValueError, match="invalid reset_months value"):
        silver.parse_silver_build_config(invalid_reset, window, target_table="silver_trips")
    validation_settings: silver.SilverValidationSettings = silver.parse_silver_validation_config(
        config, window
    )
    assert validation_settings.target_table == "silver_trips"
    assert validation_settings.services == ["yellow", "green", "fhv", "fhvhv"]
    assert validation_settings.sample_month == "2026-07"
    assert validation_settings.duplicate_service == "green"
    assert validation_settings.expected_months[0] == "2019-02"
    assert validation_settings.expected_months[-1] == "2026-07"

    entry: silver.LedgerEntry = silver.ledger_entry_from_mapping(
        {"service": "yellow", "year_month": "2026-07", "status": "done", "row_count": "5"}
    )
    assert entry == silver.LedgerEntry(
        service="yellow",
        year_month="2026-07",
        source_fingerprint="",
        row_count=5,
        status="done",
        updated_at="",
    )
    assert silver.ledger_rows({("yellow", "2026-07"): entry}) == [
        ("yellow", "2026-07", "", 5, "done", "")
    ]


def test_silver_reset_months_are_validated_and_collected() -> None:
    """Valid reset months populate the settings set and invalid values fail."""
    config: dict[str, Any] = json.loads((ROOT / "conf" / "silver.json").read_text(encoding="utf-8"))
    window: dict[str, Any] = json.loads((ROOT / "conf" / "window.json").read_text(encoding="utf-8"))
    reset_config: dict[str, Any] = dict(config)
    reset_config["reset_months"] = ["2026-06", " 2026-07 "]
    reset_settings: silver.SilverBuildSettings = silver.parse_silver_build_config(
        reset_config, window, target_table="silver_trips"
    )
    assert reset_settings.reset_months == {"2026-06", "2026-07"}
    invalid_values: list[object] = [["2026-7"], ["2026-13"], "2026-07", [None]]
    for invalid_value in invalid_values:
        invalid_config: dict[str, Any] = dict(config)
        invalid_config["reset_months"] = invalid_value
        with pytest.raises(ValueError):
            silver.parse_silver_build_config(invalid_config, window, target_table="silver_trips")


def test_silver_reset_months_absent_keeps_unchanged_months_skippable() -> None:
    """Omitting reset_months preserves empty settings and unchanged-month skips."""
    config: dict[str, Any] = json.loads((ROOT / "conf" / "silver.json").read_text(encoding="utf-8"))
    window: dict[str, Any] = json.loads((ROOT / "conf" / "window.json").read_text(encoding="utf-8"))
    no_reset_config: dict[str, Any] = dict(config)
    no_reset_config.pop("reset_months")
    settings: silver.SilverBuildSettings = silver.parse_silver_build_config(
        no_reset_config, window, target_table="silver_trips"
    )
    assert settings.reset_months == set()
    ledger: dict[tuple[str, str], silver.LedgerEntry] = {
        ("yellow", "2026-07"): silver.LedgerEntry(
            service="yellow",
            year_month="2026-07",
            source_fingerprint="10:abc",
            row_count=10,
            status="done",
            updated_at="2026-12-18T00:00:00+00:00",
        )
    }
    assert silver.can_skip_month(
        ["yellow"],
        "2026-07",
        {"yellow": "10:abc"},
        {"yellow": 10},
        ledger,
        settings.reset_months,
    )


def test_configured_reset_month_rebuilds_while_other_months_skip() -> None:
    """A configured reset month is rebuilt even when the ledger fingerprint matches."""
    config: dict[str, Any] = json.loads((ROOT / "conf" / "silver.json").read_text(encoding="utf-8"))
    window: dict[str, Any] = json.loads((ROOT / "conf" / "window.json").read_text(encoding="utf-8"))
    reset_config: dict[str, Any] = dict(config)
    reset_config["reset_months"] = ["2026-07"]
    settings: silver.SilverBuildSettings = silver.parse_silver_build_config(
        reset_config, window, target_table="silver_trips"
    )
    assert settings.reset_months == {"2026-07"}
    services: list[str] = ["yellow", "green"]
    fingerprints: dict[str, str] = {"yellow": "10:abc", "green": "20:def"}
    silver_row_counts: dict[str, int] = {"yellow": 10, "green": 20}
    updated_at: str = "2026-12-18T00:00:00+00:00"
    ledger: dict[tuple[str, str], silver.LedgerEntry] = {
        ("yellow", "2026-06"): silver.LedgerEntry(
            service="yellow",
            year_month="2026-06",
            source_fingerprint="10:abc",
            row_count=10,
            status="done",
            updated_at=updated_at,
        ),
        ("green", "2026-06"): silver.LedgerEntry(
            service="green",
            year_month="2026-06",
            source_fingerprint="20:def",
            row_count=20,
            status="done",
            updated_at=updated_at,
        ),
        ("yellow", "2026-07"): silver.LedgerEntry(
            service="yellow",
            year_month="2026-07",
            source_fingerprint="10:abc",
            row_count=10,
            status="done",
            updated_at=updated_at,
        ),
        ("green", "2026-07"): silver.LedgerEntry(
            service="green",
            year_month="2026-07",
            source_fingerprint="20:def",
            row_count=20,
            status="done",
            updated_at=updated_at,
        ),
    }
    assert not silver.can_skip_month(
        services,
        "2026-07",
        fingerprints,
        silver_row_counts,
        ledger,
        settings.reset_months,
    )
    assert silver.can_skip_month(
        services,
        "2026-06",
        fingerprints,
        silver_row_counts,
        ledger,
        settings.reset_months,
    )


def test_silver_validation_checks_and_result_contract() -> None:
    """Validation checks and the result mapping keep their documented shape."""
    valid_checks: dict[str, bool] = silver.build_validation_checks(
        schema_ok=True,
        mismatch_count=0,
        missing_bronze=0,
        missing_silver=0,
        validity_rows=[{"rows": 10, "valid_for_count": 10}],
        zone_rows=[{"pu_zone_unknown_rate": 0.0, "do_zone_unknown_rate": 0.0}],
        duplicate_rate=0.0,
        cdf_enabled=True,
        total_difference=0.5,
        tolerance=1.0,
        min_valid_rate=0.95,
        max_unknown_zone_rate=0.1,
        max_duplicate_rate=0.001,
    )
    assert valid_checks == {
        "table_exists": True,
        "schema_ok": True,
        "row_counts_match": True,
        "expected_coverage_ok": True,
        "validity_ok": True,
        "zone_quality_ok": True,
        "duplicates_ok": True,
        "cdf_enabled": True,
        "fhvhv_total_formula_ok": True,
    }
    assert silver.validation_status(valid_checks) == "passed"
    bad_checks: dict[str, bool] = silver.build_validation_checks(
        schema_ok=False,
        mismatch_count=2,
        missing_bronze=1,
        missing_silver=0,
        validity_rows=[],
        zone_rows=[],
        duplicate_rate=0.5,
        cdf_enabled=False,
        total_difference=2.0,
        tolerance=1.0,
        min_valid_rate=0.95,
        max_unknown_zone_rate=0.1,
        max_duplicate_rate=0.001,
    )
    assert bad_checks["expected_coverage_ok"] is False
    assert bad_checks["row_counts_match"] is False
    assert bad_checks["validity_ok"] is False
    assert bad_checks["zone_quality_ok"] is False
    assert bad_checks["duplicates_ok"] is False
    assert bad_checks["cdf_enabled"] is False
    assert bad_checks["fhvhv_total_formula_ok"] is False
    assert silver.validation_status(bad_checks) == "failed"

    result: dict[str, Any] = silver.build_validation_result(
        target_table="silver_trips",
        checked_at="2026-12-19T00:00:00+00:00",
        checks=valid_checks,
        schema_missing=[],
        schema_extra=[],
        mismatch_count=0,
        missing_bronze=0,
        missing_silver=0,
        mismatch_rows=[],
        validity_rows=[{"rows": 10, "valid_for_count": 10}],
        reason_rows=[],
        zone_rows=[],
        min_valid_rate=0.95,
        max_unknown_zone_rate=0.1,
        max_duplicate_rate=0.001,
        duplicate_service="green",
        sample_month="2026-07",
        duplicate_rows=10,
        distinct_rows=10,
        duplicate_rate=0.0,
        expected_total=5.0,
        actual_total=5.0,
        total_difference=0.0,
        tolerance=1.0,
    )
    assert list(result) == [
        "status",
        "target_table",
        "checked_at",
        "checks",
        "schema",
        "row_counts",
        "validity",
        "rejections",
        "zone_quality",
        "thresholds",
        "duplicates",
        "fhvhv_total",
    ]
    assert result["status"] == "passed"
    assert list(result["schema"]) == ["missing", "extra"]
    assert list(result["row_counts"]) == [
        "mismatch_count",
        "expected_bronze_missing",
        "expected_silver_missing",
        "sample",
    ]
    assert list(result["thresholds"]) == [
        "min_valid_rate",
        "max_unknown_zone_rate",
        "max_duplicate_rate",
    ]
    assert list(result["duplicates"]) == [
        "service",
        "year_month",
        "rows",
        "distinct_rows",
        "duplicate_rate",
    ]
    assert list(result["fhvhv_total"]) == [
        "year_month",
        "expected_total",
        "actual_total",
        "difference",
        "tolerance",
    ]


def test_maintenance_runner_executes_ordered_sql_and_writes_summary(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Maintenance runs DESCRIBE, OPTIMIZE and VACUUM per table and writes JSON.

    Args:
        tmp_path: Temporary directory for the summary file.
        capsys: Pytest capture fixture for printed detail lines.
    """
    spark: _MaintenanceSpark = _MaintenanceSpark(
        [
            {"numFiles": 3, "sizeInBytes": 100},
            {"numFiles": 1, "sizeInBytes": 50},
            {"numFiles": 2, "sizeInBytes": 200},
            {"numFiles": 1, "sizeInBytes": 75},
        ]
    )
    summary: dict[str, Any] = maintenance_spark.run_maintenance(
        spark,
        "silver_trips, gold_demand_hourly",
        168,
        run_vacuum=True,
        dry_run=False,
        result_dir=str(tmp_path),
    )
    assert spark.statements == [
        "DESCRIBE DETAIL silver_trips",
        "OPTIMIZE silver_trips",
        "VACUUM silver_trips RETAIN 168 HOURS",
        "DESCRIBE DETAIL silver_trips",
        "DESCRIBE DETAIL gold_demand_hourly",
        "OPTIMIZE gold_demand_hourly",
        "VACUUM gold_demand_hourly RETAIN 168 HOURS",
        "DESCRIBE DETAIL gold_demand_hourly",
    ]
    assert summary["retention_hours"] == 168
    assert summary["run_vacuum"] is True
    assert summary["dry_run"] is False
    assert [entry["table"] for entry in summary["tables"]] == [
        "silver_trips",
        "gold_demand_hourly",
    ]
    assert summary["tables"][0]["statements"] == [
        "OPTIMIZE silver_trips",
        "VACUUM silver_trips RETAIN 168 HOURS",
    ]
    assert summary["tables"][0]["before"] == {"numFiles": 3, "sizeInBytes": 100}
    assert summary["tables"][0]["after"] == {"numFiles": 1, "sizeInBytes": 50}
    saved: dict[str, Any] = json.loads((tmp_path / "summary.json").read_text(encoding="utf-8"))
    assert saved == summary
    assert "OPTIMIZE silver_trips" in capsys.readouterr().out
    with pytest.raises(ValueError):
        maintenance_spark.run_maintenance(spark, "silver_trips", 24, result_dir=str(tmp_path))


def test_maintenance_dry_run_and_no_vacuum_skip_execution(tmp_path: Path) -> None:
    """Dry-run skips DDL and ``run_vacuum=False`` omits VACUUM from the plan.

    Args:
        tmp_path: Temporary directory for the summary file.
    """
    spark: _MaintenanceSpark = _MaintenanceSpark(
        [
            {"numFiles": 1, "sizeInBytes": 10},
            {"numFiles": 1, "sizeInBytes": 10},
        ]
    )
    summary: dict[str, Any] = maintenance_spark.run_maintenance(
        spark,
        "silver_trips",
        720,
        run_vacuum=False,
        dry_run=True,
        result_dir=str(tmp_path),
    )
    assert spark.statements == [
        "DESCRIBE DETAIL silver_trips",
        "DESCRIBE DETAIL silver_trips",
    ]
    assert summary["tables"][0]["statements"] == ["OPTIMIZE silver_trips"]
    assert summary["dry_run"] is True
    assert summary["retention_hours"] == 720


def test_cdf_helpers_and_adapter_keep_report_shape() -> None:
    """CDF table discovery, report payload and adapter statements are stable."""
    assert cdf.bronze_table_names(
        ["bronze_green", "bronze_yellow", "other"], "dbo", " dbo.custom , dbo.bronze_yellow"
    ) == ["dbo.bronze_green", "dbo.bronze_yellow", "dbo.custom"]
    results: dict[str, bool] = {"dbo.bronze_yellow": True, "dbo.bronze_green": False}
    assert cdf.cdf_report(results) == {
        "dbo.bronze_yellow": "true",
        "dbo.bronze_green": "false",
    }
    assert cdf.cdf_exit_payload(results) == {
        "delta.enableChangeDataFeed": {
            "dbo.bronze_yellow": "true",
            "dbo.bronze_green": "false",
        }
    }
    assert cdf.failed_cdf_tables(results) == ["dbo.bronze_green"]
    assert cdf.cdf_property_enabled([{"key": "delta.enableChangeDataFeed", "value": "TRUE"}])
    assert not cdf.cdf_property_enabled([{"key": "other", "value": "true"}])

    existing: set[str] = {"dbo.bronze_yellow", "dbo.bronze_green"}
    spark: _CdfSpark = _CdfSpark(["bronze_yellow", "bronze_green", "dim_other"], existing)
    payload: dict[str, dict[str, str]] = cdf_spark.run_enable_bronze_cdf(spark, "dbo", "")
    assert payload == {
        "delta.enableChangeDataFeed": {
            "dbo.bronze_green": "true",
            "dbo.bronze_yellow": "true",
        }
    }
    assert spark.statements == [
        "ALTER TABLE dbo.bronze_green SET TBLPROPERTIES (delta.enableChangeDataFeed = true)",
        "SHOW TBLPROPERTIES dbo.bronze_green",
        "ALTER TABLE dbo.bronze_yellow SET TBLPROPERTIES (delta.enableChangeDataFeed = true)",
        "SHOW TBLPROPERTIES dbo.bronze_yellow",
    ]

    missing_spark: _CdfSpark = _CdfSpark(["dim_other"], set())
    with pytest.raises(RuntimeError, match="no bronze_\\* tables found in schema dbo"):
        cdf_spark.run_enable_bronze_cdf(missing_spark, "dbo", "")

    failed_spark: _CdfSpark = _CdfSpark(
        ["bronze_yellow"],
        {"dbo.bronze_yellow"},
        properties={"delta.enableChangeDataFeed": "false"},
    )
    with pytest.raises(RuntimeError, match="CDF not enabled on"):
        cdf_spark.run_enable_bronze_cdf(failed_spark, "dbo", "")

    disabled_spark: _CdfSpark = _CdfSpark(["dim_other"], set())
    assert cdf_spark.enable_cdf(disabled_spark, "dbo.dim_other") is False
    assert cdf_spark.enable_cdf(spark, "dbo.bronze_yellow") is True

    tracker_spark: _CdfSpark = _CdfSpark(["bronze_yellow"], {"dbo.bronze_yellow"})
    enabled: set[str] = set()
    cdf_spark.ensure_cdf_once(tracker_spark, "dbo.bronze_yellow", enabled)
    cdf_spark.ensure_cdf_once(tracker_spark, "dbo.bronze_yellow", enabled)
    assert enabled == {"dbo.bronze_yellow"}
    assert tracker_spark.statements == [
        "ALTER TABLE dbo.bronze_yellow SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
    ]
    build_spark: _CdfSpark = _CdfSpark(["bronze_yellow"], {"dbo.bronze_yellow"})
    cdf_spark.ensure_cdf(build_spark, "dbo.bronze_yellow")
    cdf_spark.ensure_cdf(build_spark, "dbo.missing")
    assert build_spark.statements == [
        "ALTER TABLE dbo.bronze_yellow SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
    ]


def test_cdf_builders_and_adapters_reject_invalid_identifiers() -> None:
    """S39: CDF discovery and SQL adapters validate schema and table identifiers."""
    with pytest.raises(ValueError, match="invalid schema"):
        cdf.bronze_table_names(["bronze_yellow"], "dbo; DROP TABLE x", "")
    with pytest.raises(ValueError, match="invalid table"):
        cdf.bronze_table_names(["bronze_yellow; DROP TABLE x"], "dbo", "")
    with pytest.raises(ValueError, match="invalid table name"):
        cdf.bronze_table_names(["bronze_yellow"], "dbo", "dbo.custom; DROP TABLE x")

    spark: _CdfSpark = _CdfSpark(["bronze_yellow"], {"dbo.bronze_yellow"})
    enabled: set[str] = set()
    with pytest.raises(ValueError, match="invalid table name"):
        cdf_spark.ensure_cdf(spark, "dbo.bronze_yellow; DROP TABLE x")
    with pytest.raises(ValueError, match="invalid table name"):
        cdf_spark.ensure_cdf_once(spark, "dbo.bronze_yellow; DROP TABLE x", enabled)
    with pytest.raises(ValueError, match="invalid table name"):
        cdf_spark.enable_cdf(spark, "dbo.bronze_yellow; DROP TABLE x")
    with pytest.raises(ValueError, match="invalid schema"):
        cdf_spark.run_enable_bronze_cdf(spark, "dbo; DROP TABLE x", "")
    with pytest.raises(ValueError, match="invalid table name"):
        cdf_spark.run_enable_bronze_cdf(spark, "dbo", "dbo.custom; DROP TABLE x")
    assert enabled == set()
    assert spark.statements == []


class _FakeReplayColumn:
    """Column reference or predicate for offline replay reconciliation tests."""

    def __init__(
        self,
        name: str,
        kind: str = "column",
        values: frozenset[object] | None = None,
    ) -> None:
        """Store the column name, predicate kind and optional values.

        Args:
            name: Referenced column name.
            kind: ``column``, ``isin`` or ``not_null``.
            values: Membership values for an ``isin`` predicate.
        """
        self.name: str = name
        self.kind: str = kind
        self.values: frozenset[object] | None = values

    def isin(self, values: list[object]) -> _FakeReplayColumn:
        """Return an ``isin`` predicate for this column.

        Args:
            values: Candidate membership values.

        Returns:
            A predicate column.
        """
        return _FakeReplayColumn(self.name, "isin", frozenset(values))

    def isNotNull(self) -> _FakeReplayColumn:
        """Return a not-null predicate for this column.

        Returns:
            A predicate column.
        """
        return _FakeReplayColumn(self.name, "not_null")

    def matches(self, row: dict[str, object]) -> bool:
        """Evaluate the predicate against one row.

        Args:
            row: Row mapping.

        Returns:
            Whether the row satisfies the predicate.
        """
        value: object = row.get(self.name)
        if self.kind == "isin":
            return value in (self.values or frozenset())
        if self.kind == "not_null":
            return value is not None
        return bool(value)


class _FakeReplayDateMonth:
    """Expression formatting a timestamp column as ``YYYY-MM``."""

    def __init__(self, column: str) -> None:
        """Store the source column name.

        Args:
            column: Timestamp column name.
        """
        self.column: str = column

    def evaluate(self, row: dict[str, object]) -> str:
        """Evaluate the month expression for one row.

        Args:
            row: Row mapping.

        Returns:
            The ``YYYY-MM`` month label.
        """
        value: object = row.get(self.column)
        if isinstance(value, datetime):
            return value.strftime("%Y-%m")
        return str(value)[:7]


class _FakeReplayFunctions:
    """Fake ``pyspark.sql.functions`` subset for replay reconciliation tests."""

    @staticmethod
    def col(name: str) -> _FakeReplayColumn:
        """Return a fake column reference.

        Args:
            name: Column name.

        Returns:
            The column reference.
        """
        return _FakeReplayColumn(name)

    @staticmethod
    def date_format(column: _FakeReplayColumn | str, fmt: str) -> _FakeReplayDateMonth:
        """Return a fake month formatting expression.

        Args:
            column: Column reference or name.
            fmt: Spark datetime format pattern.

        Returns:
            The month expression.
        """
        name: str = column.name if isinstance(column, _FakeReplayColumn) else str(column)
        return _FakeReplayDateMonth(name)


class _FakeReplayGrouped:
    """Grouped DataFrame double computing row counts per key tuple."""

    def __init__(self, rows: list[dict[str, object]], keys: tuple[str, ...]) -> None:
        """Store rows and grouping keys.

        Args:
            rows: Row mappings to group.
            keys: Grouping column names.
        """
        self.rows: list[dict[str, object]] = rows
        self.keys: tuple[str, ...] = keys

    def count(self) -> _FakeRows:
        """Count rows per key tuple.

        Returns:
            Result rows with the key columns and a ``count`` column.
        """
        counts: dict[tuple[object, ...], int] = {}
        for row in self.rows:
            key: tuple[object, ...] = tuple(row.get(column) for column in self.keys)
            counts[key] = counts.get(key, 0) + 1
        result: list[dict[str, object]] = [
            {**dict(zip(self.keys, key, strict=True)), "count": count}
            for key, count in counts.items()
        ]
        return _FakeRows(result)


class _FakeReplayFrame:
    """Minimal Spark DataFrame double for replay reconciliation queries."""

    def __init__(self, rows: list[dict[str, object]]) -> None:
        """Store a copy of the frame rows.

        Args:
            rows: Row mappings.
        """
        self._rows: list[dict[str, object]] = [dict(row) for row in rows]

    def where(self, predicate: _FakeReplayColumn) -> _FakeReplayFrame:
        """Filter rows by a predicate.

        Args:
            predicate: Predicate column.

        Returns:
            A frame with matching rows.
        """
        return _FakeReplayFrame([row for row in self._rows if predicate.matches(row)])

    def withColumn(self, name: str, expression: _FakeReplayDateMonth) -> _FakeReplayFrame:
        """Add a computed column.

        Args:
            name: New column name.
            expression: Expression evaluated per row.

        Returns:
            A frame with the added column.
        """
        rows: list[dict[str, object]] = []
        for row in self._rows:
            updated: dict[str, object] = dict(row)
            updated[name] = expression.evaluate(row)
            rows.append(updated)
        return _FakeReplayFrame(rows)

    def groupBy(self, *columns: str) -> _FakeReplayGrouped:
        """Group rows by the requested columns.

        Args:
            *columns: Grouping column names.

        Returns:
            A grouped frame double.
        """
        return _FakeReplayGrouped(self._rows, tuple(columns))


class _FakeReplayReader:
    """Fake Spark reader returning replay chunk frames."""

    def __init__(
        self,
        chunks: dict[str, list[dict[str, object]]],
        paths: list[str],
    ) -> None:
        """Store chunk rows and the shared path log.

        Args:
            chunks: Chunk rows keyed by service name.
            paths: List recording every requested parquet path.
        """
        self._chunks: dict[str, list[dict[str, object]]] = chunks
        self.paths: list[str] = paths

    def parquet(self, path: str) -> _FakeReplayFrame:
        """Read a chunk frame from a path.

        Args:
            path: Replay chunk path.

        Returns:
            The chunk frame.

        Raises:
            AssertionError: If the path is not a configured service chunk.
        """
        self.paths.append(path)
        service: str = path.rsplit("/", 1)[-1]
        if service not in self._chunks:
            raise AssertionError(f"unexpected replay chunk path: {path}")
        return _FakeReplayFrame(self._chunks[service])


class _FakeReplaySpark:
    """Fake Spark session for replay reconciliation tests."""

    def __init__(
        self,
        *,
        tables: dict[str, list[dict[str, object]]],
        chunks: dict[str, list[dict[str, object]]],
    ) -> None:
        """Configure tables, chunks and the recording reader.

        Args:
            tables: Table rows keyed by qualified table name.
            chunks: Chunk rows keyed by service name.
        """
        self._tables: dict[str, list[dict[str, object]]] = tables
        self.read_paths: list[str] = []
        self.read: _FakeReplayReader = _FakeReplayReader(chunks, self.read_paths)
        self.catalog: SimpleNamespace = SimpleNamespace(
            tableExists=lambda name: name in self._tables
        )

    def table(self, name: str) -> _FakeReplayFrame:
        """Return a configured table frame.

        Args:
            name: Qualified table name.

        Returns:
            The table frame.

        Raises:
            AssertionError: If the table is not configured.
        """
        if name not in self._tables:
            raise AssertionError(f"unexpected table: {name}")
        return _FakeReplayFrame(self._tables[name])


def _install_fake_replay_pyspark(monkeypatch: pytest.MonkeyPatch) -> None:
    """Install a minimal fake ``pyspark.sql.functions`` module.

    Args:
        monkeypatch: Pytest monkeypatch fixture restoring ``sys.modules``.
    """
    pyspark_module: Any = ModuleType("pyspark")
    sql_module: Any = ModuleType("pyspark.sql")
    functions_module: Any = ModuleType("pyspark.sql.functions")
    functions_module.col = _FakeReplayFunctions.col
    functions_module.date_format = _FakeReplayFunctions.date_format
    sql_module.functions = functions_module
    pyspark_module.sql = sql_module
    monkeypatch.setitem(sys.modules, "pyspark", pyspark_module)
    monkeypatch.setitem(sys.modules, "pyspark.sql", sql_module)
    monkeypatch.setitem(sys.modules, "pyspark.sql.functions", functions_module)


def test_replay_reconciliation_passes_when_chunks_ledger_and_silver_agree(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Replay silver matches chunk pickup counts and a fully done ledger.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    _install_fake_replay_pyspark(monkeypatch)
    ledger_table: str = REPLAY_LEDGER_TABLE
    spark: _FakeReplaySpark = _FakeReplaySpark(
        tables={
            ledger_table: [
                {"service": "yellow", "status": "done"},
                {"service": "yellow", "status": "done"},
            ]
        },
        chunks={
            "yellow": [
                {"slice_label": "2026-08-01T0000"},
                {"slice_label": "2026-08-01T0015"},
            ]
        },
    )
    silver_frame: _FakeReplayFrame = _FakeReplayFrame(
        [
            {
                "service": "yellow",
                "pickup_ts": datetime(2026, 8, 1, 0, 5),
                "year_month": "2026-08",
            },
            {
                "service": "yellow",
                "pickup_ts": datetime(2026, 8, 1, 0, 20),
                "year_month": "2026-07",
            },
        ]
    )
    payload: dict[str, Any] = silver_spark.replay_reconciliation(
        spark,
        silver_frame,
        services=["yellow"],
        bronze_prefix="ws.lh_bronze.dbo",
        ledger_table=ledger_table,
    )
    assert payload["ok"] is True
    assert payload["present"] is True
    assert payload["ledger_status_counts"] == {"done": 2}
    assert payload["chunk_rows"] == 2
    assert payload["mismatches"] == []
    assert spark.read_paths == [
        "abfss://ws@onelake.dfs.fabric.microsoft.com/lh_bronze.Lakehouse/Files/_replay/yellow"
    ]


def test_replay_reconciliation_fails_on_silver_chunk_mismatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A missing silver row for a replay pickup month fails the check.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    _install_fake_replay_pyspark(monkeypatch)
    ledger_table: str = REPLAY_LEDGER_TABLE
    spark: _FakeReplaySpark = _FakeReplaySpark(
        tables={ledger_table: [{"service": "yellow", "status": "done"}]},
        chunks={
            "yellow": [
                {"slice_label": "2026-08-01T0000"},
                {"slice_label": "2026-08-01T0015"},
            ]
        },
    )
    silver_frame: _FakeReplayFrame = _FakeReplayFrame(
        [
            {
                "service": "yellow",
                "pickup_ts": datetime(2026, 8, 1, 0, 5),
                "year_month": "2026-08",
            }
        ]
    )
    payload: dict[str, Any] = silver_spark.replay_reconciliation(
        spark,
        silver_frame,
        services=["yellow"],
        bronze_prefix="ws.lh_bronze.dbo",
        ledger_table=ledger_table,
    )
    assert payload["ok"] is False
    assert payload["mismatches"] == [
        {"service": "yellow", "pickup_month": "2026-08", "chunk_rows": 2, "silver_rows": 1}
    ]


def test_replay_reconciliation_fails_when_ledger_has_unfinished_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A non-done ledger row fails the check even when counts match.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    _install_fake_replay_pyspark(monkeypatch)
    ledger_table: str = REPLAY_LEDGER_TABLE
    spark: _FakeReplaySpark = _FakeReplaySpark(
        tables={
            ledger_table: [
                {"service": "yellow", "status": "done"},
                {"service": "yellow", "status": "quarantined"},
            ]
        },
        chunks={"yellow": [{"slice_label": "2026-08-01T0000"}]},
    )
    silver_frame: _FakeReplayFrame = _FakeReplayFrame(
        [
            {
                "service": "yellow",
                "pickup_ts": datetime(2026, 8, 1, 0, 5),
                "year_month": "2026-08",
            }
        ]
    )
    payload: dict[str, Any] = silver_spark.replay_reconciliation(
        spark,
        silver_frame,
        services=["yellow"],
        bronze_prefix="ws.lh_bronze.dbo",
        ledger_table=ledger_table,
    )
    assert payload["ok"] is False
    assert payload["ledger_status_counts"] == {"done": 1, "quarantined": 1}
    assert payload["mismatches"] == []


def test_replay_reconciliation_is_skipped_without_replay_artifacts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Bulk-only validation passes when the replay ledger is absent.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    _install_fake_replay_pyspark(monkeypatch)
    ledger_table: str = REPLAY_LEDGER_TABLE
    spark: _FakeReplaySpark = _FakeReplaySpark(tables={}, chunks={})
    silver_frame: _FakeReplayFrame = _FakeReplayFrame([])
    payload: dict[str, Any] = silver_spark.replay_reconciliation(
        spark,
        silver_frame,
        services=["yellow"],
        bronze_prefix="ws.lh_bronze.dbo",
        ledger_table=ledger_table,
    )
    assert payload == {
        "ok": True,
        "present": False,
        "ledger_table": ledger_table,
        "ledger_status_counts": {},
        "chunk_root": (
            "abfss://ws@onelake.dfs.fabric.microsoft.com/lh_bronze.Lakehouse/Files/_replay"
        ),
        "chunk_services": [],
        "chunk_rows": 0,
        "mismatches": [],
    }


def test_replay_reconciliation_requires_explicit_ledger_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """S27: replay reconciliation has no workspace ledger default.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    _install_fake_replay_pyspark(monkeypatch)
    spark: _FakeReplaySpark = _FakeReplaySpark(tables={}, chunks={})
    silver_frame: _FakeReplayFrame = _FakeReplayFrame([])
    arguments: dict[str, Any] = {
        "services": ["yellow"],
        "bronze_prefix": "ws.lh_bronze.dbo",
    }
    with pytest.raises(TypeError, match="ledger_table"):
        silver_spark.replay_reconciliation(spark, silver_frame, **arguments)


def test_silver_spark_requires_explicit_validation_ledger_table() -> None:
    """S27: silver_spark embeds no workspace ledger default and needs the table."""
    source: str = (ROOT / "src/fabric_forecast/silver_spark.py").read_text(encoding="utf-8")
    assert "ws_dataplatform_dev" not in source
    assert "DEFAULT_REPLAY_LEDGER_TABLE" not in source
    parameters: dict[str, inspect.Parameter] = dict(
        inspect.signature(silver_spark.run_silver_validation).parameters
    )
    assert parameters["replay_ledger_table"].default is inspect.Parameter.empty


def test_replay_reconciliation_gate_controls_validation_status() -> None:
    """The replay reconciliation result participates in the validation gate."""
    checks: dict[str, bool] = {"schema_ok": True}
    failed: dict[str, bool] = silver_spark.validation_checks_with_replay(
        checks, {"ok": False, "mismatches": [{"service": "yellow"}]}
    )
    assert failed["replay_reconciliation_ok"] is False
    assert silver.validation_status(failed) == "failed"
    passed: dict[str, bool] = silver_spark.validation_checks_with_replay(checks, {"ok": True})
    assert passed["replay_reconciliation_ok"] is True
    assert silver.validation_status(passed) == "passed"
    assert checks == {"schema_ok": True}


def test_replay_chunk_root_requires_a_qualified_bronze_prefix() -> None:
    """An unqualified bronze prefix cannot derive the OneLake chunk path."""
    with pytest.raises(ValueError, match="bronze_prefix"):
        silver_spark.replay_chunk_root("dbo")
