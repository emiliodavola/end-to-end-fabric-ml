"""Structural tests for the Fabric notebook Git serializations."""

from __future__ import annotations

import json
import re
import tomllib
from pathlib import Path
from typing import Any

import deploy

ROOT: Path = Path(__file__).resolve().parents[1]
NOTEBOOKS: list[Path] = sorted((ROOT / "fabric").rglob("notebook-content.py"))


def test_fabric_notebooks_keep_the_required_marker_layout() -> None:
    """Every notebook keeps the blank lines PyToIPynb requires."""
    assert NOTEBOOKS
    for path in NOTEBOOKS:
        lines: list[str] = path.read_text(encoding="utf-8").splitlines()
        assert lines[0] == "# Fabric notebook source", path
        assert "# META {" in lines, path
        assert "# META }" in lines, path
        cell_indexes: list[int] = []
        metadata_indexes: list[int] = []
        for index, line in enumerate(lines):
            if line.startswith("# CELL "):
                cell_indexes.append(index)
            if line.startswith("# METADATA "):
                metadata_indexes.append(index)
            if line.startswith(("# CELL ", "# METADATA ")):
                assert lines[index + 1] == "", f"{path}: blank line missing after {line!r}"
        assert cell_indexes, path
        assert metadata_indexes, path
        trailing_metadata: int = metadata_indexes[-1]
        assert trailing_metadata > cell_indexes[-1], path
        assert lines[trailing_metadata - 1] == "", f"{path}: missing blank before metadata"
        assert lines[trailing_metadata - 2] == "", f"{path}: need two blanks before metadata"


def test_dataplatform_notebooks_pin_utc_session_timezone_before_io() -> None:
    """Every data-platform notebook pins the Spark timezone to UTC before reads/writes."""
    notebooks: list[Path] = sorted((ROOT / "fabric" / "dataplatform").rglob("notebook-content.py"))
    assert notebooks
    pin: str = 'spark.conf.set("spark.sql.session.timeZone", "UTC")'
    operation: re.Pattern[str] = re.compile(
        r"\b(?:open|os\.makedirs)\s*\(|\bspark\.|\bmssparkutils\.|\brun_[a-z_]+\s*\("
    )
    for path in notebooks:
        lines: list[str] = path.read_text(encoding="utf-8").splitlines()
        pin_indexes: list[int] = [index for index, line in enumerate(lines) if line.strip() == pin]
        assert len(pin_indexes) == 1, path
        pin_index: int = pin_indexes[0]
        for index, line in enumerate(lines[:pin_index]):
            assert not operation.search(line), f"{path}:{index + 1}: {line}"


def test_no_generated_caches_under_fabric() -> None:
    """Item folders must not carry local Python caches into deployment."""
    caches: list[Path] = list((ROOT / "fabric").rglob("__pycache__"))
    bytecode: list[Path] = list((ROOT / "fabric").rglob("*.pyc"))
    assert not caches, caches
    assert not bytecode, bytecode


def test_no_unexpected_publishable_files_under_fabric() -> None:
    """Item folders must not carry scratch notebooks or temporary files."""
    unexpected: list[Path] = deploy.unexpected_item_files(ROOT / "fabric")
    assert not unexpected, unexpected


def test_every_item_has_a_non_zero_logical_id() -> None:
    """Every Fabric item .platform declares a valid non-zero logicalId."""
    platforms: list[Path] = sorted((ROOT / "fabric").rglob(".platform"))
    assert platforms
    for path in platforms:
        metadata: Any = json.loads(path.read_text(encoding="utf-8"))
        logical_id: str = str(metadata["config"]["logicalId"])
        assert logical_id and set(logical_id) != {"0"}, path


def test_notebooks_do_not_embed_real_workspace_or_lakehouse_uuids() -> None:
    """Notebook metadata uses zero placeholders that parameter.yml rewrites."""
    for path in NOTEBOOKS:
        text: str = path.read_text(encoding="utf-8")
        for line in text.splitlines():
            if any(
                key in line
                for key in (
                    '"default_lakehouse":',
                    '"default_lakehouse_workspace_id":',
                    '"environmentId":',
                    '"workspaceId":',
                )
            ):
                assert '"00000000-0000-0000-0000-000000000000"' in line, (path, line)


def test_notebook_identifiers_are_validated_before_destructive_statements() -> None:
    """SQL/path identifiers are validated before destructive notebook statements."""
    silver: str = (
        ROOT / "fabric/dataplatform/silver/Build_Silver.Notebook/notebook-content.py"
    ).read_text(encoding="utf-8")
    assert silver.index('validate_table_name(str(config.get("target_table"') < silver.index(
        "DROP TABLE IF EXISTS {target_table}"
    )
    bronze: str = (
        ROOT / "fabric/dataplatform/bronze/Ingest_Bronze.Notebook/notebook-content.py"
    ).read_text(encoding="utf-8")
    assert bronze.index('validate_reset_table(str(name)) for name in config.get("reset_tables"') < (
        bronze.index("DROP TABLE IF EXISTS {table_name}")
    )
    replay: str = (
        ROOT / "fabric/dataplatform/ops/Replay_Month.Notebook/notebook-content.py"
    ).read_text(encoding="utf-8")
    assert replay.index("TABLE_SUFFIX: str = validate_table_suffix(TABLE_SUFFIX)") < (
        replay.index("SILVER_TABLE: str =")
    )
    assert replay.index("REPLAY_ROOT: str = validate_relative_path(REPLAY_ROOT)") < (
        replay.index("CONFIG: ReplayConfig = ReplayConfig(")
    )
    replay_month: str = (ROOT / "src/fabric_forecast/replay_month.py").read_text(encoding="utf-8")
    assert "def read_slice(" in replay_month
    replay_silver: str = (ROOT / "src/fabric_forecast/replay_silver.py").read_text(encoding="utf-8")
    assert "def silver_delete_sql(" in replay_silver
    assert replay_silver.index("def silver_delete_sql(") < replay_silver.index("DELETE FROM")
    prepare: str = (
        ROOT / "fabric/dataplatform/ops/Prepare_Replay.Notebook/notebook-content.py"
    ).read_text(encoding="utf-8")
    assert prepare.index("REPLAY_ROOT: str = validate_relative_path(REPLAY_ROOT)") < (
        prepare.index("run_prepare(")
    )
    replay_prepare: str = (ROOT / "src/fabric_forecast/replay_prepare.py").read_text(
        encoding="utf-8"
    )
    assert "def provenance_path(" in replay_prepare


def test_dataplatform_validation_completeness_and_coverage_gates() -> None:
    """Ingest/silver/gold fail loudly on missing coverage; rebuild includes replay months."""
    bronze: str = (
        ROOT / "fabric/dataplatform/bronze/Ingest_Bronze.Notebook/notebook-content.py"
    ).read_text(encoding="utf-8")
    silver_build: str = (
        ROOT / "fabric/dataplatform/silver/Build_Silver.Notebook/notebook-content.py"
    ).read_text(encoding="utf-8")
    validate_silver: str = (
        ROOT / "fabric/dataplatform/ops/Validate_Silver.Notebook/notebook-content.py"
    ).read_text(encoding="utf-8")
    gold_build: str = (
        ROOT / "fabric/dataplatform/gold/Build_Gold.Notebook/notebook-content.py"
    ).read_text(encoding="utf-8")
    validate_gold: str = (
        ROOT / "fabric/dataplatform/ops/Validate_Gold.Notebook/notebook-content.py"
    ).read_text(encoding="utf-8")
    assert "manifest coverage is incomplete" in bronze
    assert "validate_reset_table" in bronze
    assert "validate_table_name" in silver_build
    assert "missing bronze rows for" in silver_build
    assert "expected_coverage_ok" in validate_silver
    assert "left_anti" in validate_silver
    assert "silver coverage is incomplete for gold" in gold_build
    assert "effective_end_month" in gold_build
    assert "expected_origins" in validate_gold
    assert "missing_origins" in validate_gold
    assert "expected_coverage" in validate_gold
    assert "window.json" in validate_gold
    assert "window_path=WINDOW_PATH" in validate_gold


def test_dataplatform_parameterization_covers_validate_replay() -> None:
    """Validate_Replay is in the workspace-name parameterization and uses the source variable."""
    conf: dict[str, Any] = tomllib.loads(
        (ROOT / "conf" / "dataplatform.toml").read_text(encoding="utf-8")
    )
    items: list[str] = conf["parameterization"]["workspace_name_items"]
    assert "Validate_Replay" in items
    validate_replay: str = (
        ROOT / "fabric/dataplatform/ops/Validate_Replay.Notebook/notebook-content.py"
    ).read_text(encoding="utf-8")
    assert 'SOURCE_WORKSPACE: str = "ws_dataplatform_dev"' in validate_replay
    assert (
        'PROD_GOLD: str = f"{SOURCE_WORKSPACE}.lh_gold.dbo.gold_demand_hourly"' in validate_replay
    )
    replay_source: str = (
        ROOT / "fabric/dataplatform/ops/Replay_Month.Notebook/notebook-content.py"
    ).read_text(encoding="utf-8")
    assert "LEASE_MINUTES: int = 15" in replay_source
