"""Tests for the bootstrap script: capacity, config and parameter rendering."""

from __future__ import annotations

import re
import tomllib
from pathlib import Path
from typing import Any

import bootstrap
import pytest
import yaml

ROOT: Path = Path(__file__).resolve().parents[1]


def _caps(*entries: tuple[str, str]) -> list[dict[str, object]]:
    """Build a capacity payload list from ``(displayName, sku)`` pairs.

    Args:
        *entries: Value passed as ``entries``.

    Returns:
        Result of ``_caps``.
    """
    return [{"displayName": name, "sku": sku} for name, sku in entries]


def test_fabric_capacity_names_excludes_pp_skus() -> None:
    """Only ``FTL*``/``F*`` capacities are considered."""
    capacities: list[dict[str, object]] = _caps(("Trial", "FTL64"), ("PPU", "PP3"))
    assert bootstrap.fabric_capacity_names(capacities) == ["Trial"]


def test_select_capacity_single_candidate() -> None:
    """A single Fabric capacity resolves automatically."""
    capacities: list[dict[str, object]] = _caps(("Trial", "FTL64"), ("PPU", "PP3"))
    assert bootstrap.select_capacity(capacities, "", None) == "Trial"


def test_select_capacity_explicit_name_wins() -> None:
    """An explicit configured name wins over the automatic resolution."""
    capacities: list[dict[str, object]] = _caps(("Trial", "FTL64"), ("Paid", "F2"))
    assert bootstrap.select_capacity(capacities, "Paid", None) == "Paid"


def test_select_capacity_env_override_wins() -> None:
    """The ``FABRIC_CAPACITY`` override wins over the config value."""
    capacities: list[dict[str, object]] = _caps(("Trial", "FTL64"), ("Paid", "F2"))
    assert bootstrap.select_capacity(capacities, "Paid", "Trial") == "Trial"


def test_select_capacity_ambiguous_fails() -> None:
    """Two Fabric capacities without a pin are an error, not a guess."""
    capacities: list[dict[str, object]] = _caps(("Trial", "FTL64"), ("Paid", "F2"))
    with pytest.raises(SystemExit):
        bootstrap.select_capacity(capacities, "", None)


def test_select_capacity_none_fails() -> None:
    """No Fabric capacity is an error."""
    with pytest.raises(SystemExit):
        bootstrap.select_capacity(_caps(("PPU", "PP3")), "", None)


def test_select_capacity_unknown_explicit_fails() -> None:
    """An explicit name that does not exist is an error."""
    with pytest.raises(SystemExit):
        bootstrap.select_capacity(_caps(("Trial", "FTL64")), "Nope", None)


def test_configured_folders_defaults() -> None:
    """The default folder set covers the medallion plus ops."""
    assert bootstrap.configured_folders({}) == ["bronze", "silver", "gold", "ops"]


def test_configured_folders_uses_config() -> None:
    """Configured folders are returned in order."""
    assert bootstrap.configured_folders({"folders": ["a", "b"]}) == ["a", "b"]


def test_configured_lakehouses_defaults_to_medallion() -> None:
    """The default lakehouses map each layer to its folder."""
    assert bootstrap.configured_lakehouses({}) == [
        ("lh_bronze", "bronze"),
        ("lh_silver", "silver"),
        ("lh_gold", "gold"),
    ]


def test_configured_lakehouses_uses_table_mapping() -> None:
    """A [lakehouses] table maps names to folders."""
    config: dict[Any, Any] = {"lakehouses": {"lh_a": "a", "lh_b": "b"}}
    assert bootstrap.configured_lakehouses(config) == [("lh_a", "a"), ("lh_b", "b")]


def test_configured_lakehouses_accepts_legacy_list() -> None:
    """A plain list keeps the folder empty (backward compatibility)."""
    assert bootstrap.configured_lakehouses({"lakehouses": ["lh_a"]}) == [("lh_a", "")]


def test_configured_lakehouses_rejects_empty() -> None:
    """An empty lakehouse mapping is an error."""
    with pytest.raises(SystemExit):
        bootstrap.configured_lakehouses({"lakehouses": {}})


def _dataplatform_config() -> dict[str, Any]:
    """Load the committed dataplatform profile config.

    Returns:
        Result of ``_dataplatform_config``.
    """
    with (ROOT / "conf" / "dataplatform.toml").open("rb") as handle:
        return tomllib.load(handle)


def _analytics_config() -> dict[str, Any]:
    """Build the analytics profile config used by the issue fixture.

    Returns:
        Result of ``_analytics_config``.
    """
    return {
        "capacity": "",
        "workspace": "ws_analytics_dev",
        "folders": ["ml", "ops"],
        "enable_schemas": True,
        "source_workspace": "ws_dataplatform_dev",
        "lakehouses": {"lh_analytics": "ml"},
        "parameterization": {
            "workspace_name_source": "ws_dataplatform_dev",
            "workspace_name_items": [
                "Analytics_Smoke",
                "Validate_Analytics",
                "Train_Forecast",
                "Serve_Forecast",
                "Monitor_Forecast",
            ],
            "environment_name": "Forecast_Environment",
            "environment_items": [
                "Analytics_Smoke",
                "Validate_Analytics",
                "Train_Forecast",
                "Serve_Forecast",
                "Monitor_Forecast",
            ],
            "lakehouse_items": {
                "lh_analytics": [
                    "Analytics_Smoke",
                    "Validate_Analytics",
                    "Train_Forecast",
                    "Serve_Forecast",
                    "Monitor_Forecast",
                ]
            },
        },
    }


def _rules(text: str) -> list[dict[str, Any]]:
    """Parse the generated parameter file and return its rule list.

    Args:
        text: Input text.

    Returns:
        Result of ``_rules``.
    """
    document: dict[str, Any] = yaml.safe_load(text)
    return list(document["find_replace"])


def _rule_key(rule: dict[str, Any]) -> tuple[str, str, tuple[str, ...], str, str]:
    """Return an order-insensitive key for a single parameter rule.

    Args:
        rule: Value passed as ``rule``.

    Returns:
        Result of ``_rule_key``.
    """
    replace: dict[str, Any] = rule.get("replace_value", {})
    return (
        str(rule.get("find_value")),
        str(replace.get("DEV")),
        tuple(str(item) for item in rule.get("item_name", [])),
        str(rule.get("item_type", "")),
        str(rule.get("is_regex", "")),
    )


def test_render_parameter_yaml_dataplatform_rules() -> None:
    """The dataplatform rules scope lakehouses, workspace and Environment ids."""
    text: str = bootstrap.render_parameter_yaml(
        _dataplatform_config(),
        "workspace-id",
        {"lh_bronze": "bronze-id", "lh_silver": "silver-id", "lh_gold": "gold-id"},
    )
    expected: list[dict[str, Any]] = [
        {
            "find_value": bootstrap.DEFAULT_LAKEHOUSE_PATTERN,
            "replace_value": {"DEV": "silver-id"},
            "is_regex": "true",
            "item_type": "Notebook",
            "item_name": ["Build_Silver", "Validate_Silver"],
        },
        {
            "find_value": bootstrap.DEFAULT_LAKEHOUSE_PATTERN,
            "replace_value": {"DEV": "bronze-id"},
            "is_regex": "true",
            "item_type": "Notebook",
            "item_name": [
                "Ingest_Bronze",
                "Enable_Bronze_CDF",
                "Prepare_Replay",
                "Replay_Month",
                "Validate_Replay",
            ],
        },
        {
            "find_value": bootstrap.DEFAULT_LAKEHOUSE_PATTERN,
            "replace_value": {"DEV": "gold-id"},
            "is_regex": "true",
            "item_type": "Notebook",
            "item_name": ["Build_Gold", "Validate_Gold", "Maintenance"],
        },
        {
            "find_value": bootstrap.DEFAULT_LAKEHOUSE_WORKSPACE_PATTERN,
            "replace_value": {"DEV": "workspace-id"},
            "is_regex": "true",
            "item_type": "Notebook",
        },
        {
            "find_value": "ws_dataplatform_dev",
            "replace_value": {"DEV": "ws_dataplatform_dev"},
            "item_type": "Notebook",
            "item_name": [
                "Build_Silver",
                "Validate_Silver",
                "Build_Gold",
                "Validate_Gold",
                "Replay_Month",
                "Validate_Replay",
                "Maintenance",
            ],
        },
        {
            "find_value": bootstrap.ENVIRONMENT_ID_PATTERN,
            "replace_value": {"DEV": "$items.Environment.Dataplatform_Environment.$id"},
            "is_regex": "true",
            "item_type": "Notebook",
            "item_name": [
                "Ingest_Bronze",
                "Build_Silver",
                "Validate_Silver",
                "Enable_Bronze_CDF",
                "Build_Gold",
                "Validate_Gold",
                "Prepare_Replay",
                "Replay_Month",
                "Validate_Replay",
                "Maintenance",
            ],
        },
        {
            "find_value": bootstrap.ENVIRONMENT_WORKSPACE_ID_PATTERN,
            "replace_value": {"DEV": "$workspace.$id"},
            "is_regex": "true",
            "item_type": "Notebook",
            "item_name": [
                "Ingest_Bronze",
                "Build_Silver",
                "Validate_Silver",
                "Enable_Bronze_CDF",
                "Build_Gold",
                "Validate_Gold",
                "Prepare_Replay",
                "Replay_Month",
                "Validate_Replay",
                "Maintenance",
            ],
        },
    ]
    assert sorted(_rule_key(rule) for rule in _rules(text)) == sorted(
        _rule_key(rule) for rule in expected
    )


def test_render_parameter_yaml_analytics_fixture() -> None:
    """The analytics fixture emits the scoped lakehouse and workspace rules."""
    text: str = bootstrap.render_parameter_yaml(
        _analytics_config(),
        "analytics-workspace-id",
        {"lh_analytics": "analytics-lakehouse-id"},
    )
    expected: list[dict[str, Any]] = [
        {
            "find_value": bootstrap.DEFAULT_LAKEHOUSE_PATTERN,
            "replace_value": {"DEV": "analytics-lakehouse-id"},
            "is_regex": "true",
            "item_type": "Notebook",
            "item_name": [
                "Analytics_Smoke",
                "Validate_Analytics",
                "Train_Forecast",
                "Serve_Forecast",
                "Monitor_Forecast",
            ],
        },
        {
            "find_value": bootstrap.DEFAULT_LAKEHOUSE_WORKSPACE_PATTERN,
            "replace_value": {"DEV": "analytics-workspace-id"},
            "is_regex": "true",
            "item_type": "Notebook",
        },
        {
            "find_value": "ws_dataplatform_dev",
            "replace_value": {"DEV": "ws_dataplatform_dev"},
            "item_type": "Notebook",
            "item_name": [
                "Analytics_Smoke",
                "Validate_Analytics",
                "Train_Forecast",
                "Serve_Forecast",
                "Monitor_Forecast",
            ],
        },
        {
            "find_value": bootstrap.ENVIRONMENT_ID_PATTERN,
            "replace_value": {"DEV": "$items.Environment.Forecast_Environment.$id"},
            "is_regex": "true",
            "item_type": "Notebook",
            "item_name": [
                "Analytics_Smoke",
                "Validate_Analytics",
                "Train_Forecast",
                "Serve_Forecast",
                "Monitor_Forecast",
            ],
        },
        {
            "find_value": bootstrap.ENVIRONMENT_WORKSPACE_ID_PATTERN,
            "replace_value": {"DEV": "$workspace.$id"},
            "is_regex": "true",
            "item_type": "Notebook",
            "item_name": [
                "Analytics_Smoke",
                "Validate_Analytics",
                "Train_Forecast",
                "Serve_Forecast",
                "Monitor_Forecast",
            ],
        },
    ]
    assert sorted(_rule_key(rule) for rule in _rules(text)) == sorted(
        _rule_key(rule) for rule in expected
    )


def test_render_parameter_yaml_uses_source_workspace_as_replacement() -> None:
    """A source workspace that differs from the literal is the replacement."""
    config: dict[str, Any] = _analytics_config()
    config["source_workspace"] = "ws_dataplatform_prod"
    rules: list[dict[str, Any]] = _rules(
        bootstrap.render_parameter_yaml(config, "analytics-workspace-id", {"lh_analytics": "id"})
    )
    workspace_rule: dict[str, Any] = next(
        rule for rule in rules if rule["find_value"] == "ws_dataplatform_dev"
    )
    assert workspace_rule["replace_value"]["DEV"] == "ws_dataplatform_prod"


def test_render_parameter_yaml_records_workspace_metadata() -> None:
    """The generated parameter file records workspace identity as YAML comments."""
    text: str = bootstrap.render_parameter_yaml(
        _analytics_config(),
        "analytics-workspace-id",
        {"lh_analytics": "analytics-lakehouse-id"},
        generated_at="2026-12-21T12:00:00+00:00",
    )
    assert text.splitlines()[:4] == [
        "# Generated by scripts/bootstrap.py. Do not commit: it contains environment IDs.",
        "# workspace_name: ws_analytics_dev",
        "# workspace_id: analytics-workspace-id",
        "# generated_at: 2026-12-21T12:00:00+00:00",
    ]
    document: dict[str, Any] = yaml.safe_load(text)
    assert set(document) == {"find_replace"}


def test_render_parameter_yaml_writes_utc_generation_timestamp() -> None:
    """Omitting the timestamp stamps the current UTC instant."""
    text: str = bootstrap.render_parameter_yaml(
        _analytics_config(), "analytics-workspace-id", {"lh_analytics": "analytics-lakehouse-id"}
    )
    stamp: str = next(
        line.removeprefix("# generated_at: ")
        for line in text.splitlines()
        if line.startswith("# generated_at: ")
    )
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\+00:00", stamp)


def test_render_parameter_yaml_requires_workspace_for_metadata() -> None:
    """A profile without a target workspace cannot record workspace metadata."""
    config: dict[str, Any] = _analytics_config()
    config.pop("workspace")
    with pytest.raises(SystemExit, match="workspace"):
        bootstrap.render_parameter_yaml(
            config, "analytics-workspace-id", {"lh_analytics": "analytics-lakehouse-id"}
        )


def test_write_parameter_file_persists_workspace_metadata(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The generated parameter file persists workspace identity metadata.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
    target: Path = tmp_path / "parameter.yml"
    monkeypatch.setattr(bootstrap, "parameter_file", lambda _profile: target)
    path: Path = bootstrap.write_parameter_file(
        _analytics_config(), "analytics-workspace-id", {"lh_analytics": "analytics-lakehouse-id"}
    )
    assert path == target
    text: str = target.read_text(encoding="utf-8")
    assert "# workspace_name: ws_analytics_dev" in text
    assert "# workspace_id: analytics-workspace-id" in text
    assert "# generated_at: " in text


def test_render_parameter_yaml_requires_parameterization() -> None:
    """A profile without [parameterization] is rejected."""
    with pytest.raises(SystemExit):
        bootstrap.render_parameter_yaml({"workspace": "ws_test"}, "id", {})


def test_render_parameter_yaml_requires_lakehouse_ids() -> None:
    """A referenced lakehouse without an id is rejected."""
    with pytest.raises(SystemExit):
        bootstrap.render_parameter_yaml(_analytics_config(), "id", {})


def test_validate_source_workspace_is_optional(monkeypatch: pytest.MonkeyPatch) -> None:
    """A profile without source_workspace skips the live check.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    monkeypatch.setattr(bootstrap, "workspace_id_by_name", lambda _: pytest.fail("called"))
    assert bootstrap.validate_source_workspace({}) is None


def test_validate_source_workspace_resolves_gold(monkeypatch: pytest.MonkeyPatch) -> None:
    """A source workspace must expose lh_gold.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    calls: list[tuple[str, list[str]]] = []

    def fake_lakehouse_ids(workspace_id: str, names: list[str]) -> dict[str, str]:
        """Return a fake value for the test.

        Args:
            workspace_id: Value passed as ``workspace_id``.
            names: Value passed as ``names``.

        Returns:
            Result of ``fake_lakehouse_ids``.
        """
        calls.append((workspace_id, names))
        return {"lh_gold": "gold-id"}

    monkeypatch.setattr(bootstrap, "workspace_id_by_name", lambda _: "source-id")
    monkeypatch.setattr(bootstrap, "lakehouse_ids", fake_lakehouse_ids)
    assert bootstrap.validate_source_workspace({"source_workspace": "ws_source"}) == "ws_source"
    assert calls == [("source-id", ["lh_gold"])]


def test_workspace_id_by_name(monkeypatch: pytest.MonkeyPatch) -> None:
    """The workspace id is resolved by display name.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    monkeypatch.setattr(
        bootstrap, "api_values", lambda *args: [{"displayName": "ws", "id": "id-1"}]
    )
    assert bootstrap.workspace_id_by_name("ws") == "id-1"


def test_workspace_id_by_name_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    """An unknown workspace is an error.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    monkeypatch.setattr(bootstrap, "api_values", lambda *args: [])
    with pytest.raises(SystemExit):
        bootstrap.workspace_id_by_name("ws")


def test_lakehouse_ids(monkeypatch: pytest.MonkeyPatch) -> None:
    """Lakehouse ids are resolved from the workspace items.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    monkeypatch.setattr(
        bootstrap,
        "api_values",
        lambda *args: [
            {"type": "Lakehouse", "displayName": "lh_bronze", "id": "b"},
            {"type": "Lakehouse", "displayName": "lh_silver", "id": "s"},
            {"type": "Notebook", "displayName": "n", "id": "n"},
        ],
    )
    assert bootstrap.lakehouse_ids("ws", ["lh_bronze", "lh_silver"]) == {
        "lh_bronze": "b",
        "lh_silver": "s",
    }


def test_lakehouse_ids_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    """A missing requested lakehouse is an error.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    monkeypatch.setattr(
        bootstrap,
        "api_values",
        lambda *args: [{"type": "Lakehouse", "displayName": "lh_bronze", "id": "b"}],
    )
    with pytest.raises(SystemExit):
        bootstrap.lakehouse_ids("ws", ["lh_bronze", "lh_silver"])


def test_ensure_files_config_creates_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    """A missing Files/_config directory is created.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    calls: list[tuple[str, ...]] = []

    def fake_fab(*args: str) -> dict[str, object]:
        """Return a fake value for the test.

        Args:
            *args: Arguments forwarded to the helper.

        Returns:
            Result of ``fake_fab``.
        """
        calls.append(args)
        return {}

    monkeypatch.setattr(bootstrap, "ls_names", lambda _: set())
    monkeypatch.setattr(bootstrap, "fab", fake_fab)
    path: str = bootstrap.ensure_files_config("ws/lh.Lakehouse")
    assert path == "ws/lh.Lakehouse/Files/_config"
    assert calls == [("mkdir", "ws/lh.Lakehouse/Files/_config")]


def test_ensure_files_config_skips_existing(monkeypatch: pytest.MonkeyPatch) -> None:
    """An existing Files/_config directory is not recreated.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    calls: list[tuple[str, ...]] = []

    def fake_fab(*args: str) -> dict[str, object]:
        """Return a fake value for the test.

        Args:
            *args: Arguments forwarded to the helper.

        Returns:
            Result of ``fake_fab``.
        """
        calls.append(args)
        return {}

    monkeypatch.setattr(bootstrap, "ls_names", lambda _: {"_config"})
    monkeypatch.setattr(bootstrap, "fab", fake_fab)
    path: str = bootstrap.ensure_files_config("ws/lh.Lakehouse")
    assert path == "ws/lh.Lakehouse/Files/_config"
    assert calls == []


def test_ensure_files_reference_creates_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    """A missing Files/reference directory is created.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    calls: list[tuple[str, ...]] = []

    def fake_fab(*args: str) -> dict[str, object]:
        """Return a fake value for the test.

        Args:
            *args: Arguments forwarded to the helper.

        Returns:
            Result of ``fake_fab``.
        """
        calls.append(args)
        return {}

    monkeypatch.setattr(bootstrap, "ls_names", lambda _: set())
    monkeypatch.setattr(bootstrap, "fab", fake_fab)
    path: str = bootstrap.ensure_files_reference("ws/lh.Lakehouse")
    assert path == "ws/lh.Lakehouse/Files/reference"
    assert calls == [("mkdir", "ws/lh.Lakehouse/Files/reference")]


def test_ensure_files_reference_skips_existing(monkeypatch: pytest.MonkeyPatch) -> None:
    """An existing Files/reference directory is not recreated.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    calls: list[tuple[str, ...]] = []

    def fake_fab(*args: str) -> dict[str, object]:
        """Return a fake value for the test.

        Args:
            *args: Arguments forwarded to the helper.

        Returns:
            Result of ``fake_fab``.
        """
        calls.append(args)
        return {}

    monkeypatch.setattr(bootstrap, "ls_names", lambda _: {"reference"})
    monkeypatch.setattr(bootstrap, "fab", fake_fab)
    path: str = bootstrap.ensure_files_reference("ws/lh.Lakehouse")
    assert path == "ws/lh.Lakehouse/Files/reference"
    assert calls == []


def test_parameter_file_is_profile_scoped() -> None:
    """Each profile gets its own generated parameter file."""
    assert bootstrap.parameter_file("dataplatform") == (
        bootstrap.ROOT / "fabric" / "dataplatform" / "parameter.yml"
    )


def test_main_returns_nonzero_on_fabric_error(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A Fabric CLI failure is reported as a clean nonzero exit.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest capture fixture.
    """

    def fail(_profile: str) -> int:
        """Raise the simulated Fabric failure.

        Args:
            _profile: Workspace profile name.

        Returns:
            Never returns; raises ``FabricError``.
        """
        raise bootstrap.fabric_cli.FabricError("fab failed")

    monkeypatch.setattr(bootstrap, "_bootstrap_profile", fail)
    assert bootstrap.main(["--profile", "dataplatform"]) == 1
    assert "fab failed" in capsys.readouterr().err


def test_load_config_uses_profile(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The profile name selects ``conf/<profile>.toml``.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
    (tmp_path / "dataplatform.toml").write_text('workspace = "ws_test"\n', encoding="utf-8")
    monkeypatch.setattr(bootstrap, "CONFIG_DIR", tmp_path)
    assert bootstrap.load_config("dataplatform")["workspace"] == "ws_test"


def test_load_config_and_main_reject_profile_traversal(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Profile traversal is rejected before reading configuration or provisioning.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest capture fixture.
    """
    monkeypatch.setattr(bootstrap, "api_values", lambda *args: pytest.fail("api called"))
    with pytest.raises(ValueError, match="invalid profile"):
        bootstrap.load_config("../evil")
    assert bootstrap.main(["--profile", "../evil"]) == 1
    assert "invalid profile" in capsys.readouterr().err


def test_main_validates_missing_workspace_before_api(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A profile without ``workspace`` fails before any Fabric API call.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest capture fixture.
    """
    (tmp_path / "analytics.toml").write_text(
        'capacity = ""\n[parameterization]\n', encoding="utf-8"
    )
    calls: list[str] = []

    def fake_api_values(*args: str) -> list[dict[str, object]]:
        """Record the API call and return a deterministic capacity.

        Args:
            *args: Fabric CLI API arguments.

        Returns:
            A single capacity entry.
        """
        calls.append("api")
        return [{"displayName": "Trial", "sku": "FTL64"}]

    monkeypatch.setattr(bootstrap, "CONFIG_DIR", tmp_path)
    monkeypatch.setattr(bootstrap, "api_values", fake_api_values)
    monkeypatch.setattr(bootstrap, "exists", lambda *args: pytest.fail("fabric exists called"))
    result: int = bootstrap.main(["--profile", "analytics"])
    captured: Any = capsys.readouterr()
    assert result == 1
    assert calls == []
    assert "workspace" in captured.err
    assert captured.out == ""


def test_main_validates_missing_parameterization_before_api(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A profile without ``[parameterization]`` fails before any Fabric API call.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest capture fixture.
    """
    (tmp_path / "analytics.toml").write_text('workspace = "ws_analytics_dev"\n', encoding="utf-8")
    calls: list[str] = []

    def fake_api_values(*args: str) -> list[dict[str, object]]:
        """Record the API call and return a deterministic capacity.

        Args:
            *args: Fabric CLI API arguments.

        Returns:
            A single capacity entry.
        """
        calls.append("api")
        return [{"displayName": "Trial", "sku": "FTL64"}]

    monkeypatch.setattr(bootstrap, "CONFIG_DIR", tmp_path)
    monkeypatch.setattr(bootstrap, "api_values", fake_api_values)
    monkeypatch.setattr(bootstrap, "exists", lambda *args: pytest.fail("fabric exists called"))
    result: int = bootstrap.main(["--profile", "analytics"])
    captured: Any = capsys.readouterr()
    assert result == 1
    assert calls == []
    assert "parameterization" in captured.err
    assert captured.out == ""


def test_main_reports_ambiguous_capacity_without_system_exit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A capacity guard returns exit code 1 instead of raising ``SystemExit``.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest capture fixture.
    """
    (tmp_path / "analytics.toml").write_text(
        'workspace = "ws_analytics_dev"\n[parameterization]\n', encoding="utf-8"
    )
    monkeypatch.setattr(bootstrap, "CONFIG_DIR", tmp_path)
    monkeypatch.setattr(
        bootstrap,
        "api_values",
        lambda *args: _caps(("Trial", "FTL64"), ("Paid", "F2")),
    )
    monkeypatch.delenv("FABRIC_CAPACITY", raising=False)
    result: int = bootstrap.main(["--profile", "analytics"])
    captured: Any = capsys.readouterr()
    assert result == 1
    assert "Multiple Fabric capacities" in captured.err


def test_main_missing_profile_file_returns_one(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A missing profile TOML is reported as a clean nonzero exit.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest capture fixture.
    """
    monkeypatch.setattr(bootstrap, "CONFIG_DIR", tmp_path)
    result: int = bootstrap.main(["--profile", "missing"])
    captured: Any = capsys.readouterr()
    assert result == 1
    assert "missing.toml" in captured.err


def test_bootstrap_profile_orchestrates_provisioning_in_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Workspace, folders, lakehouses, files, parameter file and registry run in order.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    events: list[str] = []
    config: dict[str, Any] = _dataplatform_config()
    config["source_workspace"] = "ws_source"
    config["ml"] = {"folder": "ml/registry", "experiment": "demand", "model": "demand"}
    monkeypatch.delenv("FABRIC_CAPACITY", raising=False)

    def fake_load_config(profile: str = bootstrap.DEFAULT_PROFILE) -> dict[str, Any]:
        """Return the orchestration fixture config.

        Args:
            profile: Workspace profile name.

        Returns:
            The fixture configuration mapping.
        """
        events.append(f"load_config:{profile}")
        return config

    def fake_api_values(*args: str) -> list[dict[str, Any]]:
        """Return one Fabric capacity for deterministic selection.

        Args:
            *args: Fabric CLI API arguments.

        Returns:
            A single capacity entry.
        """
        events.append("api:capacities")
        assert args == ("-X", "get", "capacities")
        return _caps(("Trial", "FTL64"))

    def fake_ensure_workspace(name: str, capacity: str) -> str:
        """Record the workspace creation and return its CLI path.

        Args:
            name: Workspace display name.
            capacity: Resolved capacity display name.

        Returns:
            The workspace CLI path.
        """
        events.append(f"workspace:{name}:{capacity}")
        return f"{name}.Workspace"

    def fake_ensure_folder(workspace_path: str, name: str) -> str:
        """Record folder provisioning and return its CLI path.

        Args:
            workspace_path: Workspace CLI path.
            name: Folder name.

        Returns:
            The folder CLI path.
        """
        events.append(f"folder:{name}")
        assert workspace_path == "ws_dataplatform_dev.Workspace"
        return f"{workspace_path}/{name}.Folder"

    def fake_ensure_lakehouse(
        workspace_path: str, name: str, folder: str, enable_schemas: bool
    ) -> str:
        """Record lakehouse provisioning and return its CLI path.

        Args:
            workspace_path: Workspace CLI path.
            name: Lakehouse name.
            folder: Parent folder name.
            enable_schemas: Whether schemas are enabled.

        Returns:
            The lakehouse CLI path.
        """
        events.append(f"lakehouse:{name}:{folder}:{enable_schemas}")
        assert workspace_path == "ws_dataplatform_dev.Workspace"
        return f"{workspace_path}/{folder}.Folder/{name}.Lakehouse"

    def fake_ensure_files_config(lakehouse_path: str) -> str:
        """Record the Files/_config provisioning.

        Args:
            lakehouse_path: Lakehouse CLI path.

        Returns:
            The Files/_config path.
        """
        events.append(f"files_config:{lakehouse_path}")
        return f"{lakehouse_path}/Files/_config"

    def fake_ensure_files_reference(lakehouse_path: str) -> str:
        """Record the Files/reference provisioning.

        Args:
            lakehouse_path: Lakehouse CLI path.

        Returns:
            The Files/reference path.
        """
        events.append(f"files_reference:{lakehouse_path}")
        return f"{lakehouse_path}/Files/reference"

    def fake_workspace_id_by_name(name: str) -> str:
        """Return a deterministic workspace id.

        Args:
            name: Workspace display name.

        Returns:
            The fake workspace id.
        """
        events.append(f"workspace_id:{name}")
        return "ws-id"

    def fake_lakehouse_ids(workspace_id: str, names: list[str]) -> dict[str, str]:
        """Return deterministic lakehouse ids.

        Args:
            workspace_id: Target workspace id.
            names: Lakehouse display names.

        Returns:
            A mapping of lakehouse names to ids.
        """
        events.append(f"lakehouse_ids:{workspace_id}:{','.join(names)}")
        return {"lh_bronze": "b", "lh_silver": "s", "lh_gold": "g"}

    def fake_validate_source_workspace(settings: dict[str, Any]) -> str | None:
        """Return the configured source workspace.

        Args:
            settings: Profile configuration mapping.

        Returns:
            The validated source workspace name.
        """
        events.append("validate_source")
        assert settings["source_workspace"] == "ws_source"
        return "ws_source"

    def fake_write_parameter_file(
        settings: dict[str, Any],
        workspace_id: str,
        lakehouses: dict[str, str],
        profile: str = bootstrap.DEFAULT_PROFILE,
    ) -> Path:
        """Record the parameter file write.

        Args:
            settings: Profile configuration mapping.
            workspace_id: Target workspace id.
            lakehouses: Lakehouse id mapping.
            profile: Workspace profile name.

        Returns:
            The fake parameter file path.
        """
        events.append(f"parameter_file:{profile}:{workspace_id}:{','.join(lakehouses)}")
        return bootstrap.parameter_file(profile)

    def fake_ensure_registry(
        workspace_path: str, workspace_id: str, settings: dict[str, Any]
    ) -> None:
        """Record the ML registry provisioning call.

        Args:
            workspace_path: Workspace CLI path.
            workspace_id: Target workspace id.
            settings: The profile ``[ml]`` settings.
        """
        events.append(f"registry:{workspace_path}:{workspace_id}:{settings['folder']}")

    monkeypatch.setattr(bootstrap, "load_config", fake_load_config)
    monkeypatch.setattr(bootstrap, "api_values", fake_api_values)
    monkeypatch.setattr(bootstrap, "ensure_workspace", fake_ensure_workspace)
    monkeypatch.setattr(bootstrap, "ensure_folder", fake_ensure_folder)
    monkeypatch.setattr(bootstrap, "ensure_lakehouse", fake_ensure_lakehouse)
    monkeypatch.setattr(bootstrap, "ensure_files_config", fake_ensure_files_config)
    monkeypatch.setattr(bootstrap, "ensure_files_reference", fake_ensure_files_reference)
    monkeypatch.setattr(bootstrap, "workspace_id_by_name", fake_workspace_id_by_name)
    monkeypatch.setattr(bootstrap, "lakehouse_ids", fake_lakehouse_ids)
    monkeypatch.setattr(bootstrap, "validate_source_workspace", fake_validate_source_workspace)
    monkeypatch.setattr(bootstrap, "write_parameter_file", fake_write_parameter_file)
    monkeypatch.setattr(bootstrap, "ensure_registry", fake_ensure_registry)

    assert bootstrap._bootstrap_profile("dataplatform") == 0
    assert events == [
        "load_config:dataplatform",
        "api:capacities",
        "workspace:ws_dataplatform_dev:Trial",
        "folder:bronze",
        "folder:silver",
        "folder:gold",
        "folder:ops",
        "lakehouse:lh_bronze:bronze:True",
        "files_config:ws_dataplatform_dev.Workspace/bronze.Folder/lh_bronze.Lakehouse",
        "lakehouse:lh_silver:silver:True",
        "files_config:ws_dataplatform_dev.Workspace/silver.Folder/lh_silver.Lakehouse",
        "lakehouse:lh_gold:gold:True",
        "files_config:ws_dataplatform_dev.Workspace/gold.Folder/lh_gold.Lakehouse",
        "files_reference:ws_dataplatform_dev.Workspace/gold.Folder/lh_gold.Lakehouse",
        "workspace_id:ws_dataplatform_dev",
        "lakehouse_ids:ws-id:lh_bronze,lh_silver,lh_gold",
        "validate_source",
        "parameter_file:dataplatform:ws-id:lh_bronze,lh_silver,lh_gold",
        "registry:ws_dataplatform_dev.Workspace:ws-id:ml/registry",
    ]
