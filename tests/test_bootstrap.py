"""Tests for the deterministic capacity resolution in the bootstrap script."""

from __future__ import annotations

from pathlib import Path

import bootstrap
import pytest


def _caps(*entries: tuple[str, str]) -> list[dict[str, object]]:
    """Build a capacity payload list from ``(displayName, sku)`` pairs."""
    return [{"displayName": name, "sku": sku} for name, sku in entries]


def test_fabric_capacity_names_excludes_pp_skus() -> None:
    """Only ``FTL*``/``F*`` capacities are considered."""
    capacities = _caps(("Trial", "FTL64"), ("PPU", "PP3"))
    assert bootstrap.fabric_capacity_names(capacities) == ["Trial"]


def test_select_capacity_single_candidate() -> None:
    """A single Fabric capacity resolves automatically."""
    capacities = _caps(("Trial", "FTL64"), ("PPU", "PP3"))
    assert bootstrap.select_capacity(capacities, "", None) == "Trial"


def test_select_capacity_explicit_name_wins() -> None:
    """An explicit configured name wins over the automatic resolution."""
    capacities = _caps(("Trial", "FTL64"), ("Paid", "F2"))
    assert bootstrap.select_capacity(capacities, "Paid", None) == "Paid"


def test_select_capacity_env_override_wins() -> None:
    """The ``FABRIC_CAPACITY`` override wins over the config value."""
    capacities = _caps(("Trial", "FTL64"), ("Paid", "F2"))
    assert bootstrap.select_capacity(capacities, "Paid", "Trial") == "Trial"


def test_select_capacity_ambiguous_fails() -> None:
    """Two Fabric capacities without a pin are an error, not a guess."""
    capacities = _caps(("Trial", "FTL64"), ("Paid", "F2"))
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
    config = {"lakehouses": {"lh_a": "a", "lh_b": "b"}}
    assert bootstrap.configured_lakehouses(config) == [("lh_a", "a"), ("lh_b", "b")]


def test_configured_lakehouses_accepts_legacy_list() -> None:
    """A plain list keeps the folder empty (backward compatibility)."""
    assert bootstrap.configured_lakehouses({"lakehouses": ["lh_a"]}) == [("lh_a", "")]


def test_configured_lakehouses_rejects_empty() -> None:
    """An empty lakehouse mapping is an error."""
    with pytest.raises(SystemExit):
        bootstrap.configured_lakehouses({"lakehouses": {}})


def test_render_parameter_yaml_includes_environment_ids() -> None:
    """The generated parameter file scopes the lakehouse and workspace ids."""
    text: str = bootstrap.render_parameter_yaml(
        "ws_test",
        "workspace-id",
        {"lh_bronze": "bronze-id", "lh_silver": "silver-id", "lh_gold": "gold-id"},
    )
    assert 'DEV: "silver-id"' in text
    assert 'DEV: "bronze-id"' in text
    assert 'DEV: "gold-id"' in text
    assert 'DEV: "workspace-id"' in text
    assert 'DEV: "ws_test"' in text
    assert "Build_Silver" in text
    assert "Ingest_Bronze" in text
    assert "Build_Gold" in text
    assert "Validate_Gold" in text
    assert '\\s*"([0-9a-fA-F]' in text


def test_render_parameter_yaml_requires_all_lakehouses() -> None:
    """A missing bronze, silver or gold id is an error."""
    with pytest.raises(SystemExit):
        bootstrap.render_parameter_yaml("ws_test", "workspace-id", {"lh_bronze": "b"})
    with pytest.raises(SystemExit):
        bootstrap.render_parameter_yaml(
            "ws_test", "workspace-id", {"lh_bronze": "b", "lh_silver": "s"}
        )


def test_workspace_id_by_name(monkeypatch: pytest.MonkeyPatch) -> None:
    """The workspace id is resolved by display name."""
    monkeypatch.setattr(
        bootstrap, "api_values", lambda *args: [{"displayName": "ws", "id": "id-1"}]
    )
    assert bootstrap.workspace_id_by_name("ws") == "id-1"


def test_workspace_id_by_name_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    """An unknown workspace is an error."""
    monkeypatch.setattr(bootstrap, "api_values", lambda *args: [])
    with pytest.raises(SystemExit):
        bootstrap.workspace_id_by_name("ws")


def test_lakehouse_ids(monkeypatch: pytest.MonkeyPatch) -> None:
    """Lakehouse ids are resolved from the workspace items."""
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
    """A missing requested lakehouse is an error."""
    monkeypatch.setattr(
        bootstrap,
        "api_values",
        lambda *args: [{"type": "Lakehouse", "displayName": "lh_bronze", "id": "b"}],
    )
    with pytest.raises(SystemExit):
        bootstrap.lakehouse_ids("ws", ["lh_bronze", "lh_silver"])


def test_ensure_files_config_creates_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    """A missing Files/_config directory is created."""
    calls: list[tuple[str, ...]] = []

    def fake_fab(*args: str) -> dict[str, object]:
        calls.append(args)
        return {}

    monkeypatch.setattr(bootstrap, "ls_names", lambda _: set())
    monkeypatch.setattr(bootstrap, "fab", fake_fab)
    path: str = bootstrap.ensure_files_config("ws/lh.Lakehouse")
    assert path == "ws/lh.Lakehouse/Files/_config"
    assert calls == [("mkdir", "ws/lh.Lakehouse/Files/_config")]


def test_ensure_files_config_skips_existing(monkeypatch: pytest.MonkeyPatch) -> None:
    """An existing Files/_config directory is not recreated."""
    calls: list[tuple[str, ...]] = []

    def fake_fab(*args: str) -> dict[str, object]:
        calls.append(args)
        return {}

    monkeypatch.setattr(bootstrap, "ls_names", lambda _: {"_config"})
    monkeypatch.setattr(bootstrap, "fab", fake_fab)
    path: str = bootstrap.ensure_files_config("ws/lh.Lakehouse")
    assert path == "ws/lh.Lakehouse/Files/_config"
    assert calls == []


def test_ensure_files_reference_creates_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    """A missing Files/reference directory is created."""
    calls: list[tuple[str, ...]] = []

    def fake_fab(*args: str) -> dict[str, object]:
        calls.append(args)
        return {}

    monkeypatch.setattr(bootstrap, "ls_names", lambda _: set())
    monkeypatch.setattr(bootstrap, "fab", fake_fab)
    path: str = bootstrap.ensure_files_reference("ws/lh.Lakehouse")
    assert path == "ws/lh.Lakehouse/Files/reference"
    assert calls == [("mkdir", "ws/lh.Lakehouse/Files/reference")]


def test_ensure_files_reference_skips_existing(monkeypatch: pytest.MonkeyPatch) -> None:
    """An existing Files/reference directory is not recreated."""
    calls: list[tuple[str, ...]] = []

    def fake_fab(*args: str) -> dict[str, object]:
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


def test_load_config_uses_profile(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The profile name selects ``conf/<profile>.toml``."""
    (tmp_path / "dataplatform.toml").write_text('workspace = "ws_test"\n', encoding="utf-8")
    monkeypatch.setattr(bootstrap, "CONFIG_DIR", tmp_path)
    assert bootstrap.load_config("dataplatform")["workspace"] == "ws_test"
