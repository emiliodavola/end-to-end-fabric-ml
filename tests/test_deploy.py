"""Tests for the idempotent ``fabric-cicd`` deployment script."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import deploy
import pytest


def test_parse_args_defaults() -> None:
    """The deploy defaults target the Notebook type, DEV and dataplatform."""
    args = deploy.parse_args([])
    assert args.environment == "DEV"
    assert args.profile == "dataplatform"
    assert deploy.parse_types(str(args.types)) == ["Notebook"]


def test_profile_root_is_under_fabric() -> None:
    """The analytics profile will live next to dataplatform under fabric/."""
    assert deploy.profile_root("analytics") == deploy.ROOT / "fabric" / "analytics"


def test_parse_types_splits_and_strips() -> None:
    """A comma-separated item-type list is split and trimmed."""
    assert deploy.parse_types(" Notebook , Lakehouse ") == ["Notebook", "Lakehouse"]


def test_parse_types_rejects_empty() -> None:
    """An empty item-type list is an error, not a full-workspace guess."""
    with pytest.raises(SystemExit):
        deploy.parse_types(" , ")


def test_clean_generated_caches_removes_pycache_and_bytecode(tmp_path: Path) -> None:
    """Local Python caches are removed before publication."""
    item: Path = tmp_path / "Item.Notebook"
    cache: Path = item / "__pycache__"
    cache.mkdir(parents=True)
    (cache / "notebook-content.cpython-312.pyc").write_bytes(b"cache")
    stray: Path = item / "stray.pyc"
    stray.write_bytes(b"stray")

    assert deploy.clean_generated_caches(tmp_path) == 2
    assert not cache.exists()
    assert not stray.exists()


def test_azure_cli_hint_reports_missing_cli(monkeypatch: pytest.MonkeyPatch) -> None:
    """A missing az with no service-principal variables produces a hint."""
    monkeypatch.setattr(deploy.shutil, "which", lambda _: None)
    hint: str | None = deploy.azure_cli_hint({})
    assert hint is not None
    assert "az" in hint


def test_azure_cli_hint_is_quiet_with_cli(monkeypatch: pytest.MonkeyPatch) -> None:
    """An az on PATH suppresses the hint."""
    monkeypatch.setattr(deploy.shutil, "which", lambda _: "az")
    assert deploy.azure_cli_hint({}) is None


def test_azure_cli_dirs_reads_the_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The CLI root comes from ProgramFiles, not a hardcoded drive."""
    candidate: Path = tmp_path.joinpath(*deploy.AZURE_CLI_SUBPATH)
    candidate.mkdir(parents=True)
    monkeypatch.setattr(deploy.os, "environ", {"ProgramFiles": str(tmp_path)})
    assert deploy.azure_cli_dirs() == [candidate]


def test_ensure_azure_cli_on_path_adds_discovered_dir(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A discovered CLI directory is prepended when az is missing."""
    (tmp_path / "az.cmd").write_text("", encoding="utf-8")
    monkeypatch.setattr(deploy, "azure_cli_dirs", lambda: [tmp_path])
    monkeypatch.setattr(deploy.shutil, "which", lambda _: None)
    monkeypatch.setattr(deploy.os, "environ", {"PATH": "C:\\Windows"})
    assert deploy.ensure_azure_cli_on_path() is True
    assert deploy.os.environ["PATH"].startswith(str(tmp_path))


def test_ensure_azure_cli_on_path_skips_when_az_present(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An az already on PATH is left untouched."""
    monkeypatch.setattr(deploy.shutil, "which", lambda _: "az")
    assert deploy.ensure_azure_cli_on_path() is False


def test_ensure_azure_cli_on_path_skips_when_no_candidate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No discovered directory leaves PATH untouched."""
    monkeypatch.setattr(deploy, "azure_cli_dirs", lambda: [])
    monkeypatch.setattr(deploy.shutil, "which", lambda _: None)
    assert deploy.ensure_azure_cli_on_path() is False


def test_workspace_options_uses_config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Options come from config and point at the dataplatform profile root."""
    fabric_dir: Path = tmp_path / "fabric" / "dataplatform"
    fabric_dir.mkdir(parents=True)
    (fabric_dir / "parameter.yml").write_text("find_replace: []\n", encoding="utf-8")
    monkeypatch.setattr(deploy, "FABRIC_DIR", fabric_dir)
    options: dict[str, Any] = deploy.workspace_options(
        {"workspace": "ws_test"}, environment="DEV", item_types=["Notebook"]
    )
    assert options["workspace_name"] == "ws_test"
    assert options["environment"] == "DEV"
    assert options["item_type_in_scope"] == ["Notebook"]
    assert Path(str(options["repository_directory"])).name == "dataplatform"


def test_workspace_options_requires_parameter_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A missing generated parameter file is an error."""
    fabric_dir: Path = tmp_path / "fabric"
    fabric_dir.mkdir()
    monkeypatch.setattr(deploy, "FABRIC_DIR", fabric_dir)
    with pytest.raises(SystemExit):
        deploy.workspace_options(
            {"workspace": "ws_test"}, environment="DEV", item_types=["Notebook"]
        )


def test_workspace_options_requires_workspace() -> None:
    """A missing workspace name is an error."""
    with pytest.raises(SystemExit):
        deploy.workspace_options({}, environment="DEV", item_types=["Notebook"])


def test_main_publishes_workspace(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """``main`` builds the workspace and publishes every in-scope item."""
    captured: dict[str, Any] = {}
    published: list[object] = []

    class FakeWorkspace:
        """Capture the keyword arguments passed to ``FabricWorkspace``."""

        def __init__(self, **kwargs: Any) -> None:
            captured.update(kwargs)

    fabric_dir: Path = tmp_path / "fabric" / "dataplatform"
    fabric_dir.mkdir(parents=True)
    (fabric_dir / "parameter.yml").write_text("find_replace: []\n", encoding="utf-8")
    monkeypatch.setattr(deploy, "FABRIC_DIR", fabric_dir)
    monkeypatch.setattr(deploy, "profile_root", lambda _: fabric_dir)
    monkeypatch.setattr(deploy, "load_config", lambda *_: {"workspace": "ws_test"})
    monkeypatch.setattr(deploy, "FabricWorkspace", FakeWorkspace)
    monkeypatch.setattr(deploy, "publish_all_items", published.append)
    monkeypatch.setattr(deploy, "DefaultAzureCredential", lambda: "cred")
    monkeypatch.setattr(deploy, "ensure_azure_cli_on_path", lambda: False)
    monkeypatch.setattr(deploy, "azure_cli_hint", lambda: None)
    monkeypatch.setattr(deploy, "clean_generated_caches", lambda _: 0)

    assert deploy.main([]) == 0
    assert captured["workspace_name"] == "ws_test"
    assert captured["token_credential"] == "cred"
    assert captured["item_type_in_scope"] == ["Notebook"]
    assert len(published) == 1


def test_main_publishes_analytics_profile(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """``--profile analytics`` deploys from ``fabric/analytics``."""
    captured: dict[str, Any] = {}
    published: list[object] = []

    class FakeWorkspace:
        """Capture the keyword arguments passed to ``FabricWorkspace``."""

        def __init__(self, **kwargs: Any) -> None:
            captured.update(kwargs)

    fabric_dir: Path = tmp_path / "fabric" / "analytics"
    fabric_dir.mkdir(parents=True)
    (fabric_dir / "parameter.yml").write_text("find_replace: []\n", encoding="utf-8")
    monkeypatch.setattr(deploy, "profile_root", lambda _: fabric_dir)
    monkeypatch.setattr(deploy, "load_config", lambda *_: {"workspace": "ws_analytics_dev"})
    monkeypatch.setattr(deploy, "FabricWorkspace", FakeWorkspace)
    monkeypatch.setattr(deploy, "publish_all_items", published.append)
    monkeypatch.setattr(deploy, "DefaultAzureCredential", lambda: "cred")
    monkeypatch.setattr(deploy, "ensure_azure_cli_on_path", lambda: False)
    monkeypatch.setattr(deploy, "azure_cli_hint", lambda: None)
    monkeypatch.setattr(deploy, "clean_generated_caches", lambda _: 0)

    assert deploy.main(["--profile", "analytics"]) == 0
    assert captured["workspace_name"] == "ws_analytics_dev"
    assert Path(str(captured["repository_directory"])) == fabric_dir
    assert len(published) == 1


def test_workspace_options_analytics_requires_parameter_file(
    tmp_path: Path,
) -> None:
    """The analytics profile root still requires its generated parameter file."""
    analytics: Path = tmp_path / "fabric" / "analytics"
    analytics.mkdir(parents=True)
    with pytest.raises(SystemExit):
        deploy.workspace_options(
            {"workspace": "ws_analytics_dev"},
            environment="DEV",
            item_types=["Notebook"],
            fabric_dir=analytics,
        )
