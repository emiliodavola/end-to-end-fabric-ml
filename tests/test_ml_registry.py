"""Tests for the ML registry folder provisioning."""

from __future__ import annotations

from typing import Any

import ml_registry
import pytest


def test_registry_settings_reads_the_block() -> None:
    """The folder, experiment and model come from the [ml] block."""
    folder: Any
    experiment: Any
    model: Any
    folder, experiment, model = ml_registry.registry_settings(
        {"folder": "ml/registry", "experiment": "demand", "model": "demand"}
    )
    assert folder == "ml/registry"
    assert experiment == "demand"
    assert model == "demand"


def test_registry_settings_requires_all_values() -> None:
    """An incomplete [ml] block is an error."""
    with pytest.raises(SystemExit):
        ml_registry.registry_settings({"folder": "ml/registry"})


def test_resolve_folder_id_walks_nested_folders() -> None:
    """The nested path resolves through parentFolderId."""
    folders: list[Any] = [
        {"id": "ml-id", "displayName": "ml"},
        {"id": "ops-id", "displayName": "ops"},
        {"id": "registry-id", "displayName": "registry", "parentFolderId": "ml-id"},
    ]
    assert ml_registry.resolve_folder_id(folders, "ml") == "ml-id"
    assert ml_registry.resolve_folder_id(folders, "ml/registry") == "registry-id"
    with pytest.raises(SystemExit):
        ml_registry.resolve_folder_id(folders, "ml/missing")


def test_item_action_creates_moves_or_keeps() -> None:
    """The existing item is moved only when it is outside the target folder."""
    assert ml_registry.item_action(None, "registry-id") == "create"
    assert ml_registry.item_action({"folderId": "registry-id"}, "registry-id") == "exists"
    assert ml_registry.item_action({"folderId": "root"}, "registry-id") == "move"
    assert ml_registry.item_action({}, "registry-id") == "move"


def test_main_returns_nonzero_on_fabric_error(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A Fabric CLI failure is reported as a clean nonzero exit.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest capture fixture.
    """

    def fail(_name: str) -> str:
        """Raise the simulated Fabric failure.

        Args:
            _name: Workspace display name.

        Returns:
            Never returns; raises ``FabricError``.
        """
        raise ml_registry.fabric_cli.FabricError("fab failed")

    monkeypatch.setattr(ml_registry, "workspace_id_by_name", fail)
    assert ml_registry.main(["--profile", "analytics"]) == 1
    assert "fab failed" in capsys.readouterr().err


def test_ml_registry_rejects_profile_traversal(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Profile traversal is rejected before reading configuration or calling Fabric.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest capture fixture.
    """
    monkeypatch.setattr(ml_registry, "workspace_id_by_name", lambda _: pytest.fail("called"))
    with pytest.raises(ValueError, match="invalid profile"):
        ml_registry.load_config("../evil")
    assert ml_registry.main(["--profile", "../evil"]) == 1
    assert "invalid profile" in capsys.readouterr().err
