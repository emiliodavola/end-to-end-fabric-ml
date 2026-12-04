"""Tests for the idempotent ``fabric-cicd`` deployment script."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import deploy
import pytest


def test_parse_args_defaults() -> None:
    """The deploy defaults target the Notebook type in the DEV environment."""
    args = deploy.parse_args([])
    assert args.environment == "DEV"
    assert deploy.parse_types(str(args.types)) == ["Notebook"]


def test_parse_types_splits_and_strips() -> None:
    """A comma-separated item-type list is split and trimmed."""
    assert deploy.parse_types(" Notebook , Lakehouse ") == ["Notebook", "Lakehouse"]


def test_parse_types_rejects_empty() -> None:
    """An empty item-type list is an error, not a full-workspace guess."""
    with pytest.raises(SystemExit):
        deploy.parse_types(" , ")


def test_workspace_options_uses_config() -> None:
    """Options come from config and point at the repository ``fabric/`` directory."""
    options: dict[str, Any] = deploy.workspace_options(
        {"workspace": "ws_test"}, environment="DEV", item_types=["Notebook"]
    )
    assert options["workspace_name"] == "ws_test"
    assert options["environment"] == "DEV"
    assert options["item_type_in_scope"] == ["Notebook"]
    assert Path(str(options["repository_directory"])).name == "fabric"


def test_workspace_options_requires_workspace() -> None:
    """A missing workspace name is an error."""
    with pytest.raises(SystemExit):
        deploy.workspace_options({}, environment="DEV", item_types=["Notebook"])


def test_main_publishes_workspace(monkeypatch: pytest.MonkeyPatch) -> None:
    """``main`` builds the workspace and publishes every in-scope item."""
    captured: dict[str, Any] = {}
    published: list[object] = []

    class FakeWorkspace:
        """Capture the keyword arguments passed to ``FabricWorkspace``."""

        def __init__(self, **kwargs: Any) -> None:
            captured.update(kwargs)

    monkeypatch.setattr(deploy, "load_config", lambda: {"workspace": "ws_test"})
    monkeypatch.setattr(deploy, "FabricWorkspace", FakeWorkspace)
    monkeypatch.setattr(deploy, "publish_all_items", published.append)
    monkeypatch.setattr(deploy, "DefaultAzureCredential", lambda: "cred")

    assert deploy.main([]) == 0
    assert captured["workspace_name"] == "ws_test"
    assert captured["token_credential"] == "cred"
    assert captured["item_type_in_scope"] == ["Notebook"]
    assert len(published) == 1
