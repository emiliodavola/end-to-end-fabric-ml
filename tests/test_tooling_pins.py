"""Tests that local pre-commit tooling pins match the locked toolchain."""

from __future__ import annotations

import tomllib
from pathlib import Path
from typing import Any

import yaml

ROOT: Path = Path(__file__).resolve().parents[1]


def _locked_ruff_version() -> str:
    """Return the Ruff version pinned in ``uv.lock``.

    Returns:
        The locked Ruff version without a leading ``v``.
    """
    lock: dict[str, Any] = tomllib.loads((ROOT / "uv.lock").read_text(encoding="utf-8"))
    for package in lock["package"]:
        if package["name"] == "ruff":
            return str(package["version"])
    raise AssertionError("uv.lock does not pin ruff")


def _ruff_pre_commit_repo() -> dict[str, Any]:
    """Return the Ruff repository entry from the pre-commit configuration.

    Returns:
        The parsed ``ruff-pre-commit`` repository mapping.
    """
    config: dict[str, Any] = yaml.safe_load(
        (ROOT / ".pre-commit-config.yaml").read_text(encoding="utf-8")
    )
    for repo in config["repos"]:
        if str(repo["repo"]).endswith("ruff-pre-commit"):
            return dict(repo)
    raise AssertionError("pre-commit config does not define the ruff-pre-commit repo")


def test_pre_commit_ruff_revision_matches_locked_version() -> None:
    """The pre-commit Ruff pin matches the locked Ruff version CI runs."""
    locked: str = _locked_ruff_version()
    repo: dict[str, Any] = _ruff_pre_commit_repo()
    assert repo["rev"] == f"v{locked}"
