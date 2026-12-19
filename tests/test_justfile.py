"""Tests for the portable justfile, its recipes and its Ubuntu CI validation."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import yaml

ROOT: Path = Path(__file__).resolve().parents[1]
JUSTFILE: Path = ROOT / "justfile"
CI_WORKFLOW: Path = ROOT / ".github" / "workflows" / "ci.yml"
EXPECTED_RECIPES: frozenset[str] = frozenset(
    {
        "default",
        "bootstrap",
        "deploy",
        "status",
        "status-all",
        "upload-configs",
        "maintenance",
        "destroy",
        "destroy-all",
        "versions",
        "test",
        "lint",
    }
)
EXPECTED_SCRIPTS: frozenset[str] = frozenset(
    {
        "bootstrap.py",
        "deploy.py",
        "status.py",
        "upload_configs.py",
        "maintenance.py",
        "destroy.py",
        "destroy_all.py",
        "versions.py",
        "check_conventions.py",
    }
)
RECIPE_PATTERN: re.Pattern[str] = re.compile(r"^([a-z][a-z0-9-]*)(?: [^:]*)?:$")
SHA_PATTERN: re.Pattern[str] = re.compile(r"^[0-9a-f]{40}$")


def _recipes(text: str) -> set[str]:
    """Return the recipe names declared in a justfile.

    Args:
        text: Justfile content.

    Returns:
        Recipe names declared at column zero.
    """
    names: set[str] = set()
    for line in text.splitlines():
        match: re.Match[str] | None = RECIPE_PATTERN.match(line)
        if match is not None:
            names.add(match.group(1))
    return names


def test_justfile_declares_expected_recipes_and_existing_scripts() -> None:
    """Every expected recipe is present and every wrapped script exists."""
    text: str = JUSTFILE.read_text(encoding="utf-8")
    assert _recipes(text) == set(EXPECTED_RECIPES)
    scripts: set[str] = set(re.findall(r"scripts/[A-Za-z0-9_]+\.py", text))
    assert {Path(script).name for script in scripts} == set(EXPECTED_SCRIPTS)
    for script in sorted(scripts):
        assert (ROOT / script).is_file(), script


def test_justfile_uses_portable_posix_and_windows_shells() -> None:
    """POSIX shells run Unix recipes; pwsh runs Windows recipes."""
    text: str = JUSTFILE.read_text(encoding="utf-8")
    assert 'set shell := ["sh", "-cu"]' in text
    assert 'set windows-shell := ["pwsh", "-NoProfile", "-Command"]' in text
    assert 'set shell := ["pwsh"' not in text


def test_justfile_recipe_bodies_are_shell_agnostic() -> None:
    """Recipes only call uv or just and contain no PowerShell-only commands."""
    text: str = JUSTFILE.read_text(encoding="utf-8")
    body_lines: list[str] = [
        line.strip() for line in text.splitlines() if line.startswith("    ") and line.strip()
    ]
    assert body_lines
    for line in body_lines:
        assert line.startswith(("uv run ", "@just --list")), line
        assert "pwsh" not in line


def test_justfile_quotes_every_recipe_argument_interpolation() -> None:
    """No raw recipe argument is concatenated into the shell command."""
    text: str = JUSTFILE.read_text(encoding="utf-8")
    interpolations: list[str] = re.findall(r"\{\{\s*(.*?)\s*\}\}", text)
    argument_interpolations: list[str] = [
        expr
        for expr in interpolations
        if any(name in expr for name in ("profile", "types", "workspace", "extra"))
    ]
    assert argument_interpolations
    for expr in argument_interpolations:
        assert expr.startswith("quote("), expr
    assert "set lists" in text
    assert "set unstable" in text


def test_ci_validates_justfile_recipes_on_ubuntu() -> None:
    """CI installs a pinned just and dry-runs every recipe on Ubuntu."""
    loaded: Any = yaml.safe_load(CI_WORKFLOW.read_text(encoding="utf-8"))
    assert isinstance(loaded, dict)
    workflow: dict[str, Any] = {str(key): value for key, value in loaded.items()}
    job: dict[str, Any] = workflow["jobs"]["justfile"]
    assert job["runs-on"] == "ubuntu-latest"
    steps: list[dict[str, Any]] = list(job["steps"])
    checkout: dict[str, Any] = next(
        step for step in steps if str(step.get("name", "")).startswith("Check out")
    )
    assert checkout["uses"].startswith("actions/checkout@")
    assert SHA_PATTERN.match(checkout["uses"].split("@", 1)[1])
    assert checkout["with"]["persist-credentials"] is False
    install: dict[str, Any] = next(
        step for step in steps if "Install just" in str(step.get("name", ""))
    )
    assert install["uses"].startswith("extractions/setup-just@")
    assert SHA_PATTERN.match(install["uses"].split("@", 1)[1])
    assert install["with"]["just-version"] == "1.59.0"
    run: str = "\n".join(str(step.get("run", "")) for step in steps)
    assert "just --list" in run
    for name in sorted(EXPECTED_RECIPES - {"default"}):
        assert f"just --dry-run {name}" in run
