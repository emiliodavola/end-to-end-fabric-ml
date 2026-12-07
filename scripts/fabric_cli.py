"""Small shared wrapper around the Fabric CLI.

The CLI returns a JSON envelope; these helpers parse the pieces the operations
scripts need and keep the subprocess boundary injectable for tests.
"""

from __future__ import annotations

import json
import subprocess
from collections.abc import Callable
from typing import Any

Runner = Callable[[list[str]], subprocess.CompletedProcess[str]]


class FabricError(RuntimeError):
    """Raised when a Fabric CLI command fails or returns invalid output."""


def default_runner(cmd: list[str]) -> subprocess.CompletedProcess[str]:
    """Run a command and capture its output.

    Args:
        cmd: Command and arguments.

    Returns:
        The completed process.
    """
    return subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8")


def run_fab(args: list[str], *, runner: Runner | None = None) -> dict[str, Any]:
    """Run ``fab ... --json`` and return the parsed envelope.

    Args:
        args: CLI arguments after ``fab``.
        runner: Subprocess runner; defaults to the real CLI.

    Returns:
        The parsed JSON envelope.

    Raises:
        FabricError: If the command fails or does not return JSON.
    """
    cmd: list[str] = ["fab", *args, "--json"]
    run: Runner = runner or default_runner
    try:
        proc: subprocess.CompletedProcess[str] = run(cmd)
    except FileNotFoundError as exc:
        raise FabricError("`fab` not found; run the script with `uv run python ...`") from exc
    if proc.returncode != 0:
        detail: str = (proc.stderr or proc.stdout).strip()
        raise FabricError(f"fab failed: {' '.join(cmd)}: {detail}")
    try:
        envelope: dict[str, Any] = json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        raise FabricError(f"fab returned non-JSON output: {proc.stdout!r}") from exc
    return envelope


def run_raw(args: list[str], *, runner: Runner | None = None) -> subprocess.CompletedProcess[str]:
    """Run a ``fab`` command without JSON parsing.

    Args:
        args: CLI arguments after ``fab``.
        runner: Subprocess runner; defaults to the real CLI.

    Returns:
        The completed process.

    Raises:
        FabricError: If ``fab`` is not installed.
    """
    cmd: list[str] = ["fab", *args]
    run: Runner = runner or default_runner
    try:
        return run(cmd)
    except FileNotFoundError as exc:
        raise FabricError("`fab` not found; run the script with `uv run python ...`") from exc


def exists(path: str, *, runner: Runner | None = None) -> bool:
    """Return whether a workspace path exists.

    Args:
        path: Workspace path, for example ``ws.Workspace/item.Notebook``.
        runner: Subprocess runner.

    Returns:
        ``True`` when Fabric reports the path.
    """
    envelope: dict[str, Any] = run_fab(["exists", path], runner=runner)
    message: str = str(envelope.get("result", {}).get("message", "")).strip().lower()
    return message == "true"


def ls_entries(path: str, *, runner: Runner | None = None) -> list[dict[str, Any]]:
    """Return the raw entries visible at a workspace path.

    Args:
        path: Workspace path.
        runner: Subprocess runner.

    Returns:
        The entries, ignoring anything that is not an object.
    """
    envelope: dict[str, Any] = run_fab(["ls", path], runner=runner)
    data: Any = envelope.get("result", {}).get("data", [])
    if not isinstance(data, list):
        return []
    return [dict(entry) for entry in data if isinstance(entry, dict)]


def ls_names(path: str, *, runner: Runner | None = None) -> set[str]:
    """Return the names visible at a workspace path.

    Args:
        path: Workspace path.
        runner: Subprocess runner.

    Returns:
        The entry names.
    """
    return {str(entry["name"]) for entry in ls_entries(path, runner=runner) if "name" in entry}
