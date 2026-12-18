"""Small shared wrapper around the Fabric CLI.

The CLI returns a JSON envelope; these helpers parse the pieces the operations
scripts need and keep the subprocess boundary injectable for tests.
"""

from __future__ import annotations

import json
import subprocess
from collections.abc import Callable
from typing import Any

type Runner = Callable[[list[str]], subprocess.CompletedProcess[str]]
DEFAULT_TIMEOUT_SECONDS: float = 120.0


class FabricError(RuntimeError):
    """Raised when a Fabric CLI command fails or returns invalid output."""


def default_runner(cmd: list[str]) -> subprocess.CompletedProcess[str]:
    """Run a command and capture its output with a bounded timeout.

    Args:
        cmd: Command and arguments.

    Returns:
        The completed process.

    Raises:
        subprocess.TimeoutExpired: If the command exceeds the timeout.
    """
    return subprocess.run(
        cmd,
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=DEFAULT_TIMEOUT_SECONDS,
    )


def run_fab(args: list[str], *, runner: Runner | None = None) -> dict[str, Any]:
    """Run ``fab ... --json`` and return the parsed envelope.

    Args:
        args: CLI arguments after ``fab``.
        runner: Subprocess runner; defaults to the real CLI.

    Returns:
        The parsed JSON envelope.

    Raises:
        FabricError: If the command fails, times out, or does not return JSON.
    """
    cmd: list[str] = ["fab", *args, "--json"]
    run: Runner = runner or default_runner
    try:
        proc: subprocess.CompletedProcess[str] = run(cmd)
    except FileNotFoundError as exc:
        raise FabricError("`fab` not found; run the script with `uv run python ...`") from exc
    except subprocess.TimeoutExpired as exc:
        raise FabricError(f"fab timed out: {' '.join(cmd)}") from exc
    if proc.returncode != 0:
        detail: str = (proc.stderr or proc.stdout).strip()
        raise FabricError(f"fab failed: {' '.join(cmd)}: {detail}")
    try:
        envelope: dict[str, Any] = json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        raise FabricError(f"fab returned non-JSON output: {proc.stdout!r}") from exc
    if not isinstance(envelope, dict):
        raise FabricError(f"fab returned a non-object JSON payload: {proc.stdout!r}")
    return envelope


def run_raw(args: list[str], *, runner: Runner | None = None) -> subprocess.CompletedProcess[str]:
    """Run a ``fab`` command without JSON parsing.

    Args:
        args: CLI arguments after ``fab``.
        runner: Subprocess runner; defaults to the real CLI.

    Returns:
        The completed process.

    Raises:
        FabricError: If ``fab`` is not installed or the command times out.
    """
    cmd: list[str] = ["fab", *args]
    run: Runner = runner or default_runner
    try:
        return run(cmd)
    except FileNotFoundError as exc:
        raise FabricError("`fab` not found; run the script with `uv run python ...`") from exc
    except subprocess.TimeoutExpired as exc:
        raise FabricError(f"fab timed out: {' '.join(cmd)}") from exc


def _result(envelope: dict[str, Any]) -> dict[str, Any]:
    """Return the envelope's ``result`` object or raise on a malformed shape.

    Args:
        envelope: Parsed ``fab --json`` envelope.

    Returns:
        The ``result`` mapping.

    Raises:
        FabricError: If ``result`` is missing or not an object.
    """
    result: Any = envelope.get("result")
    if not isinstance(result, dict):
        raise FabricError(f"fab returned a malformed envelope: missing result object: {envelope!r}")
    return result


def exists(path: str, *, runner: Runner | None = None) -> bool:
    """Return whether a workspace path exists, failing closed on bad output.

    Args:
        path: Workspace path, for example ``ws.Workspace/item.Notebook``.
        runner: Subprocess runner.

    Returns:
        ``True`` only when Fabric reports the literal ``true``; ``False`` only
        for the literal ``false``.

    Raises:
        FabricError: If the response is malformed or reports anything else.
    """
    envelope: dict[str, Any] = run_fab(["exists", path], runner=runner)
    message: str = str(_result(envelope).get("message", "")).strip().lower()
    if message == "true":
        return True
    if message == "false":
        return False
    raise FabricError(
        f"fab exists returned an unexpected response for {path!r}: {message!r} "
        "(expected 'true' or 'false')"
    )


def ls_entries(path: str, *, runner: Runner | None = None) -> list[dict[str, Any]]:
    """Return the raw entries visible at a workspace path.

    Args:
        path: Workspace path.
        runner: Subprocess runner.

    Returns:
        The entries as dictionaries.

    Raises:
        FabricError: If the payload is not a list of object entries.
    """
    envelope: dict[str, Any] = run_fab(["ls", path], runner=runner)
    data: Any = _result(envelope).get("data", [])
    if not isinstance(data, list):
        raise FabricError(f"fab ls returned a malformed data payload: {data!r}")
    entries: list[dict[str, Any]] = []
    for entry in data:
        if not isinstance(entry, dict):
            raise FabricError(f"fab ls returned a non-object entry: {entry!r}")
        entries.append(dict(entry))
    return entries


def ls_names(path: str, *, runner: Runner | None = None) -> set[str]:
    """Return the names visible at a workspace path.

    Args:
        path: Workspace path.
        runner: Subprocess runner.

    Returns:
        The entry names.

    Raises:
        FabricError: If an entry is malformed or lacks a string name.
    """
    names: set[str] = set()
    for entry in ls_entries(path, runner=runner):
        name: Any = entry.get("name")
        if not isinstance(name, str) or not name:
            raise FabricError(f"fab ls returned an entry without a valid name: {entry!r}")
        names.add(name)
    return names
