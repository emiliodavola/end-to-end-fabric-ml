"""Shared wrapper around the Fabric CLI.

The CLI returns a JSON envelope; these helpers parse the pieces the operations
scripts need and keep the subprocess boundary injectable for tests. All
scripts use this module rather than calling ``subprocess.run`` directly.
"""

from __future__ import annotations

import json
import subprocess
import time
from collections.abc import Callable
from functools import partial
from typing import Any

type Runner = Callable[[list[str]], subprocess.CompletedProcess[str]]
DEFAULT_TIMEOUT_SECONDS: float = 120.0
DEFAULT_READ_RETRIES: int = 2
DEFAULT_RETRY_BACKOFF_SECONDS: float = 0.5
MAX_RETRY_BACKOFF_SECONDS: float = 5.0


class FabricError(RuntimeError):
    """Raised when a Fabric CLI command fails or returns invalid output."""


class _NonRetryableFabricError(FabricError):
    """A Fabric error that retrying cannot fix, such as a missing binary."""


def default_runner(
    cmd: list[str], *, timeout: float = DEFAULT_TIMEOUT_SECONDS
) -> subprocess.CompletedProcess[str]:
    """Run a command and capture its output with a bounded timeout.

    Args:
        cmd: Command and arguments.
        timeout: Maximum seconds to wait for the command.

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
        timeout=timeout,
    )


def _is_read_only(args: list[str]) -> bool:
    """Return whether Fabric CLI arguments represent an idempotent read.

    Args:
        args: CLI arguments after ``fab``.

    Returns:
        ``True`` for supported read-only commands.
    """
    if not args:
        return False
    if args[0] in {"exists", "ls"}:
        return True
    if args[0] == "api" and "get" in args:
        return True
    return len(args) >= 2 and args[0] == "job" and args[1] in {"run-list", "run-status"}


def _run_fab_once(args: list[str], run: Runner) -> dict[str, Any]:
    """Run one ``fab ... --json`` attempt and parse its envelope.

    Args:
        args: CLI arguments after ``fab``.
        run: Prepared subprocess runner.

    Returns:
        The parsed JSON envelope.

    Raises:
        FabricError: If the command fails, times out, or does not return JSON.
    """
    cmd: list[str] = ["fab", *args, "--json"]
    try:
        proc: subprocess.CompletedProcess[str] = run(cmd)
    except FileNotFoundError as exc:
        raise _NonRetryableFabricError(
            "`fab` not found; run the script with `uv run python ...`"
        ) from exc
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


def run_fab(
    args: list[str],
    *,
    runner: Runner | None = None,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
    retries: int | None = None,
    sleep: Callable[[float], None] | None = None,
) -> dict[str, Any]:
    """Run ``fab ... --json`` and return the parsed envelope.

    Read-only commands retry transient failures with bounded exponential
    backoff by default. Mutating commands are attempted once unless the caller
    explicitly requests retries.

    Args:
        args: CLI arguments after ``fab``.
        runner: Subprocess runner; defaults to the real CLI with ``timeout``.
        timeout: Maximum seconds for each subprocess attempt.
        retries: Optional retry count; defaults to read retries for read-only
            commands and zero for mutating commands.
        sleep: Optional sleep function used by retries.

    Returns:
        The parsed JSON envelope.

    Raises:
        FabricError: If the command fails, times out, or does not return JSON.
    """
    if timeout <= 0:
        raise ValueError("timeout must be positive")
    if retries is not None and retries < 0:
        raise ValueError("retries must not be negative")
    effective_retries: int = (
        retries if retries is not None else (DEFAULT_READ_RETRIES if _is_read_only(args) else 0)
    )
    run: Runner = runner if runner is not None else partial(default_runner, timeout=timeout)
    sleep_fn: Callable[[float], None] = time.sleep if sleep is None else sleep
    attempt: int = 0
    while True:
        try:
            return _run_fab_once(args, run)
        except _NonRetryableFabricError:
            raise
        except FabricError:
            if attempt >= effective_retries:
                raise
            delay: float = min(
                DEFAULT_RETRY_BACKOFF_SECONDS * (2**attempt),
                MAX_RETRY_BACKOFF_SECONDS,
            )
            sleep_fn(delay)
            attempt += 1


def run_raw(
    args: list[str],
    *,
    runner: Runner | None = None,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> subprocess.CompletedProcess[str]:
    """Run a ``fab`` command without JSON parsing.

    Args:
        args: CLI arguments after ``fab``.
        runner: Subprocess runner; defaults to the real CLI with ``timeout``.
        timeout: Maximum seconds for the subprocess attempt.

    Returns:
        The completed process.

    Raises:
        FabricError: If ``fab`` is not installed or the command times out.
    """
    if timeout <= 0:
        raise ValueError("timeout must be positive")
    cmd: list[str] = ["fab", *args]
    run: Runner = runner if runner is not None else partial(default_runner, timeout=timeout)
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


def api_values(
    *args: str,
    runner: Runner | None = None,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
    retries: int = DEFAULT_READ_RETRIES,
) -> list[dict[str, Any]]:
    """Return the concatenated ``text.value`` payloads of a ``fab api`` read.

    Args:
        *args: Arguments passed to ``fab api``.
        runner: Subprocess runner.
        timeout: Maximum seconds per attempt.
        retries: Bounded retries for this idempotent read.

    Returns:
        The concatenated object entries.

    Raises:
        FabricError: If the envelope or any chunk is malformed.
    """
    envelope: dict[str, Any] = run_fab(
        ["api", *args], runner=runner, timeout=timeout, retries=retries
    )
    data: Any = _result(envelope).get("data", [])
    if not isinstance(data, list):
        raise FabricError(f"fab api returned a malformed data payload: {data!r}")
    values: list[dict[str, Any]] = []
    for chunk in data:
        if not isinstance(chunk, dict):
            raise FabricError(f"fab api returned a non-object chunk: {chunk!r}")
        text: Any = chunk.get("text")
        if not isinstance(text, dict) or not isinstance(text.get("value"), list):
            raise FabricError(f"fab api returned a malformed text chunk: {chunk!r}")
        for entry in text["value"]:
            if not isinstance(entry, dict):
                raise FabricError(f"fab api returned a non-object value entry: {entry!r}")
            values.append(dict(entry))
    return values


def api_object(
    *args: str,
    runner: Runner | None = None,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
    retries: int = DEFAULT_READ_RETRIES,
) -> dict[str, Any]:
    """Return the single object payload of a ``fab api`` read.

    Some endpoints (for example ``spark/settings``) return the object directly
    instead of wrapping it in ``text.value``.

    Args:
        *args: Arguments forwarded to ``fab api``.
        runner: Subprocess runner.
        timeout: Maximum seconds per attempt.
        retries: Bounded retries for this idempotent read.

    Returns:
        The object payload, or an empty mapping when none is present.

    Raises:
        FabricError: If the envelope or any chunk is malformed.
    """
    envelope: dict[str, Any] = run_fab(
        ["api", *args], runner=runner, timeout=timeout, retries=retries
    )
    data: Any = _result(envelope).get("data", [])
    if not isinstance(data, list):
        raise FabricError(f"fab api returned a malformed data payload: {data!r}")
    for chunk in data:
        if not isinstance(chunk, dict):
            raise FabricError(f"fab api returned a non-object chunk: {chunk!r}")
        text: Any = chunk.get("text")
        if isinstance(text, dict):
            value: Any = text.get("value")
            if isinstance(value, list) and value:
                if not isinstance(value[0], dict):
                    raise FabricError(f"fab api returned a non-object value entry: {value[0]!r}")
                return dict(value[0])
            if not isinstance(value, list):
                return dict(text)
    return {}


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


def ls_entries(path: str | None = None, *, runner: Runner | None = None) -> list[dict[str, Any]]:
    """Return the raw entries visible at the workspace root or a path.

    Args:
        path: Optional workspace path; ``None`` lists the root.
        runner: Subprocess runner.

    Returns:
        The entries as dictionaries.

    Raises:
        FabricError: If the payload is not a list of object entries.
    """
    args: list[str] = ["ls"] if path is None else ["ls", path]
    envelope: dict[str, Any] = run_fab(args, runner=runner)
    data: Any = _result(envelope).get("data", [])
    if not isinstance(data, list):
        raise FabricError(f"fab ls returned a malformed data payload: {data!r}")
    entries: list[dict[str, Any]] = []
    for entry in data:
        if not isinstance(entry, dict):
            raise FabricError(f"fab ls returned a non-object entry: {entry!r}")
        entries.append(dict(entry))
    return entries


def ls_names(path: str | None = None, *, runner: Runner | None = None) -> set[str]:
    """Return the names visible at the workspace root or a path.

    Args:
        path: Optional workspace path; ``None`` lists the root.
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
