"""Tests for the shared Fabric CLI helpers."""

from __future__ import annotations

import json
import subprocess
from typing import Any

import fabric_cli
import pytest


def _proc(
    payload: dict[str, Any] | None = None,
    *,
    code: int = 0,
    stdout: str | None = None,
    stderr: str = "",
) -> subprocess.CompletedProcess[str]:
    """Build a completed process with a JSON payload.

    Args:
        payload: Payload value.
        code: Process exit code.
        stdout: Standard output text.
        stderr: Standard error text.

    Returns:
        Result of ``_proc``.
    """
    text: str = stdout if stdout is not None else json.dumps(payload or {})
    return subprocess.CompletedProcess(args=["fab"], returncode=code, stdout=text, stderr=stderr)


def test_run_fab_appends_json_and_parses_the_envelope() -> None:
    """The helper requests JSON and returns the parsed envelope."""
    seen: list[list[str]] = []

    def runner(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        """Test helper ``runner``.

        Args:
            cmd: Command arguments.

        Returns:
            Result of ``runner``.
        """
        seen.append(cmd)
        return _proc({"result": {"message": "true"}})

    envelope: Any = fabric_cli.run_fab(["exists", "ws.Workspace"], runner=runner)
    assert envelope["result"]["message"] == "true"
    assert seen == [["fab", "exists", "ws.Workspace", "--json"]]


def test_run_fab_raises_on_failure() -> None:
    """A non-zero exit raises with the command and the detail."""
    with pytest.raises(fabric_cli.FabricError):
        fabric_cli.run_fab(["ls"], runner=lambda cmd: _proc(code=1, stderr="boom"))


def test_run_fab_raises_on_non_json() -> None:
    """Non-JSON output is an error, not a silent empty envelope."""
    with pytest.raises(fabric_cli.FabricError):
        fabric_cli.run_fab(["ls"], runner=lambda cmd: _proc(stdout="not json"))


def test_exists_reads_the_message() -> None:
    """``exists`` treats only literal true/false messages as answers."""

    def runner(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        """Test helper ``runner``.

        Args:
            cmd: Command arguments.

        Returns:
            Result of ``runner``.
        """
        return _proc({"result": {"message": "false"}})

    assert fabric_cli.exists(
        "ws.Workspace", runner=lambda cmd: _proc({"result": {"message": "true"}})
    )
    assert not fabric_cli.exists("ws.Workspace", runner=runner)


def test_exists_raises_on_malformed_output() -> None:
    """An empty or unexpected message fails closed instead of meaning absent."""

    def runner_for(payload: dict[str, Any]) -> fabric_cli.Runner:
        """Test helper ``runner_for``.

        Args:
            payload: Payload value.

        Returns:
            Result of ``runner_for``.
        """

        def runner(cmd: list[str]) -> subprocess.CompletedProcess[str]:
            """Test helper ``runner``.

            Args:
                cmd: Command arguments.

            Returns:
                Result of ``runner``.
            """
            return _proc(payload)

        return runner

    for payload in ({}, {"result": {"message": ""}}, {"result": {"message": "yes"}}):
        with pytest.raises(fabric_cli.FabricError):
            fabric_cli.exists("ws.Workspace", runner=runner_for(payload))


def test_ls_names_and_entries() -> None:
    """Listing returns object entries and names."""

    def runner(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        """Test helper ``runner``.

        Args:
            cmd: Command arguments.

        Returns:
            Result of ``runner``.
        """
        return _proc({"result": {"data": [{"name": "a"}, {"name": "b"}]}})

    assert fabric_cli.ls_names("ws.Workspace", runner=runner) == {"a", "b"}
    assert len(fabric_cli.ls_entries("ws.Workspace", runner=runner)) == 2


def test_ls_raises_on_malformed_entries() -> None:
    """Malformed listing payloads raise instead of silently returning empty data."""

    def runner_for(payload: dict[str, Any]) -> fabric_cli.Runner:
        """Test helper ``runner_for``.

        Args:
            payload: Payload value.

        Returns:
            Result of ``runner_for``.
        """

        def runner(cmd: list[str]) -> subprocess.CompletedProcess[str]:
            """Test helper ``runner``.

            Args:
                cmd: Command arguments.

            Returns:
                Result of ``runner``.
            """
            return _proc(payload)

        return runner

    for payload in (
        {"result": {"data": "nope"}},
        {"result": {"data": [{"name": "a"}, "junk"]}},
    ):
        with pytest.raises(fabric_cli.FabricError):
            fabric_cli.ls_entries("ws.Workspace", runner=runner_for(payload))
    with pytest.raises(fabric_cli.FabricError):
        fabric_cli.ls_names(
            "ws.Workspace",
            runner=runner_for({"result": {"data": [{"name": "a"}, {"other": "x"}]}}),
        )


def test_run_raw_does_not_append_json() -> None:
    """Raw runs leave the command untouched."""
    seen: list[list[str]] = []

    def runner(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        """Test helper ``runner``.

        Args:
            cmd: Command arguments.

        Returns:
            Result of ``runner``.
        """
        seen.append(cmd)
        return _proc(code=0)

    fabric_cli.run_raw(["cp", "a", "b"], runner=runner)
    assert seen == [["fab", "cp", "a", "b"]]
