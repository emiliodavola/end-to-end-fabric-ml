"""Tests for the read-only workspace status."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import Any

import pytest
import status


def _proc(
    payload: dict[str, object] | None = None,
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


def _runner(
    seen: list[list[str]],
    *,
    exists_message: str = "true",
    items: tuple[str, ...] = ("ml.Folder", "ops.Folder"),
    runs: tuple[dict[str, object], ...] = ({"id": "run-1"},),
    summary: dict[str, object] | None = None,
    cp_code: int = 0,
) -> status.fabric_cli.Runner:
    """Build a fake runner that answers every command the status uses.

    Args:
        seen: Recorded commands.
        exists_message: Value passed as ``exists_message``.
        items: Value passed as ``items``.
        runs: Value passed as ``runs``.
        summary: Value passed as ``summary``.
        cp_code: Value passed as ``cp_code``.

    Returns:
        Result of ``_runner``.
    """

    def run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        """Run the fake command runner.

        Args:
            cmd: Command arguments.

        Returns:
            Result of ``run``.
        """
        seen.append(cmd)
        if cmd[1] == "exists":
            return _proc({"result": {"message": exists_message}})
        if cmd[1] == "ls":
            return _proc({"result": {"data": [{"name": name} for name in items]}})
        if cmd[1] == "job":
            return _proc({"result": {"data": list(runs)}})
        if cmd[1] == "cp":
            if cp_code == 0 and summary is not None:
                Path(cmd[3]).write_text(json.dumps(summary), encoding="utf-8")
            return _proc({}, code=cp_code)
        return _proc({}, code=1)

    return run


def test_collect_reports_an_absent_workspace() -> None:
    """An absent workspace is reported without listing or copying."""
    seen: list[list[str]] = []
    report: Any = status.collect("analytics", runner=_runner(seen, exists_message="false"))
    assert report["exists"] is False
    assert report["items"] == []
    assert report["serving"] is None
    assert [cmd[1] for cmd in seen] == ["exists"]


def test_collect_reports_items_schedule_and_serving() -> None:
    """A present workspace reports items, scheduled runs and the summary."""
    seen: list[list[str]] = []
    summary: dict[str, object] = {
        "status": "issued",
        "origin": "2026-08-01T03:00:00",
        "lag_minutes": 0,
        "lag_alert": False,
    }
    report: Any = status.collect(
        "analytics",
        runner=_runner(seen, summary=summary),
    )
    assert report["exists"] is True
    assert report["items"] == ["ml.Folder", "ops.Folder"]
    assert report["schedule"] == [{"id": "run-1"}]
    assert report["serving"] == summary
    assert [
        "fab",
        "job",
        "run-list",
        "ws_analytics_dev.Workspace/ml.Folder/Serve_Forecast.Notebook",
        "--schedule",
        "--json",
    ] in seen


def test_download_summary_returns_none_when_the_summary_is_absent() -> None:
    """A genuinely missing summary file is reported as unknown."""

    def run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        """Run the fake command runner.

        Args:
            cmd: Command arguments.

        Returns:
            Result of ``run``.
        """
        if cmd[1] == "exists":
            return _proc({"result": {"message": "false"}})
        raise AssertionError(f"unexpected command: {cmd}")

    assert status.download_summary("ws_analytics_dev", runner=run) is None


def test_download_summary_raises_on_download_failure() -> None:
    """A failed download is a query failure, not an absent summary."""
    with pytest.raises(status.fabric_cli.FabricError):
        status.download_summary("ws_analytics_dev", runner=_runner([], cp_code=1))


def test_download_summary_raises_for_invalid_json() -> None:
    """Malformed JSON is a query failure, not an absent summary."""

    def run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        """Run the fake command runner.

        Args:
            cmd: Command arguments.

        Returns:
            Result of ``run``.
        """
        if cmd[1] == "exists":
            return _proc({"result": {"message": "true"}})
        Path(cmd[3]).write_text("not json", encoding="utf-8")
        return _proc({})

    with pytest.raises(status.fabric_cli.FabricError):
        status.download_summary("ws_analytics_dev", runner=run)


def test_job_runs_raises_on_query_failure() -> None:
    """An authentication/CLI failure is surfaced instead of becoming zero runs."""
    with pytest.raises(status.fabric_cli.FabricError):
        status.job_runs(
            "ws_analytics_dev.Workspace/ml.Folder/Serve_Forecast.Notebook",
            runner=lambda cmd: _proc(code=1, stderr="auth failed"),
        )


def test_main_returns_nonzero_on_query_failure(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Status exits nonzero and writes the error when a Fabric query fails.

    Args:
        capsys: Pytest standard stream capture fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """

    def failing_collect(
        profile: str, *, runner: status.fabric_cli.Runner | None = None
    ) -> dict[str, Any]:
        """Raise the configured failure.

        Args:
            profile: Value passed as ``profile``.
            runner: Command runner callable.

        Returns:
            Result of ``failing_collect``.
        """
        raise status.fabric_cli.FabricError("auth failed")

    monkeypatch.setattr(status, "collect", failing_collect)
    assert status.main(["--profile", "analytics", "--json"]) == 1
    captured: Any = capsys.readouterr()
    assert "auth failed" in captured.err


def test_collect_uses_profile_configuration_for_serving_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Serving schedule and summary paths come from ``conf/<profile>.toml``.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
    (tmp_path / "analytics.toml").write_text(
        'workspace = "ws_custom"\n[status]\n'
        'serving_item = "custom.Folder/Custom_Serve.Notebook"\n'
        'summary_path = "custom.Folder/lh.Lakehouse/Files/_serve_log/custom.json"\n',
        encoding="utf-8",
    )
    monkeypatch.setattr(status, "CONFIG_DIR", tmp_path)
    seen: list[list[str]] = []
    summary: dict[str, object] = {"status": "issued", "origin": "2026-08-01T03:00:00"}
    report: Any = status.collect(
        "analytics", runner=_runner(seen, items=("custom.Folder",), summary=summary)
    )
    assert report["schedule"] == [{"id": "run-1"}]
    assert report["serving"] == summary
    assert [
        "fab",
        "job",
        "run-list",
        "ws_custom.Workspace/custom.Folder/Custom_Serve.Notebook",
        "--schedule",
        "--json",
    ] in seen
    assert any(
        cmd[1] == "cp"
        and cmd[2] == "ws_custom.Workspace/custom.Folder/lh.Lakehouse/Files/_serve_log/custom.json"
        for cmd in seen
    )


def test_render_includes_the_serving_lag() -> None:
    """The human report exposes the watermark fields."""
    report: dict[str, object] = {
        "profile": "analytics",
        "workspace": "ws_analytics_dev",
        "exists": True,
        "items": ["ml.Folder"],
        "schedule": [{"id": "run-1"}],
        "serving": {
            "status": "issued",
            "origin": "2026-08-01T03:00:00",
            "lag_minutes": 90,
            "lag_alert": True,
        },
    }
    text: str = status.render(report)
    assert "workspace: ws_analytics_dev" in text
    assert "lag_minutes: 90" in text
    assert "lag_alert: True" in text


def test_main_json_prints_the_report(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """``--json`` prints the raw report.

    Args:
        capsys: Pytest standard stream capture fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
    report: dict[str, Any] = {
        "profile": "dataplatform",
        "workspace": "ws_dataplatform_dev",
        "exists": False,
        "items": [],
        "schedule": [],
        "serving": None,
    }

    def fake_collect(
        profile: str, *, runner: status.fabric_cli.Runner | None = None
    ) -> dict[str, Any]:
        """Return a fake value for the test.

        Args:
            profile: Value passed as ``profile``.
            runner: Command runner callable.

        Returns:
            Result of ``fake_collect``.
        """
        return report

    monkeypatch.setattr(status, "collect", fake_collect)
    assert status.main(["--profile", "dataplatform", "--json"]) == 0
    captured: Any = capsys.readouterr()
    assert '"workspace": "ws_dataplatform_dev"' in captured.out
