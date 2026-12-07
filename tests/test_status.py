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
    """Build a completed process with a JSON payload."""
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
    """Build a fake runner that answers every command the status uses."""

    def run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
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
    report = status.collect("analytics", runner=_runner(seen, exists_message="false"))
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
    report = status.collect(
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


def test_download_summary_returns_none_on_failure() -> None:
    """A failed download is reported as unknown, not as an exception."""
    assert status.download_summary("ws_analytics_dev", runner=_runner([], cp_code=1)) is None


def test_download_summary_returns_none_for_invalid_json() -> None:
    """Malformed JSON is reported as unknown."""

    def run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        Path(cmd[3]).write_text("not json", encoding="utf-8")
        return _proc({})

    assert status.download_summary("ws_analytics_dev", runner=run) is None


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
    """``--json`` prints the raw report."""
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
        return report

    monkeypatch.setattr(status, "collect", fake_collect)
    assert status.main(["--profile", "dataplatform", "--json"]) == 0
    captured = capsys.readouterr()
    assert '"workspace": "ws_dataplatform_dev"' in captured.out
