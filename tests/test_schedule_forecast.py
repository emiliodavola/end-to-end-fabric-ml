"""Tests for the hourly serving schedule payload."""

from __future__ import annotations

import json
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
import schedule_forecast

ROOT: Path = Path(__file__).resolve().parents[1]


def _proc(payload: dict[str, object], *, code: int = 0) -> subprocess.CompletedProcess[str]:
    """Build a fake successful ``fab`` process.

    Args:
        payload: Payload value.
        code: Process exit code.

    Returns:
        Result of ``_proc``.
    """
    return subprocess.CompletedProcess(
        args=["fab"], returncode=code, stdout=json.dumps(payload), stderr=""
    )


def test_default_end_matches_the_documented_freeze_boundary() -> None:
    """The default schedule ends at the last hour before the D26 freeze."""
    assert schedule_forecast.DEFAULT_END == "2027-01-19T23:00:00"
    end: datetime = datetime.fromisoformat(schedule_forecast.DEFAULT_END)
    assert end < datetime(2027, 1, 20)


def test_default_start_is_computed_from_the_reference_instant() -> None:
    """The start default is explicit and derived from the supplied UTC instant."""
    reference: datetime = datetime(2026, 12, 7, 15, 30, tzinfo=UTC)
    assert schedule_forecast.default_start(reference) == "2026-12-07T00:00:00"


def test_validate_args_rejects_invalid_inputs() -> None:
    """Intervals, reversed dates and unsupported item/profile pairs fail fast."""
    with pytest.raises(ValueError):
        schedule_forecast.validate_args(
            "analytics", "serve", "2026-12-07T00:00:00", "2026-12-08T00:00:00", 0
        )
    with pytest.raises(ValueError):
        schedule_forecast.validate_args(
            "analytics", "serve", "2026-12-08T00:00:00", "2026-12-07T00:00:00", 60
        )
    with pytest.raises(ValueError):
        schedule_forecast.validate_args(
            "analytics", "replay", "2026-12-07T00:00:00", "2026-12-08T00:00:00", 60
        )
    with pytest.raises(ValueError):
        schedule_forecast.validate_args(
            "dataplatform", "serve", "2026-12-07T00:00:00", "2026-12-08T00:00:00", 60
        )
    with pytest.raises(ValueError):
        schedule_forecast.validate_args(
            "unknown", "serve", "2026-12-07T00:00:00", "2026-12-08T00:00:00", 60
        )


def test_existing_schedule_id_returns_none_or_id() -> None:
    """Listing distinguishes no schedule, one schedule and duplicates."""

    def runner_for(rows: list[dict[str, object]]) -> schedule_forecast.fabric_cli.Runner:
        """Test helper ``runner_for``.

        Args:
            rows: Input rows.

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
            return _proc({"result": {"data": rows}})

        return runner

    assert (
        schedule_forecast.existing_schedule_id(
            "ws_analytics_dev",
            "ml.Folder/Serve_Forecast.Notebook",
            runner=runner_for([]),
        )
        is None
    )
    assert (
        schedule_forecast.existing_schedule_id(
            "ws_analytics_dev",
            "ml.Folder/Serve_Forecast.Notebook",
            runner=runner_for([{"id": "sched-1"}]),
        )
        == "sched-1"
    )
    with pytest.raises(schedule_forecast.fabric_cli.FabricError):
        schedule_forecast.existing_schedule_id(
            "ws_analytics_dev",
            "ml.Folder/Serve_Forecast.Notebook",
            runner=runner_for([{"id": "a"}, {"id": "b"}]),
        )


def test_main_creates_once_then_updates_existing_schedule() -> None:
    """A first run creates the schedule; a second run updates the same id."""
    seen: list[list[str]] = []
    state: dict[str, list[dict[str, object]]] = {"schedules": []}

    def runner(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        """Test helper ``runner``.

        Args:
            cmd: Command arguments.

        Returns:
            Result of ``runner``.
        """
        seen.append(cmd)
        if cmd[1:4] == ["job", "run-list", cmd[3]] or "run-list" in cmd:
            return _proc({"result": {"data": state["schedules"]}})
        if "run-sch" in cmd:
            state["schedules"] = [{"id": "sched-1"}]
            return _proc({"result": {"message": "created"}})
        if "run-update" in cmd:
            return _proc({"result": {"message": "updated"}})
        raise AssertionError(f"unexpected command: {cmd}")

    args: list[str] = ["--start", "2026-12-07T00:00:00", "--end", "2026-12-08T00:00:00"]
    assert schedule_forecast.main(args, runner=runner) == 0
    assert any("run-sch" in cmd for cmd in seen)
    seen.clear()
    assert schedule_forecast.main(args, runner=runner) == 0
    assert any("run-update" in cmd for cmd in seen)
    update: list[str] = next(cmd for cmd in seen if "run-update" in cmd)
    assert update[update.index("--id") + 1] == "sched-1"


def test_main_reports_missing_fab() -> None:
    """A missing fab binary returns a clear nonzero result instead of a traceback."""

    def runner(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        """Test helper ``runner``.

        Args:
            cmd: Command arguments.

        Returns:
            Result of ``runner``.
        """
        raise FileNotFoundError("fab")

    result: int = schedule_forecast.main(
        [
            "--dry-run",
        ],
        runner=runner,
    )
    assert result == 0
    result = schedule_forecast.main(
        ["--start", "2026-12-07T00:00:00", "--end", "2026-12-08T00:00:00"],
        runner=runner,
    )
    assert result == 1


def test_load_config_and_main_reject_profile_traversal() -> None:
    """A traversal profile is rejected before reading configuration."""
    with pytest.raises(ValueError, match="invalid profile"):
        schedule_forecast.load_config("../evil")
    result: int = schedule_forecast.main(
        [
            "--profile",
            "../evil",
            "--start",
            "2026-12-07T00:00:00",
            "--end",
            "2026-12-08T00:00:00",
        ]
    )
    assert result == 1


def test_main_missing_workspace_returns_one_without_api(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A profile without ``workspace`` returns exit code 1 before any Fabric call.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest capture fixture.
    """
    (tmp_path / "analytics.toml").write_text(
        '[scheduling]\ndefault_item = "serve"\n'
        '[scheduling.items]\nserve = "ml.Folder/Serve_Forecast.Notebook"\n',
        encoding="utf-8",
    )
    calls: list[list[str]] = []

    def runner(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        """Record an unexpected Fabric call and fail the test.

        Args:
            cmd: Command arguments.

        Returns:
            Never returns; raises ``AssertionError``.
        """
        calls.append(cmd)
        raise AssertionError(f"unexpected fab call: {cmd}")

    monkeypatch.setattr(schedule_forecast, "CONFIG_DIR", tmp_path)
    result: int = schedule_forecast.main(
        [
            "--profile",
            "analytics",
            "--start",
            "2026-12-07T00:00:00",
            "--end",
            "2026-12-08T00:00:00",
        ],
        runner=runner,
    )
    captured: Any = capsys.readouterr()
    assert result == 1
    assert calls == []
    assert "workspace" in captured.err
    assert captured.out == ""


def test_main_missing_profile_file_returns_one(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """An unreadable profile file returns exit code 1 with stderr output.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest capture fixture.
    """

    def fail_load(_profile: str = schedule_forecast.DEFAULT_PROFILE) -> dict[str, Any]:
        """Raise the simulated missing-profile error.

        Args:
            _profile: Workspace profile name.

        Returns:
            Never returns; raises ``FileNotFoundError``.
        """
        raise FileNotFoundError("analytics.toml")

    monkeypatch.setattr(schedule_forecast, "load_config", fail_load)
    result: int = schedule_forecast.main(
        [
            "--profile",
            "analytics",
            "--start",
            "2026-12-07T00:00:00",
            "--end",
            "2026-12-08T00:00:00",
        ]
    )
    captured: Any = capsys.readouterr()
    assert result == 1
    assert "analytics.toml" in captured.err


def test_schedule_payload_uses_new_york_timezone() -> None:
    """The schedule asks Fabric for Eastern Standard Time, not a fixed offset."""
    payload: Any = schedule_forecast.schedule_payload(
        "2026-12-07T00:00:00", schedule_forecast.DEFAULT_END, 60, "Eastern Standard Time"
    )
    configuration: Any = payload["configuration"]
    assert payload["enabled"] is True
    assert configuration["localTimeZoneId"] == "Eastern Standard Time"
    assert configuration["type"] == "Cron"
    assert configuration["interval"] == 60


def test_schedule_command_targets_the_serving_notebook() -> None:
    """The command targets the analytics serving notebook."""
    payload: Any = schedule_forecast.schedule_payload(
        "2026-12-07T00:00:00", schedule_forecast.DEFAULT_END, 60, "Eastern Standard Time"
    )
    command: Any = schedule_forecast.command("ws_analytics_dev", payload)
    assert command[:3] == ["fab", "job", "run-sch"]
    assert command[3] == "ws_analytics_dev.Workspace/ml.Folder/Serve_Forecast.Notebook"
    assert command[4] == "--input"


def test_schedule_command_can_target_the_monitor_notebook() -> None:
    """The monitor is scheduled with the same payload and a different item."""
    payload: Any = schedule_forecast.schedule_payload(
        "2026-12-07T00:00:00", schedule_forecast.DEFAULT_END, 60, "Eastern Standard Time"
    )
    command: Any = schedule_forecast.command(
        "ws_analytics_dev", payload, schedule_forecast.item_path("analytics", "monitor")
    )
    assert command[3] == "ws_analytics_dev.Workspace/ml.Folder/Monitor_Forecast.Notebook"


def test_schedule_command_can_target_the_replay_notebook() -> None:
    """The dataplatform replay can be scheduled with the same payload."""
    payload: Any = schedule_forecast.schedule_payload(
        "2026-12-09T00:00:00", "2026-12-13T00:00:00", 30, "Eastern Standard Time"
    )
    command: Any = schedule_forecast.command(
        "ws_dataplatform_dev", payload, schedule_forecast.item_path("dataplatform", "replay")
    )
    assert command[3] == "ws_dataplatform_dev.Workspace/ops.Folder/Replay_Month.Notebook"
    assert '"interval": 30' in command[5]


def test_schedule_paths_are_derived_from_profile_config(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Scheduling items and defaults come from ``conf/<profile>.toml``.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
    (tmp_path / "analytics.toml").write_text(
        'workspace = "ws_custom"\n[scheduling]\ndefault_item = "nightly"\n'
        '[scheduling.items]\nnightly = "custom.Folder/Nightly.Notebook"\n',
        encoding="utf-8",
    )
    monkeypatch.setattr(schedule_forecast, "CONFIG_DIR", tmp_path)
    assert schedule_forecast.default_item_path("analytics") == "custom.Folder/Nightly.Notebook"
    schedule_forecast.validate_args(
        "analytics", "nightly", "2026-12-07T00:00:00", "2026-12-08T00:00:00", 60
    )
    payload: Any = schedule_forecast.schedule_payload(
        "2026-12-07T00:00:00", "2026-12-08T00:00:00", 60, "Eastern Standard Time"
    )
    command: list[str] = schedule_forecast.command("ws_custom", payload)
    assert command[3] == "ws_custom.Workspace/custom.Folder/Nightly.Notebook"


def test_default_interval_matches_each_schedule_kind(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Hourly jobs default to 60 minutes; the replay schedule defaults to 15.

    Args:
        capsys: Pytest capture fixture.
    """
    assert schedule_forecast.DEFAULT_INTERVALS == {
        "serve": 60,
        "monitor": 60,
        "replay": 15,
    }
    assert schedule_forecast.parse_args(["--item", "replay"]).interval is None
    common: list[str] = [
        "--start",
        "2026-12-09T00:00:00",
        "--end",
        "2026-12-13T00:00:00",
        "--dry-run",
    ]
    replay_code: int = schedule_forecast.main(
        ["--profile", "dataplatform", "--item", "replay", *common]
    )
    replay_out: str = capsys.readouterr().out
    assert replay_code == 0
    assert '"interval": 15' in replay_out
    serve_code: int = schedule_forecast.main(common)
    serve_out: str = capsys.readouterr().out
    assert serve_code == 0
    assert '"interval": 60' in serve_out


def test_help_works_with_malformed_profile_files(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """``--help`` renders the CLI reference even when a profile file is malformed.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest capture fixture.
    """
    (tmp_path / "analytics.toml").write_text("[scheduling\n", encoding="utf-8")
    monkeypatch.setattr(schedule_forecast, "CONFIG_DIR", tmp_path)
    with pytest.raises(SystemExit) as excinfo:
        schedule_forecast.main(["--help"])
    captured: Any = capsys.readouterr()
    assert excinfo.value.code == 0
    assert "usage:" in captured.out
    assert captured.err == ""


def test_malformed_profile_returns_one_without_system_exit(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A malformed profile file reports a clear error with exit code 1.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest capture fixture.
    """
    (tmp_path / "analytics.toml").write_text("[scheduling\n", encoding="utf-8")
    monkeypatch.setattr(schedule_forecast, "CONFIG_DIR", tmp_path)
    result: int = schedule_forecast.main(
        [
            "--profile",
            "analytics",
            "--start",
            "2026-12-07T00:00:00",
            "--end",
            "2026-12-08T00:00:00",
        ]
    )
    captured: Any = capsys.readouterr()
    assert result == 1
    assert captured.out == ""
    assert "cannot load scheduling profiles" in captured.err


def test_dead_module_globals_are_removed() -> None:
    """Import-time derived scheduling globals are gone."""
    for name in ("SCHEDULE_PROFILES", "ITEM_PATHS", "PROFILE_ITEMS"):
        assert not hasattr(schedule_forecast, name), name


def test_import_does_not_read_profile_files() -> None:
    """Importing the module works even when a configured profile is malformed."""
    scripts_dir: str = str(ROOT / "scripts")
    program: str = (
        "import pathlib, sys, tempfile\n"
        f"sys.path.insert(0, {scripts_dir!r})\n"
        "import fabric_config\n"
        "with tempfile.TemporaryDirectory() as raw:\n"
        "    tmp = pathlib.Path(raw)\n"
        "    (tmp / 'broken.toml').write_text('[scheduling', encoding='utf-8')\n"
        "    fabric_config.CONFIG_DIR = tmp\n"
        "    import schedule_forecast\n"
        "    print(schedule_forecast.DEFAULT_PROFILE)\n"
    )
    result: subprocess.CompletedProcess[str] = subprocess.run(
        [sys.executable, "-c", program],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "analytics"


def test_duplicate_item_keys_resolve_per_profile(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Profiles may reuse an item key without overwriting each other's path.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest capture fixture.
    """
    (tmp_path / "analytics.toml").write_text(
        'workspace = "ws_analytics_custom"\n'
        '[scheduling]\ndefault_item = "serve"\n'
        '[scheduling.items]\nserve = "ml.Folder/Analytics_Serve.Notebook"\n',
        encoding="utf-8",
    )
    (tmp_path / "dataplatform.toml").write_text(
        'workspace = "ws_platform_custom"\n'
        '[scheduling]\ndefault_item = "serve"\n'
        '[scheduling.items]\nserve = "ops.Folder/Platform_Serve.Notebook"\n',
        encoding="utf-8",
    )
    monkeypatch.setattr(schedule_forecast, "CONFIG_DIR", tmp_path)
    assert schedule_forecast.profile_item_paths() == {
        "analytics": {"serve": "ml.Folder/Analytics_Serve.Notebook"},
        "dataplatform": {"serve": "ops.Folder/Platform_Serve.Notebook"},
    }
    assert schedule_forecast.item_path("analytics", "serve") == "ml.Folder/Analytics_Serve.Notebook"
    assert (
        schedule_forecast.item_path("dataplatform", "serve") == "ops.Folder/Platform_Serve.Notebook"
    )
    with pytest.raises(ValueError, match="not supported for profile"):
        schedule_forecast.item_path("analytics", "monitor")
    common: list[str] = [
        "--start",
        "2026-12-07T00:00:00",
        "--end",
        "2026-12-08T00:00:00",
        "--interval",
        "60",
        "--dry-run",
    ]
    assert schedule_forecast.main(["--profile", "analytics", "--item", "serve", *common]) == 0
    analytics_out: str = capsys.readouterr().out
    assert "ws_analytics_custom.Workspace/ml.Folder/Analytics_Serve.Notebook" in analytics_out
    assert schedule_forecast.main(["--profile", "dataplatform", "--item", "serve", *common]) == 0
    platform_out: str = capsys.readouterr().out
    assert "ws_platform_custom.Workspace/ops.Folder/Platform_Serve.Notebook" in platform_out
