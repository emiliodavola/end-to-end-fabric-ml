"""Tests for the idempotent profile upload command."""

from __future__ import annotations

import subprocess
from typing import Any

import fabric_cli
import pytest
import upload_configs


def test_upload_plan_covers_dataplatform_configs_and_reference() -> None:
    """The dataplatform plan covers every runtime config and reference file."""
    entries: list[upload_configs.UploadEntry] = upload_configs.upload_plan("dataplatform")
    assert len(entries) == 9
    targets: list[str] = [entry.target for entry in entries]
    assert sum(target.endswith("/Files/_config/window.json") for target in targets) == 3
    assert any(
        target.endswith("lh_bronze.Lakehouse/Files/_config/manifest.csv") for target in targets
    )
    assert any(
        target.endswith("lh_silver.Lakehouse/Files/_config/silver.json") for target in targets
    )
    assert any(target.endswith("lh_gold.Lakehouse/Files/_config/gold.json") for target in targets)
    assert any(
        target.endswith("lh_gold.Lakehouse/Files/reference/tlc_codes.csv") for target in targets
    )
    assert all(entry.source.is_file() for entry in entries)


def test_upload_plan_supports_analytics_forecast_config() -> None:
    """The analytics profile uploads its forecast config to lh_analytics."""
    entries: list[upload_configs.UploadEntry] = upload_configs.upload_plan("analytics")
    assert len(entries) == 1
    assert entries[0].source.name == "forecast.json"
    assert entries[0].target == (
        "ws_analytics_dev.Workspace/ml.Folder/lh_analytics.Lakehouse/Files/_config/forecast.json"
    )


def test_upload_is_idempotent_when_run_twice() -> None:
    """Repeated uploads issue the same create-or-update copy commands."""
    seen: list[list[str]] = []

    def runner(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        """Record the fake copy command.

        Args:
            cmd: Command arguments.

        Returns:
            A successful process result.
        """
        seen.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, "", "")

    first: list[upload_configs.UploadEntry] = upload_configs.upload("dataplatform", runner=runner)
    first_commands: list[list[str]] = [cmd[:] for cmd in seen]
    seen.clear()
    second: list[upload_configs.UploadEntry] = upload_configs.upload("dataplatform", runner=runner)
    assert first == second
    assert first_commands == seen
    assert len(seen) == 9
    assert all(cmd[0:2] == ["fab", "cp"] and cmd[-1] == "-f" for cmd in seen)


def test_upload_dry_run_does_not_call_fabric() -> None:
    """Dry-run prints the plan without invoking the CLI."""

    def runner(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        """Fail if a command is unexpectedly executed.

        Args:
            cmd: Command arguments.

        Returns:
            Never returns; raises ``AssertionError``.
        """
        raise AssertionError(cmd)

    entries: list[upload_configs.UploadEntry] = upload_configs.upload(
        "dataplatform", runner=runner, dry_run=True
    )
    assert len(entries) == 9


def test_upload_failure_is_explicit(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failed copy is a nonzero exit with the error detail.

    Args:
        capsys: Pytest capture fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """

    def failing_runner(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        """Return a failed copy process.

        Args:
            cmd: Command arguments.

        Returns:
            A failing process result.
        """
        return subprocess.CompletedProcess(cmd, 1, "", "permission denied")

    real_upload: Any = upload_configs.upload

    def fake_upload(
        profile: str = upload_configs.DEFAULT_PROFILE,
        *,
        runner: fabric_cli.Runner | None = None,
        dry_run: bool = False,
    ) -> list[upload_configs.UploadEntry]:
        """Invoke the original upload with the failing runner.

        Args:
            profile: Workspace profile.
            runner: Ignored runner.
            dry_run: Dry-run flag.

        Returns:
            Never returns; raises FabricError.
        """
        return real_upload(profile, runner=failing_runner, dry_run=dry_run)

    monkeypatch.setattr(upload_configs, "upload", fake_upload)
    assert upload_configs.main(["--profile", "dataplatform"]) == 1
    assert "permission denied" in capsys.readouterr().err
