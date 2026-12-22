"""Tests for the read-only workspace status."""

from __future__ import annotations

import json
import subprocess
from pathlib import Path
from typing import Any

import month_utils
import pytest
import status
import window_config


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


def test_download_optional_json_reports_classified_corrupt_error() -> None:
    """Corrupt optional JSON names the artifact and its corrupt classification."""

    def run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        """Serve a truncated JSON payload.

        Args:
            cmd: Command arguments.

        Returns:
            A fake process result with corrupt JSON.
        """
        if cmd[1] == "exists":
            return _proc({"result": {"message": "true"}})
        Path(cmd[3]).write_text('{"status":', encoding="utf-8")
        return _proc({})

    with pytest.raises(status.fabric_cli.FabricError) as excinfo:
        status.download_optional_json("ws_dataplatform_dev", "summary.json", runner=run)
    message: str = str(excinfo.value)
    assert "summary.json" in message
    assert "corrupt" in message


def test_download_optional_json_reports_non_object_shape() -> None:
    """A non-object optional JSON artifact stays a clear shape error."""

    def run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        """Serve a JSON array payload.

        Args:
            cmd: Command arguments.

        Returns:
            A fake process result with a JSON array.
        """
        if cmd[1] == "exists":
            return _proc({"result": {"message": "true"}})
        Path(cmd[3]).write_text("[1, 2]", encoding="utf-8")
        return _proc({})

    with pytest.raises(status.fabric_cli.FabricError) as excinfo:
        status.download_optional_json("ws_dataplatform_dev", "summary.json", runner=run)
    message: str = str(excinfo.value)
    assert "summary.json" in message
    assert "not a JSON object" in message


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
        profile: str,
        *,
        runner: status.fabric_cli.Runner | None = None,
        table_suffix: str = "",
    ) -> dict[str, Any]:
        """Raise the configured failure.

        Args:
            profile: Value passed as ``profile``.
            runner: Command runner callable.
            table_suffix: Value passed as ``table_suffix``.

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


def test_collect_reports_dataplatform_sections() -> None:
    """The dataplatform report includes manifest, ingest, validation, replay and counts."""
    months: list[str] = month_utils.month_range(
        window_config.load_window().start_month, window_config.load_window().end_month
    )
    services: tuple[str, ...] = ("yellow", "green", "fhv", "fhvhv")
    manifest_text: str = "service,year_month,url,size,etag,last_modified,status\n" + "".join(
        f"{service},{month},u,1,e,m,present\n" for service in services for month in months
    )
    prefix: str = "ws_dataplatform_dev.Workspace/"
    files: dict[str, str] = {
        "bronze.Folder/lh_bronze.Lakehouse/Files/_config/manifest.csv": manifest_text,
        "bronze.Folder/lh_bronze.Lakehouse/Files/_ingest_log/bulk_summary.json": json.dumps(
            {"status": "ok", "processed": len(months), "skipped": 0, "failed": 0}
        ),
        "bronze.Folder/lh_bronze.Lakehouse/Files/_ingest_log/progress.json": json.dumps(
            {"processed": len(months)}
        ),
        "silver.Folder/lh_silver.Lakehouse/Files/_validation/silver_validation.json": json.dumps(
            {"status": "passed"}
        ),
        "gold.Folder/lh_gold.Lakehouse/Files/_validation/gold_validation.json": json.dumps(
            {"status": "passed"}
        ),
        "bronze.Folder/lh_bronze.Lakehouse/Files/_replay_log/summary.json": json.dumps(
            {"status": "ok", "ledger": {"done": 11952}, "complete": True}
        ),
        "bronze.Folder/lh_bronze.Lakehouse/Files/_replay_log/progress.json": json.dumps(
            {"processed": 11952}
        ),
        "gold.Folder/lh_gold.Lakehouse/Files/_maintenance_log/summary.json": json.dumps(
            {"finished_at": "2026-12-18T00:00:00+00:00", "retention_hours": 168, "tables": []}
        ),
    }
    listings: dict[str, list[str]] = {
        "ws_dataplatform_dev.Workspace": [
            "bronze.Folder",
            "silver.Folder",
            "gold.Folder",
            "ops.Folder",
        ],
        "ws_dataplatform_dev.Workspace/silver.Folder/lh_silver.Lakehouse/Tables/dbo": [
            "silver_trips"
        ],
        "ws_dataplatform_dev.Workspace/gold.Folder/lh_gold.Lakehouse/Tables/dbo": [
            "gold_demand_hourly",
            "gold_replay_ledger",
            "gold_replay_watermark",
            "gold_replay_clock",
        ],
    }

    def run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        """Serve fake dataplatform files, listings and copies.

        Args:
            cmd: Command arguments.

        Returns:
            A fake process result.
        """
        if cmd[1] == "exists":
            path: str = cmd[2]
            present: bool = path.removeprefix(prefix) in files or path in listings
            return _proc({"result": {"message": "true" if present else "false"}})
        if cmd[1] == "ls":
            path = cmd[2]
            if path.endswith("/Files"):
                entries: list[str] = ["_config"]
            else:
                entries = listings.get(path, [])
            return _proc({"result": {"data": [{"name": name} for name in entries]}})
        if cmd[1] == "cp":
            relative: str = cmd[2].removeprefix(prefix)
            Path(cmd[3]).write_text(files[relative], encoding="utf-8")
            return _proc({})
        return _proc(code=1, stderr="unexpected command")

    report: Any = status.collect("dataplatform", runner=run)
    assert report["manifest"]["complete"] is True
    assert report["manifest"]["statuses"] == {"present": len(months) * len(services)}
    assert report["manifest"]["services"]["yellow"]["complete"] is True
    assert all(report["manifest"]["services"][name]["complete"] is True for name in services)
    assert report["ingest"]["summary"]["processed"] == len(months)
    assert report["validations"]["silver"] == {"status": "passed"}
    assert report["validations"]["gold"] == {"status": "passed"}
    assert report["replay"]["ledger"]["table_present"] is True
    assert report["replay"]["ledger"]["counts"] == {"done": 11952}
    assert report["replay"]["ledger"]["complete"] is True
    assert report["replay"]["watermark"]["table_present"] is True
    assert report["replay"]["clock"]["table_present"] is True
    assert report["replay"]["table_suffix"] == ""
    assert report["replay"]["ledger"]["table"] == "gold_replay_ledger"
    assert report["replay"]["watermark"]["table"] == "gold_replay_watermark"
    assert report["replay"]["clock"]["table"] == "gold_replay_clock"
    assert report["maintenance"]["retention_hours"] == 168
    assert report["file_counts"]["silver"]["table_count"] == 1
    assert report["file_counts"]["gold"]["table_count"] == 4
    rendered: str = status.render(report)
    assert "manifest: complete=True" in rendered
    assert "replay: ledger table=True" in rendered
    assert "silver validation: passed" in rendered
    assert "maintenance: finished_at=" in rendered
    assert "files: silver tables=1" in rendered


def test_manifest_coverage_reports_a_service_missing_from_the_manifest() -> None:
    """A configured service absent from every manifest row is reported incomplete."""
    months: list[str] = month_utils.month_range(
        window_config.load_window().start_month, window_config.load_window().end_month
    )
    manifest_text: str = "service,year_month,url,size,etag,last_modified,status\n" + "".join(
        f"yellow,{month},u,1,e,m,present\n" for month in months
    )

    def run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        """Serve the manifest CSV for the coverage probe.

        Args:
            cmd: Command arguments.

        Returns:
            A fake process result.
        """
        if cmd[1] == "exists":
            return _proc({"result": {"message": "true"}})
        if cmd[1] == "cp":
            Path(cmd[3]).write_text(manifest_text, encoding="utf-8")
            return _proc({})
        return _proc(code=1, stderr="unexpected command")

    coverage: Any = status.manifest_coverage(
        "ws_dataplatform_dev",
        "bronze.Folder/lh_bronze.Lakehouse/Files/_config/manifest.csv",
        runner=run,
    )
    assert coverage["complete"] is False
    assert coverage["missing_count"] == 3 * len(months)
    assert coverage["services"]["yellow"]["complete"] is True
    assert coverage["services"]["green"] == {
        "present": 0,
        "expected": len(months),
        "complete": False,
    }


def test_manifest_coverage_uses_configured_services_not_manifest_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Configured ingest services define expected coverage independent of manifest rows.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
    (tmp_path / "ingest.json").write_text(
        json.dumps({"services": ["yellow", "green"], "quality": {"max_cast_null_drift": 0.01}}),
        encoding="utf-8",
    )
    monkeypatch.setattr(status, "CONFIG_DIR", tmp_path)
    months: list[str] = month_utils.month_range(
        window_config.load_window().start_month, window_config.load_window().end_month
    )
    manifest_text: str = "service,year_month,url,size,etag,last_modified,status\n" + "".join(
        f"yellow,{month},u,1,e,m,present\n" for month in months
    )

    def run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        """Serve the manifest CSV for the configured-services probe.

        Args:
            cmd: Command arguments.

        Returns:
            A fake process result.
        """
        if cmd[1] == "exists":
            return _proc({"result": {"message": "true"}})
        if cmd[1] == "cp":
            Path(cmd[3]).write_text(manifest_text, encoding="utf-8")
            return _proc({})
        return _proc(code=1, stderr="unexpected command")

    coverage: Any = status.manifest_coverage(
        "ws_dataplatform_dev",
        "bronze.Folder/lh_bronze.Lakehouse/Files/_config/manifest.csv",
        runner=run,
    )
    assert coverage["complete"] is False
    assert set(coverage["services"]) == {"green", "yellow"}
    assert coverage["missing_count"] == len(months)
    assert coverage["services"]["green"]["present"] == 0


def _replay_status_config() -> dict[str, str]:
    """Return the minimal validated-looking replay status configuration.

    Returns:
        Mapping with the gold lakehouse and replay log paths.
    """
    return {
        "gold_lakehouse_path": "gold.Folder/lh_gold.Lakehouse",
        "replay_summary_path": "bronze.Folder/lh_bronze.Lakehouse/Files/_replay_log/summary.json",
        "replay_progress_path": "bronze.Folder/lh_bronze.Lakehouse/Files/_replay_log/progress.json",
    }


def test_replay_status_detects_suffixed_tables() -> None:
    """The replay tables are resolved with the configured table suffix."""
    tables: tuple[str, ...] = (
        "gold_replay_ledger_replay_test",
        "gold_replay_watermark_replay_test",
        "gold_replay_clock_replay_test",
    )
    seen: list[list[str]] = []

    def run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        """Serve suffixed replay tables and absent log files.

        Args:
            cmd: Command arguments.

        Returns:
            A fake process result.
        """
        seen.append(cmd)
        if cmd[1] == "exists":
            return _proc({"result": {"message": "false"}})
        if cmd[1] == "ls":
            return _proc({"result": {"data": [{"name": name} for name in tables]}})
        return _proc(code=1, stderr="unexpected command")

    replay: Any = status.replay_status(
        "ws_dataplatform_dev", _replay_status_config(), table_suffix="_replay_test", runner=run
    )
    assert replay["table_suffix"] == "_replay_test"
    assert replay["ledger"]["table"] == "gold_replay_ledger_replay_test"
    assert replay["ledger"]["table_present"] is True
    assert replay["watermark"] == {
        "table": "gold_replay_watermark_replay_test",
        "table_present": True,
    }
    assert replay["clock"] == {
        "table": "gold_replay_clock_replay_test",
        "table_present": True,
    }
    assert replay["summary"] is None
    assert replay["progress"] is None
    assert any(
        cmd[1] == "ls"
        and cmd[2] == "ws_dataplatform_dev.Workspace/gold.Folder/lh_gold.Lakehouse/Tables/dbo"
        for cmd in seen
    )


def test_replay_status_ignores_unsuffixed_tables_when_a_suffix_is_configured() -> None:
    """A suffix lookup does not silently fall back to unsuffixed tables."""
    tables: tuple[str, ...] = (
        "gold_replay_ledger",
        "gold_replay_watermark",
        "gold_replay_clock",
    )

    def run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        """Serve unsuffixed replay tables while a suffix is configured.

        Args:
            cmd: Command arguments.

        Returns:
            A fake process result.
        """
        if cmd[1] == "exists":
            return _proc({"result": {"message": "false"}})
        if cmd[1] == "ls":
            return _proc({"result": {"data": [{"name": name} for name in tables]}})
        return _proc(code=1, stderr="unexpected command")

    replay: Any = status.replay_status(
        "ws_dataplatform_dev", _replay_status_config(), table_suffix="_replay_test", runner=run
    )
    assert replay["ledger"]["table"].endswith("_replay_test")
    assert replay["ledger"]["table_present"] is False
    assert replay["watermark"]["table_present"] is False
    assert replay["clock"]["table_present"] is False


def test_replay_status_rejects_an_invalid_table_suffix() -> None:
    """An unsafe table suffix is rejected before listing Fabric tables."""
    with pytest.raises(ValueError, match="invalid table suffix"):
        status.replay_status(
            "ws_dataplatform_dev",
            _replay_status_config(),
            table_suffix="; DROP TABLE x",
            runner=lambda cmd: pytest.fail("fabric called"),
        )


def test_collect_passes_table_suffix_to_replay_status() -> None:
    """The collected report resolves replay tables with the configured suffix."""
    listings: dict[str, list[str]] = {
        "ws_dataplatform_dev.Workspace": ["bronze.Folder", "silver.Folder", "gold.Folder"],
        "ws_dataplatform_dev.Workspace/gold.Folder/lh_gold.Lakehouse/Tables/dbo": [
            "gold_replay_ledger_replay_test",
            "gold_replay_watermark_replay_test",
            "gold_replay_clock_replay_test",
        ],
    }

    def run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        """Serve suffixed replay tables and absent optional files.

        Args:
            cmd: Command arguments.

        Returns:
            A fake process result.
        """
        if cmd[1] == "exists":
            path: str = cmd[2]
            present: bool = path in listings and not path.endswith("/Files")
            return _proc({"result": {"message": "true" if present else "false"}})
        if cmd[1] == "ls":
            path = cmd[2]
            entries: list[str] = [] if path.endswith("/Files") else listings.get(path, [])
            return _proc({"result": {"data": [{"name": name} for name in entries]}})
        return _proc(code=1, stderr="unexpected command")

    report: Any = status.collect("dataplatform", table_suffix="_replay_test", runner=run)
    assert report["replay"]["table_suffix"] == "_replay_test"
    assert report["replay"]["ledger"]["table"] == "gold_replay_ledger_replay_test"
    assert report["replay"]["ledger"]["table_present"] is True
    assert report["replay"]["watermark"]["table_present"] is True
    assert report["replay"]["clock"]["table_present"] is True


def test_parse_args_table_suffix_uses_cli_or_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``TABLE_SUFFIX`` is accepted from the CLI or the environment.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    monkeypatch.setenv("TABLE_SUFFIX", "_replay_test")
    assert status.parse_args(["--profile", "dataplatform"]).table_suffix == "_replay_test"
    assert (
        status.parse_args(["--profile", "dataplatform", "--table-suffix", "_other"]).table_suffix
        == "_other"
    )


def test_download_optional_json_treats_not_found_as_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A missing optional file (NotFound) is unknown, not a query failure.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """

    def missing(path: str, *, runner: object = None) -> bool:
        """Raise a Fabric NotFound error.

        Args:
            path: Workspace path being checked.
            runner: Ignored subprocess runner.

        Returns:
            Never returns; raises FabricError.
        """
        raise status.fabric_cli.FabricError(f"fab exists {path}: NotFound could not be found")

    monkeypatch.setattr(status.fabric_cli, "exists", missing)
    assert status.download_optional_json("ws_dataplatform_dev", "missing/file.json") is None


def test_download_optional_json_surfaces_copy_failure() -> None:
    """A failed dataplatform file copy raises FabricError, not unknown data."""

    def run(cmd: list[str]) -> subprocess.CompletedProcess[str]:
        """Return exists=true and a failed copy.

        Args:
            cmd: Command arguments.

        Returns:
            A fake process result.
        """
        if cmd[1] == "exists":
            return _proc({"result": {"message": "true"}})
        return _proc(code=1, stderr="permission denied")

    with pytest.raises(status.fabric_cli.FabricError, match="permission denied"):
        status.download_optional_json("ws_dataplatform_dev", "some.json", runner=run)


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
        profile: str,
        *,
        runner: status.fabric_cli.Runner | None = None,
        table_suffix: str = "",
    ) -> dict[str, Any]:
        """Return a fake value for the test.

        Args:
            profile: Value passed as ``profile``.
            runner: Command runner callable.
            table_suffix: Value passed as ``table_suffix``.

        Returns:
            Result of ``fake_collect``.
        """
        return report

    monkeypatch.setattr(status, "collect", fake_collect)
    assert status.main(["--profile", "dataplatform", "--json"]) == 0
    captured: Any = capsys.readouterr()
    assert '"workspace": "ws_dataplatform_dev"' in captured.out


def test_status_rejects_profile_traversal(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Profile traversal is rejected before reading configuration or calling Fabric.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest capture fixture.
    """
    monkeypatch.setattr(
        status.fabric_cli, "exists", lambda *args, **kwargs: pytest.fail("fabric called")
    )
    with pytest.raises(ValueError, match="invalid profile"):
        status.load_workspace("../evil")
    assert status.main(["--profile", "../evil", "--json"]) == 1
    assert "invalid profile" in capsys.readouterr().err
