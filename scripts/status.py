"""Read-only status for a Fabric workspace.

Reports the workspace, its top-level items, the serving schedule and the last
serving summary. It never writes to Fabric; the summary is downloaded to a
temporary directory and parsed. A missing summary is reported as ``null``.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Any

import fabric_cli
import fabric_config
import window_config
from month_utils import month_range

from fabric_forecast.atomic_io import JsonArtifactError, parse_json_object
from fabric_forecast.quality import normalize_services
from fabric_forecast.validation import validate_table_suffix

ROOT: Path = Path(__file__).resolve().parents[1]
CONFIG_DIR: Path = ROOT / "conf"
DEFAULT_PROFILE: str = "analytics"


def load_workspace(profile: str) -> str:
    """Return the workspace configured for ``profile``.

    Args:
        profile: Workspace profile name.

    Returns:
        The configured workspace display name.

    Raises:
        SystemExit: If the profile TOML has no workspace.
        ValueError: If the profile name is invalid.
        OSError: If the profile TOML cannot be read.
    """
    config: dict[str, Any] = fabric_config.load_config(profile, CONFIG_DIR)
    workspace: str = str(config.get("workspace", "")).strip()
    if not workspace:
        raise SystemExit(f"conf/{profile}.toml has no `workspace`")
    return workspace


def job_runs(item_path: str, *, runner: fabric_cli.Runner | None = None) -> list[dict[str, Any]]:
    """Return the scheduled job runs for an item.

    Args:
        item_path: Workspace path to the item.
        runner: Subprocess runner.

    Returns:
        The run entries; an empty list only when Fabric returned no runs.

    Raises:
        fabric_cli.FabricError: If the query fails or the payload is malformed.
    """
    envelope: dict[str, Any] = fabric_cli.run_fab(
        ["job", "run-list", item_path, "--schedule"], runner=runner
    )
    result: Any = envelope.get("result")
    if not isinstance(result, dict):
        raise fabric_cli.FabricError(
            f"fab returned a malformed envelope for job run-list: {envelope!r}"
        )
    data: Any = result.get("data", [])
    if not isinstance(data, list):
        raise fabric_cli.FabricError(f"fab job run-list returned malformed data: {data!r}")
    rows: list[dict[str, Any]] = []
    for entry in data:
        if not isinstance(entry, dict):
            raise fabric_cli.FabricError(f"fab job run-list returned a non-object entry: {entry!r}")
        rows.append(dict(entry))
    return rows


def _download_text(
    workspace: str,
    relative_path: str,
    *,
    runner: fabric_cli.Runner | None = None,
) -> str | None:
    """Download a workspace-relative text file, returning ``None`` if absent.

    Args:
        workspace: Workspace display name.
        relative_path: Path inside the workspace (``...Lakehouse/Files/...``).
        runner: Subprocess runner.

    Returns:
        The file text, or ``None`` when the file does not exist.

    Raises:
        fabric_cli.FabricError: If the copy fails or the downloaded file cannot be read.
    """
    source: str = f"{workspace}.Workspace/{relative_path}"
    try:
        present: bool = fabric_cli.exists(source, runner=runner)
    except fabric_cli.FabricError as exc:
        if "NotFound" in str(exc) or "could not be found" in str(exc):
            return None
        raise
    if not present:
        return None
    with tempfile.TemporaryDirectory() as tmp:
        destination: Path = Path(tmp) / Path(relative_path).name
        proc: Any = fabric_cli.run_raw(["cp", source, str(destination), "-f"], runner=runner)
        if proc.returncode != 0 or not destination.exists():
            detail: str = (proc.stderr or proc.stdout).strip()
            raise fabric_cli.FabricError(f"failed to download {source}: {detail}")
        try:
            return destination.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError) as exc:
            raise fabric_cli.FabricError(f"failed to read downloaded file {source}") from exc


def _artifact_error(label: str, error: JsonArtifactError) -> fabric_cli.FabricError:
    """Translate a classified JSON artifact error into a Fabric CLI failure.

    Args:
        label: Artifact label used in the message.
        error: Classified loader error.

    Returns:
        A ``FabricError`` with a clear artifact-specific message.
    """
    if error.kind == "corrupt":
        return fabric_cli.FabricError(f"{label} is not valid JSON (corrupt): {error.detail}")
    if error.kind == "shape":
        return fabric_cli.FabricError(
            f"{label} is not a JSON object (invalid shape): {error.detail}"
        )
    return fabric_cli.FabricError(f"{label} could not be read: {error.detail}")


def download_summary(
    workspace: str,
    summary_path: str | None = None,
    *,
    runner: fabric_cli.Runner | None = None,
) -> dict[str, Any] | None:
    """Download and parse the serving summary.

    Args:
        workspace: Workspace display name that holds the analytics lakehouse.
        summary_path: Workspace-relative summary path; defaults to the
            configured status path for the default profile.
        runner: Subprocess runner.

    Returns:
        The summary, or ``None`` when the summary file does not exist.

    Raises:
        fabric_cli.FabricError: If the existence probe, download or JSON
            validation fails.
    """
    resolved_path: str = summary_path or ""
    if not resolved_path:
        try:
            settings: dict[str, str] | None = fabric_config.status_settings(
                DEFAULT_PROFILE, CONFIG_DIR
            )
        except ValueError as exc:
            raise fabric_cli.FabricError(str(exc)) from exc
        if settings is None:
            raise fabric_cli.FabricError(
                f"profile {DEFAULT_PROFILE!r} has no [status] summary configuration"
            )
        resolved_path = settings["summary_path"]
    raw: str | None = _download_text(workspace, resolved_path, runner=runner)
    if raw is None:
        return None
    try:
        return parse_json_object(raw, source=resolved_path)
    except JsonArtifactError as exc:
        raise _artifact_error(f"serving summary {resolved_path}", exc) from exc


def download_optional_json(
    workspace: str,
    relative_path: str,
    *,
    runner: fabric_cli.Runner | None = None,
) -> dict[str, Any] | None:
    """Download an optional workspace JSON object.

    Args:
        workspace: Workspace display name.
        relative_path: Workspace-relative JSON path.
        runner: Subprocess runner.

    Returns:
        The parsed object, or ``None`` when absent.

    Raises:
        fabric_cli.FabricError: If download or JSON validation fails.
    """
    raw: str | None = _download_text(workspace, relative_path, runner=runner)
    if raw is None:
        return None
    try:
        return parse_json_object(raw, source=relative_path)
    except JsonArtifactError as exc:
        raise _artifact_error(relative_path, exc) from exc


def download_optional_csv(
    workspace: str,
    relative_path: str,
    *,
    runner: fabric_cli.Runner | None = None,
) -> list[dict[str, str]] | None:
    """Download an optional workspace CSV file as string rows.

    Args:
        workspace: Workspace display name.
        relative_path: Workspace-relative CSV path.
        runner: Subprocess runner.

    Returns:
        The CSV rows, or ``None`` when absent.

    Raises:
        fabric_cli.FabricError: If download or CSV parsing fails.
    """
    raw: str | None = _download_text(workspace, relative_path, runner=runner)
    if raw is None:
        return None
    try:
        return [dict(row) for row in csv.DictReader(io.StringIO(raw, newline=""))]
    except csv.Error as exc:
        raise fabric_cli.FabricError(f"{relative_path} is not valid CSV") from exc


def expected_services(config_dir: Path | None = None) -> list[str]:
    """Return the service channels expected for the manifest window.

    The configured ``services`` list from ``conf/ingest.json`` is normalized
    with the same rules as bronze ingestion; an empty or absent list expects
    every supported channel.

    Args:
        config_dir: Optional configuration directory; defaults to ``CONFIG_DIR``.

    Returns:
        Sorted expected service names.

    Raises:
        ValueError: If the configuration is not a JSON object or names an
            unknown service.
        OSError: If the configuration exists but cannot be read.
    """
    base: Path = CONFIG_DIR if config_dir is None else config_dir
    path: Path = base / "ingest.json"
    raw: Any = {}
    if path.is_file():
        with path.open(encoding="utf-8") as handle:
            loaded: Any = json.load(handle)
        if not isinstance(loaded, dict):
            raise ValueError(f"{path} must contain a JSON object")
        raw = loaded
    return sorted(normalize_services(raw.get("services", []), lower=False))


def manifest_coverage(
    workspace: str,
    relative_path: str,
    *,
    runner: fabric_cli.Runner | None = None,
) -> dict[str, Any] | None:
    """Report manifest status counts and coverage of the canonical window.

    Args:
        workspace: Workspace display name.
        relative_path: Workspace-relative manifest CSV path.
        runner: Subprocess runner.

    Returns:
        Coverage summary, or ``None`` when the manifest is absent.

    Raises:
        fabric_cli.FabricError: If download/parsing fails.
        ValueError: If the configured service list or ingestion window is invalid.
        OSError: If the configuration cannot be read.
    """
    rows: list[dict[str, str]] | None = download_optional_csv(
        workspace, relative_path, runner=runner
    )
    if rows is None:
        return None
    window: window_config.IngestionWindow = window_config.load_window()
    expected_months: list[str] = month_range(window.start_month, window.end_month)
    services: list[str] = expected_services()
    statuses: dict[str, int] = {}
    present: set[tuple[str, str]] = set()
    for row in rows:
        status: str = str(row.get("status", "")).strip()
        statuses[status] = statuses.get(status, 0) + 1
        if status == "present":
            present.add(
                (str(row.get("service", "")).strip(), str(row.get("year_month", "")).strip())
            )
    expected: set[tuple[str, str]] = {
        (service, month) for service in services for month in expected_months
    }
    missing: list[tuple[str, str]] = sorted(expected - present)
    per_service: dict[str, dict[str, Any]] = {
        service: {
            "present": sum(1 for item in present if item[0] == service),
            "expected": len(expected_months),
            "complete": all((service, month) in present for month in expected_months),
        }
        for service in services
    }
    return {
        "rows": len(rows),
        "statuses": statuses,
        "window": {"start_month": window.start_month, "end_month": window.end_month},
        "services": per_service,
        "missing_count": len(missing),
        "complete": not missing and bool(expected),
    }


def replay_status(
    workspace: str,
    config: dict[str, str],
    *,
    table_suffix: str = "",
    runner: fabric_cli.Runner | None = None,
) -> dict[str, Any]:
    """Report replay summary/progress and ledger/watermark/clock table presence.

    Args:
        workspace: Workspace display name.
        config: Validated ``dataplatform_status`` settings.
        table_suffix: Replay ``TABLE_SUFFIX`` (``""`` or ``_suffix``).
        runner: Subprocess runner.

    Returns:
        Replay state summary, including the suffix and suffixed table names.

    Raises:
        ValueError: If ``table_suffix`` contains unsafe characters.
    """
    suffix: str = validate_table_suffix(table_suffix)
    ledger_table: str = f"gold_replay_ledger{suffix}"
    watermark_table: str = f"gold_replay_watermark{suffix}"
    clock_table: str = f"gold_replay_clock{suffix}"
    gold_path: str = f"{workspace}.Workspace/{config['gold_lakehouse_path']}"
    tables: set[str] = fabric_cli.ls_names(f"{gold_path}/Tables/dbo", runner=runner)
    summary: dict[str, Any] | None = download_optional_json(
        workspace, config["replay_summary_path"], runner=runner
    )
    progress: dict[str, Any] | None = download_optional_json(
        workspace, config["replay_progress_path"], runner=runner
    )
    ledger_counts: Any = None
    if isinstance(summary, dict):
        ledger_counts = summary.get("ledger")
    if ledger_counts is None and isinstance(progress, dict):
        ledger_counts = progress.get("ledger")
    return {
        "table_suffix": suffix,
        "ledger": {
            "table": ledger_table,
            "table_present": ledger_table in tables,
            "counts": ledger_counts,
            "complete": summary.get("complete") if isinstance(summary, dict) else None,
            "status": summary.get("status") if isinstance(summary, dict) else None,
        },
        "watermark": {"table": watermark_table, "table_present": watermark_table in tables},
        "clock": {"table": clock_table, "table_present": clock_table in tables},
        "summary": summary,
        "progress": progress,
    }


def lakehouse_counts(
    workspace: str,
    relative_path: str,
    *,
    runner: fabric_cli.Runner | None = None,
) -> dict[str, Any]:
    """Report table and top-level file-entry counts for a lakehouse.

    Args:
        workspace: Workspace display name.
        relative_path: Workspace-relative lakehouse path.
        runner: Subprocess runner.

    Returns:
        Counts and names for ``Tables/dbo`` and ``Files``.
    """
    base: str = f"{workspace}.Workspace/{relative_path}"
    tables: list[str] = sorted(fabric_cli.ls_names(f"{base}/Tables/dbo", runner=runner))
    files: list[str] = sorted(fabric_cli.ls_names(f"{base}/Files", runner=runner))
    return {
        "table_count": len(tables),
        "file_count": len(files),
        "tables": tables,
        "files": files,
    }


def collect(
    profile: str,
    *,
    runner: fabric_cli.Runner | None = None,
    table_suffix: str = "",
) -> dict[str, Any]:
    """Collect the status report for a profile.

    Args:
        profile: Workspace profile name.
        runner: Subprocess runner.
        table_suffix: Replay ``TABLE_SUFFIX`` used to resolve replay tables.

    Returns:
        The report: workspace, existence, items, schedule and serving summary.

    Raises:
        fabric_cli.FabricError: If any Fabric query or payload fails.
        ValueError: If a configuration or the replay table suffix is invalid.
    """
    suffix: str = validate_table_suffix(table_suffix)
    workspace: str = load_workspace(profile)
    workspace_path: str = f"{workspace}.Workspace"
    try:
        status_config: dict[str, str] | None = fabric_config.status_settings(profile, CONFIG_DIR)
    except ValueError as exc:
        raise fabric_cli.FabricError(str(exc)) from exc
    try:
        dataplatform_config: dict[str, str] | None = fabric_config.dataplatform_status_settings(
            profile, CONFIG_DIR
        )
    except ValueError as exc:
        raise fabric_cli.FabricError(str(exc)) from exc
    report: dict[str, Any] = {
        "profile": profile,
        "workspace": workspace,
        "exists": False,
        "items": [],
        "schedule": [],
        "serving": None,
        "status_configured": status_config is not None,
        "manifest": None,
        "ingest": None,
        "validations": None,
        "replay": None,
        "maintenance": None,
        "file_counts": None,
    }
    if not fabric_cli.exists(workspace_path, runner=runner):
        return report
    report["exists"] = True
    report["items"] = sorted(fabric_cli.ls_names(workspace_path, runner=runner))
    if status_config is not None:
        report["schedule"] = job_runs(
            f"{workspace_path}/{status_config['serving_item']}", runner=runner
        )
        report["serving"] = download_summary(
            workspace, status_config["summary_path"], runner=runner
        )
    if dataplatform_config is not None:
        report["manifest"] = manifest_coverage(
            workspace, dataplatform_config["manifest_path"], runner=runner
        )
        report["ingest"] = {
            "summary": download_optional_json(
                workspace, dataplatform_config["ingest_summary_path"], runner=runner
            ),
            "progress": download_optional_json(
                workspace, dataplatform_config["ingest_progress_path"], runner=runner
            ),
        }
        report["validations"] = {
            "silver": download_optional_json(
                workspace, dataplatform_config["silver_validation_path"], runner=runner
            ),
            "gold": download_optional_json(
                workspace, dataplatform_config["gold_validation_path"], runner=runner
            ),
        }
        report["replay"] = replay_status(
            workspace, dataplatform_config, table_suffix=suffix, runner=runner
        )
        report["maintenance"] = download_optional_json(
            workspace, dataplatform_config["maintenance_summary_path"], runner=runner
        )
        report["file_counts"] = {
            "silver": lakehouse_counts(
                workspace, dataplatform_config["silver_lakehouse_path"], runner=runner
            ),
            "gold": lakehouse_counts(
                workspace, dataplatform_config["gold_lakehouse_path"], runner=runner
            ),
        }
    return report


def render(report: dict[str, Any]) -> str:
    """Render a report as human-readable text.

    Args:
        report: Report produced by :func:`collect`.

    Returns:
        The text block.
    """
    lines: list[str] = [
        f"profile: {report['profile']}",
        f"workspace: {report['workspace']}",
        f"exists: {report['exists']}",
    ]
    if not report["exists"]:
        return "\n".join(lines)
    items: list[str] = list(report["items"])
    lines.append(f"items: {len(items)}")
    lines.extend(f"  - {name}" for name in items)
    schedule: list[dict[str, Any]] = list(report["schedule"])
    if bool(report.get("status_configured", True)):
        lines.append(f"schedule runs: {len(schedule)}")
        serving: Any = report["serving"]
        if isinstance(serving, dict):
            lines.append(f"serving: {serving.get('status', 'unknown')}")
            lines.append(f"origin: {serving.get('origin', 'unknown')}")
            lines.append(f"lag_minutes: {serving.get('lag_minutes', 'unknown')}")
            lines.append(f"lag_alert: {serving.get('lag_alert', 'unknown')}")
        else:
            lines.append("serving: unknown (summary not found)")
    manifest: Any = report.get("manifest")
    if isinstance(manifest, dict):
        lines.append(
            f"manifest: complete={manifest.get('complete')} rows={manifest.get('rows')} "
            f"missing={manifest.get('missing_count')} statuses={manifest.get('statuses')}"
        )
    elif report.get("manifest") is None and report.get("status_configured") is False:
        lines.append("manifest: unknown")
    ingest: Any = report.get("ingest")
    if isinstance(ingest, dict):
        summary: Any = ingest.get("summary")
        if isinstance(summary, dict):
            lines.append(
                f"ingest: {summary.get('status', 'unknown')} processed={summary.get('processed')} "
                f"skipped={summary.get('skipped')} failed={summary.get('failed')}"
            )
        else:
            lines.append("ingest: unknown (summary not found)")
    validations: Any = report.get("validations")
    if isinstance(validations, dict):
        for name in ("silver", "gold"):
            payload: Any = validations.get(name)
            status_text: str = (
                str(payload.get("status", "unknown")) if isinstance(payload, dict) else "unknown"
            )
            lines.append(f"{name} validation: {status_text}")
    replay: Any = report.get("replay")
    if isinstance(replay, dict):
        ledger: Any = replay.get("ledger", {})
        watermark: Any = replay.get("watermark", {})
        clock: Any = replay.get("clock", {})
        replay_line: str = (
            "replay: ledger table="
            f"{ledger.get('table_present')} counts={ledger.get('counts')} "
            f"complete={ledger.get('complete')}; watermark table="
            f"{watermark.get('table_present')}; clock table={clock.get('table_present')}"
        )
        if replay.get("table_suffix"):
            replay_line += f"; table_suffix={replay['table_suffix']}"
        lines.append(replay_line)
    maintenance: Any = report.get("maintenance")
    if isinstance(maintenance, dict):
        lines.append(
            f"maintenance: finished_at={maintenance.get('finished_at')} "
            f"retention_hours={maintenance.get('retention_hours')} "
            f"tables={len(maintenance.get('tables', []))}"
        )
    counts: Any = report.get("file_counts")
    if isinstance(counts, dict):
        silver_counts: Any = counts.get("silver", {})
        gold_counts: Any = counts.get("gold", {})
        lines.append(
            f"files: silver tables={silver_counts.get('table_count')} "
            f"entries={silver_counts.get('file_count')}; gold tables="
            f"{gold_counts.get('table_count')} entries={gold_counts.get('file_count')}"
        )
    return "\n".join(lines)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the command-line arguments.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.

    Returns:
        The parsed arguments.
    """
    parser: argparse.ArgumentParser = argparse.ArgumentParser(
        description="Read-only Fabric workspace status."
    )
    parser.add_argument("--profile", default=DEFAULT_PROFILE)
    parser.add_argument(
        "--table-suffix",
        default=os.environ.get("TABLE_SUFFIX", ""),
        help="Replay TABLE_SUFFIX for table detection (default: $TABLE_SUFFIX or empty)",
    )
    parser.add_argument("--json", action="store_true", help="Print the raw report as JSON")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Print the status report.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.

    Returns:
        ``0`` on success and ``1`` when the CLI fails.
    """
    args: argparse.Namespace = parse_args(argv)
    try:
        report: dict[str, Any] = collect(str(args.profile), table_suffix=str(args.table_suffix))
    except (fabric_cli.FabricError, ValueError, OSError) as exc:
        sys.stderr.write(f"{exc}\n")
        return 1
    if args.json:
        sys.stdout.write(json.dumps(report, indent=2) + "\n")
    else:
        print(render(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
