"""Read-only status for a Fabric workspace.

Reports the workspace, its top-level items, the serving schedule and the last
serving summary. It never writes to Fabric; the summary is downloaded to a
temporary directory and parsed. A missing summary is reported as ``null``.
"""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
import tomllib
from pathlib import Path
from typing import Any

import fabric_cli
import fabric_config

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
    """
    with (CONFIG_DIR / f"{profile}.toml").open("rb") as handle:
        config: dict[str, Any] = tomllib.load(handle)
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


def download_summary(
    workspace: str,
    summary_path: str | None = None,
    *,
    runner: fabric_cli.Runner | None = None,
) -> dict[str, Any] | None:
    """Download and parse the serving summary.

    Absence is distinguished from failure: a missing summary file returns
    ``None``, while a failed download or malformed JSON raises.

    Args:
        workspace: Workspace display name that holds the analytics lakehouse.
        summary_path: Workspace-relative summary path; defaults to the
            configured status path for the default profile.
        runner: Subprocess runner.

    Returns:
        The summary, or ``None`` when the summary file does not exist.

    Raises:
        fabric_cli.FabricError: If the existence probe, download or JSON parse fails.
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
    source: str = f"{workspace}.Workspace/{resolved_path}"
    if not fabric_cli.exists(source, runner=runner):
        return None
    with tempfile.TemporaryDirectory() as tmp:
        destination: Path = Path(tmp) / "summary.json"
        proc: Any = fabric_cli.run_raw(["cp", source, str(destination), "-f"], runner=runner)
        if proc.returncode != 0 or not destination.exists():
            detail: str = (proc.stderr or proc.stdout).strip()
            raise fabric_cli.FabricError(f"failed to download serving summary {source}: {detail}")
        try:
            raw: str = destination.read_text(encoding="utf-8")
        except OSError as exc:
            raise fabric_cli.FabricError(f"failed to read serving summary {source}") from exc
        try:
            payload: Any = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise fabric_cli.FabricError(f"serving summary {source} is not valid JSON") from exc
    if not isinstance(payload, dict):
        raise fabric_cli.FabricError(f"serving summary {source} is not a JSON object")
    return dict(payload)


def collect(profile: str, *, runner: fabric_cli.Runner | None = None) -> dict[str, Any]:
    """Collect the status report for a profile.

    Args:
        profile: Workspace profile name.
        runner: Subprocess runner.

    Returns:
        The report: workspace, existence, items, schedule and serving summary.

    Raises:
        fabric_cli.FabricError: If any Fabric query or payload fails.
    """
    workspace: str = load_workspace(profile)
    workspace_path: str = f"{workspace}.Workspace"
    try:
        status_config: dict[str, str] | None = fabric_config.status_settings(profile, CONFIG_DIR)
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
        report: dict[str, Any] = collect(str(args.profile))
    except fabric_cli.FabricError as exc:
        sys.stderr.write(f"{exc}\n")
        return 1
    if args.json:
        sys.stdout.write(json.dumps(report, indent=2) + "\n")
    else:
        print(render(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
