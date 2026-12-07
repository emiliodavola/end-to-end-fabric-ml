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

ROOT: Path = Path(__file__).resolve().parents[1]
CONFIG_DIR: Path = ROOT / "conf"
DEFAULT_PROFILE: str = "analytics"
SERVING_ITEM: str = "ml.Folder/Serve_Forecast.Notebook"
SUMMARY_PATH: str = "ml.Folder/lh_analytics.Lakehouse/Files/_serve_log/summary.json"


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
        The run entries, or an empty list when the query fails.
    """
    try:
        envelope: dict[str, Any] = fabric_cli.run_fab(
            ["job", "run-list", item_path, "--schedule"], runner=runner
        )
    except fabric_cli.FabricError:
        return []
    data: Any = envelope.get("result", {}).get("data", [])
    if not isinstance(data, list):
        return []
    return [dict(entry) for entry in data if isinstance(entry, dict)]


def download_summary(
    workspace: str, *, runner: fabric_cli.Runner | None = None
) -> dict[str, Any] | None:
    """Download and parse the serving summary.

    Args:
        workspace: Workspace display name that holds the analytics lakehouse.
        runner: Subprocess runner.

    Returns:
        The summary, or ``None`` when it cannot be downloaded or parsed.
    """
    source: str = f"{workspace}.Workspace/{SUMMARY_PATH}"
    with tempfile.TemporaryDirectory() as tmp:
        destination: Path = Path(tmp) / "summary.json"
        proc = fabric_cli.run_raw(["cp", source, str(destination), "-f"], runner=runner)
        if proc.returncode != 0 or not destination.exists():
            return None
        try:
            payload: Any = json.loads(destination.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return None
    return dict(payload) if isinstance(payload, dict) else None


def collect(profile: str, *, runner: fabric_cli.Runner | None = None) -> dict[str, Any]:
    """Collect the status report for a profile.

    Args:
        profile: Workspace profile name.
        runner: Subprocess runner.

    Returns:
        The report: workspace, existence, items, schedule and serving summary.
    """
    workspace: str = load_workspace(profile)
    workspace_path: str = f"{workspace}.Workspace"
    report: dict[str, Any] = {
        "profile": profile,
        "workspace": workspace,
        "exists": False,
        "items": [],
        "schedule": [],
        "serving": None,
    }
    if not fabric_cli.exists(workspace_path, runner=runner):
        return report
    report["exists"] = True
    report["items"] = sorted(fabric_cli.ls_names(workspace_path, runner=runner))
    if profile == "analytics":
        report["schedule"] = job_runs(f"{workspace_path}/{SERVING_ITEM}", runner=runner)
        report["serving"] = download_summary(workspace, runner=runner)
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
    if report["profile"] == "analytics":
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
