"""Create the hourly Fabric schedule for a forecast notebook.

The schedule runs ``Serve_Forecast`` (default), ``Monitor_Forecast`` (analytics)
or ``Replay_August`` (dataplatform) every hour in New York local time
(``Eastern Standard Time``) across DST, as required by D19/D31. Run with::

    uv run python scripts/schedule_forecast.py --dry-run
    uv run python scripts/schedule_forecast.py --item monitor --dry-run
    uv run python scripts/schedule_forecast.py --item monitor
    uv run python scripts/schedule_forecast.py --profile dataplatform --item replay --interval 30

The replay schedule uses the notebook defaults (``MODE=accelerated``,
``MAX_SLICES=500``); the ledger lease makes a fire a no-op while a batch runs.

The start defaults to today at 00:00 UTC and the end to 2027-01-19 23:00, the
last hour before the D26 freeze on 2027-01-20. ``fab job run-rm`` /
``run-update`` manage an existing schedule when the configuration changes.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import tomllib
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

ROOT: Path = Path(__file__).resolve().parents[1]
CONFIG_DIR: Path = ROOT / "conf"
DEFAULT_PROFILE: str = "analytics"
DEFAULT_START: str = datetime.now(UTC).strftime("%Y-%m-%dT00:00:00")
FREEZE_AT: str = "2027-01-20T00:00:00"
DEFAULT_END: str = "2027-01-19T23:00:00"
DEFAULT_INTERVAL: int = 60
DEFAULT_TIMEZONE: str = "Eastern Standard Time"
ITEM_PATHS: dict[str, str] = {
    "serve": "ml.Folder/Serve_Forecast.Notebook",
    "monitor": "ml.Folder/Monitor_Forecast.Notebook",
    "replay": "ops.Folder/Replay_August.Notebook",
}


def load_config(profile: str = DEFAULT_PROFILE) -> dict[str, Any]:
    """Load ``conf/<profile>.toml``.

    Args:
        profile: Workspace profile name.

    Returns:
        The parsed configuration mapping.
    """
    with (CONFIG_DIR / f"{profile}.toml").open("rb") as handle:
        return tomllib.load(handle)


def schedule_payload(start: str, end: str, interval: int, timezone_id: str) -> dict[str, Any]:
    """Build the ``fab job run-sch`` input payload.

    Args:
        start: Start datetime (UTC, no offset).
        end: End datetime (UTC, no offset).
        interval: Minutes between runs.
        timezone_id: Windows timezone id for local scheduling.

    Returns:
        The schedule payload.
    """
    return {
        "enabled": True,
        "configuration": {
            "startDateTime": start,
            "endDateTime": end,
            "localTimeZoneId": timezone_id,
            "type": "Cron",
            "interval": interval,
        },
    }


def command(
    workspace: str,
    payload: dict[str, Any],
    item_path: str = ITEM_PATHS["serve"],
) -> list[str]:
    """Build the ``fab`` command for a forecast schedule.

    Args:
        workspace: Workspace display name.
        payload: Schedule payload.
        item_path: Notebook item path to schedule.

    Returns:
        The command list.
    """
    return [
        "fab",
        "job",
        "run-sch",
        f"{workspace}.Workspace/{item_path}",
        "--input",
        json.dumps(payload),
        "--json",
    ]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the command-line arguments.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.

    Returns:
        The parsed arguments.
    """
    parser: argparse.ArgumentParser = argparse.ArgumentParser(
        description="Create the hourly Serve_Forecast or Monitor_Forecast schedule."
    )
    parser.add_argument("--profile", default=DEFAULT_PROFILE)
    parser.add_argument("--item", choices=sorted(ITEM_PATHS), default="serve")
    parser.add_argument("--start", default=DEFAULT_START, help="UTC start datetime")
    parser.add_argument("--end", default=DEFAULT_END, help="UTC end datetime")
    parser.add_argument("--interval", type=int, default=DEFAULT_INTERVAL)
    parser.add_argument("--timezone", default=DEFAULT_TIMEZONE)
    parser.add_argument("--dry-run", action="store_true", help="Print the command only")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Create the schedule and return a process exit code.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.

    Returns:
        ``0`` when the schedule command succeeds.
    """
    args: argparse.Namespace = parse_args(argv)
    config: dict[str, Any] = load_config(str(args.profile))
    workspace: str = str(config.get("workspace", "")).strip()
    if not workspace:
        raise SystemExit("the profile TOML has no `workspace`")
    payload: dict[str, Any] = schedule_payload(
        str(args.start), str(args.end), int(args.interval), str(args.timezone)
    )
    cmd: list[str] = command(workspace, payload, ITEM_PATHS[str(args.item)])
    if args.dry_run:
        print(" ".join(cmd))
        return 0
    proc: subprocess.CompletedProcess[str] = subprocess.run(
        cmd, capture_output=True, text=True, encoding="utf-8"
    )
    sys.stdout.write(proc.stdout)
    sys.stderr.write(proc.stderr)
    return proc.returncode


if __name__ == "__main__":
    raise SystemExit(main())
