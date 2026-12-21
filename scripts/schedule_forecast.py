"""Create the scheduled Fabric jobs for forecast notebooks.

The schedule runs ``Serve_Forecast`` (default), ``Monitor_Forecast`` (analytics)
or ``Replay_Month`` (dataplatform) in New York local time
(``Eastern Standard Time``) across DST, as required by D19/D31. Run with::

    uv run python scripts/schedule_forecast.py --dry-run
    uv run python scripts/schedule_forecast.py --item monitor --dry-run
    uv run python scripts/schedule_forecast.py --item monitor
    uv run python scripts/schedule_forecast.py --profile dataplatform --item replay --interval 30

The default interval is 60 minutes for the hourly ``serve``/``monitor``
schedules and 15 minutes for ``replay`` (the D9 live cadence). The accelerated
fallback used ``--interval 30`` with the notebook defaults (``MODE=accelerated``,
``MAX_SLICES=500``); that schedule was disabled after the replay completed, and
the ledger lease makes a fire a no-op while a batch runs.

The start defaults to today at 00:00 UTC and the end to 2027-01-19 23:00, the
last hour before the D26 freeze on 2027-01-20. ``fab job run-rm`` /
``run-update`` manage an existing schedule when the configuration changes.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import fabric_cli
import fabric_config

ROOT: Path = Path(__file__).resolve().parents[1]
CONFIG_DIR: Path = ROOT / "conf"
DEFAULT_PROFILE: str = "analytics"
DEFAULT_END: str = "2027-01-19T23:00:00"
DEFAULT_INTERVAL: int = 60
REPLAY_DEFAULT_INTERVAL: int = 15
DEFAULT_INTERVALS: dict[str, int] = {
    "serve": DEFAULT_INTERVAL,
    "monitor": DEFAULT_INTERVAL,
    "replay": REPLAY_DEFAULT_INTERVAL,
}
DEFAULT_TIMEZONE: str = "Eastern Standard Time"


def scheduling_profiles() -> dict[str, dict[str, Any]]:
    """Load every configured profile's ``[scheduling]`` settings.

    Profiles are read from ``CONFIG_DIR`` when called, never at import time,
    so a malformed profile file cannot break importing the CLI or ``--help``.

    Returns:
        Mapping from profile name to its validated scheduling settings.

    Raises:
        ValueError: If a profile's ``[scheduling]`` block is malformed.
        OSError: If a profile file cannot be read.
    """
    return fabric_config.available_scheduling_profiles(CONFIG_DIR)


def profile_item_paths() -> dict[str, dict[str, str]]:
    """Return configured schedule item paths keyed by profile then item.

    Item keys are scoped to their profile, so two profiles may reuse an item
    key with different notebook paths without overwriting each other.

    Returns:
        Mapping from profile name to its ``{item_key: notebook_path}`` map.

    Raises:
        ValueError: If a profile's ``[scheduling]`` block is malformed.
        OSError: If a profile file cannot be read.
    """
    profiles: dict[str, dict[str, Any]] = scheduling_profiles()
    return {
        str(profile): {str(item): str(path) for item, path in settings["items"].items()}
        for profile, settings in profiles.items()
    }


def item_path(profile: str, item: str) -> str:
    """Return the configured notebook path for a profile's scheduled item.

    Args:
        profile: Workspace profile name.
        item: Schedule item key configured under ``[scheduling.items]``.

    Returns:
        The relative Fabric item path of the scheduled notebook.

    Raises:
        ValueError: If the profile is invalid or the item key is not
            configured for that profile.
    """
    settings: dict[str, Any] = fabric_config.scheduling_settings(profile, CONFIG_DIR)
    items: dict[str, str] = settings["items"]
    if item not in items:
        raise ValueError(
            f"item {item!r} is not supported for profile {profile!r}; "
            f"expected one of {sorted(items)}"
        )
    return str(items[item])


def default_item_path(profile: str = DEFAULT_PROFILE) -> str:
    """Return the configured default notebook path for a profile.

    Args:
        profile: Workspace profile name.

    Returns:
        The relative Fabric item path of the profile's default scheduled item.
    """
    settings: dict[str, Any] = fabric_config.scheduling_settings(profile, CONFIG_DIR)
    items: dict[str, str] = settings["items"]
    return str(items[str(settings["default_item"])])


def default_start(now: datetime | None = None) -> str:
    """Return today's 00:00:00 UTC date string used as the default start.

    Args:
        now: Optional reference instant; defaults to the current UTC time.

    Returns:
        A ``YYYY-MM-DDT00:00:00`` UTC timestamp with no offset.
    """
    current: datetime = datetime.now(UTC) if now is None else now
    current = current.replace(tzinfo=UTC) if current.tzinfo is None else current.astimezone(UTC)
    return current.strftime("%Y-%m-%dT00:00:00")


def validate_args(
    profile: str,
    item: str,
    start: str,
    end: str,
    interval: int,
) -> tuple[datetime, datetime]:
    """Validate schedule inputs before any Fabric call.

    Args:
        profile: Workspace profile name.
        item: Schedule item key (``serve``, ``monitor`` or ``replay``).
        start: UTC start datetime (no offset).
        end: UTC end datetime (no offset).
        interval: Minutes between runs.

    Returns:
        The parsed ``(start, end)`` datetimes.

    Raises:
        ValueError: If the profile/item combination is unsupported, the
            interval is not positive, the dates are malformed or reversed.
        OSError: If a profile file cannot be read.
    """
    profiles: dict[str, dict[str, Any]] = scheduling_profiles()
    if profile not in profiles:
        raise ValueError(f"unsupported profile {profile!r}; expected one of {sorted(profiles)}")
    profile_items: list[str] = sorted(profiles[profile]["items"])
    all_items: list[str] = sorted(
        {item for settings in profiles.values() for item in settings["items"]}
    )
    if item not in all_items:
        raise ValueError(f"unsupported item {item!r}; expected one of {all_items}")
    if item not in profile_items:
        raise ValueError(
            f"item {item!r} is not supported for profile {profile!r}; "
            f"expected one of {profile_items}"
        )
    if interval <= 0:
        raise ValueError(f"--interval must be a positive number of minutes, got {interval}")
    try:
        start_dt: datetime = datetime.fromisoformat(start)
        end_dt: datetime = datetime.fromisoformat(end)
    except ValueError as exc:
        raise ValueError(f"invalid --start/--end datetime: {exc}") from exc
    if end_dt <= start_dt:
        raise ValueError(f"--end {end!r} must be after --start {start!r}")
    return start_dt, end_dt


def load_config(profile: str = DEFAULT_PROFILE) -> dict[str, Any]:
    """Load ``conf/<profile>.toml``.

    Args:
        profile: Workspace profile name.

    Returns:
        The parsed configuration mapping.

    Raises:
        ValueError: If the profile name is invalid.
        OSError: If the profile TOML cannot be read.
    """
    return fabric_config.load_config(profile, CONFIG_DIR)


def required_workspace(config: dict[str, Any]) -> str:
    """Return the configured workspace name or raise a clear error.

    Args:
        config: Profile TOML mapping.

    Returns:
        The non-empty target workspace display name.

    Raises:
        ValueError: If the profile has no ``workspace`` key or it is blank.
    """
    workspace: str = str(config.get("workspace", "")).strip()
    if not workspace:
        raise ValueError("the profile TOML has no `workspace`")
    return workspace


def schedule_payload(start: str, end: str, interval: int, timezone_id: str) -> dict[str, Any]:
    """Build the ``fab job run-sch`` input payload.

    Args:
        start: Start datetime (UTC, no offset).
        end: End datetime (UTC, no offset).
        interval: Minutes between runs.
        timezone_id: Windows timezone id for local scheduling.

    Returns:
        The schedule payload.

    Raises:
        ValueError: If the interval is not positive.
    """
    if interval <= 0:
        raise ValueError(f"--interval must be a positive number of minutes, got {interval}")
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


def _create_args(
    workspace: str,
    payload: dict[str, Any],
    item_path: str | None = None,
) -> list[str]:
    """Build the ``fab`` arguments (after ``fab``) creating a schedule.

    Args:
        workspace: Workspace display name.
        payload: Schedule payload.
        item_path: Notebook item path to schedule; defaults to the profile's
            configured default item.

    Returns:
        The CLI arguments, without ``fab`` or ``--json``.
    """
    resolved_path: str = default_item_path() if item_path is None else item_path
    return [
        "job",
        "run-sch",
        f"{workspace}.Workspace/{resolved_path}",
        "--input",
        json.dumps(payload),
    ]


def command(
    workspace: str,
    payload: dict[str, Any],
    item_path: str | None = None,
) -> list[str]:
    """Build the ``fab`` command that creates a forecast schedule.

    Args:
        workspace: Workspace display name.
        payload: Schedule payload.
        item_path: Notebook item path to schedule.

    Returns:
        The command list.
    """
    return ["fab", *_create_args(workspace, payload, item_path), "--json"]


def update_command(
    workspace: str,
    schedule_id: str,
    payload: dict[str, Any],
    item_path: str | None = None,
) -> list[str]:
    """Build the ``fab`` command that updates an existing schedule.

    Args:
        workspace: Workspace display name.
        schedule_id: Existing Fabric job schedule id.
        payload: Complete schedule payload.
        item_path: Notebook item path the schedule belongs to.

    Returns:
        The command list.
    """
    resolved_path: str = default_item_path() if item_path is None else item_path
    return [
        "fab",
        "job",
        "run-update",
        f"{workspace}.Workspace/{resolved_path}",
        "--id",
        schedule_id,
        "--input",
        json.dumps(payload),
        "--json",
    ]


def list_schedules(
    workspace: str,
    item_path: str,
    *,
    runner: fabric_cli.Runner | None = None,
) -> list[dict[str, Any]]:
    """Return the existing schedules for an item.

    Args:
        workspace: Workspace display name.
        item_path: Notebook item path.
        runner: Subprocess runner.

    Returns:
        The existing schedule entries.

    Raises:
        fabric_cli.FabricError: If the query fails or the payload is malformed.
    """
    path: str = f"{workspace}.Workspace/{item_path}"
    envelope: dict[str, Any] = fabric_cli.run_fab(
        ["job", "run-list", path, "--schedule"], runner=runner
    )
    result: Any = envelope.get("result")
    if not isinstance(result, dict):
        raise fabric_cli.FabricError(
            f"fab returned a malformed envelope for schedule listing: {envelope!r}"
        )
    data: Any = result.get("data", [])
    if not isinstance(data, list):
        raise fabric_cli.FabricError(f"fab job run-list returned malformed data: {data!r}")
    schedules: list[dict[str, Any]] = []
    for entry in data:
        if not isinstance(entry, dict):
            raise fabric_cli.FabricError(f"fab job run-list returned a non-object entry: {entry!r}")
        schedules.append(dict(entry))
    return schedules


def existing_schedule_id(
    workspace: str,
    item_path: str,
    *,
    runner: fabric_cli.Runner | None = None,
) -> str | None:
    """Return the single existing schedule id for an item, if any.

    Fabric supports at most one schedule per item. More than one entry is a
    conflict that must be resolved manually instead of creating another one.

    Args:
        workspace: Workspace display name.
        item_path: Notebook item path.
        runner: Subprocess runner.

    Returns:
        The existing schedule id, or ``None`` when the item has no schedule.

    Raises:
        fabric_cli.FabricError: If listing fails, returns duplicates, or an
            entry lacks a usable id.
    """
    schedules: list[dict[str, Any]] = list_schedules(workspace, item_path, runner=runner)
    if not schedules:
        return None
    if len(schedules) > 1:
        raise fabric_cli.FabricError(
            f"multiple schedules already exist for {item_path}; refusing to create another"
        )
    schedule_id: Any = schedules[0].get("id")
    if not isinstance(schedule_id, str) or not schedule_id.strip():
        raise fabric_cli.FabricError(
            f"existing schedule for {item_path} has no usable id: {schedules[0]!r}"
        )
    return schedule_id.strip()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the command-line arguments.

    Profiles are read while parsing arguments, not at import time. When a
    profile file is malformed, ``--help`` still renders the option reference
    from the built-in default item keys instead of failing before argparse.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.

    Returns:
        The parsed arguments.

    Raises:
        ValueError: If a profile file is malformed and ``--help`` was not
            requested.
        OSError: If a profile file cannot be read and ``--help`` was not
            requested.
    """
    effective_argv: list[str] = list(sys.argv[1:] if argv is None else argv)
    help_requested: bool = any(token in ("-h", "--help") for token in effective_argv)
    try:
        profiles: dict[str, dict[str, Any]] = scheduling_profiles()
    except (OSError, ValueError):
        if not help_requested:
            raise
        item_names: list[str] = sorted(DEFAULT_INTERVALS)
        default_item: str = "serve"
    else:
        item_names = sorted({item for settings in profiles.values() for item in settings["items"]})
        default_settings: dict[str, Any] = profiles.get(DEFAULT_PROFILE, {})
        default_item = str(
            default_settings.get("default_item", item_names[0] if item_names else "serve")
        )
    parser: argparse.ArgumentParser = argparse.ArgumentParser(
        description="Create or update the hourly Serve_Forecast or Monitor_Forecast schedule."
    )
    parser.add_argument("--profile", default=DEFAULT_PROFILE)
    parser.add_argument("--item", choices=item_names, default=default_item)
    parser.add_argument(
        "--start",
        default=None,
        help="UTC start datetime (default: today 00:00:00 UTC)",
    )
    parser.add_argument("--end", default=DEFAULT_END, help="UTC end datetime")
    parser.add_argument(
        "--interval",
        type=int,
        default=None,
        help="Minutes between runs (default: 60 serve/monitor, 15 replay)",
    )
    parser.add_argument("--timezone", default=DEFAULT_TIMEZONE)
    parser.add_argument("--dry-run", action="store_true", help="Print the command only")
    return parser.parse_args(effective_argv)


def main(
    argv: list[str] | None = None,
    *,
    runner: fabric_cli.Runner | None = None,
) -> int:
    """Create or update the schedule and return a process exit code.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.
        runner: Optional subprocess runner for tests.

    Returns:
        ``0`` when the schedule command succeeds, ``1`` on validation, config,
        OS or CLI failure (never raises ``SystemExit`` for config errors).
    """
    try:
        args: argparse.Namespace = parse_args(argv)
    except (OSError, ValueError) as exc:
        sys.stderr.write(f"cannot load scheduling profiles: {exc}\n")
        return 1
    profile: str = str(args.profile)
    item: str = str(args.item)
    start: str = str(args.start) if args.start else default_start()
    if args.interval is not None:
        interval: int = int(args.interval)
    elif item in DEFAULT_INTERVALS:
        interval = DEFAULT_INTERVALS[item]
    else:
        sys.stderr.write(f"no default --interval configured for item {item!r}\n")
        return 1
    try:
        validate_args(profile, item, start, str(args.end), interval)
    except (OSError, ValueError) as exc:
        sys.stderr.write(f"{exc}\n")
        return 1
    try:
        config: dict[str, Any] = load_config(profile)
    except (OSError, ValueError) as exc:
        sys.stderr.write(f"cannot read profile config for {profile!r}: {exc}\n")
        return 1
    try:
        workspace: str = required_workspace(config)
        payload: dict[str, Any] = schedule_payload(
            start, str(args.end), interval, str(args.timezone)
        )
    except ValueError as exc:
        sys.stderr.write(f"{exc}\n")
        return 1
    try:
        resolved_item_path: str = item_path(profile, item)
    except (OSError, ValueError) as exc:
        sys.stderr.write(f"{exc}\n")
        return 1
    if args.dry_run:
        print(" ".join(command(workspace, payload, resolved_item_path)))
        return 0
    try:
        schedule_id: str | None = existing_schedule_id(workspace, resolved_item_path, runner=runner)
        if schedule_id is None:
            fab_args: list[str] = _create_args(workspace, payload, resolved_item_path)
        else:
            fab_args = update_command(workspace, schedule_id, payload, resolved_item_path)[1:-1]
        envelope: dict[str, Any] = fabric_cli.run_fab(fab_args, runner=runner)
    except (fabric_cli.FabricError, OSError) as exc:
        sys.stderr.write(f"{exc}\n")
        return 1
    sys.stdout.write(json.dumps(envelope) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
