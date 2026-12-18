"""Command wrapper to run the Fabric Maintenance notebook."""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any

import fabric_cli
import fabric_config

DEFAULT_PROFILE: str = "dataplatform"
DEFAULT_ITEM: str = "ops.Folder/Maintenance.Notebook"


def command(workspace: str, item_path: str = DEFAULT_ITEM) -> list[str]:
    """Build the ``fab job start`` arguments for the Maintenance notebook.

    Args:
        workspace: Workspace display name.
        item_path: Workspace-relative Maintenance notebook path.

    Returns:
        Arguments after ``fab``.
    """
    return ["job", "start", f"{workspace}.Workspace/{item_path}"]


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse command-line arguments.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.

    Returns:
        The parsed arguments.
    """
    parser: argparse.ArgumentParser = argparse.ArgumentParser(
        description="Run the Fabric Maintenance notebook (OPTIMIZE/VACUUM)."
    )
    parser.add_argument("--profile", default=DEFAULT_PROFILE)
    parser.add_argument("--item", default=DEFAULT_ITEM)
    parser.add_argument("--dry-run", action="store_true", help="Print the fab command only")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Start the maintenance notebook and return a process exit code.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.

    Returns:
        ``0`` on success, ``1`` on configuration or Fabric CLI failure.
    """
    args: argparse.Namespace = parse_args(argv)
    try:
        config: dict[str, Any] = fabric_config.load_config(str(args.profile))
        workspace: str = str(config.get("workspace", "")).strip()
        if not workspace:
            raise ValueError(f"conf/{args.profile}.toml has no workspace")
        fab_args: list[str] = command(workspace, str(args.item))
        if args.dry_run:
            print(" ".join(["fab", *fab_args, "--json"]))
            return 0
        envelope: dict[str, Any] = fabric_cli.run_fab(fab_args)
    except (OSError, ValueError, fabric_cli.FabricError) as exc:
        sys.stderr.write(f"{exc}\n")
        return 1
    sys.stdout.write(json.dumps(envelope) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
