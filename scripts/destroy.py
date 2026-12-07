"""Guarded teardown of a Fabric workspace.

Destruction is separate from deployment (AGENTS rule 3) and never runs
implicitly. The command requires the exact workspace name and ``--yes``;
without ``--yes`` it prints the plan and exits 2. It never touches the
capacity, and it is idempotent: an absent workspace is reported and exits 0.
"""

from __future__ import annotations

import argparse
import json
import sys
import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import fabric_cli

ROOT: Path = Path(__file__).resolve().parents[1]
CONFIG_DIR: Path = ROOT / "conf"
DEFAULT_PROFILE: str = "dataplatform"
EXIT_PLAN: int = 2


@dataclass(frozen=True)
class DestroyPlan:
    """The validated teardown.

    Attributes:
        profile: Workspace profile.
        workspace: Workspace display name.
        parameter_file: Generated parameter file for the profile.
        clean_params: Whether to remove the generated file.
    """

    profile: str
    workspace: str
    parameter_file: Path
    clean_params: bool = False

    @property
    def workspace_path(self) -> str:
        """Return the CLI workspace path.

        Returns:
            ``<workspace>.Workspace``.
        """
        return f"{self.workspace}.Workspace"

    def commands(self) -> list[list[str]]:
        """Return the CLI commands the plan executes.

        Returns:
            One ``fab rm`` command for the workspace.
        """
        return [["rm", self.workspace_path, "-f"]]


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


def build_plan(
    *,
    profile: str,
    workspace: str,
    allow_unlisted: bool = False,
    clean_params: bool = False,
) -> DestroyPlan:
    """Validate the target and build the teardown plan.

    Args:
        profile: Workspace profile name.
        workspace: Exact workspace display name.
        allow_unlisted: Allow a workspace that is not in the profile TOML.
        clean_params: Remove the generated parameter file after teardown.

    Returns:
        The validated plan.

    Raises:
        SystemExit: If the workspace is empty or does not match the profile.
    """
    target: str = workspace.strip()
    if not target:
        raise SystemExit("--workspace is required")
    configured: str = load_workspace(profile)
    if target != configured and not allow_unlisted:
        raise SystemExit(
            f"workspace {target!r} is not the {profile} profile ({configured!r}); "
            "pass --allow-unlisted for a disposable workspace"
        )
    return DestroyPlan(
        profile=profile,
        workspace=target,
        parameter_file=ROOT / "fabric" / profile / "parameter.yml",
        clean_params=clean_params,
    )


def execute(plan: DestroyPlan, *, runner: fabric_cli.Runner | None = None) -> dict[str, Any]:
    """Execute a confirmed plan.

    An absent workspace is a no-op. The capacity is never touched.

    Args:
        plan: Validated teardown plan.
        runner: Subprocess runner; defaults to the real CLI.

    Returns:
        A summary of what happened.
    """
    report: dict[str, Any] = {
        "workspace": plan.workspace,
        "status": "absent",
        "removed": False,
        "parameter_removed": False,
    }
    if fabric_cli.exists(plan.workspace_path, runner=runner):
        for args in plan.commands():
            fabric_cli.run_fab(args, runner=runner)
        report["status"] = "removed"
        report["removed"] = True
    if plan.clean_params and plan.parameter_file.exists():
        plan.parameter_file.unlink()
        report["parameter_removed"] = True
    return report


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the command-line arguments.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.

    Returns:
        The parsed arguments.
    """
    parser: argparse.ArgumentParser = argparse.ArgumentParser(
        description="Guarded teardown of a Fabric workspace."
    )
    parser.add_argument("--profile", default=DEFAULT_PROFILE)
    parser.add_argument("--workspace", required=True, help="Exact workspace display name")
    parser.add_argument(
        "--allow-unlisted",
        action="store_true",
        help="Allow a workspace that is not in the profile TOML",
    )
    parser.add_argument(
        "--clean-params",
        action="store_true",
        help="Delete fabric/<profile>/parameter.yml after teardown",
    )
    parser.add_argument(
        "--yes",
        action="store_true",
        help="Execute the teardown; without it the plan is printed and nothing changes",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Print the plan or execute it.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.

    Returns:
        ``0`` on success or an absent workspace, ``2`` when not confirmed,
        and ``1`` when the CLI fails.
    """
    args: argparse.Namespace = parse_args(argv)
    plan: DestroyPlan = build_plan(
        profile=str(args.profile),
        workspace=str(args.workspace),
        allow_unlisted=bool(args.allow_unlisted),
        clean_params=bool(args.clean_params),
    )
    print(f"profile: {plan.profile}")
    print(f"workspace: {plan.workspace_path}")
    for command in plan.commands():
        print(f"command: fab {' '.join(command)}")
    if plan.clean_params:
        print(f"parameter file: {plan.parameter_file} (remove)")
    if plan.profile == "dataplatform":
        print("warning: destroy the analytics consumer first; it reads lh_gold.")
    if not args.yes:
        print("refusing to destroy without --yes")
        return EXIT_PLAN
    try:
        report: dict[str, Any] = execute(plan)
    except fabric_cli.FabricError as exc:
        sys.stderr.write(f"{exc}\n")
        return 1
    sys.stdout.write(json.dumps(report, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
