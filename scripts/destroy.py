"""Guarded teardown of a Fabric workspace.

Destruction is separate from deployment (AGENTS rule 3) and never runs
implicitly. The command requires the exact workspace name and ``--yes``;
without ``--yes`` it prints the plan and exits 2. It never touches the
capacity, and it is idempotent: an absent workspace is reported and exits 0.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import fabric_cli
import fabric_config

ROOT: Path = Path(__file__).resolve().parents[1]
CONFIG_DIR: Path = ROOT / "conf"
DEFAULT_PROFILE: str = "dataplatform"
EXIT_PLAN: int = 2
PROFILE_PATTERN: re.Pattern[str] = re.compile(r"^[a-z0-9_]+$")
DISPOSABLE_WORKSPACE_PATTERN: re.Pattern[str] = re.compile(r"(?:^|_)dev(?:_|$)", re.IGNORECASE)


def validate_profile(profile: str) -> str:
    """Validate a workspace profile name before any path access.

    Args:
        profile: Candidate profile name.

    Returns:
        The validated profile name.

    Raises:
        SystemExit: If the name is empty or contains unexpected characters.
    """
    if not PROFILE_PATTERN.fullmatch(profile):
        raise SystemExit(
            f"invalid profile {profile!r}: expected lowercase letters, digits and underscores"
        )
    return profile


def _confined_path(base: Path, *parts: str) -> Path:
    """Resolve a path under ``base`` and refuse escapes.

    Args:
        base: Allowed root directory.
        *parts: Relative path components.

    Returns:
        The resolved path under ``base``.

    Raises:
        SystemExit: If the resolved path escapes ``base``.
    """
    root: Path = base.resolve()
    candidate: Path = root.joinpath(*parts).resolve()
    if not candidate.is_relative_to(root):
        raise SystemExit(f"refusing path outside {root}: {candidate}")
    return candidate


def is_disposable_workspace(workspace: str) -> bool:
    """Return whether a workspace name looks like a disposable development target.

    Args:
        workspace: Workspace display name.

    Returns:
        ``True`` when the name contains a delimited ``dev`` token.
    """
    return DISPOSABLE_WORKSPACE_PATTERN.search(workspace) is not None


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
        SystemExit: If the profile name is invalid or the TOML has no workspace.
    """
    validated: str = validate_profile(profile)
    config_path: Path = _confined_path(CONFIG_DIR, f"{validated}.toml")
    with config_path.open("rb") as handle:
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
    allow_production: bool = False,
    clean_params: bool = False,
) -> DestroyPlan:
    """Validate the target and build the teardown plan.

    Deleting a workspace outside the profile TOML requires ``allow_unlisted``
    and only accepts disposable names containing a ``_dev`` token. A
    production-looking unlisted name additionally requires the dedicated
    ``allow_production`` override.

    Args:
        profile: Workspace profile name.
        workspace: Exact workspace display name.
        allow_unlisted: Allow a workspace that is not in the profile TOML.
        allow_production: Explicit override for a non-disposable unlisted name.
        clean_params: Remove the generated parameter file after teardown.

    Returns:
        The validated plan.

    Raises:
        SystemExit: If the profile is invalid, the workspace is empty, or the
            workspace does not match the profile or unlisted safety guard.
    """
    validated: str = validate_profile(profile)
    target: str = workspace.strip()
    if not target:
        raise SystemExit("--workspace is required")
    configured: str = load_workspace(validated)
    if target != configured:
        if not allow_unlisted:
            raise SystemExit(
                f"workspace {target!r} is not the {validated} profile ({configured!r}); "
                "pass --allow-unlisted for a disposable workspace"
            )
        if not is_disposable_workspace(target) and not allow_production:
            raise SystemExit(
                f"refusing unlisted production-looking workspace {target!r}: "
                "unlisted deletion is limited to disposable names containing `_dev`; "
                "pass --allow-production only for a deliberate non-dev teardown"
            )
    return DestroyPlan(
        profile=validated,
        workspace=target,
        parameter_file=fabric_config.parameter_file(validated, ROOT / "fabric"),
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

    Raises:
        fabric_cli.FabricError: If a Fabric CLI command fails or the generated
            parameter file cannot be removed.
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
        try:
            plan.parameter_file.unlink()
        except OSError as exc:
            raise fabric_cli.FabricError(
                f"failed to remove parameter file {plan.parameter_file}: {exc}"
            ) from exc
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
        help="Allow a disposable workspace (name containing _dev) not in the profile TOML",
    )
    parser.add_argument(
        "--allow-production",
        action="store_true",
        help="Explicitly override the unlisted production-name guard (requires --allow-unlisted)",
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
        and ``1`` when configuration, OS or CLI handling fails.
    """
    args: argparse.Namespace = parse_args(argv)
    try:
        plan: DestroyPlan = build_plan(
            profile=str(args.profile),
            workspace=str(args.workspace),
            allow_unlisted=bool(args.allow_unlisted),
            allow_production=bool(args.allow_production),
            clean_params=bool(args.clean_params),
        )
    except SystemExit as exc:
        message: str = str(exc)
        if message:
            sys.stderr.write(f"{message}\n")
        return 1
    except (OSError, ValueError) as exc:
        sys.stderr.write(f"{exc}\n")
        return 1
    print(f"profile: {plan.profile}")
    print(f"workspace: {plan.workspace_path}")
    for command in plan.commands():
        print(f"command: fab {' '.join(command)}")
    if plan.clean_params:
        print(f"parameter file: {plan.parameter_file} (remove)")
    try:
        dependents: list[str] = fabric_config.dependent_profiles(plan.workspace)
    except (OSError, ValueError) as exc:
        sys.stderr.write(f"{exc}\n")
        return 1
    if dependents:
        names: str = ", ".join(dependents)
        print(f"warning: destroy the dependent consumer profile(s) first: {names} (reads lh_gold).")
    if not args.yes:
        print("refusing to destroy without --yes")
        return EXIT_PLAN
    try:
        report: dict[str, Any] = execute(plan)
    except (fabric_cli.FabricError, OSError) as exc:
        sys.stderr.write(f"{exc}\n")
        return 1
    sys.stdout.write(json.dumps(report, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
