"""Idempotent upload of profile runtime configs and reference files.

The mappings come from each profile's ``[uploads]`` table in
``conf/<profile>.toml``; every copy uses ``fab cp ... -f`` (create-or-update)
so rerunning is safe.
"""

from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import fabric_cli
import fabric_config
from gold_helpers import validate_relative_path

ROOT: Path = Path(__file__).resolve().parents[1]
DEFAULT_PROFILE: str = "dataplatform"


@dataclass(frozen=True)
class UploadEntry:
    """One local-to-Fabric file mapping.

    Attributes:
        source: Existing local source file.
        target: Fabric lakehouse Files path.
    """

    source: Path
    target: str


def upload_plan(
    profile: str = DEFAULT_PROFILE, config_dir: Path | None = None
) -> list[UploadEntry]:
    """Build the validated upload plan from a profile's ``[uploads]`` block.

    Args:
        profile: Workspace profile name.
        config_dir: Optional configuration directory.

    Returns:
        Ordered upload entries.

    Raises:
        ValueError: If config, workspace, lakehouse folders or mappings are invalid.
    """
    config: dict[str, Any] = fabric_config.load_config(profile, config_dir)
    workspace: str = str(config.get("workspace", "")).strip()
    if not workspace:
        raise ValueError(f"conf/{profile}.toml has no workspace")
    folders_raw: Any = config.get("lakehouses", {})
    if not isinstance(folders_raw, dict) or not folders_raw:
        raise ValueError(f"conf/{profile}.toml has no [lakehouses] mapping")
    uploads_raw: Any = config.get("uploads")
    if not isinstance(uploads_raw, dict) or not uploads_raw:
        raise ValueError(f"conf/{profile}.toml has no [uploads] mapping")
    root_resolved: Path = ROOT.resolve()
    entries: list[UploadEntry] = []
    for lakehouse, mappings in uploads_raw.items():
        folder: str = str(folders_raw.get(lakehouse, "")).strip()
        if not folder:
            raise ValueError(f"lakehouse {lakehouse!r} has no configured folder")
        if not isinstance(mappings, list) or not mappings:
            raise ValueError(f"uploads for {lakehouse!r} must be a non-empty list")
        for mapping in mappings:
            if not isinstance(mapping, dict):
                raise ValueError(f"upload entry for {lakehouse!r} must be a table")
            source_text: str = str(mapping.get("source", "")).strip()
            target_text: str = str(mapping.get("target", "")).strip()
            if not source_text or not target_text:
                raise ValueError(f"upload entry for {lakehouse!r} needs source and target")
            source: Path = (ROOT / source_text).resolve()
            if not source.is_relative_to(root_resolved) or not source.is_file():
                raise ValueError(f"upload source not found or outside repo: {source_text!r}")
            target: str = validate_relative_path(target_text)
            entries.append(
                UploadEntry(
                    source=source,
                    target=(
                        f"{workspace}.Workspace/{folder}.Folder/{lakehouse}.Lakehouse/{target}"
                    ),
                )
            )
    if not entries:
        raise ValueError(f"conf/{profile}.toml has no upload entries")
    return entries


def upload(
    profile: str = DEFAULT_PROFILE,
    *,
    runner: fabric_cli.Runner | None = None,
    dry_run: bool = False,
) -> list[UploadEntry]:
    """Upload the profile's mapped files idempotently.

    Args:
        profile: Workspace profile name.
        runner: Subprocess runner.
        dry_run: Print the plan without copying.

    Returns:
        The upload entries in execution order.

    Raises:
        fabric_cli.FabricError: If a ``fab cp`` command fails.
    """
    entries: list[UploadEntry] = upload_plan(profile)
    for entry in entries:
        print(f"copy: {entry.source} -> {entry.target}")
        if dry_run:
            continue
        proc: Any = fabric_cli.run_raw(["cp", str(entry.source), entry.target, "-f"], runner=runner)
        if proc.returncode != 0:
            detail: str = (proc.stderr or proc.stdout).strip()
            raise fabric_cli.FabricError(
                f"failed to upload {entry.source} to {entry.target}: {detail}"
            )
    return entries


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse command-line arguments.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.

    Returns:
        The parsed arguments.
    """
    parser: argparse.ArgumentParser = argparse.ArgumentParser(
        description="Idempotently upload profile configs and reference files to Fabric."
    )
    parser.add_argument("--profile", default=DEFAULT_PROFILE)
    parser.add_argument("--dry-run", action="store_true", help="Print the plan only")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Upload the configured files and return a process exit code.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.

    Returns:
        ``0`` on success, ``1`` on validation or Fabric CLI failure.
    """
    args: argparse.Namespace = parse_args(argv)
    try:
        entries: list[UploadEntry] = upload(str(args.profile), dry_run=bool(args.dry_run))
    except (ValueError, OSError, fabric_cli.FabricError) as exc:
        sys.stderr.write(f"{exc}\n")
        return 1
    action: str = "Would upload" if bool(args.dry_run) else "Uploaded"
    print(f"{action} {len(entries)} file(s) (idempotent create-or-update).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
