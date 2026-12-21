"""Idempotent Fabric bootstrap for the medallion PoC.

Run with: ``uv run python scripts/bootstrap.py``.

Creates, in order and only when missing:

1. the workspace assigned to a Fabric capacity;
2. the configured workspace folders (``bronze``, ``silver``, ``gold``, ``ops``);
3. one schema-enabled lakehouse per medallion layer, inside its folder
   (``bronze/lh_bronze``, ``silver/lh_silver``, ``gold/lh_gold``);
4. the ``Files/_config`` directory in each lakehouse and ``Files/reference`` in
   ``lh_gold``;
5. the generated ``fabric/<profile>/parameter.yml`` with the workspace and
   lakehouse ids plus workspace-identity metadata (workspace name/id and
   generation timestamp), driven by the profile's ``[parameterization]`` block.

The profile defaults to ``dataplatform`` and selects ``conf/<profile>.toml``
and ``fabric/<profile>/``. The parameter file is generated instead of committed
because the ids change with the workspace. It uses static ids for the current
environment: fabric-cicd resolves ``$items`` variables only for items in the
repository directory, and the lakehouses are created here, not deployed from
``fabric/<profile>/``.

The script is safe to run repeatedly: every step checks before creating. It
uses the pinned ``fab`` CLI (and therefore its existing authentication).

The capacity is resolved deterministically: an explicit display name or the
``FABRIC_CAPACITY`` environment variable wins; otherwise a single ``FTL*`` /
``F*`` capacity is used. Ambiguity is an error, never a silent first match.

Each lakehouse is schema-enabled (``enableSchemas=true``) so future source or
domain schemas can be added, but the medallion layers are separate lakehouse
items (D33), not schemas inside one lakehouse. Fabric cannot enable schemas on
an existing lakehouse in place, so a non-schema lakehouse stops the script
with the explicit recreation command; it is never deleted automatically.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import fabric_cli
import fabric_config
from atomic_io import atomic_write_text
from capacity_utils import fabric_capacity_names, select_capacity
from ml_registry import ensure_registry

ROOT: Path = Path(__file__).resolve().parents[1]
CONFIG_DIR: Path = ROOT / "conf"
FABRIC_ROOT: Path = ROOT / "fabric"
DEFAULT_PROFILE: str = "dataplatform"
__all__: list[str] = ["fabric_capacity_names", "select_capacity"]


def profile_root(profile: str) -> Path:
    """Return the item-definition root for a workspace profile.

    Args:
        profile: Workspace profile name.

    Returns:
        The ``fabric/<profile>`` directory.
    """
    return fabric_config.profile_root(profile, FABRIC_ROOT)


def parameter_file(profile: str = DEFAULT_PROFILE) -> Path:
    """Return the generated parameter file for a workspace profile.

    Args:
        profile: Workspace profile name.

    Returns:
        The ``fabric/<profile>/parameter.yml`` path.
    """
    return fabric_config.parameter_file(profile, FABRIC_ROOT)


DEFAULT_FOLDERS: tuple[str, ...] = ("bronze", "silver", "gold", "ops")
DEFAULT_LAKEHOUSES: dict[str, str] = {
    "lh_bronze": "bronze",
    "lh_silver": "silver",
    "lh_gold": "gold",
}


def fab(*args: str) -> dict[str, Any]:
    """Delegate a ``fab ... --json`` call to the shared CLI wrapper.

    Args:
        *args: CLI arguments after ``fab``.

    Returns:
        The parsed JSON envelope.
    """
    return fabric_cli.run_fab(list(args))


def api_values(*args: str) -> list[dict[str, Any]]:
    """Delegate a ``fab api`` read to the shared CLI wrapper.

    Args:
        *args: Arguments passed to ``fab api``.

    Returns:
        The concatenated object entries.
    """
    return fabric_cli.api_values(*args)


def ls_names(path: str | None = None) -> set[str]:
    """Delegate listing a workspace path to the shared CLI wrapper.

    Args:
        path: Optional workspace path; ``None`` lists the root.

    Returns:
        The entry names.
    """
    return fabric_cli.ls_names(path)


def exists(path: str) -> bool:
    """Delegate a workspace existence probe to the shared CLI wrapper.

    Args:
        path: Workspace path to probe.

    Returns:
        ``True`` for a literal ``true`` response, ``False`` for ``false``.
    """
    return fabric_cli.exists(path)


def configured_folders(config: dict[str, Any]) -> list[str]:
    """Return the workspace folders to ensure, in configuration order.

    Args:
        config: Configuration mapping.

    Returns:
        Result of ``configured_folders``.
    """
    raw: Any = config.get("folders", DEFAULT_FOLDERS)
    return [str(folder) for folder in raw]


def configured_lakehouses(config: dict[str, Any]) -> list[tuple[str, str]]:
    """Return ``(lakehouse_name, folder)`` pairs from the configuration.

    The canonical form is a ``[lakehouses]`` table mapping name to folder. A
    plain list of names is accepted for backward compatibility (no folder).

    Args:
        config: Configuration mapping.

    Returns:
        Result of ``configured_lakehouses``.
    """
    raw: Any = config.get("lakehouses", DEFAULT_LAKEHOUSES)
    if isinstance(raw, dict):
        pairs: list[tuple[str, str]] = [(str(name), str(folder)) for name, folder in raw.items()]
    else:
        pairs = [(str(name), "") for name in raw]
    if not pairs:
        raise SystemExit("No lakehouses configured")
    return pairs


def workspace_id_by_name(name: str) -> str:
    """Return the Fabric workspace id for a display name.

    Args:
        name: Workspace display name.

    Returns:
        The workspace id.

    Raises:
        SystemExit: If the workspace is not visible.
    """
    for workspace in api_values("-X", "get", "workspaces"):
        if str(workspace.get("displayName")) == name:
            return str(workspace["id"])
    raise SystemExit(f"workspace {name!r} not found")


def lakehouse_ids(workspace_id: str, names: list[str]) -> dict[str, str]:
    """Return the ids of the named lakehouses in a workspace.

    Args:
        workspace_id: Target workspace id.
        names: Lakehouse display names to resolve.

    Returns:
        A mapping from lakehouse name to item id.

    Raises:
        SystemExit: If any requested lakehouse is missing.
    """
    found: dict[str, str] = {}
    for item in api_values("-X", "get", f"workspaces/{workspace_id}/items"):
        if item.get("type") != "Lakehouse":
            continue
        display_name: str = str(item.get("displayName"))
        if display_name in names:
            found[display_name] = str(item["id"])
    missing: list[str] = sorted(set(names) - set(found))
    if missing:
        raise SystemExit(f"lakehouses not found in workspace {workspace_id}: {', '.join(missing)}")
    return found


def ensure_files_config(lakehouse_path: str) -> str:
    """Create the ``Files/_config`` directory in a lakehouse when missing.

    Args:
        lakehouse_path: Fabric CLI path of the lakehouse.

    Returns:
        The ``Files/_config`` path.
    """
    files_path: str = f"{lakehouse_path}/Files"
    config_path: str = f"{files_path}/_config"
    if "_config" in ls_names(files_path):
        print(f"  exists: {config_path}")
        return config_path
    print(f"  create: {config_path}")
    fab("mkdir", config_path)
    return config_path


def ensure_files_reference(lakehouse_path: str) -> str:
    """Create the ``Files/reference`` directory in a lakehouse when missing.

    The gold notebooks read the committed TLC reference lookups from
    ``lh_gold/Files/reference``; ``fabric-cicd`` does not deploy ``Files/``.

    Args:
        lakehouse_path: Fabric CLI path of the lakehouse.

    Returns:
        The ``Files/reference`` path.
    """
    files_path: str = f"{lakehouse_path}/Files"
    reference_path: str = f"{files_path}/reference"
    if "reference" in ls_names(files_path):
        print(f"  exists: {reference_path}")
        return reference_path
    print(f"  create: {reference_path}")
    fab("mkdir", reference_path)
    return reference_path


UUID_PATTERN: str = (
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
    r"[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)
DEFAULT_LAKEHOUSE_PATTERN: str = rf'\#\s*META\s+"default_lakehouse":\s*"({UUID_PATTERN})"'
DEFAULT_LAKEHOUSE_WORKSPACE_PATTERN: str = (
    rf'\#\s*META\s+"default_lakehouse_workspace_id":\s*"({UUID_PATTERN})"'
)
ENVIRONMENT_ID_PATTERN: str = rf'"environmentId":\s*"({UUID_PATTERN})"'
ENVIRONMENT_WORKSPACE_ID_PATTERN: str = rf'"workspaceId":\s*"({UUID_PATTERN})"'


def parameterization_block(config: dict[str, Any]) -> dict[str, Any]:
    """Return the profile's ``[parameterization]`` block.

    Args:
        config: Profile TOML.

    Returns:
        The parameterization mapping.

    Raises:
        SystemExit: If the block is missing or is not a table.
    """
    raw: Any = config.get("parameterization")
    if not isinstance(raw, dict):
        raise SystemExit("the profile TOML has no [parameterization] block")
    return raw


def render_parameter_yaml(
    config: dict[str, Any],
    workspace_id: str,
    lakehouses: dict[str, str],
    generated_at: str | None = None,
) -> str:
    """Render the generated ``fabric/<profile>/parameter.yml`` content.

    The rules come from ``[parameterization]``: one ``default_lakehouse`` rule
    per lakehouse/item list, one ``default_lakehouse_workspace_id`` rule for
    every notebook, and one workspace-name rule. The replacement workspace is
    ``source_workspace`` when the profile declares it, otherwise ``workspace``.

    The file also records the target workspace name, workspace id and
    generation timestamp as leading YAML comments. ``fabric-cicd`` rejects
    unknown top-level keys, so the metadata is kept in comments that
    ``yaml.safe_load`` ignores; ``scripts/deploy.py`` reads them to detect a
    stale file.

    Args:
        config: Profile TOML with ``workspace``, optional ``source_workspace``
            and a ``[parameterization]`` block.
        workspace_id: Target workspace id.
        lakehouses: Mapping from lakehouse name to item id.
        generated_at: Timestamp recorded for this generation; defaults to the
            current UTC instant.

    Returns:
        The YAML document.

    Raises:
        SystemExit: If ``[parameterization]`` is incomplete, the profile has no
            target workspace, or a referenced lakehouse id is missing.
    """
    settings: dict[str, Any] = parameterization_block(config)
    source: str = str(settings.get("workspace_name_source", "")).strip()
    workspace_name_items: list[str] = [
        str(item) for item in settings.get("workspace_name_items", [])
    ]
    environment_name: str = str(settings.get("environment_name", "")).strip()
    environment_items: list[str] = [str(item) for item in settings.get("environment_items", [])]
    lakehouse_items: Any = settings.get("lakehouse_items", {})
    if not isinstance(lakehouse_items, dict):
        raise SystemExit("[parameterization.lakehouse_items] must be a table")
    replacement: str = str(config.get("source_workspace") or config.get("workspace", "")).strip()
    if not replacement:
        raise SystemExit("the profile TOML has no source_workspace or workspace")
    workspace_name: str = str(config.get("workspace", "")).strip()
    if not workspace_name:
        raise SystemExit("the profile TOML has no workspace")
    timestamp: str = (
        generated_at
        if generated_at is not None
        else datetime.now(UTC).isoformat(timespec="seconds")
    )

    lines: list[str] = [
        "# Generated by scripts/bootstrap.py. Do not commit: it contains environment IDs.",
        f"# workspace_name: {workspace_name}",
        f"# workspace_id: {workspace_id}",
        f"# generated_at: {timestamp}",
        "find_replace:",
    ]
    for lakehouse_name, item_names in lakehouse_items.items():
        item_id: str = str(lakehouses.get(str(lakehouse_name), ""))
        if not item_id:
            raise SystemExit(f"missing lakehouse id: {lakehouse_name}")
        rendered_items: str = json.dumps([str(item) for item in item_names])
        lines.extend(
            [
                f"  - find_value: {DEFAULT_LAKEHOUSE_PATTERN}",
                "    replace_value:",
                f'      DEV: "{item_id}"',
                '    is_regex: "true"',
                '    item_type: "Notebook"',
                f"    item_name: {rendered_items}",
            ]
        )
    lines.extend(
        [
            f"  - find_value: {DEFAULT_LAKEHOUSE_WORKSPACE_PATTERN}",
            "    replace_value:",
            f'      DEV: "{workspace_id}"',
            '    is_regex: "true"',
            '    item_type: "Notebook"',
        ]
    )
    if workspace_name_items:
        if not source:
            raise SystemExit("workspace_name_items requires workspace_name_source")
        rendered_items = json.dumps(workspace_name_items)
        lines.extend(
            [
                f'  - find_value: "{source}"',
                "    replace_value:",
                f'      DEV: "{replacement}"',
                '    item_type: "Notebook"',
                f"    item_name: {rendered_items}",
            ]
        )
    if environment_items:
        if not environment_name:
            raise SystemExit("environment_items requires environment_name")
        rendered_items = json.dumps(environment_items)
        lines.extend(
            [
                f"  - find_value: '{ENVIRONMENT_ID_PATTERN}'",
                "    replace_value:",
                f'      DEV: "$items.Environment.{environment_name}.$id"',
                '    is_regex: "true"',
                '    item_type: "Notebook"',
                f"    item_name: {rendered_items}",
                f"  - find_value: '{ENVIRONMENT_WORKSPACE_ID_PATTERN}'",
                "    replace_value:",
                '      DEV: "$workspace.$id"',
                '    is_regex: "true"',
                '    item_type: "Notebook"',
                f"    item_name: {rendered_items}",
            ]
        )
    return "\n".join(lines) + "\n"


def validate_source_workspace(config: dict[str, Any]) -> str | None:
    """Resolve and validate ``source_workspace`` when the profile declares one.

    Args:
        config: Profile TOML.

    Returns:
        The validated source workspace display name, or ``None`` when absent.

    Raises:
        SystemExit: If the source workspace or its ``lh_gold`` lakehouse is
            missing.
    """
    source: str = str(config.get("source_workspace", "")).strip()
    if not source:
        return None
    source_id: str = workspace_id_by_name(source)
    lakehouse_ids(source_id, ["lh_gold"])
    return source


def write_parameter_file(
    config: dict[str, Any],
    workspace_id: str,
    lakehouses: dict[str, str],
    profile: str = DEFAULT_PROFILE,
) -> Path:
    """Write the generated parameter file and return its path.

    Args:
        config: Profile TOML with the ``[parameterization]`` block.
        workspace_id: Target workspace id.
        lakehouses: Mapping with the lakehouse ids.
        profile: Workspace profile whose directory receives the file.

    Returns:
        The generated ``fabric/<profile>/parameter.yml`` path.
    """
    target: Path = parameter_file(profile)
    atomic_write_text(target, render_parameter_yaml(config, workspace_id, lakehouses))
    return target


def ensure_workspace(name: str, capacity: str) -> str:
    """Create the workspace if missing and return its CLI path.

    Args:
        name: Name value.
        capacity: Value passed as ``capacity``.

    Returns:
        Result of ``ensure_workspace``.
    """
    path: str = f"{name}.Workspace"
    if exists(path):
        print(f"  exists: {path}")
        return path
    print(f"  create: {path}")
    fab("mkdir", path, "-P", f"capacityName={capacity}")
    return path


def ensure_folder(workspace_path: str, name: str) -> str:
    """Create the workspace folder if missing and return its CLI path.

    Args:
        workspace_path: Value passed as ``workspace_path``.
        name: Name value.

    Returns:
        Result of ``ensure_folder``.
    """
    path: str = f"{workspace_path}/{name}.Folder"
    if exists(path):
        print(f"  exists: {path}")
        return path
    print(f"  create: {path}")
    fab("mkdir", path)
    return path


def ensure_lakehouse(workspace_path: str, name: str, folder: str, enable_schemas: bool) -> str:
    """Create the schema-enabled lakehouse inside its folder, if missing.

    An existing lakehouse is only accepted when it is schema-enabled (its
    ``Tables`` directory exposes the default ``dbo`` schema). Fabric cannot
    enable schemas in place, so a non-schema lakehouse stops the script with
    the explicit recreation command; it is never deleted automatically.

    Args:
        workspace_path: Value passed as ``workspace_path``.
        name: Name value.
        folder: Value passed as ``folder``.
        enable_schemas: Value passed as ``enable_schemas``.

    Returns:
        Result of ``ensure_lakehouse``.
    """
    folder_path: str = f"{workspace_path}/{folder}.Folder" if folder else workspace_path
    item: str = f"{name}.Lakehouse"
    path: str = f"{folder_path}/{item}"
    if exists(path):
        tables: set[str] = ls_names(f"{path}/Tables")
        if enable_schemas and "dbo" not in tables:
            raise SystemExit(
                f"Lakehouse {path} exists but is not schema-enabled.\n"
                "Fabric cannot enable schemas in place. Recreate the empty lakehouse explicitly:\n"
                f'  uv run fab rm "{path}" -f\n'
                "  uv run python scripts/bootstrap.py\n"
                "(A lakehouse that already holds data must be migrated, not recreated.)"
            )
        print(f"  exists: {path}")
        return path
    params: list[str] = ["-P", "enableSchemas=true"] if enable_schemas else []
    print(f"  create: {path} (schemas={'on' if enable_schemas else 'off'})")
    fab("mkdir", path, *params)
    return path


def load_config(profile: str = DEFAULT_PROFILE) -> dict[str, Any]:
    """Load the bootstrap configuration from ``conf/<profile>.toml``.

    Args:
        profile: Workspace profile name.

    Returns:
        The parsed configuration mapping.

    Raises:
        ValueError: If the profile name is invalid.
        OSError: If the profile TOML cannot be read.
    """
    return fabric_config.load_config(profile, CONFIG_DIR)


def validate_profile_config(config: dict[str, Any]) -> str:
    """Validate the required bootstrap profile keys before any Fabric call.

    Args:
        config: Profile TOML mapping.

    Returns:
        The target workspace display name.

    Raises:
        ValueError: If the profile has no non-empty ``workspace`` or no
            ``[parameterization]`` table.
    """
    workspace: str = str(config.get("workspace", "")).strip()
    if not workspace:
        raise ValueError("the profile TOML has no `workspace`")
    try:
        parameterization_block(config)
    except SystemExit as exc:
        raise ValueError(str(exc)) from exc
    return workspace


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the command-line arguments.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]`` when omitted.

    Returns:
        The parsed arguments.
    """
    parser: argparse.ArgumentParser = argparse.ArgumentParser(
        description="Bootstrap a Fabric workspace profile (default: dataplatform)."
    )
    parser.add_argument(
        "--profile",
        default=DEFAULT_PROFILE,
        help="Workspace profile (reads conf/<profile>.toml; default: dataplatform)",
    )
    return parser.parse_args(argv)


def _bootstrap_profile(profile: str) -> int:
    """Provision one validated profile and return a success code.

    Args:
        profile: Workspace profile name.

    Returns:
        ``0`` when provisioning succeeds.
    """
    config: dict[str, Any] = load_config(profile)
    workspace_name: str = validate_profile_config(config)
    folders: list[str] = configured_folders(config)
    lakehouse_pairs: list[tuple[str, str]] = configured_lakehouses(config)

    capacities: list[dict[str, Any]] = api_values("-X", "get", "capacities")
    capacity: str = select_capacity(
        capacities,
        str(config.get("capacity", "")),
        os.environ.get("FABRIC_CAPACITY"),
    )
    print(f"Capacity: {capacity}")

    workspace_path: str = ensure_workspace(workspace_name, capacity)

    for folder in folders:
        ensure_folder(workspace_path, folder)

    enable_schemas: bool = bool(config.get("enable_schemas", True))
    lakehouse_paths: dict[str, str] = {}
    for name, folder in lakehouse_pairs:
        lakehouse_paths[name] = ensure_lakehouse(workspace_path, name, folder, enable_schemas)
        ensure_files_config(lakehouse_paths[name])
        if name == "lh_gold":
            ensure_files_reference(lakehouse_paths[name])

    workspace_id: str = workspace_id_by_name(workspace_name)
    ids: dict[str, str] = lakehouse_ids(workspace_id, list(lakehouse_paths))
    source_workspace: str | None = validate_source_workspace(config)
    if source_workspace:
        print(f"Source workspace: {source_workspace} (lh_gold resolved).")
    parameter_path: Path = write_parameter_file(config, workspace_id, ids, profile)
    print(f"Wrote {parameter_path} (generated; not committed).")

    ml_settings: Any = config.get("ml")
    if isinstance(ml_settings, dict):
        ensure_registry(workspace_path, workspace_id, ml_settings)

    print("Bootstrap complete (idempotent).")
    return 0


def main(argv: list[str] | None = None) -> int:
    """Load the profile configuration and idempotently provision its resources.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]`` when omitted.

    Returns:
        ``0`` when provisioning succeeds, ``1`` on a profile, configuration,
        OS, or Fabric CLI failure.
    """
    args: argparse.Namespace = parse_args(argv)
    profile: str = str(args.profile)
    try:
        return _bootstrap_profile(profile)
    except SystemExit as exc:
        message: str = str(exc)
        if message:
            sys.stderr.write(f"{message}\n")
        return 1
    except (fabric_cli.FabricError, ValueError, OSError) as exc:
        sys.stderr.write(f"{exc}\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
