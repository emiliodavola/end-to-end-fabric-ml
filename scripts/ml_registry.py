"""Keep the MLflow experiment and model inside a workspace folder.

Fabric's MLflow integration creates ``MLExperiment`` and ``MLModel`` items at
the workspace root. This module provisions a dedicated folder (``ml/registry``
by default), creates the items there when they do not exist, and moves an
existing root item into the folder automatically. It is idempotent and is
called by ``scripts/bootstrap.py`` for profiles with an ``[ml]`` block.

Standalone use::

    uv run python scripts/ml_registry.py --profile analytics
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import tomllib
from collections.abc import Mapping
from pathlib import Path
from typing import Any

ROOT: Path = Path(__file__).resolve().parents[1]
CONFIG_DIR: Path = ROOT / "conf"
DEFAULT_PROFILE: str = "analytics"
DEFAULT_FOLDER: str = "ml/registry"
ITEM_TYPES: dict[str, str] = {"MLExperiment": "mlExperiments", "MLModel": "mlModels"}


def fab(*args: str) -> dict[str, Any]:
    """Run a ``fab`` command with ``--json`` and return the parsed envelope.

    Args:
        *args: Arguments forwarded to the helper.

    Returns:
        Result of ``fab``.
    """
    cmd: list[str] = ["fab", *args, "--json"]
    proc: subprocess.CompletedProcess[str] = subprocess.run(
        cmd, capture_output=True, text=True, encoding="utf-8"
    )
    if proc.returncode != 0:
        sys.stderr.write(proc.stdout + proc.stderr)
        raise SystemExit(f"fab failed: {' '.join(cmd)}")
    try:
        return json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        raise SystemExit(f"fab returned non-JSON output: {proc.stdout!r}") from exc


def api_values(*args: str) -> list[dict[str, Any]]:
    """Return the concatenated ``text.value`` payloads of a ``fab api`` call.

    Args:
        *args: Arguments forwarded to the helper.

    Returns:
        Result of ``api_values``.
    """
    envelope: dict[str, Any] = fab("api", *args)
    values: list[dict[str, Any]] = []
    for chunk in envelope.get("result", {}).get("data", []):
        text: Any = chunk.get("text")
        if isinstance(text, dict) and isinstance(text.get("value"), list):
            values.extend(text["value"])
    return values


def exists(path: str) -> bool:
    """Return whether a workspace path exists.

    Args:
        path: Target path.

    Returns:
        Result of ``exists``.
    """
    envelope: dict[str, Any] = fab("exists", path)
    message: str = str(envelope.get("result", {}).get("message", "")).strip().lower()
    return message == "true"


def load_config(profile: str = DEFAULT_PROFILE) -> dict[str, Any]:
    """Load ``conf/<profile>.toml``.

    Args:
        profile: Value passed as ``profile``.

    Returns:
        Result of ``load_config``.
    """
    with (CONFIG_DIR / f"{profile}.toml").open("rb") as handle:
        return tomllib.load(handle)


def registry_settings(settings: Mapping[str, Any]) -> tuple[str, str, str]:
    """Return the folder, experiment and model names from the ``[ml]`` block.

    Args:
        settings: The profile's ``[ml]`` mapping.

    Returns:
        ``(folder, experiment, model)``.

    Raises:
        SystemExit: If a required value is missing.
    """
    folder: str = str(settings.get("folder", DEFAULT_FOLDER)).strip()
    experiment: str = str(settings.get("experiment", "")).strip()
    model: str = str(settings.get("model", "")).strip()
    if not folder or not experiment or not model:
        raise SystemExit("the [ml] block needs folder, experiment and model")
    return folder, experiment, model


def ensure_folder(workspace_path: str, folder: str) -> str:
    """Create the nested folders and return the final CLI path.

    Args:
        workspace_path: Value passed as ``workspace_path``.
        folder: Value passed as ``folder``.

    Returns:
        Result of ``ensure_folder``.
    """
    current: str = workspace_path
    for part in folder.split("/"):
        current = f"{current}/{part}.Folder"
        if exists(current):
            print(f"  exists: {current}")
        else:
            print(f"  create: {current}")
            fab("mkdir", current)
    return current


def resolve_folder_id(folders: list[dict[str, Any]], path: str) -> str:
    """Resolve a nested folder path to its id.

    Args:
        folders: Folder payloads with ``id``, ``displayName`` and optional
            ``parentFolderId``.
        path: Slash-separated folder path (``ml/registry``).

    Returns:
        The folder id.

    Raises:
        SystemExit: If a segment is missing.
    """
    by_parent: dict[str | None, dict[str, str]] = {}
    for folder in folders:
        parent_value: Any = folder.get("parentFolderId")
        by_parent.setdefault(None if parent_value is None else str(parent_value), {})[
            str(folder.get("displayName"))
        ] = str(folder.get("id"))
    parent: str | None = None
    for part in path.split("/"):
        children: dict[str, str] = by_parent.get(parent, {})
        if part not in children:
            raise SystemExit(f"folder not found: {path} (missing {part})")
        parent = children[part]
    return parent or ""


def item_action(found: Mapping[str, Any] | None, folder_id: str) -> str:
    """Decide whether an ML item must be created, moved or left alone.

    Args:
        found: Existing item payload, or ``None``.
        folder_id: Target folder id.

    Returns:
        ``create``, ``move`` or ``exists``.
    """
    if found is None:
        return "create"
    if str(found.get("folderId", "")) == folder_id:
        return "exists"
    return "move"


def ensure_item(
    workspace_path: str,
    workspace_id: str,
    folder_path: str,
    folder_id: str,
    item_type: str,
    name: str,
) -> None:
    """Create or move one ML item into the target folder.

    Args:
        workspace_path: Value passed as ``workspace_path``.
        workspace_id: Value passed as ``workspace_id``.
        folder_path: Value passed as ``folder_path``.
        folder_id: Value passed as ``folder_id``.
        item_type: Value passed as ``item_type``.
        name: Name value.
    """
    list_path: str = f"workspaces/{workspace_id}/{ITEM_TYPES[item_type]}?recursive=true"
    items: list[dict[str, Any]] = api_values("-X", "get", list_path)
    found: dict[str, Any] | None = next(
        (item for item in items if str(item.get("displayName")) == name), None
    )
    action: str = item_action(found, folder_id)
    if action == "exists":
        print(f"  exists: {folder_path}/{name}.{item_type}")
        return
    if action == "move" and found is not None:
        payload: str = json.dumps({"targetFolderId": folder_id})
        fab(
            "api",
            "-X",
            "post",
            f"workspaces/{workspace_id}/items/{found['id']}/move",
            "-i",
            payload,
        )
        print(f"  moved: {name}.{item_type} -> {folder_path}")
        return
    print(f"  create: {folder_path}/{name}.{item_type}")
    fab("mkdir", f"{folder_path}/{name}.{item_type}")


def ensure_registry(
    workspace_path: str,
    workspace_id: str,
    settings: Mapping[str, Any],
) -> None:
    """Ensure the registry folder and its experiment/model items.

    Args:
        workspace_path: Workspace CLI path (``ws_analytics_dev.Workspace``).
        workspace_id: Workspace id.
        settings: The profile's ``[ml]`` block.
    """
    folder: str
    experiment: str
    model: str
    folder, experiment, model = registry_settings(settings)
    folder_path: str = ensure_folder(workspace_path, folder)
    folders: list[dict[str, Any]] = api_values("-X", "get", f"workspaces/{workspace_id}/folders")
    folder_id: str = resolve_folder_id(folders, folder)
    ensure_item(workspace_path, workspace_id, folder_path, folder_id, "MLExperiment", experiment)
    ensure_item(workspace_path, workspace_id, folder_path, folder_id, "MLModel", model)


def workspace_id_by_name(name: str) -> str:
    """Return the workspace id for a display name.

    Args:
        name: Name value.

    Returns:
        Result of ``workspace_id_by_name``.
    """
    for workspace in api_values("-X", "get", "workspaces"):
        if str(workspace.get("displayName")) == name:
            return str(workspace["id"])
    raise SystemExit(f"workspace {name!r} not found")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the command-line arguments.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.

    Returns:
        Result of ``parse_args``.
    """
    parser: argparse.ArgumentParser = argparse.ArgumentParser(
        description="Ensure the MLflow experiment/model live in a workspace folder."
    )
    parser.add_argument("--profile", default=DEFAULT_PROFILE)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Ensure the registry for a profile and return a process exit code.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.

    Returns:
        Result of ``main``.
    """
    args: argparse.Namespace = parse_args(argv)
    config: dict[str, Any] = load_config(str(args.profile))
    settings: Any = config.get("ml")
    if not isinstance(settings, dict):
        raise SystemExit("the profile TOML has no [ml] block")
    workspace: str = str(config.get("workspace", "")).strip()
    if not workspace:
        raise SystemExit("the profile TOML has no `workspace`")
    workspace_id: str = workspace_id_by_name(workspace)
    print(f"ML registry for {workspace}:")
    ensure_registry(f"{workspace}.Workspace", workspace_id, settings)
    print("ML registry complete (idempotent).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
