"""Idempotent Fabric bootstrap for the medallion PoC.

Run with: ``uv run python scripts/bootstrap.py``.

Creates, in order and only when missing:

1. the workspace assigned to a Fabric capacity;
2. the configured workspace folders (``bronze``, ``silver``, ``gold``, ``ops``);
3. one schema-enabled lakehouse per medallion layer, inside its folder
   (``bronze/lh_bronze``, ``silver/lh_silver``, ``gold/lh_gold``).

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

import json
import os
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Any

ROOT: Path = Path(__file__).resolve().parents[1]
CONFIG: Path = ROOT / "conf" / "fabric.toml"

DEFAULT_FOLDERS: tuple[str, ...] = ("bronze", "silver", "gold", "ops")
DEFAULT_LAKEHOUSES: dict[str, str] = {
    "lh_bronze": "bronze",
    "lh_silver": "silver",
    "lh_gold": "gold",
}


def fab(*args: str) -> dict[str, Any]:
    """Run a ``fab`` command with ``--json`` and return the parsed envelope."""
    cmd: list[str] = ["fab", *args, "--json"]
    try:
        proc: subprocess.CompletedProcess[str] = subprocess.run(
            cmd, capture_output=True, text=True, encoding="utf-8"
        )
    except FileNotFoundError as exc:
        raise SystemExit("`fab` not found. Run with `uv run python scripts/bootstrap.py`.") from exc
    if proc.returncode != 0:
        sys.stderr.write(proc.stdout + proc.stderr)
        raise SystemExit(f"fab failed: {' '.join(cmd)}")
    try:
        envelope: dict[str, Any] = json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        raise SystemExit(f"fab returned non-JSON output: {proc.stdout!r}") from exc
    return envelope


def api_values(*args: str) -> list[dict[str, Any]]:
    """Return the concatenated ``text.value`` payloads of a ``fab api`` call."""
    envelope: dict[str, Any] = fab("api", *args)
    values: list[dict[str, Any]] = []
    for chunk in envelope.get("result", {}).get("data", []):
        text: Any = chunk.get("text")
        if isinstance(text, dict) and isinstance(text.get("value"), list):
            values.extend(text["value"])
    return values


def ls_names(path: str | None = None) -> set[str]:
    """Return the names visible at the root or inside a workspace path."""
    args: list[str] = ["ls"] if path is None else ["ls", path]
    envelope: dict[str, Any] = fab(*args)
    entries: list[dict[str, Any]] = envelope.get("result", {}).get("data", [])
    return {str(entry["name"]) for entry in entries}


def exists(path: str) -> bool:
    """Return whether a workspace path (item or folder) exists."""
    envelope: dict[str, Any] = fab("exists", path)
    message: str = str(envelope.get("result", {}).get("message", "")).strip().lower()
    return message == "true"


def fabric_capacity_names(capacities: list[dict[str, Any]]) -> list[str]:
    """Return the sorted display names of the Fabric (``FTL*``/``F*``) capacities."""
    names: list[str] = []
    for capacity in capacities:
        name: Any = capacity.get("displayName")
        sku: str = str(capacity.get("sku", ""))
        if name and sku.startswith(("FTL", "F")):
            names.append(str(name))
    return sorted(set(names))


def select_capacity(capacities: list[dict[str, Any]], configured: str, override: str | None) -> str:
    """Resolve the capacity display name deterministically.

    Args:
        capacities: The raw capacity payloads from ``fab api -X get capacities``.
        configured: The ``capacity`` value from ``conf/fabric.toml``.
        override: The ``FABRIC_CAPACITY`` environment value, if any.

    Returns:
        The capacity display name to use.

    Raises:
        SystemExit: If the requested capacity is unknown, none exists, or the
            automatic resolution is ambiguous.
    """
    candidates: list[str] = fabric_capacity_names(capacities)
    target: str = (override or configured or "").strip()
    if target and target.lower() != "auto":
        if target in candidates:
            return target
        available: str = ", ".join(candidates) or "none"
        raise SystemExit(f"Capacity {target!r} not found among Fabric capacities: {available}")
    if len(candidates) == 1:
        return candidates[0]
    if not candidates:
        raise SystemExit("No Fabric capacity (FTL* or F*) found")
    raise SystemExit(
        "Multiple Fabric capacities found; pin one explicitly with FABRIC_CAPACITY "
        "or the `capacity` key in conf/fabric.toml: " + ", ".join(candidates)
    )


def configured_folders(config: dict[str, Any]) -> list[str]:
    """Return the workspace folders to ensure, in configuration order."""
    raw: Any = config.get("folders", DEFAULT_FOLDERS)
    return [str(folder) for folder in raw]


def configured_lakehouses(config: dict[str, Any]) -> list[tuple[str, str]]:
    """Return ``(lakehouse_name, folder)`` pairs from the configuration.

    The canonical form is a ``[lakehouses]`` table mapping name to folder. A
    plain list of names is accepted for backward compatibility (no folder).
    """
    raw: Any = config.get("lakehouses", DEFAULT_LAKEHOUSES)
    if isinstance(raw, dict):
        pairs: list[tuple[str, str]] = [(str(name), str(folder)) for name, folder in raw.items()]
    else:
        pairs = [(str(name), "") for name in raw]
    if not pairs:
        raise SystemExit("No lakehouses configured")
    return pairs


def ensure_workspace(name: str, capacity: str) -> str:
    """Create the workspace if missing and return its CLI path."""
    path: str = f"{name}.Workspace"
    if exists(path):
        print(f"  exists: {path}")
        return path
    print(f"  create: {path}")
    fab("mkdir", path, "-P", f"capacityName={capacity}")
    return path


def ensure_folder(workspace_path: str, name: str) -> str:
    """Create the workspace folder if missing and return its CLI path."""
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


def load_config() -> dict[str, Any]:
    """Load the bootstrap configuration from ``conf/fabric.toml``."""
    with CONFIG.open("rb") as fh:
        return tomllib.load(fh)


def main() -> int:
    """Load the configuration and idempotently provision the Fabric resources."""
    config: dict[str, Any] = load_config()

    capacities: list[dict[str, Any]] = api_values("-X", "get", "capacities")
    capacity: str = select_capacity(
        capacities,
        str(config.get("capacity", "")),
        os.environ.get("FABRIC_CAPACITY"),
    )
    print(f"Capacity: {capacity}")

    workspace_path: str = ensure_workspace(str(config["workspace"]), capacity)

    for folder in configured_folders(config):
        ensure_folder(workspace_path, folder)

    enable_schemas: bool = bool(config.get("enable_schemas", True))
    for name, folder in configured_lakehouses(config):
        ensure_lakehouse(workspace_path, name, folder, enable_schemas)

    print("Bootstrap complete (idempotent).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
