"""Idempotent Fabric bootstrap: ensure the workspace and lakehouse exist.

Run with: uv run python scripts/bootstrap.py

The script is safe to run repeatedly: it checks for each resource and only creates
what is missing. It uses the pinned `fab` CLI (and therefore its existing auth).
"""

from __future__ import annotations

import json
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Any

ROOT: Path = Path(__file__).resolve().parents[1]
CONFIG: Path = ROOT / "conf" / "fabric.toml"


def fab(*args: str) -> dict[str, Any]:
    """Run a `fab` command with --json and return the parsed envelope."""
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
    """Return the concatenated `text.value` payloads of a `fab api` call."""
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
    return {entry["name"] for entry in entries}


def resolve_capacity(target: str) -> str:
    """Resolve the configured capacity to its display name."""
    capacities: list[dict[str, Any]] = api_values("-X", "get", "capacities")
    if target == "auto":
        candidates: list[dict[str, Any]] = [
            capacity
            for capacity in capacities
            if str(capacity.get("sku", "")).startswith(("FTL", "F"))
        ]
        if not candidates:
            raise SystemExit("No Fabric capacity (FTL* or F*) found")
        return str(candidates[0]["displayName"])
    if not any(capacity.get("displayName") == target for capacity in capacities):
        raise SystemExit(f"Capacity not found: {target}")
    return target


def ensure_workspace(name: str, capacity: str) -> str:
    """Create the workspace if missing and return its CLI path."""
    path: str = f"{name}.Workspace"
    if path in ls_names():
        print(f"  exists: {path}")
        return path
    print(f"  create: {path}")
    fab("mkdir", path, "-P", f"capacityName={capacity}")
    return path


def ensure_lakehouse(workspace_path: str, name: str) -> str:
    """Create the lakehouse if missing and return its CLI path."""
    item_name: str = f"{name}.Lakehouse"
    path: str = f"{workspace_path}/{item_name}"
    if item_name in ls_names(workspace_path):
        print(f"  exists: {path}")
        return path
    print(f"  create: {path}")
    fab("mkdir", path)
    return path


def main() -> int:
    """Load the configuration and idempotently provision the Fabric resources."""
    with CONFIG.open("rb") as fh:
        config: dict[str, Any] = tomllib.load(fh)

    capacity: str = resolve_capacity(str(config["capacity"]))
    print(f"Capacity: {capacity}")

    workspace_path: str = ensure_workspace(str(config["workspace"]), capacity)
    ensure_lakehouse(workspace_path, str(config["lakehouse"]))
    print("Bootstrap complete (idempotent).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
