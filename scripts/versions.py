"""Snapshot the Microsoft Fabric platform versions in use.

The script queries the live control plane (capacity SKU/region and each
workspace's Spark runtime) and combines it with the declared Fabric runtime of
the ``Forecast_Environment`` item. It writes a machine-readable
``conf/fabric-versions.json`` and a human-readable ``docs/fabric-versions.md``.

It intentionally focuses on **Fabric platform** versions. Repository pins
(``environment.yml``, ``pyproject.toml``, ``uv.lock``) are not duplicated here.

Run with::

    uv run python scripts/versions.py
    uv run python scripts/versions.py --check   # fail on drift

``--check`` requires an authenticated ``fab`` session; it is not part of CI.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tomllib
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import capacity_utils
import fabric_cli
import fabric_config
from atomic_io import atomic_write_text

ROOT: Path = Path(__file__).resolve().parents[1]
CONFIG_DIR: Path = ROOT / "conf"
DOCS_DIR: Path = ROOT / "docs"
JSON_PATH: Path = CONFIG_DIR / "fabric-versions.json"
MARKDOWN_PATH: Path = DOCS_DIR / "fabric-versions.md"
RUNTIME_SOURCE: str = "https://learn.microsoft.com/en-us/fabric/data-engineering/runtime"
RUNTIME_COMPONENTS: dict[str, dict[str, str]] = {
    "2.0": {
        "spark": "4.1",
        "python": "3.13",
        "java": "21",
        "scala": "2.13.16",
        "delta_lake": "4.2",
        "os": "Mariner 3.0",
    },
    "1.3": {
        "spark": "3.5.5",
        "python": "3.11",
        "java": "11",
        "scala": "2.12.17",
        "delta_lake": "3.2",
        "os": "Mariner 2.0",
    },
}


def api_values(*args: str) -> list[dict[str, Any]]:
    """Return the concatenated ``text.value`` payloads of a ``fab api`` call.

    Args:
        *args: Arguments passed to ``fab api``.

    Returns:
        The concatenated object entries.

    Raises:
        fabric_cli.FabricError: If the envelope or any chunk is malformed.
    """
    return fabric_cli.api_values(*args)


def api_object(*args: str) -> dict[str, Any]:
    """Return the single object payload of a ``fab api`` call.

    Some endpoints (for example ``spark/settings``) return the object directly
    instead of wrapping it in ``text.value``.

    Args:
        *args: Arguments forwarded to the helper.

    Returns:
        The object payload, or an empty mapping when none is present.

    Raises:
        fabric_cli.FabricError: If the envelope or any chunk is malformed.
    """
    return fabric_cli.api_object(*args)


def load_toml(path: Path) -> dict[str, Any]:
    """Load a TOML file.

    Args:
        path: Target path.

    Returns:
        Result of ``load_toml``.
    """
    with path.open("rb") as handle:
        return tomllib.load(handle)


def parse_runtime_version(path: Path) -> str:
    """Parse ``runtime_version`` from a ``Sparkcompute.yml`` file.

    Args:
        path: Spark compute YAML path.

    Returns:
        The runtime version string.

    Raises:
        SystemExit: If the key is missing.
    """
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.strip().startswith("runtime_version:"):
            return line.split(":", 1)[1].strip().strip('"').strip("'")
    raise SystemExit(f"no runtime_version in {path}")


def configured_capacity(profiles: Mapping[str, Mapping[str, Any]]) -> str:
    """Return the single explicit capacity pinned by the profile configs.

    Args:
        profiles: Loaded profile configurations.

    Returns:
        The configured capacity display name, or an empty string when unpinned.

    Raises:
        SystemExit: If profiles pin different capacities.
    """
    values: list[str] = sorted(
        {
            str(config.get("capacity", "")).strip()
            for config in profiles.values()
            if str(config.get("capacity", "")).strip()
            and str(config.get("capacity", "")).strip().lower() != "auto"
        }
    )
    if len(values) > 1:
        raise SystemExit("profiles pin different capacities: " + ", ".join(values))
    return values[0] if values else ""


def resolve_capacity(
    capacities: list[dict[str, Any]],
    configured: str = "",
    override: str | None = None,
) -> dict[str, str]:
    """Return the selected Fabric capacity details.

    The selection uses the same deterministic ambiguity check as bootstrap.

    Args:
        capacities: Raw capacity payloads.
        configured: Optional configured capacity display name.
        override: Optional environment override.

    Returns:
        Display name, SKU, region and state.

    Raises:
        SystemExit: If no capacity exists or the selection is ambiguous.
    """
    selected_name: str = capacity_utils.select_capacity(capacities, configured, override)
    selected: dict[str, Any] = next(
        capacity for capacity in capacities if str(capacity.get("displayName", "")) == selected_name
    )
    return {
        "display_name": str(selected.get("displayName", "")),
        "sku": str(selected.get("sku", "")),
        "region": str(selected.get("region", "")),
        "state": str(selected.get("state", "")),
    }


def workspace_runtimes(
    profiles: Mapping[str, Mapping[str, Any]],
) -> dict[str, dict[str, str]]:
    """Return the Spark runtime and pool for each configured workspace.

    Args:
        profiles: Value passed as ``profiles``.

    Returns:
        Result of ``workspace_runtimes``.
    """
    workspaces: list[dict[str, Any]] = api_values("-X", "get", "workspaces")
    by_name: dict[str, str] = {
        str(workspace.get("displayName")): str(workspace.get("id")) for workspace in workspaces
    }
    result: dict[str, dict[str, str]] = {}
    for profile, config in profiles.items():
        name: str = str(config.get("workspace", "")).strip()
        if not name:
            continue
        if name not in by_name:
            result[name] = {"profile": str(profile), "runtime_version": "not found"}
            continue
        payload: dict[str, Any] = api_object(
            "-X", "get", f"workspaces/{by_name[name]}/spark/settings"
        )
        environment: Mapping[str, Any] = payload.get("environment", {}) or {}
        pool: Mapping[str, Any] = payload.get("pool", {}) or {}
        default_pool: Mapping[str, Any] = pool.get("defaultPool", {}) or {}
        starter_pool: Mapping[str, Any] = pool.get("starterPool", {}) or {}
        result[name] = {
            "profile": str(profile),
            "runtime_version": str(environment.get("runtimeVersion", "unknown")),
            "default_pool": str(default_pool.get("name", "unknown")),
            "max_node_count": str(starter_pool.get("maxNodeCount", "")),
            "max_executors": str(starter_pool.get("maxExecutors", "")),
        }
    return result


def environment_runtime_location(
    profiles: Mapping[str, Mapping[str, Any]],
    fabric_root: Path | None = None,
) -> tuple[Path, str]:
    """Locate the configured Environment runtime file from profile configs.

    Args:
        profiles: Loaded profile configurations.
        fabric_root: Optional Fabric item-definition root.

    Returns:
        ``(sparkcompute_path, environment_name)``.

    Raises:
        SystemExit: If zero or multiple matching Environment items are found.
    """
    root: Path = fabric_config.FABRIC_ROOT if fabric_root is None else fabric_root
    matches: list[tuple[Path, str]] = []
    for profile, config in profiles.items():
        parameterization: Any = config.get("parameterization", {})
        if not isinstance(parameterization, Mapping):
            continue
        environment_name: str = str(parameterization.get("environment_name", "")).strip()
        if not environment_name:
            continue
        profile_dir: Path = fabric_config.profile_root(profile, root)
        if not profile_dir.is_dir():
            continue
        for environment_dir in sorted(profile_dir.rglob(f"{environment_name}.Environment")):
            sparkcompute: Path = environment_dir / "Setting" / "Sparkcompute.yml"
            if environment_dir.is_dir() and sparkcompute.is_file():
                matches.append((sparkcompute, environment_name))
    if len(matches) != 1:
        found: str = ", ".join(str(path) for path, _ in matches) or "none"
        raise SystemExit(
            "expected exactly one configured Environment Sparkcompute.yml, "
            f"found {len(matches)}: {found}"
        )
    return matches[0]


def build_manifest() -> dict[str, Any]:
    """Collect the Fabric platform versions into one manifest.

    Returns:
        Result of ``build_manifest``.
    """
    profiles: dict[str, dict[str, Any]] = {}
    for profile in fabric_config.profile_names(CONFIG_DIR):
        profiles[profile] = fabric_config.load_config(profile, CONFIG_DIR)
    capacities: list[dict[str, Any]] = fabric_cli.api_values("-X", "get", "capacities")
    capacity: dict[str, str] = resolve_capacity(
        capacities,
        configured=configured_capacity(profiles),
        override=os.environ.get("FABRIC_CAPACITY"),
    )
    runtimes: dict[str, dict[str, str]] = workspace_runtimes(profiles)
    environment_path: Path
    environment_name: str
    environment_path, environment_name = environment_runtime_location(profiles)
    environment_runtime: str = parse_runtime_version(environment_path)
    return {
        "generated_at": datetime.now(UTC).isoformat(),
        "fabric": {
            "capacity": capacity,
            "workspaces": runtimes,
            "environment": {
                "name": environment_name,
                "runtime_version": environment_runtime,
            },
            "runtime_components": RUNTIME_COMPONENTS.get(environment_runtime, {}),
            "mlflow": "Fabric-managed (not exposed by the runtime settings)",
            "rest_api": "v1",
        },
        "sources": [
            RUNTIME_SOURCE,
            "https://learn.microsoft.com/en-us/fabric/data-science/machine-learning-experiment",
        ],
    }


def render_markdown(manifest: Mapping[str, Any]) -> str:
    """Render the Fabric platform versions as a Markdown document.

    Args:
        manifest: Value passed as ``manifest``.

    Returns:
        Result of ``render_markdown``.
    """
    fabric: Mapping[str, Any] = manifest.get("fabric", {})
    capacity: Mapping[str, Any] = fabric.get("capacity", {})
    runtimes: Mapping[str, Any] = fabric.get("workspaces", {})
    environment: Mapping[str, Any] = fabric.get("environment", {})
    components: Mapping[str, Any] = fabric.get("runtime_components", {})
    lines: list[str] = [
        "# Fabric platform versions",
        "",
        "> Generated by `scripts/versions.py`; do not edit by hand.",
        f"> Generated at: {manifest.get('generated_at', '')}",
        "",
        "## Capacity",
        "",
        "| Field | Value |",
        "|---|---|",
        f"| Display name | `{capacity.get('display_name', '')}` |",
        f"| SKU | `{capacity.get('sku', '')}` |",
        f"| Region | `{capacity.get('region', '')}` |",
        f"| State | `{capacity.get('state', '')}` |",
        "",
        "## Workspaces and runtime",
        "",
        "| Workspace | Profile | Spark runtime | Default pool | Max nodes | Max executors |",
        "|---|---|---|---|---|---|",
    ]
    for name, info in sorted(runtimes.items()):
        lines.append(
            f"| `{name}` | `{info.get('profile', '')}` | "
            f"`{info.get('runtime_version', '')}` | `{info.get('default_pool', '')}` | "
            f"`{info.get('max_node_count', '')}` | `{info.get('max_executors', '')}` |"
        )
    lines.extend(["", "## Runtime components", "", "| Component | Version |", "|---|---|"])
    for name in ("spark", "python", "java", "scala", "delta_lake", "os"):
        lines.append(f"| {name} | `{components.get(name, '')}` |")
    lines.extend(
        [
            "",
            "Source: [Fabric runtime](https://learn.microsoft.com/en-us/fabric/data-engineering/runtime).",
            "",
            "## Forecast Environment",
            "",
            "| Field | Value |",
            "|---|---|",
            f"| Name | `{environment.get('name', '')}` |",
            f"| Spark runtime | `{environment.get('runtime_version', '')}` |",
            "",
            f"- MLflow: {fabric.get('mlflow', '')}",
            f"- Fabric REST API: `{fabric.get('rest_api', '')}`",
            "",
            "## Repository pins (not duplicated here)",
            "",
            "The forecast library pins are declared in the Forecast Environment item's",
            "`Libraries/PublicLibraries/environment.yml`;",
            "the local toolchain and wheel version are declared in `pyproject.toml`/`uv.lock`.",
            "",
            "## Sources",
            "",
        ]
    )
    for source in manifest.get("sources", []):
        lines.append(f"- {source}")
    return "\n".join(lines) + "\n"


def comparable(manifest: Mapping[str, Any]) -> dict[str, Any]:
    """Return the manifest without volatile fields for drift checks.

    Args:
        manifest: Value passed as ``manifest``.

    Returns:
        Result of ``comparable``.
    """
    return {key: value for key, value in manifest.items() if key != "generated_at"}


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the command-line arguments.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.

    Returns:
        Result of ``parse_args``.
    """
    parser: argparse.ArgumentParser = argparse.ArgumentParser(
        description="Snapshot Fabric platform versions."
    )
    parser.add_argument("--check", action="store_true", help="Fail on drift")
    parser.add_argument("--dry-run", action="store_true", help="Print JSON only")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Build the manifest, write it, or check for drift.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.

    Returns:
        Result of ``main``.
    """
    args: argparse.Namespace = parse_args(argv)
    try:
        manifest: dict[str, Any] = build_manifest()
    except fabric_cli.FabricError as exc:
        sys.stderr.write(f"{exc}\n")
        return 1
    if args.dry_run:
        print(json.dumps(manifest, indent=2, default=str))
        return 0
    if args.check:
        if not JSON_PATH.is_file():
            print(f"missing {JSON_PATH}; run scripts/versions.py")
            return 1
        current: dict[str, Any] = json.loads(JSON_PATH.read_text(encoding="utf-8"))
        if comparable(current) == comparable(manifest):
            print("Fabric platform versions are up to date.")
            return 0
        print("Fabric platform versions changed; rerun scripts/versions.py and review the diff.")
        return 1
    atomic_write_text(
        JSON_PATH,
        json.dumps(manifest, indent=2, sort_keys=True, default=str) + "\n",
    )
    atomic_write_text(MARKDOWN_PATH, render_markdown(manifest))
    print(f"Wrote {JSON_PATH} and {MARKDOWN_PATH}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
