"""Snapshot the Microsoft Fabric platform versions in use.

The script queries the live control plane (capacity SKU/region and each
workspace's Spark runtime) and combines it with the declared Fabric runtime of
the configured Environment items. It writes a machine-readable
``conf/fabric-versions.json`` and a human-readable ``docs/fabric-versions.md``.

It intentionally focuses on **Fabric platform** versions. Repository pins
(``environment.yml``, ``pyproject.toml``, ``uv.lock``) are not duplicated here.

Run with::

    uv run python scripts/versions.py
    uv run python scripts/versions.py --check   # fail on drift

``--check`` requires an authenticated ``fab`` session; it is not part of CI.
It compares the snapshot's content with the live platform and verifies its
provenance: a valid UTC ``generated_at`` timestamp, a matching
``content_hash`` digest and a ``docs/fabric-versions.md`` rendered from the
same snapshot.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import tomllib
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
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
GENERATED_AT_PREFIX: str = "> Generated at: "
HASH_FIELD: str = "content_hash"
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


def environment_runtime_locations(
    profiles: Mapping[str, Mapping[str, Any]],
    fabric_root: Path | None = None,
) -> dict[str, tuple[Path, str]]:
    """Locate every configured Environment runtime file from profile configs.

    Args:
        profiles: Loaded profile configurations.
        fabric_root: Optional Fabric item-definition root.

    Returns:
        Mapping from Environment name to ``(sparkcompute_path, profile)``.

    Raises:
        SystemExit: If no configured Environment item is found or two profiles
            configure the same Environment name.
    """
    root: Path = fabric_config.FABRIC_ROOT if fabric_root is None else fabric_root
    locations: dict[str, tuple[Path, str]] = {}
    for profile, config in profiles.items():
        parameterization: Any = config.get("parameterization", {})
        if not isinstance(parameterization, Mapping):
            continue
        environment_name: str = str(parameterization.get("environment_name", "")).strip()
        if not environment_name:
            continue
        profile_dir: Path = fabric_config.profile_root(profile, root)
        matches: list[tuple[Path, Path]] = []
        if profile_dir.is_dir():
            for environment_dir in sorted(profile_dir.rglob(f"{environment_name}.Environment")):
                sparkcompute: Path = environment_dir / "Setting" / "Sparkcompute.yml"
                if environment_dir.is_dir() and sparkcompute.is_file():
                    matches.append((sparkcompute, environment_dir))
        if not matches:
            raise SystemExit(
                f"configured Environment {environment_name!r} for profile {profile!r} "
                "has no Environment Sparkcompute.yml"
            )
        resolved_path: Path = matches[0][0]
        if environment_name in locations:
            previous_profile: str = locations[environment_name][1]
            raise SystemExit(
                f"duplicate Environment {environment_name!r} configured by profiles "
                f"{previous_profile!r} and {profile!r}"
            )
        locations[environment_name] = (resolved_path, str(profile))
    if not locations:
        raise SystemExit("expected at least one configured Environment Sparkcompute.yml, found 0")
    return locations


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
    locations: dict[str, tuple[Path, str]] = environment_runtime_locations(profiles)
    environments: dict[str, dict[str, str]] = {
        name: {
            "profile": profile,
            "runtime_version": parse_runtime_version(path),
        }
        for name, (path, profile) in sorted(locations.items())
    }
    environment_runtimes: set[str] = {info["runtime_version"] for info in environments.values()}
    environment_runtime: str = (
        next(iter(environment_runtimes)) if len(environment_runtimes) == 1 else ""
    )
    runtime_components: dict[str, str] = RUNTIME_COMPONENTS.get(environment_runtime, {})
    manifest: dict[str, Any] = {
        "generated_at": datetime.now(UTC).isoformat(),
        "fabric": {
            "capacity": capacity,
            "workspaces": runtimes,
            "environments": environments,
            "runtime_components": runtime_components,
            "mlflow": "Fabric-managed (not exposed by the runtime settings)",
            "rest_api": "v1",
        },
        "sources": [
            RUNTIME_SOURCE,
            "https://learn.microsoft.com/en-us/fabric/data-science/machine-learning-experiment",
        ],
    }
    manifest[HASH_FIELD] = content_hash(manifest)
    return manifest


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
    environments: Mapping[str, Any] = fabric.get("environments", {})
    components: Mapping[str, Any] = fabric.get("runtime_components", {})
    lines: list[str] = [
        "# Fabric platform versions",
        "",
        "> Generated by `scripts/versions.py`; do not edit by hand.",
        f"{GENERATED_AT_PREFIX}{manifest.get('generated_at', '')}",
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
            "## Environments",
            "",
            "| Environment | Profile | Spark runtime |",
            "|---|---|---|",
        ]
    )
    for name, info in sorted(environments.items()):
        lines.append(
            f"| `{name}` | `{info.get('profile', '')}` | `{info.get('runtime_version', '')}` |"
        )
    lines.extend(
        [
            "",
            f"- MLflow: {fabric.get('mlflow', '')}",
            f"- Fabric REST API: `{fabric.get('rest_api', '')}`",
            "",
            "## Repository pins (not duplicated here)",
            "",
            "The Environment library pins are declared in each Environment item's",
            "`Libraries/PublicLibraries/environment.yml`: `Forecast_Environment` pins the",
            "full closure in `conf/forecast-requirements.lock`, while",
            "`Dataplatform_Environment` pins only the shared numpy/pandas runtime. The",
            "local toolchain and wheel version are declared in `pyproject.toml`/`uv.lock`.",
            "",
            "## Sources",
            "",
        ]
    )
    for source in manifest.get("sources", []):
        lines.append(f"- {source}")
    return "\n".join(lines) + "\n"


def comparable(manifest: Mapping[str, Any]) -> dict[str, Any]:
    """Return the manifest without volatile or derived fields for content drift checks.

    ``generated_at`` is volatile because the live manifest always carries a
    fresh timestamp, and ``content_hash`` is derived from the snapshot;
    provenance is validated separately by :func:`drift_errors`.

    Args:
        manifest: Snapshot or live manifest mapping.

    Returns:
        The comparable snapshot content.
    """
    return {
        key: value for key, value in manifest.items() if key not in {"generated_at", HASH_FIELD}
    }


def content_hash(manifest: Mapping[str, Any]) -> str:
    """Return the SHA-256 digest of every snapshot field except the digest.

    Args:
        manifest: Snapshot manifest mapping.

    Returns:
        Hex digest of the canonical compact JSON (sorted keys) over all fields
        except ``content_hash``.
    """
    payload: dict[str, Any] = {key: value for key, value in manifest.items() if key != HASH_FIELD}
    canonical: str = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def parse_generated_at(manifest: Mapping[str, Any]) -> datetime:
    """Return the snapshot's ``generated_at`` timestamp as a UTC datetime.

    Args:
        manifest: Snapshot manifest loaded from ``conf/fabric-versions.json``.

    Returns:
        The parsed timezone-aware UTC timestamp.

    Raises:
        ValueError: If ``generated_at`` is missing, not a string, not valid
            ISO-8601, or not expressed in UTC.
    """
    value: Any = manifest.get("generated_at")
    if not isinstance(value, str) or not value.strip():
        raise ValueError("generated_at is missing or not a string")
    try:
        parsed: datetime = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ValueError(f"generated_at is not ISO-8601: {value!r}") from exc
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise ValueError(f"generated_at is not a UTC timestamp: {value!r}")
    return parsed


def markdown_timestamp(markdown: str) -> str:
    """Return the ``Generated at`` value from the Markdown snapshot header.

    Args:
        markdown: Contents of ``docs/fabric-versions.md``.

    Returns:
        The documented timestamp, or an empty string when the header is missing.
    """
    for line in markdown.splitlines():
        if line.startswith(GENERATED_AT_PREFIX):
            return line[len(GENERATED_AT_PREFIX) :].strip()
    return ""


def drift_errors(
    current: Mapping[str, Any],
    live: Mapping[str, Any],
    markdown: str,
) -> list[str]:
    """Return the reasons a committed snapshot is stale or inconsistent.

    Checks provenance (the stored ``content_hash`` digest, a valid UTC
    ``generated_at`` timestamp, and a Markdown document rendered from the same
    snapshot) and content (the snapshot versus the live platform).

    Args:
        current: Snapshot loaded from ``conf/fabric-versions.json``.
        live: Manifest freshly built from the live control plane.
        markdown: Contents of ``docs/fabric-versions.md``.

    Returns:
        Human-readable drift messages; an empty list means the snapshot and
        its rendered document are consistent with the live platform.
    """
    errors: list[str] = []
    stored_hash: Any = current.get(HASH_FIELD)
    if not isinstance(stored_hash, str) or stored_hash != content_hash(current):
        errors.append("snapshot content_hash does not match its contents; run scripts/versions.py")
    try:
        parse_generated_at(current)
    except ValueError as exc:
        errors.append(f"invalid snapshot provenance: {exc}; run scripts/versions.py")
    else:
        if markdown_timestamp(markdown) != current.get("generated_at"):
            errors.append(
                "docs/fabric-versions.md generated_at does not match "
                "conf/fabric-versions.json; run scripts/versions.py"
            )
    if markdown != render_markdown(current):
        errors.append(
            "docs/fabric-versions.md is out of date with conf/fabric-versions.json; "
            "run scripts/versions.py"
        )
    if comparable(current) != comparable(live):
        errors.append(
            "Fabric platform versions changed; rerun scripts/versions.py and review the diff."
        )
    return errors


def check_snapshot(
    manifest: Mapping[str, Any],
    json_path: Path,
    markdown_path: Path,
) -> int:
    """Check the committed snapshot against the live manifest for drift.

    Args:
        manifest: Manifest freshly built from the live control plane.
        json_path: Path to the committed JSON snapshot.
        markdown_path: Path to the committed Markdown snapshot.

    Returns:
        ``0`` when the snapshot and its document are consistent with the live
        platform, ``1`` otherwise.
    """
    if not json_path.is_file():
        print(f"missing {json_path}; run scripts/versions.py")
        return 1
    try:
        payload: Any = json.loads(json_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        print(f"invalid JSON in {json_path}: {exc}; run scripts/versions.py")
        return 1
    if not isinstance(payload, dict):
        print(f"invalid snapshot in {json_path}: expected a JSON object; run scripts/versions.py")
        return 1
    current: dict[str, Any] = payload
    if not markdown_path.is_file():
        print(f"missing {markdown_path}; run scripts/versions.py")
        return 1
    markdown: str = markdown_path.read_text(encoding="utf-8")
    errors: list[str] = drift_errors(current, manifest, markdown)
    if not errors:
        print("Fabric platform versions are up to date.")
        return 0
    for error in errors:
        print(error)
    return 1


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
        return check_snapshot(manifest, JSON_PATH, MARKDOWN_PATH)
    atomic_write_text(
        JSON_PATH,
        json.dumps(manifest, indent=2, sort_keys=True, default=str) + "\n",
    )
    atomic_write_text(MARKDOWN_PATH, render_markdown(manifest))
    print(f"Wrote {JSON_PATH} and {MARKDOWN_PATH}.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
