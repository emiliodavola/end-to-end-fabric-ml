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
import subprocess
import sys
import tomllib
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from atomic_io import atomic_write_text

ROOT: Path = Path(__file__).resolve().parents[1]
CONFIG_DIR: Path = ROOT / "conf"
DOCS_DIR: Path = ROOT / "docs"
JSON_PATH: Path = CONFIG_DIR / "fabric-versions.json"
MARKDOWN_PATH: Path = DOCS_DIR / "fabric-versions.md"
SPARK_COMPUTE_YML: Path = (
    ROOT
    / "fabric"
    / "analytics"
    / "ml"
    / "Forecast_Environment.Environment"
    / "Setting"
    / "Sparkcompute.yml"
)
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


def fab(*args: str) -> dict[str, Any]:
    """Run a ``fab`` command with ``--json`` and return the parsed envelope.

    Args:
        *args: Arguments passed to ``fab``.

    Returns:
        The parsed JSON envelope.

    Raises:
        SystemExit: If the command fails or does not return a JSON object.
    """
    cmd: list[str] = ["fab", *args, "--json"]
    proc: subprocess.CompletedProcess[str] = subprocess.run(
        cmd, capture_output=True, text=True, encoding="utf-8"
    )
    if proc.returncode != 0:
        sys.stderr.write(proc.stdout + proc.stderr)
        raise SystemExit(f"fab failed: {' '.join(cmd)}")
    try:
        envelope: Any = json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        raise SystemExit(f"fab returned non-JSON output: {proc.stdout!r}") from exc
    if not isinstance(envelope, dict):
        raise SystemExit(f"fab returned a non-object JSON payload: {proc.stdout!r}")
    return envelope


def _result(envelope: dict[str, Any]) -> dict[str, Any]:
    """Return the envelope's ``result`` object or fail on a malformed shape.

    Args:
        envelope: Parsed ``fab --json`` envelope.

    Returns:
        The ``result`` mapping.

    Raises:
        SystemExit: If ``result`` is missing or not an object.
    """
    result: Any = envelope.get("result")
    if not isinstance(result, dict):
        raise SystemExit(f"fab returned a malformed envelope: missing result object: {envelope!r}")
    return result


def api_values(*args: str) -> list[dict[str, Any]]:
    """Return the concatenated ``text.value`` payloads of a ``fab api`` call.

    Args:
        *args: Arguments passed to ``fab api``.

    Returns:
        The concatenated object entries.

    Raises:
        SystemExit: If the envelope or any chunk is malformed.
    """
    envelope: dict[str, Any] = fab("api", *args)
    data: Any = _result(envelope).get("data", [])
    if not isinstance(data, list):
        raise SystemExit(f"fab api returned a malformed data payload: {data!r}")
    values: list[dict[str, Any]] = []
    for chunk in data:
        if not isinstance(chunk, dict):
            raise SystemExit(f"fab api returned a non-object chunk: {chunk!r}")
        text: Any = chunk.get("text")
        if not isinstance(text, dict) or not isinstance(text.get("value"), list):
            raise SystemExit(f"fab api returned a malformed text chunk: {chunk!r}")
        for entry in text["value"]:
            if not isinstance(entry, dict):
                raise SystemExit(f"fab api returned a non-object value entry: {entry!r}")
            values.append(entry)
    return values


def api_object(*args: str) -> dict[str, Any]:
    """Return the single object payload of a ``fab api`` call.

    Some endpoints (for example ``spark/settings``) return the object directly
    instead of wrapping it in ``text.value``.

    Args:
        *args: Arguments forwarded to the helper.

    Returns:
        Result of ``api_object``.
    """
    envelope: dict[str, Any] = fab("api", *args)
    for chunk in envelope.get("result", {}).get("data", []):
        text: Any = chunk.get("text")
        if isinstance(text, dict):
            value: Any = text.get("value")
            if isinstance(value, list) and value:
                return dict(value[0])
            if not isinstance(value, list):
                return dict(text)
    return {}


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


def resolve_capacity(capacities: list[dict[str, Any]]) -> dict[str, str]:
    """Return the trial or first paid Fabric capacity.

    Args:
        capacities: Raw capacity payloads.

    Returns:
        Display name, SKU, region and state.

    Raises:
        SystemExit: If no Fabric capacity exists.
    """
    fabric: list[dict[str, Any]] = [
        capacity for capacity in capacities if str(capacity.get("sku", "")).startswith(("FTL", "F"))
    ]
    if not fabric:
        raise SystemExit("no Fabric capacity found")
    selected: dict[str, Any] = next(
        (capacity for capacity in fabric if str(capacity.get("sku", "")).startswith("FTL")),
        fabric[0],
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


def build_manifest() -> dict[str, Any]:
    """Collect the Fabric platform versions into one manifest.

    Returns:
        Result of ``build_manifest``.
    """
    profiles: dict[str, dict[str, Any]] = {}
    for profile in ("dataplatform", "analytics"):
        path: Path = CONFIG_DIR / f"{profile}.toml"
        if path.is_file():
            profiles[profile] = load_toml(path)
    capacities: list[dict[str, Any]] = api_values("-X", "get", "capacities")
    capacity: dict[str, str] = resolve_capacity(capacities)
    runtimes: dict[str, dict[str, str]] = workspace_runtimes(profiles)
    environment_runtime: str = parse_runtime_version(SPARK_COMPUTE_YML)
    environment_name: str = SPARK_COMPUTE_YML.parent.parent.name.removesuffix(".Environment")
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
            "The forecast library pins are declared in",
            "`fabric/analytics/ml/Forecast_Environment.Environment/Libraries/PublicLibraries/environment.yml`;",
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
    manifest: dict[str, Any] = build_manifest()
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
