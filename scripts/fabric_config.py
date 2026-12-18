"""Shared profile configuration and path helpers for operational scripts.

Profile files live under ``conf/<profile>.toml`` and item definitions under
``fabric/<profile>/``. Scripts read profile-specific scheduling/status paths
from these files instead of hardcoding workspace item paths.
"""

from __future__ import annotations

import re
import tomllib
from collections.abc import Mapping
from pathlib import Path
from typing import Any

ROOT: Path = Path(__file__).resolve().parents[1]
CONFIG_DIR: Path = ROOT / "conf"
FABRIC_ROOT: Path = ROOT / "fabric"
PROFILE_PATTERN: re.Pattern[str] = re.compile(r"^[a-z0-9_]+$")


def validate_profile(profile: str) -> str:
    """Validate a workspace profile name before resolving its paths.

    Args:
        profile: Candidate profile name.

    Returns:
        The validated profile name.

    Raises:
        ValueError: If the name is empty or contains unexpected characters.
    """
    if not PROFILE_PATTERN.fullmatch(profile):
        raise ValueError(
            f"invalid profile {profile!r}: expected lowercase letters, digits and underscores"
        )
    return profile


def profile_names(config_dir: Path | None = None) -> list[str]:
    """Return the configured workspace profile names.

    Args:
        config_dir: Optional configuration directory; defaults to ``conf/``.

    Returns:
        Sorted profile names that have a TOML file.
    """
    base: Path = CONFIG_DIR if config_dir is None else config_dir
    if not base.is_dir():
        return []
    return sorted(
        path.stem
        for path in base.glob("*.toml")
        if path.is_file() and PROFILE_PATTERN.fullmatch(path.stem)
    )


def load_config(profile: str, config_dir: Path | None = None) -> dict[str, Any]:
    """Load ``conf/<profile>.toml``.

    Args:
        profile: Workspace profile name.
        config_dir: Optional configuration directory; defaults to ``conf/``.

    Returns:
        The parsed profile configuration mapping.

    Raises:
        ValueError: If the profile name is invalid.
        OSError: If the profile file cannot be read.
    """
    validated: str = validate_profile(profile)
    base: Path = CONFIG_DIR if config_dir is None else config_dir
    path: Path = base / f"{validated}.toml"
    with path.open("rb") as handle:
        return tomllib.load(handle)


def profile_root(profile: str, fabric_root: Path | None = None) -> Path:
    """Return the item-definition root for a workspace profile.

    Args:
        profile: Workspace profile name.
        fabric_root: Optional Fabric item-definition root.

    Returns:
        The ``fabric/<profile>`` directory.
    """
    validated: str = validate_profile(profile)
    base: Path = FABRIC_ROOT if fabric_root is None else fabric_root
    return base / validated


def parameter_file(profile: str, fabric_root: Path | None = None) -> Path:
    """Return the generated parameter file for a workspace profile.

    Args:
        profile: Workspace profile name.
        fabric_root: Optional Fabric item-definition root.

    Returns:
        The ``fabric/<profile>/parameter.yml`` path.
    """
    return profile_root(profile, fabric_root) / "parameter.yml"


def _mapping(value: Any) -> dict[str, Any]:
    """Return a shallow dictionary copy of a mapping-like value.

    Args:
        value: Value to inspect.

    Returns:
        The dictionary copy, or an empty mapping when the value is not mapping-like.
    """
    return dict(value) if isinstance(value, Mapping) else {}


def scheduling_settings(profile: str, config_dir: Path | None = None) -> dict[str, Any]:
    """Return the validated ``[scheduling]`` settings for a profile.

    Args:
        profile: Workspace profile name.
        config_dir: Optional configuration directory.

    Returns:
        A mapping with ``default_item`` and ``items`` (item key to relative path).

    Raises:
        ValueError: If the profile has no valid ``[scheduling]`` section.
    """
    try:
        config: dict[str, Any] = load_config(profile, config_dir)
    except OSError as exc:
        raise ValueError(f"unsupported profile {profile!r}: {exc}") from exc
    raw: Any = config.get("scheduling")
    if not isinstance(raw, dict):
        raise ValueError(f"profile {profile!r} has no [scheduling] block")
    raw_items: Any = raw.get("items")
    if not isinstance(raw_items, dict) or not raw_items:
        raise ValueError(f"profile {profile!r} [scheduling] needs an items mapping")
    items: dict[str, str] = {}
    for key, value in raw_items.items():
        name: str = str(key).strip()
        path: str = str(value).strip()
        if not name or not path:
            raise ValueError(f"profile {profile!r} [scheduling] has an empty item entry")
        items[name] = path
    default_item: str = str(raw.get("default_item", "")).strip() or next(iter(items))
    if default_item not in items:
        raise ValueError(
            f"profile {profile!r} default scheduling item {default_item!r} is not in items"
        )
    return {"default_item": default_item, "items": items}


def available_scheduling_profiles(config_dir: Path | None = None) -> dict[str, dict[str, Any]]:
    """Return all configured scheduling profiles and their validated settings.

    Args:
        config_dir: Optional configuration directory.

    Returns:
        Mapping from profile name to scheduling settings.

    Raises:
        ValueError: If a profile contains a malformed ``[scheduling]`` block.
    """
    result: dict[str, dict[str, Any]] = {}
    for profile in profile_names(config_dir):
        config: dict[str, Any] = load_config(profile, config_dir)
        if "scheduling" not in config:
            continue
        result[profile] = scheduling_settings(profile, config_dir)
    return result


def dependent_profiles(workspace: str, config_dir: Path | None = None) -> list[str]:
    """Return profiles whose ``source_workspace`` consumes ``workspace``.

    Args:
        workspace: Workspace display name being destroyed.
        config_dir: Optional configuration directory.

    Returns:
        Sorted consumer profile names that reference ``workspace``.
    """
    target: str = workspace.strip()
    dependents: list[str] = []
    for profile in profile_names(config_dir):
        config: dict[str, Any] = load_config(profile, config_dir)
        if str(config.get("source_workspace", "")).strip() == target:
            dependents.append(profile)
    return sorted(dependents)


def destruction_order(config_dir: Path | None = None) -> list[str]:
    """Return configured profiles ordered so consumers are destroyed first.

    Args:
        config_dir: Optional configuration directory.

    Returns:
        Profiles topologically ordered by ``source_workspace`` dependencies.

    Raises:
        ValueError: If profile dependencies form a cycle.
    """
    profiles: list[str] = profile_names(config_dir)
    configs: dict[str, dict[str, Any]] = {
        profile: load_config(profile, config_dir) for profile in profiles
    }
    workspaces: dict[str, str] = {
        profile: str(config.get("workspace", "")).strip() for profile, config in configs.items()
    }
    edges: dict[str, set[str]] = {profile: set() for profile in profiles}
    indegree: dict[str, int] = {profile: 0 for profile in profiles}
    for profile, config in configs.items():
        source: str = str(config.get("source_workspace", "")).strip()
        if not source:
            continue
        for other, workspace in workspaces.items():
            if other != profile and workspace == source:
                edges[profile].add(other)
                indegree[other] += 1
    available: list[str] = sorted(profile for profile in profiles if indegree[profile] == 0)
    ordered: list[str] = []
    while available:
        current: str = available.pop(0)
        ordered.append(current)
        for dependency in sorted(edges[current]):
            indegree[dependency] -= 1
            if indegree[dependency] == 0:
                available.append(dependency)
                available.sort()
    if len(ordered) != len(profiles):
        raise ValueError("cyclic source_workspace dependency between configured profiles")
    return ordered


def dataplatform_status_settings(
    profile: str, config_dir: Path | None = None
) -> dict[str, str] | None:
    """Return the read-only dataplatform status paths for a profile.

    Args:
        profile: Workspace profile name.
        config_dir: Optional configuration directory.

    Returns:
        Mapping of configured dataplatform status paths, or ``None`` when
        the profile has no ``[dataplatform_status]`` section.

    Raises:
        ValueError: If the section is incomplete or malformed.
    """
    try:
        config: dict[str, Any] = load_config(profile, config_dir)
    except OSError as exc:
        raise ValueError(f"unsupported profile {profile!r}: {exc}") from exc
    raw: Any = config.get("dataplatform_status")
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise ValueError(f"profile {profile!r} dataplatform_status must be a table")
    required: tuple[str, ...] = (
        "manifest_path",
        "ingest_summary_path",
        "ingest_progress_path",
        "silver_validation_path",
        "gold_validation_path",
        "replay_summary_path",
        "replay_progress_path",
        "maintenance_summary_path",
        "silver_lakehouse_path",
        "gold_lakehouse_path",
    )
    settings: dict[str, str] = {}
    for key in required:
        value: str = str(raw.get(key, "")).strip()
        if not value:
            raise ValueError(f"profile {profile!r} dataplatform_status requires {key}")
        settings[key] = value
    return settings


def status_settings(profile: str, config_dir: Path | None = None) -> dict[str, str] | None:
    """Return the validated ``[status]`` settings for a profile, if present.

    Args:
        profile: Workspace profile name.
        config_dir: Optional configuration directory.

    Returns:
        Mapping with ``serving_item`` and ``summary_path``, or ``None`` when
        the profile does not configure status reporting.

    Raises:
        ValueError: If the ``[status]`` block is incomplete or malformed.
    """
    try:
        config: dict[str, Any] = load_config(profile, config_dir)
    except OSError as exc:
        raise ValueError(f"unsupported profile {profile!r}: {exc}") from exc
    raw: Any = config.get("status")
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise ValueError(f"profile {profile!r} [status] must be a table")
    serving_item: str = str(raw.get("serving_item", "")).strip()
    summary_path: str = str(raw.get("summary_path", "")).strip()
    if not serving_item or not summary_path:
        raise ValueError(f"profile {profile!r} [status] requires serving_item and summary_path")
    return {"serving_item": serving_item, "summary_path": summary_path}
