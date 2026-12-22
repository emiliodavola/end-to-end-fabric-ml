"""Idempotent Fabric item deployment with ``fabric-cicd``.

Run with::

    uv run python scripts/deploy.py
    uv run python scripts/deploy.py --types Notebook --environment DEV
    uv run python scripts/deploy.py --workspace ws_dataplatform_dev

Publishes the item definitions under ``fabric/<profile>/`` with create-or-update
semantics: an existing item is updated in place, and nothing is deleted. Orphan
deletion is destructive and deliberately not part of this script. The profile
defaults to ``dataplatform`` so the future analytics workspace can use its own
``fabric/analytics/`` root and ``conf/analytics.toml``.

Before publishing, the generated ``parameter.yml`` must match the target
workspace: its recorded workspace name must equal the configured workspace and
its recorded workspace id must equal the live workspace id. A stale file is
rejected with a message to rerun ``scripts/bootstrap.py``.

The pre-publish item-tree check removes generated Python caches
(``__pycache__``, ``*.pyc``) and rejects scratch notebooks (``*.ipynb``),
notebook checkpoints and temporary files left under the item tree, because
``fabric-cicd`` publishes every file in an item folder and ``.gitignore``
ignores those artifacts. Unexpected files are reported and left on disk; the
deploy stops before publishing or building credentials.

Authentication uses ``DefaultAzureCredential``: an Azure CLI session
(``az login``), a service principal in ``AZURE_*`` environment variables, or a
managed identity, whichever is available. ``fab auth login`` is not an Azure
credential and is not used here; ``fabric-cicd`` needs a ``TokenCredential``.
"""

from __future__ import annotations

import argparse
import fnmatch
import os
import re
import shutil
import subprocess
import sys
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import fabric_config
import yaml
from azure.identity import DefaultAzureCredential
from fabric_cicd import FabricWorkspace, publish_all_items

ROOT: Path = Path(__file__).resolve().parents[1]
CONFIG_DIR: Path = ROOT / "conf"
FABRIC_ROOT: Path = ROOT / "fabric"
DIST_DIR: Path = ROOT / "dist"
DEFAULT_PROFILE: str = "dataplatform"
DEFAULT_ENVIRONMENT: str = "DEV"
DEFAULT_ITEM_TYPES: tuple[str, ...] = ("Notebook",)
AZURE_CLI_SUBPATH: tuple[str, ...] = ("Microsoft SDKs", "Azure", "CLI2", "wbin")
ENVIRONMENT_ITEM_TYPE: str = "Environment"
ENVIRONMENT_SUFFIX: str = ".Environment"
CUSTOM_LIBRARIES_PARTS: tuple[str, ...] = ("Libraries", "CustomLibraries")
PARAMETER_METADATA_PATTERN: re.Pattern[str] = re.compile(
    r"^#\s*(?P<key>workspace_name|workspace_id|generated_at):\s*(?P<value>.+?)\s*$"
)
UNEXPECTED_ITEM_PATTERNS: tuple[str, ...] = (
    "*.ipynb",
    "*.tmp",
    "*.temp",
    "*.bak",
    "*.orig",
    "*.rej",
    "*.swp",
    "*.swo",
    "*.log",
    "*~",
    ".ds_store",
    "thumbs.db",
    "desktop.ini",
)
CHECKPOINT_DIR_NAME: str = ".ipynb_checkpoints"


def profile_root(profile: str) -> Path:
    """Return the item-definition root for a workspace profile.

    Args:
        profile: Workspace profile name.

    Returns:
        The ``fabric/<profile>`` directory.
    """
    return fabric_config.profile_root(profile, FABRIC_ROOT)


FABRIC_DIR: Path = profile_root(DEFAULT_PROFILE)


def load_config(profile: str = DEFAULT_PROFILE) -> dict[str, Any]:
    """Load ``conf/<profile>.toml``.

    Args:
        profile: Workspace profile name.

    Returns:
        The parsed configuration mapping.

    Raises:
        ValueError: If the profile name is invalid.
        OSError: If the profile TOML cannot be read.
    """
    return fabric_config.load_config(profile, CONFIG_DIR)


def azure_cli_dirs() -> list[Path]:
    """Return the Azure CLI binary directories discoverable from the environment.

    The Azure CLI MSI installs under ``%ProgramFiles%`` (or
    ``%ProgramFiles(x86)%``). The base comes from the environment instead of a
    hardcoded drive, so the script works when the install root differs.

    Returns:
        Existing candidate directories, in probe order.
    """
    bases: list[str] = []
    for name in ("ProgramFiles", "ProgramFiles(x86)"):
        base: str | None = os.environ.get(name)
        if base and base not in bases:
            bases.append(base)
    candidates: list[Path] = []
    for base in bases:
        candidate: Path = Path(base).joinpath(*AZURE_CLI_SUBPATH)
        if candidate.is_dir():
            candidates.append(candidate)
    return candidates


def ensure_azure_cli_on_path() -> bool:
    """Prepend a discovered Azure CLI directory when ``az`` is missing.

    Returns:
        True when the process ``PATH`` was changed.
    """
    if shutil.which("az"):
        return False
    for candidate in azure_cli_dirs():
        if (candidate / "az.cmd").is_file():
            os.environ["PATH"] = str(candidate) + os.pathsep + os.environ.get("PATH", "")
            return True
    return False


def azure_cli_hint(environ: Mapping[str, str] | None = None) -> str | None:
    """Return a hint when the Azure CLI is unavailable for ``fabric-cicd``.

    Args:
        environ: Environment mapping to inspect; defaults to ``os.environ``.

    Returns:
        A user-facing hint, or ``None`` when ``az`` is on PATH or an
        ``AZURE_*`` service-principal variable is present.
    """
    if shutil.which("az"):
        return None
    env: Mapping[str, str] = os.environ if environ is None else environ
    if any(name.startswith("AZURE_") and value for name, value in env.items()):
        return None
    return (
        "`az` is not on PATH and the default Azure CLI directory was not found. "
        "Install the Azure CLI or prepend its directory to PATH, then run "
        "`az login --allow-no-subscriptions`."
    )


def clean_generated_caches(root: Path) -> int:
    """Remove generated Python caches from an item tree before publishing.

    ``fabric-cicd`` publishes every file in an item folder, so a ``__pycache__``
    directory produced by local compilation fails the deploy with
    ``definition parts with empty payload``.

    Args:
        root: Directory to scan, normally the profile root.

    Returns:
        Number of cache directories and stray bytecode files removed.
    """
    if not root.is_dir():
        return 0
    removed: int = 0
    for cache in sorted(root.rglob("__pycache__")):
        if cache.is_dir():
            shutil.rmtree(cache)
            removed += 1
    for bytecode in sorted(root.rglob("*.pyc")):
        bytecode.unlink()
        removed += 1
    return removed


def unexpected_item_files(root: Path) -> list[Path]:
    """Return publishable artifacts that must not remain in an item tree.

    ``fabric-cicd`` publishes every file in an item folder, and ``.gitignore``
    ignores locally imported ``*.ipynb`` files and temporary editor artifacts.
    Leaving one under the item tree would publish it accidentally, so deploy
    refuses to continue until they are removed or moved outside.

    Args:
        root: Directory to scan, normally the profile root.

    Returns:
        Sorted unexpected files and notebook checkpoint directories.
    """
    if not root.is_dir():
        return []
    unexpected: list[Path] = []
    for path in sorted(root.rglob("*")):
        if CHECKPOINT_DIR_NAME in path.relative_to(root).parts:
            if path.is_dir() and path.name == CHECKPOINT_DIR_NAME:
                unexpected.append(path)
            continue
        lowered: str = path.name.lower()
        if any(fnmatch.fnmatch(lowered, pattern) for pattern in UNEXPECTED_ITEM_PATTERNS):
            unexpected.append(path)
    return unexpected


def validate_item_tree(root: Path) -> None:
    """Reject unexpected publishable files in an item tree before publishing.

    Args:
        root: Directory to scan, normally the profile root.

    Raises:
        SystemExit: If scratch notebooks, notebook checkpoints or temporary
            files remain under the item tree, listing every offending path.
    """
    unexpected: list[Path] = unexpected_item_files(root)
    if not unexpected:
        return
    listed: str = "\n".join(f"  - {path.relative_to(root)}" for path in unexpected)
    raise SystemExit(
        f"unexpected publishable files under {root}:\n{listed}\n"
        "remove or move them outside the item tree before deploying"
    )


def wheel_distribution_name(wheel: Path) -> str:
    """Return the normalized distribution name encoded in a wheel file name.

    Args:
        wheel: Wheel file (``<distribution>-<version>-<python>-<abi>-<platform>.whl``).

    Returns:
        The PEP 503-normalized distribution name (``-`` separators, lowercase).
    """
    return wheel.name.split("-", 1)[0].replace("_", "-").lower()


def build_project_wheel(out_dir: Path = DIST_DIR) -> Path:
    """Build the project wheel with ``uv build`` and return the newest one.

    Args:
        out_dir: Directory that receives the wheel (gitignored ``dist/``).

    Returns:
        The most recently built wheel.

    Raises:
        SystemExit: If ``uv`` is unavailable or the build produces no wheel.
    """
    uv: str | None = shutil.which("uv")
    if not uv:
        raise SystemExit("`uv` not found; it is required to build the Environment wheel.")
    out_dir.mkdir(parents=True, exist_ok=True)
    proc: subprocess.CompletedProcess[str] = subprocess.run(
        [uv, "build", "--wheel", "--out-dir", str(out_dir)],
        cwd=ROOT,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    if proc.returncode != 0:
        sys.stderr.write(proc.stdout + proc.stderr)
        raise SystemExit(f"uv build failed: {proc.returncode}")
    wheels: list[Path] = sorted(out_dir.glob("*.whl"), key=lambda item: item.stat().st_mtime)
    if not wheels:
        raise SystemExit(f"uv build produced no wheel in {out_dir}")
    return wheels[-1]


def environment_dirs(profile_dir: Path) -> list[Path]:
    """Return the Environment item folders under a profile root.

    Args:
        profile_dir: Profile item root (``fabric/<profile>``).

    Returns:
        Sorted Environment item directories.
    """
    if not profile_dir.is_dir():
        return []
    return sorted(path for path in profile_dir.rglob(f"*{ENVIRONMENT_SUFFIX}") if path.is_dir())


def stage_environment_wheels(profile_dir: Path, wheel: Path) -> list[Path]:
    """Copy the wheel into every Environment item's custom libraries.

    Old wheels of the same distribution are removed so the published item holds
    exactly one version. The wheel is gitignored; staging happens at deploy
    time, not in the repository source.

    Args:
        profile_dir: Profile item root (``fabric/<profile>``).
        wheel: Built wheel to stage.

    Returns:
        The staged destination paths.
    """
    distribution: str = wheel_distribution_name(wheel)
    staged: list[Path] = []
    for environment in environment_dirs(profile_dir):
        libraries: Path = environment.joinpath(*CUSTOM_LIBRARIES_PARTS)
        libraries.mkdir(parents=True, exist_ok=True)
        for old in libraries.glob("*.whl"):
            if wheel_distribution_name(old) == distribution:
                old.unlink()
        destination: Path = libraries / wheel.name
        shutil.copy2(wheel, destination)
        staged.append(destination)
    return staged


def parse_types(value: str) -> list[str]:
    """Split a comma-separated item-type list and reject an empty result.

    Args:
        value: Comma-separated Fabric item types.

    Returns:
        The non-empty, trimmed item types.

    Raises:
        SystemExit: If no item type remains.
    """
    types: list[str] = [part.strip() for part in value.split(",") if part.strip()]
    if not types:
        raise SystemExit("no item types selected")
    return types


def parameter_metadata(text: str) -> dict[str, str]:
    """Extract workspace identity metadata from ``parameter.yml`` header comments.

    ``fabric-cicd`` rejects unknown top-level YAML keys, so bootstrap records
    the target workspace name, workspace id and generation timestamp as leading
    YAML comments that ``yaml.safe_load`` ignores.

    Args:
        text: Full ``parameter.yml`` content.

    Returns:
        Mapping of recognized metadata keys to their trimmed values.
    """
    metadata: dict[str, str] = {}
    for line in text.splitlines():
        stripped: str = line.strip()
        if not stripped:
            continue
        if not stripped.startswith("#"):
            break
        match: re.Match[str] | None = PARAMETER_METADATA_PATTERN.match(stripped)
        if match:
            metadata[match.group("key")] = match.group("value")
    return metadata


def validate_parameter_workspace(
    path: Path,
    workspace_name: str,
    live_workspace_id: str | None = None,
) -> None:
    """Validate the target workspace recorded in a generated ``parameter.yml``.

    Args:
        path: Generated ``parameter.yml`` path.
        workspace_name: Workspace display name targeted by the deploy.
        live_workspace_id: Live workspace id resolved from Fabric, when checked.

    Raises:
        SystemExit: If the file cannot be read, lacks workspace metadata, or
            records a workspace name/id that differs from the target.
    """
    try:
        text: str = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise SystemExit(f"cannot read {path}: {exc}") from exc
    metadata: dict[str, str] = parameter_metadata(text)
    recorded_name: str = metadata.get("workspace_name", "")
    recorded_id: str = metadata.get("workspace_id", "")
    if not recorded_name or not recorded_id:
        raise SystemExit(
            f"{path} has no workspace metadata (`workspace_name`/`workspace_id`); "
            "rerun scripts/bootstrap.py to regenerate it"
        )
    if recorded_name != workspace_name:
        raise SystemExit(
            f"{path} was generated for workspace {recorded_name!r}, not {workspace_name!r}; "
            "rerun scripts/bootstrap.py to regenerate it"
        )
    if live_workspace_id is not None and recorded_id != live_workspace_id:
        raise SystemExit(
            f"{path} was generated for workspace id {recorded_id!r}, but "
            f"{workspace_name!r} resolves to live id {live_workspace_id!r}; "
            "rerun scripts/bootstrap.py to regenerate it"
        )


def validate_parameter_file(path: Path, environment: str) -> None:
    """Validate that every ``parameter.yml`` rule defines the environment key.

    ``fabric-cicd`` silently skips replacement when the requested environment
    key is absent, which can publish notebooks with stale ids. This check fails
    before publishing when any rule lacks the key.

    Args:
        path: Generated ``parameter.yml`` path.
        environment: Requested parameterization key (for example ``DEV``).

    Raises:
        SystemExit: If the key is empty, the YAML is malformed, or any rule is
            missing the requested environment key.
    """
    key: str = environment.strip()
    if not key:
        raise SystemExit("--environment must not be empty")
    try:
        parsed: Any = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as exc:
        raise SystemExit(f"cannot read {path}: {exc}") from exc
    if not isinstance(parsed, dict):
        raise SystemExit(f"{path} must be a YAML mapping")
    rules: Any = parsed.get("find_replace")
    if not isinstance(rules, list):
        raise SystemExit(f"{path} must define a `find_replace` list")
    for index, rule in enumerate(rules, start=1):
        if not isinstance(rule, dict):
            raise SystemExit(f"{path} rule {index} must be a mapping")
        replacements: Any = rule.get("replace_value")
        if not isinstance(replacements, dict):
            raise SystemExit(f"{path} rule {index} has no `replace_value` mapping")
        if key not in replacements:
            defined: list[str] = sorted(str(name) for name in replacements)
            raise SystemExit(
                f"{path} rule {index} does not define environment key {key!r} "
                f"(defined: {defined}); rerun scripts/bootstrap.py or use a valid --environment"
            )


def workspace_options(
    config: dict[str, Any],
    environment: str,
    item_types: list[str],
    fabric_dir: Path | None = None,
) -> dict[str, Any]:
    """Build the ``FabricWorkspace`` keyword options for one deployment.

    Args:
        config: Loaded profile TOML.
        environment: Parameterization environment key.
        item_types: Fabric item types in scope.
        fabric_dir: Profile item root; defaults to ``FABRIC_DIR`` (dataplatform).

    Returns:
        Keyword arguments for ``FabricWorkspace``, without the credential.

    Raises:
        SystemExit: If the workspace name is missing, the profile root or
            parameter file is absent, the recorded workspace metadata is missing
            or stale, or the environment key is not defined on every parameter
            rule.
    """
    root: Path = FABRIC_DIR if fabric_dir is None else fabric_dir
    workspace_name: str = str(config.get("workspace", "")).strip()
    if not workspace_name:
        raise SystemExit("the profile TOML has no `workspace`")
    if not root.is_dir():
        raise SystemExit(f"missing item directory: {root}")
    parameter_path: Path = root / "parameter.yml"
    if not parameter_path.is_file():
        raise SystemExit(f"missing {parameter_path}; run scripts/bootstrap.py first")
    validate_parameter_workspace(parameter_path, workspace_name)
    validate_parameter_file(parameter_path, environment)
    return {
        "workspace_name": workspace_name,
        "environment": environment,
        "repository_directory": str(root),
        "item_type_in_scope": item_types,
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the command-line arguments.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]`` when omitted.

    Returns:
        The parsed arguments.
    """
    parser: argparse.ArgumentParser = argparse.ArgumentParser(
        description="Deploy Fabric items from a profile root with fabric-cicd (create-or-update)."
    )
    parser.add_argument(
        "--types",
        default=",".join(DEFAULT_ITEM_TYPES),
        help="Comma-separated item types in scope (default: Notebook)",
    )
    parser.add_argument("--environment", default=DEFAULT_ENVIRONMENT, help="Parameterization key")
    parser.add_argument("--workspace", default="", help="Override the configured workspace name")
    parser.add_argument(
        "--profile",
        default=DEFAULT_PROFILE,
        help="Workspace profile (reads conf/<profile>.toml; default: dataplatform)",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Publish every in-scope item and return a process exit code.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]`` when omitted.

    Returns:
        ``0`` when publishing succeeds.
    """
    args: argparse.Namespace = parse_args(argv)
    profile: str = str(args.profile)
    try:
        fabric_dir: Path = profile_root(profile)
        config: dict[str, Any] = load_config(profile)
    except (ValueError, OSError) as exc:
        raise SystemExit(str(exc)) from exc
    configured_workspace: str = str(config.get("workspace", "")).strip()
    workspace_override: str = str(args.workspace).strip()
    if workspace_override and workspace_override != configured_workspace:
        raise SystemExit(
            f"--workspace {workspace_override!r} conflicts with the {profile} profile "
            f"({configured_workspace!r}) that generated {fabric_dir / 'parameter.yml'}; "
            "rerun scripts/bootstrap.py for the target workspace or deploy with its profile"
        )
    if workspace_override:
        config["workspace"] = workspace_override

    item_types: list[str] = parse_types(str(args.types))
    options: dict[str, Any] = workspace_options(
        config, str(args.environment), item_types, fabric_dir
    )
    if ensure_azure_cli_on_path():
        print("Added the discovered Azure CLI directory to PATH.")
    hint: str | None = azure_cli_hint()
    if hint:
        print(f"warning: {hint}")
    removed: int = clean_generated_caches(fabric_dir)
    if removed:
        print(f"Removed {removed} generated cache entries from {fabric_dir}.")
    validate_item_tree(fabric_dir)
    publishing_environment: bool = ENVIRONMENT_ITEM_TYPE in item_types
    if publishing_environment:
        if not environment_dirs(fabric_dir):
            raise SystemExit(
                f"no *{ENVIRONMENT_SUFFIX} item folder found under {fabric_dir}; "
                f"refusing --types {ENVIRONMENT_ITEM_TYPE} publish"
            )
        wheel: Path = build_project_wheel()
        staged: list[Path] = stage_environment_wheels(fabric_dir, wheel)
        print(f"Built {wheel.name} and staged it in {len(staged)} Environment item(s).")
    credential: DefaultAzureCredential = DefaultAzureCredential()
    workspace: FabricWorkspace = FabricWorkspace(token_credential=credential, **options)
    validate_parameter_workspace(
        fabric_dir / "parameter.yml",
        str(options["workspace_name"]),
        live_workspace_id=str(workspace.workspace_id),
    )
    print(
        f"Publishing {options['item_type_in_scope']} to "
        f"{options['workspace_name']} ({options['environment']})..."
    )
    started: float | None = None
    if publishing_environment:
        started = time.monotonic()
        print(
            "Environment publish started (Full mode; expected 20+ minutes; "
            "keep the runner alive and do not interrupt)."
        )
    try:
        publish_all_items(workspace)
    except Exception:
        if started is not None:
            print(f"Environment publish failed after {time.monotonic() - started:.1f}s.")
        raise
    if started is not None:
        print(f"Environment publish completed in {time.monotonic() - started:.1f}s.")
    print("Deploy complete (create-or-update).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
