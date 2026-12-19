"""Structural and configuration tests for the Data Platform Environment item."""

from __future__ import annotations

import json
import tomllib
from pathlib import Path
from typing import Any

import yaml

ROOT: Path = Path(__file__).resolve().parents[1]
ENVIRONMENT: Path = (
    ROOT / "fabric" / "dataplatform" / "ops" / "Dataplatform_Environment.Environment"
)
FORECAST_ENVIRONMENT: Path = (
    ROOT / "fabric" / "analytics" / "ml" / "Forecast_Environment.Environment"
)
PUBLIC_LIBRARIES: Path = ENVIRONMENT / "Libraries" / "PublicLibraries"
SPARK_COMPUTE: Path = ENVIRONMENT / "Setting" / "Sparkcompute.yml"
CONFIG: Path = ROOT / "conf" / "dataplatform.toml"
NOTEBOOK_DIR: Path = ROOT / "fabric" / "dataplatform"
EXPECTED_NOTEBOOKS: list[str] = [
    "Ingest_Bronze",
    "Build_Silver",
    "Validate_Silver",
    "Enable_Bronze_CDF",
    "Build_Gold",
    "Validate_Gold",
    "Prepare_Replay",
    "Replay_Month",
    "Validate_Replay",
    "Maintenance",
]
FORECAST_ONLY_PACKAGES: frozenset[str] = frozenset(
    {
        "catboost",
        "hierarchicalforecast",
        "lightgbm",
        "mlforecast",
        "optuna",
        "xgboost",
    }
)


def _platform(path: Path) -> dict[str, Any]:
    """Load a Fabric item ``.platform`` manifest.

    Args:
        path: Environment item directory.

    Returns:
        The parsed platform mapping.
    """
    return dict(json.loads((path / ".platform").read_text(encoding="utf-8")))


def _environment_pins() -> dict[str, str]:
    """Parse the exact ``name==version`` pins from the dataplatform environment.yml.

    Returns:
        Mapping from package name to pinned version.
    """
    document: Any = yaml.safe_load(
        (PUBLIC_LIBRARIES / "environment.yml").read_text(encoding="utf-8")
    )
    assert isinstance(document, dict)
    dependencies: Any = document.get("dependencies")
    assert isinstance(dependencies, list)
    pins: dict[str, str] = {}
    for entry in dependencies:
        assert isinstance(entry, dict)
        pip_packages: Any = entry.get("pip", [])
        assert isinstance(pip_packages, list)
        for requirement in pip_packages:
            text: str = str(requirement)
            assert "==" in text, text
            name: Any
            version: Any
            name, version = text.split("==", 1)
            pins[str(name)] = str(version)
    return pins


def test_dataplatform_environment_platform_identifies_the_item() -> None:
    """The ``.platform`` file declares an Environment item with a unique logical id."""
    platform: dict[str, Any] = _platform(ENVIRONMENT)
    assert platform["metadata"]["type"] == "Environment"
    assert platform["metadata"]["displayName"] == "Dataplatform_Environment"
    assert platform["config"]["version"] == "2.0"
    logical_id: str = str(platform["config"]["logicalId"])
    forecast_id: str = str(_platform(FORECAST_ENVIRONMENT)["config"]["logicalId"])
    assert logical_id and set(logical_id) != {"0"}
    assert logical_id != forecast_id


def test_dataplatform_environment_targets_runtime_two() -> None:
    """The Spark compute settings pin Fabric Runtime 2.0 (Python 3.13)."""
    text: str = SPARK_COMPUTE.read_text(encoding="utf-8")
    assert "runtime_version: 2.0" in text


def test_dataplatform_environment_keeps_public_libraries_minimal() -> None:
    """Only the lightweight pandas/numpy runtime pins are declared."""
    pins: dict[str, str] = _environment_pins()
    assert set(pins) == {"numpy", "pandas"}
    assert not set(pins) & FORECAST_ONLY_PACKAGES


def test_dataplatform_config_attaches_the_environment_to_every_notebook() -> None:
    """The dataplatform profile attaches the Environment to all ten notebooks."""
    config: dict[str, Any] = tomllib.loads(CONFIG.read_text(encoding="utf-8"))
    parameterization: dict[str, Any] = config["parameterization"]
    assert parameterization["environment_name"] == "Dataplatform_Environment"
    assert parameterization["environment_items"] == EXPECTED_NOTEBOOKS
    actual: list[str] = sorted(
        path.name.removesuffix(".Notebook")
        for path in NOTEBOOK_DIR.rglob("*.Notebook")
        if path.is_dir()
    )
    assert sorted(EXPECTED_NOTEBOOKS) == actual
