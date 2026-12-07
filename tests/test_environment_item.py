"""Structural tests for the forecast Fabric Environment item."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

ROOT: Path = Path(__file__).resolve().parents[1]
ENVIRONMENT: Path = ROOT / "fabric" / "analytics" / "ml" / "Forecast_Environment.Environment"
PUBLIC_LIBRARIES: Path = ENVIRONMENT / "Libraries" / "PublicLibraries"
SPARK_COMPUTE: Path = ENVIRONMENT / "Setting" / "Sparkcompute.yml"
REQUIRED_PINS: tuple[str, ...] = (
    "mlforecast",
    "hierarchicalforecast",
    "lightgbm",
    "xgboost",
    "catboost",
    "scikit-learn",
    "utilsforecast",
    "coreforecast",
    "pandas",
    "numpy",
    "scipy",
    "optuna",
    "cloudpickle",
    "joblib",
)


def test_environment_platform_identifies_the_item() -> None:
    """The ``.platform`` file declares an Environment item with a logical id."""
    platform: dict[str, Any] = json.loads((ENVIRONMENT / ".platform").read_text(encoding="utf-8"))
    assert platform["metadata"]["type"] == "Environment"
    assert platform["metadata"]["displayName"] == "Forecast_Environment"
    assert platform["config"]["logicalId"]


def test_environment_pins_every_required_package_exactly() -> None:
    """``environment.yml`` pins the full forecast stack with ``==``."""
    text: str = (PUBLIC_LIBRARIES / "environment.yml").read_text(encoding="utf-8")
    lines: list[str] = [line.strip() for line in text.splitlines() if line.strip().startswith("- ")]
    packages: list[str] = [line.removeprefix("- ").strip() for line in lines]
    pins: list[str] = [package for package in packages if package != "pip:"]
    assert pins, "environment.yml has no pinned packages"
    assert all("==" in pin for pin in pins), pins
    names: list[str] = [pin.split("==", 1)[0] for pin in pins]
    for required in REQUIRED_PINS:
        assert required in names, required


def test_environment_targets_runtime_two() -> None:
    """The Spark compute settings pin Fabric Runtime 2.0 (Python 3.13)."""
    text: str = SPARK_COMPUTE.read_text(encoding="utf-8")
    assert "runtime_version: 2.0" in text
