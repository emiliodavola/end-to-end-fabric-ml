"""Structural tests for the forecast Fabric Environment item."""

from __future__ import annotations

import json
import tomllib
from pathlib import Path
from typing import Any

ROOT: Path = Path(__file__).resolve().parents[1]
ENVIRONMENT: Path = ROOT / "fabric" / "analytics" / "ml" / "Forecast_Environment.Environment"
PUBLIC_LIBRARIES: Path = ENVIRONMENT / "Libraries" / "PublicLibraries"
SPARK_COMPUTE: Path = ENVIRONMENT / "Setting" / "Sparkcompute.yml"
LOCK: Path = ROOT / "conf" / "forecast-requirements.lock"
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


def _environment_pins() -> dict[str, str]:
    """Parse the exact ``name==version`` pins from ``environment.yml``.

    Returns:
        Result of ``_environment_pins``.
    """
    text: str = (PUBLIC_LIBRARIES / "environment.yml").read_text(encoding="utf-8")
    pins: dict[str, str] = {}
    for line in text.splitlines():
        stripped: str = line.strip()
        if stripped.startswith("- ") and "==" in stripped:
            package: str = stripped.removeprefix("- ").strip()
            name: Any
            version: Any
            name, version = package.split("==", 1)
            pins[name] = version
    return pins


def test_environment_pins_the_committed_lock_closure() -> None:
    """Every package in the committed lock closure is pinned at the same version."""
    lock_pins: dict[str, str] = {}
    for line in LOCK.read_text(encoding="utf-8").splitlines():
        stripped: str = line.strip()
        if not stripped or stripped.startswith("#") or "==" not in stripped:
            continue
        name: Any
        version: Any
        name, version = stripped.split("==", 1)
        lock_pins[name] = version
    environment_pins: dict[str, str] = _environment_pins()
    assert lock_pins
    missing: dict[str, str] = {
        name: version
        for name, version in lock_pins.items()
        if environment_pins.get(name) != version
    }
    assert missing == {}
    extra: set[str] = set(environment_pins) - set(lock_pins)
    assert extra == set()


def test_local_forecast_group_mirrors_environment_direct_pins() -> None:
    """The local ``forecast`` dependency group pins the Fabric Environment versions."""
    project: dict[str, Any] = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    forecast_group: list[str] = list(project["dependency-groups"]["forecast"])
    environment_pins: dict[str, str] = _environment_pins()
    assert forecast_group
    for requirement in forecast_group:
        name: Any
        version: Any
        name, version = requirement.split("==", 1)
        assert environment_pins.get(name) == version, requirement
