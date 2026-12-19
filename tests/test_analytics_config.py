"""Tests for the analytics profile configuration and layout."""

from __future__ import annotations

import tomllib
from pathlib import Path
from typing import Any

ROOT: Path = Path(__file__).resolve().parents[1]
CONFIG: Path = ROOT / "conf" / "analytics.toml"
ANALYTICS: Path = ROOT / "fabric" / "analytics"


def load_config() -> dict[str, Any]:
    """Load the analytics profile TOML.

    Returns:
        Result of ``load_config``.
    """
    with CONFIG.open("rb") as handle:
        return tomllib.load(handle)


def test_analytics_config_targets_the_consumer_workspace() -> None:
    """The profile points at ws_analytics_dev and consumes ws_dataplatform_dev."""
    config: dict[str, Any] = load_config()
    assert config["workspace"] == "ws_analytics_dev"
    assert config["source_workspace"] == "ws_dataplatform_dev"
    assert config["folders"] == ["ml", "ops"]
    assert config["enable_schemas"] is True


def test_analytics_lakehouse_and_parameterization() -> None:
    """The lakehouse and parameterization blocks match the issue schema."""
    config: dict[str, Any] = load_config()
    assert config["lakehouses"] == {"lh_analytics": "ml"}
    parameterization: dict[str, Any] = config["parameterization"]
    assert parameterization["workspace_name_source"] == "ws_dataplatform_dev"
    assert parameterization["workspace_name_items"] == [
        "Analytics_Smoke",
        "Validate_Analytics",
        "Train_Forecast",
        "Serve_Forecast",
        "Monitor_Forecast",
    ]
    assert parameterization["environment_name"] == "Forecast_Environment"
    assert parameterization["environment_items"] == [
        "Analytics_Smoke",
        "Validate_Analytics",
        "Train_Forecast",
        "Serve_Forecast",
        "Monitor_Forecast",
    ]
    assert parameterization["lakehouse_items"] == {
        "lh_analytics": [
            "Analytics_Smoke",
            "Validate_Analytics",
            "Train_Forecast",
            "Serve_Forecast",
            "Monitor_Forecast",
        ]
    }
    assert config["ml"] == {
        "folder": "ml/registry",
        "experiment": "demand",
        "model": "demand",
    }


def test_analytics_notebook_layout_exists() -> None:
    """Both notebooks exist with their platform and content files."""
    for relative in (
        Path("ml") / "Analytics_Smoke.Notebook",
        Path("ml") / "Train_Forecast.Notebook",
        Path("ml") / "Serve_Forecast.Notebook",
        Path("ml") / "Monitor_Forecast.Notebook",
        Path("ops") / "Validate_Analytics.Notebook",
    ):
        item: Path = ANALYTICS / relative
        assert (item / ".platform").is_file(), item
        assert (item / "notebook-content.py").is_file(), item
