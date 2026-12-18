"""Tests for the Fabric platform version snapshot."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import versions


def test_parse_runtime_version(tmp_path: Path) -> None:
    """The runtime version is read from Sparkcompute.yml.

    Args:
        tmp_path: Temporary directory fixture.
    """
    path: Path = tmp_path / "Sparkcompute.yml"
    path.write_text('runtime_version: "2.0"\n', encoding="utf-8")
    assert versions.parse_runtime_version(path) == "2.0"


def test_runtime_components_match_runtime_two() -> None:
    """Runtime 2.0 is Python 3.13 / Spark 4.1."""
    components: Any = versions.RUNTIME_COMPONENTS["2.0"]
    assert components["python"] == "3.13"
    assert components["spark"] == "4.1"
    assert components["delta_lake"] == "4.2"


def test_resolve_capacity_prefers_the_trial() -> None:
    """The trial capacity wins over a paid capacity in the payload."""
    capacities: list[Any] = [
        {"displayName": "Paid", "sku": "F64", "region": "East US", "state": "Active"},
        {
            "displayName": "Trial",
            "sku": "FTL64",
            "region": "South Central US",
            "state": "Active",
        },
    ]
    assert versions.resolve_capacity(capacities)["sku"] == "FTL64"


def test_render_markdown_has_the_fabric_sections() -> None:
    """The Markdown report carries capacity, runtime, Environment and API."""
    manifest: dict[Any, Any] = {
        "generated_at": "2026-12-06T00:00:00+00:00",
        "fabric": {
            "capacity": {
                "display_name": "Trial",
                "sku": "FTL64",
                "region": "South Central US",
                "state": "Active",
            },
            "workspaces": {
                "ws_analytics_dev": {
                    "profile": "analytics",
                    "runtime_version": "2.0",
                    "default_pool": "Starter Pool",
                    "max_node_count": "10",
                    "max_executors": "9",
                }
            },
            "environment": {
                "name": "Forecast_Environment",
                "runtime_version": "2.0",
            },
            "runtime_components": versions.RUNTIME_COMPONENTS["2.0"],
            "mlflow": "Fabric-managed (not exposed by the runtime settings)",
            "rest_api": "v1",
        },
        "sources": ["https://example.com"],
    }
    text: str = versions.render_markdown(manifest)
    assert "# Fabric platform versions" in text
    assert "FTL64" in text
    assert "Runtime components" in text
    assert "Forecast_Environment" in text
    assert "Fabric-managed" in text
    assert "environment.yml" in text


def test_comparable_ignores_volatile_fields() -> None:
    """Drift checks ignore the timestamp."""
    manifest: dict[Any, Any] = {"generated_at": "a", "fabric": {"x": 1}}
    assert versions.comparable(manifest) == {"fabric": {"x": 1}}
