"""Tests for the Fabric platform version snapshot."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import versions

ROOT: Path = Path(__file__).resolve().parents[1]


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


def test_resolve_capacity_selects_the_single_fabric_capacity() -> None:
    """A single Fabric capacity resolves automatically."""
    capacities: list[Any] = [
        {"displayName": "PPU", "sku": "PP3", "region": "East US", "state": "Active"},
        {
            "displayName": "Trial",
            "sku": "FTL64",
            "region": "South Central US",
            "state": "Active",
        },
    ]
    assert versions.resolve_capacity(capacities)["sku"] == "FTL64"


def test_resolve_capacity_rejects_ambiguity_and_accepts_a_pin() -> None:
    """Ambiguous capacities fail unless an explicit pin is supplied."""
    capacities: list[Any] = [
        {"displayName": "Paid", "sku": "F64", "region": "East US", "state": "Active"},
        {
            "displayName": "Trial",
            "sku": "FTL64",
            "region": "South Central US",
            "state": "Active",
        },
    ]
    with pytest.raises(SystemExit, match="Multiple Fabric capacities"):
        versions.resolve_capacity(capacities)
    assert versions.resolve_capacity(capacities, configured="Trial")["sku"] == "FTL64"
    assert versions.resolve_capacity(capacities, override="Paid")["sku"] == "F64"


def test_environment_runtime_location_is_derived_from_profile_config() -> None:
    """The Environment path comes from the configured profile environment name."""
    profiles: dict[str, Any] = {
        profile: versions.load_toml(ROOT / "conf" / f"{profile}.toml")
        for profile in versions.fabric_config.profile_names()
    }
    path: Path
    name: str
    path, name = versions.environment_runtime_location(profiles)
    assert name == "Forecast_Environment"
    assert path == (
        ROOT
        / "fabric"
        / "analytics"
        / "ml"
        / "Forecast_Environment.Environment"
        / "Setting"
        / "Sparkcompute.yml"
    )


def test_main_returns_nonzero_on_fabric_error(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """A Fabric CLI failure is a clean nonzero exit.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest capture fixture.
    """

    def fail() -> dict[str, Any]:
        """Raise the simulated Fabric failure.

        Returns:
            Never returns; raises ``FabricError``.
        """
        raise versions.fabric_cli.FabricError("fab failed")

    monkeypatch.setattr(versions, "build_manifest", fail)
    assert versions.main([]) == 1
    assert "fab failed" in capsys.readouterr().err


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
