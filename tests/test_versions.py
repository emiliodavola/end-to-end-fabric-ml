"""Tests for the Fabric platform version snapshot."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
import versions

ROOT: Path = Path(__file__).resolve().parents[1]


def _manifest(timestamp: str = "2026-12-20T10:00:00+00:00") -> dict[str, Any]:
    """Build a minimal manifest with provenance for drift-check tests.

    Args:
        timestamp: ``generated_at`` value to stamp on the manifest.

    Returns:
        The manifest carrying a matching ``content_hash``.
    """
    manifest: dict[str, Any] = {
        "generated_at": timestamp,
        "fabric": {
            "capacity": {
                "display_name": "Trial",
                "sku": "FTL64",
                "region": "South Central US",
                "state": "Active",
            },
            "workspaces": {
                "ws_analytics_dev": {
                    "default_pool": "Starter Pool",
                    "max_executors": "9",
                    "max_node_count": "10",
                    "profile": "analytics",
                    "runtime_version": "2.0",
                }
            },
            "environments": {
                "Forecast_Environment": {
                    "profile": "analytics",
                    "runtime_version": "2.0",
                }
            },
            "runtime_components": dict(versions.RUNTIME_COMPONENTS["2.0"]),
            "mlflow": "Fabric-managed (not exposed by the runtime settings)",
            "rest_api": "v1",
        },
        "sources": ["https://example.com"],
    }
    manifest["content_hash"] = versions.content_hash(manifest)
    return manifest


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


def test_environment_runtime_locations_cover_both_profiles() -> None:
    """Every configured Environment is located from its profile config."""
    profiles: dict[str, Any] = {
        profile: versions.load_toml(ROOT / "conf" / f"{profile}.toml")
        for profile in versions.fabric_config.profile_names()
    }
    locations: dict[str, tuple[Path, str]] = versions.environment_runtime_locations(profiles)
    assert sorted(locations) == ["Dataplatform_Environment", "Forecast_Environment"]
    forecast_path: Path
    forecast_profile: str
    forecast_path, forecast_profile = locations["Forecast_Environment"]
    assert forecast_profile == "analytics"
    assert forecast_path == (
        ROOT
        / "fabric"
        / "analytics"
        / "ml"
        / "Forecast_Environment.Environment"
        / "Setting"
        / "Sparkcompute.yml"
    )
    dataplatform_path: Path
    dataplatform_profile: str
    dataplatform_path, dataplatform_profile = locations["Dataplatform_Environment"]
    assert dataplatform_profile == "dataplatform"
    assert dataplatform_path == (
        ROOT
        / "fabric"
        / "dataplatform"
        / "ops"
        / "Dataplatform_Environment.Environment"
        / "Setting"
        / "Sparkcompute.yml"
    )


def test_environment_runtime_locations_reject_missing_environment(tmp_path: Path) -> None:
    """A configured Environment without a Sparkcompute file is an error.

    Args:
        tmp_path: Temporary directory fixture.
    """
    fabric_root: Path = tmp_path / "fabric"
    (fabric_root / "analytics").mkdir(parents=True)
    profiles: dict[str, Any] = {
        "analytics": {"parameterization": {"environment_name": "Forecast_Environment"}}
    }
    with pytest.raises(SystemExit, match=r"Environment Sparkcompute\.yml"):
        versions.environment_runtime_locations(profiles, fabric_root)


def test_environment_runtime_locations_reject_missing_second_profile(tmp_path: Path) -> None:
    """A profile whose configured Environment is absent fails instead of being dropped.

    Args:
        tmp_path: Temporary directory fixture.
    """
    fabric_root: Path = tmp_path / "fabric"
    setting: Path = (
        fabric_root / "analytics" / "ml" / "Forecast_Environment.Environment" / "Setting"
    )
    setting.mkdir(parents=True)
    (setting / "Sparkcompute.yml").write_text("runtime_version: 2.0\n", encoding="utf-8")
    profiles: dict[str, Any] = {
        "analytics": {"parameterization": {"environment_name": "Forecast_Environment"}},
        "dataplatform": {"parameterization": {"environment_name": "Missing_Environment"}},
    }
    with pytest.raises(SystemExit, match=r"Missing_Environment|Sparkcompute"):
        versions.environment_runtime_locations(profiles, fabric_root)


def test_environment_runtime_locations_reject_duplicate_names(tmp_path: Path) -> None:
    """Two profiles configuring the same Environment name are rejected.

    Args:
        tmp_path: Temporary directory fixture.
    """
    fabric_root: Path = tmp_path / "fabric"
    for relative in (
        Path("analytics") / "ml" / "Shared.Environment" / "Setting",
        Path("dataplatform") / "ops" / "Shared.Environment" / "Setting",
    ):
        setting: Path = fabric_root / relative
        setting.mkdir(parents=True)
        (setting / "Sparkcompute.yml").write_text("runtime_version: 2.0\n", encoding="utf-8")
    profiles: dict[str, Any] = {
        "analytics": {"parameterization": {"environment_name": "Shared"}},
        "dataplatform": {"parameterization": {"environment_name": "Shared"}},
    }
    with pytest.raises(SystemExit, match="duplicate Environment"):
        versions.environment_runtime_locations(profiles, fabric_root)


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
            "environments": {
                "Dataplatform_Environment": {
                    "profile": "dataplatform",
                    "runtime_version": "2.0",
                },
                "Forecast_Environment": {
                    "profile": "analytics",
                    "runtime_version": "2.0",
                },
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
    assert "## Environments" in text
    assert "Dataplatform_Environment" in text
    assert "Forecast_Environment" in text
    assert "Fabric-managed" in text
    assert "environment.yml" in text


def test_committed_manifest_lists_both_environments() -> None:
    """The committed version snapshot documents both configured Environments."""
    manifest: Any = json.loads((ROOT / "conf" / "fabric-versions.json").read_text(encoding="utf-8"))
    environments: dict[str, Any] = manifest["fabric"]["environments"]
    assert sorted(environments) == ["Dataplatform_Environment", "Forecast_Environment"]
    assert environments["Dataplatform_Environment"] == {
        "profile": "dataplatform",
        "runtime_version": "2.0",
    }
    assert environments["Forecast_Environment"] == {
        "profile": "analytics",
        "runtime_version": "2.0",
    }
    markdown: str = (ROOT / "docs" / "fabric-versions.md").read_text(encoding="utf-8")
    assert "Dataplatform_Environment" in markdown
    assert "Forecast_Environment" in markdown


def test_comparable_ignores_volatile_fields() -> None:
    """Drift checks ignore the timestamp."""
    manifest: dict[Any, Any] = {"generated_at": "a", "fabric": {"x": 1}}
    assert versions.comparable(manifest) == {"fabric": {"x": 1}}


def test_drift_errors_accepts_a_consistent_snapshot() -> None:
    """A consistent snapshot and generated Markdown report no drift."""
    manifest: dict[str, Any] = _manifest()
    live: dict[str, Any] = _manifest(timestamp="2026-12-21T11:00:00+00:00")
    assert versions.drift_errors(manifest, live, versions.render_markdown(manifest)) == []


def test_drift_errors_rejects_changed_content_without_regeneration() -> None:
    """Hand-edited snapshot content that no longer matches its hash is stale."""
    manifest: dict[str, Any] = _manifest()
    manifest["fabric"]["environments"]["Dataplatform_Environment"] = {
        "profile": "dataplatform",
        "runtime_version": "2.0",
    }
    errors: list[str] = versions.drift_errors(
        manifest, manifest, versions.render_markdown(manifest)
    )
    assert errors == ["snapshot content_hash does not match its contents; run scripts/versions.py"]


def test_parse_generated_at_requires_utc_iso_timestamp() -> None:
    """Generated timestamps must be ISO-8601 in UTC."""
    assert versions.parse_generated_at(_manifest()) == datetime(2026, 12, 20, 10, 0, tzinfo=UTC)
    with pytest.raises(ValueError, match="UTC"):
        versions.parse_generated_at({"generated_at": "2026-12-20T10:00:00"})
    with pytest.raises(ValueError, match="ISO-8601"):
        versions.parse_generated_at({"generated_at": "not-a-timestamp"})
    with pytest.raises(ValueError, match="missing"):
        versions.parse_generated_at({})


def test_drift_errors_rejects_invalid_timestamp_provenance() -> None:
    """A missing or naive generated_at is invalid provenance."""
    manifest: dict[str, Any] = _manifest()
    markdown: str = versions.render_markdown(manifest)
    manifest.pop("generated_at")
    manifest["content_hash"] = versions.content_hash(manifest)
    errors: list[str] = versions.drift_errors(manifest, manifest, markdown)
    assert any("generated_at" in error for error in errors)
    naive: dict[str, Any] = _manifest(timestamp="2026-12-20T10:00:00")
    naive_errors: list[str] = versions.drift_errors(naive, naive, versions.render_markdown(naive))
    assert any("UTC" in error for error in naive_errors)


def test_drift_errors_rejects_docs_timestamp_mismatch() -> None:
    """Docs with a different Generated at value are stale provenance."""
    manifest: dict[str, Any] = _manifest()
    markdown: str = versions.render_markdown(manifest).replace(
        "2026-12-20T10:00:00+00:00", "2026-12-06T22:54:52.936120+00:00"
    )
    errors: list[str] = versions.drift_errors(manifest, manifest, markdown)
    assert any("generated_at" in error for error in errors)


def test_drift_errors_rejects_stale_markdown_content() -> None:
    """Docs that omit an Environment no longer match the snapshot."""
    manifest: dict[str, Any] = _manifest()
    markdown: str = versions.render_markdown(manifest).replace(
        "| `Forecast_Environment` | `analytics` | `2.0` |\n", ""
    )
    errors: list[str] = versions.drift_errors(manifest, manifest, markdown)
    assert errors == [
        "docs/fabric-versions.md is out of date with conf/fabric-versions.json; "
        "run scripts/versions.py"
    ]


def test_drift_errors_reports_live_content_change() -> None:
    """A changed live platform is reported as content drift."""
    current: dict[str, Any] = _manifest()
    live: dict[str, Any] = _manifest(timestamp="2026-12-21T11:00:00+00:00")
    live["fabric"]["environments"]["Dataplatform_Environment"] = {
        "profile": "dataplatform",
        "runtime_version": "2.0",
    }
    live["content_hash"] = versions.content_hash(live)
    errors: list[str] = versions.drift_errors(current, live, versions.render_markdown(current))
    assert errors == [
        "Fabric platform versions changed; rerun scripts/versions.py and review the diff."
    ]


def test_main_check_rejects_provenance_drift(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    """``--check`` exits nonzero when the snapshot provenance is stale.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest capture fixture.
        tmp_path: Temporary directory fixture.
    """
    manifest: dict[str, Any] = _manifest()
    json_path: Path = tmp_path / "fabric-versions.json"
    markdown_path: Path = tmp_path / "fabric-versions.md"
    json_path.write_text(json.dumps(manifest), encoding="utf-8")
    markdown_path.write_text(versions.render_markdown(manifest), encoding="utf-8")
    monkeypatch.setattr(
        versions,
        "build_manifest",
        lambda: _manifest(timestamp="2026-12-21T11:00:00+00:00"),
    )
    monkeypatch.setattr(versions, "JSON_PATH", json_path)
    monkeypatch.setattr(versions, "MARKDOWN_PATH", markdown_path)
    assert versions.main(["--check"]) == 0
    assert "Fabric platform versions are up to date." in capsys.readouterr().out
    markdown_path.write_text(
        versions.render_markdown(_manifest(timestamp="2026-12-06T22:54:52.936120+00:00")),
        encoding="utf-8",
    )
    assert versions.main(["--check"]) == 1
    assert "docs/fabric-versions.md" in capsys.readouterr().out
    markdown_path.unlink()
    assert versions.main(["--check"]) == 1
    assert "missing" in capsys.readouterr().out
    json_path.write_text("{broken", encoding="utf-8")
    assert versions.main(["--check"]) == 1
    assert "invalid JSON" in capsys.readouterr().out


def test_committed_snapshot_has_consistent_provenance() -> None:
    """The committed JSON timestamp and hash match the generated Markdown."""
    manifest: Any = json.loads((ROOT / "conf" / "fabric-versions.json").read_text(encoding="utf-8"))
    markdown: str = (ROOT / "docs" / "fabric-versions.md").read_text(encoding="utf-8")
    timestamp: datetime = versions.parse_generated_at(manifest)
    assert timestamp.utcoffset() == timedelta(0)
    assert versions.markdown_timestamp(markdown) == manifest["generated_at"]
    assert manifest["content_hash"] == versions.content_hash(manifest)
    assert markdown == versions.render_markdown(manifest)
    assert versions.drift_errors(manifest, manifest, markdown) == []
