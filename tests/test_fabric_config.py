"""Tests for profile configuration and path derivation."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import fabric_config
import pytest

ROOT: Path = Path(__file__).resolve().parents[1]


def test_profile_names_and_paths_are_derived_from_config() -> None:
    """Configured profiles drive profile roots, parameter files and sections."""
    assert fabric_config.profile_names() == ["analytics", "dataplatform"]
    assert fabric_config.profile_root("analytics") == ROOT / "fabric" / "analytics"
    assert (
        fabric_config.parameter_file("dataplatform")
        == ROOT / "fabric" / "dataplatform" / "parameter.yml"
    )
    analytics_schedule: dict[str, Any] = fabric_config.scheduling_settings("analytics")
    assert analytics_schedule["default_item"] == "serve"
    assert analytics_schedule["items"] == {
        "serve": "ml.Folder/Serve_Forecast.Notebook",
        "monitor": "ml.Folder/Monitor_Forecast.Notebook",
    }
    replay_schedule: dict[str, Any] = fabric_config.scheduling_settings("dataplatform")
    assert replay_schedule["default_item"] == "replay"
    assert replay_schedule["items"] == {"replay": "ops.Folder/Replay_Month.Notebook"}
    assert fabric_config.status_settings("analytics") == {
        "serving_item": "ml.Folder/Serve_Forecast.Notebook",
        "summary_path": "ml.Folder/lh_analytics.Lakehouse/Files/_serve_log/summary.json",
    }
    assert fabric_config.status_settings("dataplatform") is None
    assert fabric_config.dependent_profiles("ws_dataplatform_dev") == ["analytics"]
    assert fabric_config.destruction_order() == ["analytics", "dataplatform"]


def test_scheduling_profiles_read_a_custom_config_directory(tmp_path: Path) -> None:
    """A new profile file is discovered without editing script literals.

    Args:
        tmp_path: Temporary directory fixture.
    """
    (tmp_path / "custom.toml").write_text(
        'workspace = "ws_custom"\n[scheduling]\ndefault_item = "job"\n'
        '[scheduling.items]\njob = "ml.Folder/Custom.Notebook"\n',
        encoding="utf-8",
    )
    profiles: dict[str, Any] = fabric_config.available_scheduling_profiles(tmp_path)
    assert profiles == {
        "custom": {
            "default_item": "job",
            "items": {"job": "ml.Folder/Custom.Notebook"},
        }
    }


def test_invalid_profiles_and_missing_status_config_are_rejected(tmp_path: Path) -> None:
    """Path traversal and malformed status sections fail clearly.

    Args:
        tmp_path: Temporary directory fixture.
    """
    with pytest.raises(ValueError):
        fabric_config.profile_root("../evil")
    with pytest.raises(ValueError):
        fabric_config.load_config("../evil")
    with pytest.raises(ValueError):
        fabric_config.parameter_file("a/b")
    (tmp_path / "broken.toml").write_text(
        'workspace = "ws"\n[status]\nserving_item = "ml.Folder/Serve.Notebook"\n',
        encoding="utf-8",
    )
    with pytest.raises(ValueError):
        fabric_config.status_settings("broken", tmp_path)
