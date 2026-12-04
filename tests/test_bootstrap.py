"""Tests for the deterministic capacity resolution in the bootstrap script."""

from __future__ import annotations

import bootstrap
import pytest


def _caps(*entries: tuple[str, str]) -> list[dict[str, object]]:
    """Build a capacity payload list from ``(displayName, sku)`` pairs."""
    return [{"displayName": name, "sku": sku} for name, sku in entries]


def test_fabric_capacity_names_excludes_pp_skus() -> None:
    """Only ``FTL*``/``F*`` capacities are considered."""
    capacities = _caps(("Trial", "FTL64"), ("PPU", "PP3"))
    assert bootstrap.fabric_capacity_names(capacities) == ["Trial"]


def test_select_capacity_single_candidate() -> None:
    """A single Fabric capacity resolves automatically."""
    capacities = _caps(("Trial", "FTL64"), ("PPU", "PP3"))
    assert bootstrap.select_capacity(capacities, "", None) == "Trial"


def test_select_capacity_explicit_name_wins() -> None:
    """An explicit configured name wins over the automatic resolution."""
    capacities = _caps(("Trial", "FTL64"), ("Paid", "F2"))
    assert bootstrap.select_capacity(capacities, "Paid", None) == "Paid"


def test_select_capacity_env_override_wins() -> None:
    """The ``FABRIC_CAPACITY`` override wins over the config value."""
    capacities = _caps(("Trial", "FTL64"), ("Paid", "F2"))
    assert bootstrap.select_capacity(capacities, "Paid", "Trial") == "Trial"


def test_select_capacity_ambiguous_fails() -> None:
    """Two Fabric capacities without a pin are an error, not a guess."""
    capacities = _caps(("Trial", "FTL64"), ("Paid", "F2"))
    with pytest.raises(SystemExit):
        bootstrap.select_capacity(capacities, "", None)


def test_select_capacity_none_fails() -> None:
    """No Fabric capacity is an error."""
    with pytest.raises(SystemExit):
        bootstrap.select_capacity(_caps(("PPU", "PP3")), "", None)


def test_select_capacity_unknown_explicit_fails() -> None:
    """An explicit name that does not exist is an error."""
    with pytest.raises(SystemExit):
        bootstrap.select_capacity(_caps(("Trial", "FTL64")), "Nope", None)


def test_configured_folders_defaults() -> None:
    """The default folder set covers the medallion plus ops."""
    assert bootstrap.configured_folders({}) == ["bronze", "silver", "gold", "ops"]


def test_configured_folders_uses_config() -> None:
    """Configured folders are returned in order."""
    assert bootstrap.configured_folders({"folders": ["a", "b"]}) == ["a", "b"]


def test_configured_lakehouses_defaults_to_medallion() -> None:
    """The default lakehouses map each layer to its folder."""
    assert bootstrap.configured_lakehouses({}) == [
        ("lh_bronze", "bronze"),
        ("lh_silver", "silver"),
        ("lh_gold", "gold"),
    ]


def test_configured_lakehouses_uses_table_mapping() -> None:
    """A [lakehouses] table maps names to folders."""
    config = {"lakehouses": {"lh_a": "a", "lh_b": "b"}}
    assert bootstrap.configured_lakehouses(config) == [("lh_a", "a"), ("lh_b", "b")]


def test_configured_lakehouses_accepts_legacy_list() -> None:
    """A plain list keeps the folder empty (backward compatibility)."""
    assert bootstrap.configured_lakehouses({"lakehouses": ["lh_a"]}) == [("lh_a", "")]


def test_configured_lakehouses_rejects_empty() -> None:
    """An empty lakehouse mapping is an error."""
    with pytest.raises(SystemExit):
        bootstrap.configured_lakehouses({"lakehouses": {}})
