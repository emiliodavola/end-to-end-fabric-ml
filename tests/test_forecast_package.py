"""Tests for the shared ``fabric_forecast`` package surface."""

from __future__ import annotations

import fabric_forecast


def test_package_exposes_a_version() -> None:
    """The wheel and the module agree on a semantic version string."""
    assert fabric_forecast.__version__ == "0.1.0"


def test_package_documents_its_purpose() -> None:
    """The package docstring names the Fabric runtime boundary."""
    assert fabric_forecast.__doc__ is not None
    assert "Fabric" in fabric_forecast.__doc__
