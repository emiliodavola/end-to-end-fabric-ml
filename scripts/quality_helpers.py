"""Backward-compatible silver quality helpers backed by the shared module.

Threshold parsing, cast-null drift and quality gate checks live in
``fabric_forecast.quality`` so the silver notebooks and this script share one
implementation.
"""

from __future__ import annotations

from fabric_forecast.quality import (
    QualityThresholds,
    ValidationSettings,
    cast_null_drift_ok,
    cast_null_drift_rate,
    load_validation_settings,
)

__all__: list[str] = [
    "QualityThresholds",
    "ValidationSettings",
    "cast_null_drift_ok",
    "cast_null_drift_rate",
    "load_validation_settings",
]
