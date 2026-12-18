"""Pure configuration and threshold checks for silver quality gates."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from month_utils import parse_month


@dataclass(frozen=True)
class QualityThresholds:
    """Configured silver quality thresholds.

    Attributes:
        min_valid_rate: Minimum valid-row rate per service.
        max_unknown_zone_rate: Maximum unknown-zone rate per pickup/dropoff column.
        max_duplicate_rate: Maximum exact-duplicate rate for the sample.
    """

    min_valid_rate: float
    max_unknown_zone_rate: float
    max_duplicate_rate: float

    def checks(
        self,
        *,
        valid_rate: float,
        pu_zone_unknown_rate: float,
        do_zone_unknown_rate: float,
        duplicate_rate: float,
    ) -> dict[str, bool]:
        """Evaluate the configured checks.

        Args:
            valid_rate: Fraction of rows with ``valid_for_count`` true.
            pu_zone_unknown_rate: Fraction of rows with unknown/missing pickup zone.
            do_zone_unknown_rate: Fraction of rows with unknown/missing dropoff zone.
            duplicate_rate: Exact-duplicate rate for the validation sample.

        Returns:
            Named boolean results for every gate.
        """
        return {
            "validity_ok": valid_rate >= self.min_valid_rate,
            "pu_zone_quality_ok": pu_zone_unknown_rate <= self.max_unknown_zone_rate,
            "do_zone_quality_ok": do_zone_unknown_rate <= self.max_unknown_zone_rate,
            "duplicates_ok": duplicate_rate <= self.max_duplicate_rate,
        }


@dataclass(frozen=True)
class ValidationSettings:
    """Validation sample and thresholds derived from ``conf/silver.json``.

    Attributes:
        sample_month: Month used for duplicate/fhvhv total checks.
        duplicate_service: Service used for the duplicate sample.
        thresholds: Configured numeric thresholds.
    """

    sample_month: str
    duplicate_service: str
    thresholds: QualityThresholds


def _rate(value: Any, name: str) -> float:
    """Parse a configured rate in ``[0, 1]``.

    Args:
        value: Raw config value.
        name: Threshold name for error messages.

    Returns:
        The validated float rate.

    Raises:
        ValueError: If the value is not a numeric rate in ``[0, 1]``.
    """
    try:
        rate: float = float(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be a number between 0 and 1") from exc
    if not 0.0 <= rate <= 1.0:
        raise ValueError(f"{name} must be between 0 and 1, got {rate}")
    return rate


def load_validation_settings(config: Mapping[str, Any]) -> ValidationSettings:
    """Read and validate the ``validation`` block from silver config.

    Args:
        config: Parsed ``conf/silver.json`` mapping.

    Returns:
        The validated sample and threshold settings.

    Raises:
        ValueError: If the block, sample values or thresholds are missing or invalid.
    """
    raw: Any = config.get("validation")
    if not isinstance(raw, Mapping):
        raise ValueError("silver.json requires a validation object")
    sample_month: str = str(raw.get("sample_month", "")).strip()
    duplicate_service: str = str(raw.get("duplicate_service", "")).strip()
    if not sample_month or not duplicate_service:
        raise ValueError("silver.json validation requires sample_month and duplicate_service")
    parse_month(sample_month)
    thresholds_raw: Any = raw.get("thresholds")
    if not isinstance(thresholds_raw, Mapping):
        raise ValueError("silver.json validation requires thresholds")
    thresholds: QualityThresholds = QualityThresholds(
        min_valid_rate=_rate(thresholds_raw.get("min_valid_rate"), "min_valid_rate"),
        max_unknown_zone_rate=_rate(
            thresholds_raw.get("max_unknown_zone_rate"), "max_unknown_zone_rate"
        ),
        max_duplicate_rate=_rate(thresholds_raw.get("max_duplicate_rate"), "max_duplicate_rate"),
    )
    return ValidationSettings(
        sample_month=sample_month,
        duplicate_service=duplicate_service,
        thresholds=thresholds,
    )


def cast_null_drift_rate(source_nulls: int, cast_nulls: int, total_rows: int) -> float:
    """Return the fraction of source non-null values that became null after cast.

    Args:
        source_nulls: Null count before casts.
        cast_nulls: Null count after casts.
        total_rows: Row count of the data frame.

    Returns:
        The drift rate in ``[0, 1]`` (zero when there are no source non-null values).

    Raises:
        ValueError: If any count is negative.
    """
    if source_nulls < 0 or cast_nulls < 0 or total_rows < 0:
        raise ValueError("null and row counts must be non-negative")
    bounded_source: int = min(source_nulls, total_rows)
    source_non_null: int = total_rows - bounded_source
    if source_non_null <= 0:
        return 0.0
    new_nulls: int = max(0, cast_nulls - bounded_source)
    return min(1.0, new_nulls / source_non_null)


def cast_null_drift_ok(
    source_nulls: int, cast_nulls: int, total_rows: int, max_drift: float
) -> bool:
    """Return whether cast-null drift stays within the configured threshold.

    Args:
        source_nulls: Null count before casts.
        cast_nulls: Null count after casts.
        total_rows: Row count of the data frame.
        max_drift: Maximum allowed drift rate in ``[0, 1]``.

    Returns:
        ``True`` when the observed drift is at or below ``max_drift``.
    """
    return cast_null_drift_rate(source_nulls, cast_nulls, total_rows) <= max_drift
