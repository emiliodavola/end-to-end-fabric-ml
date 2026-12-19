"""Pure silver quality gates, threshold configuration and cast-drift checks.

The silver builder and validator notebooks share these deterministic contracts:
configured thresholds from ``conf/silver.json``, the per-month quality gate,
the validation checks over aggregate rows and the cast-null drift floor used by
bronze ingestion.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from fabric_forecast.config import VALID_SERVICES
from fabric_forecast.timegrid import parse_month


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


def _thresholds_from_validation(raw: Mapping[str, Any]) -> QualityThresholds:
    """Build quality thresholds from a validated ``validation`` mapping.

    Args:
        raw: The ``validation`` object from ``conf/silver.json``.

    Returns:
        The configured thresholds.

    Raises:
        ValueError: If thresholds are missing or a rate is invalid.
    """
    thresholds_raw: Any = raw.get("thresholds")
    if not isinstance(thresholds_raw, Mapping):
        raise ValueError("silver.json validation requires thresholds")
    return QualityThresholds(
        min_valid_rate=_rate(thresholds_raw.get("min_valid_rate"), "min_valid_rate"),
        max_unknown_zone_rate=_rate(
            thresholds_raw.get("max_unknown_zone_rate"), "max_unknown_zone_rate"
        ),
        max_duplicate_rate=_rate(thresholds_raw.get("max_duplicate_rate"), "max_duplicate_rate"),
    )


def load_quality_thresholds(config: Mapping[str, Any]) -> QualityThresholds:
    """Read and validate the threshold block from a silver config.

    Args:
        config: Parsed ``conf/silver.json`` mapping.

    Returns:
        The validated quality thresholds.

    Raises:
        ValueError: If the ``validation`` object or thresholds are invalid.
    """
    raw: Any = config.get("validation")
    if not isinstance(raw, Mapping):
        raise ValueError("silver.json requires a validation object")
    return _thresholds_from_validation(raw)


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
    thresholds: QualityThresholds = _thresholds_from_validation(raw)
    return ValidationSettings(
        sample_month=sample_month,
        duplicate_service=duplicate_service,
        thresholds=thresholds,
    )


def normalize_services(raw: Any, *, lower: bool = False) -> list[str]:
    """Normalize a configured service list to the supported channels.

    Args:
        raw: Raw ``services`` value from a dataplatform config.
        lower: Whether to lower-case names before validating them.

    Returns:
        The ordered configured services, or all channels when empty.

    Raises:
        ValueError: If the list names an unknown service.
    """
    source: Any = raw if raw is not None else []
    services: list[str] = []
    for value in source:
        name: str = str(value).strip()
        if lower:
            name = name.lower()
        if not name:
            continue
        services.append(name)
    if not services:
        services = list(VALID_SERVICES)
    known_services: set[str] = set(VALID_SERVICES)
    unknown_services: list[str] = [name for name in services if name not in known_services]
    if unknown_services:
        raise ValueError(f"unknown services: {unknown_services}")
    return services


def cast_null_drift_counts(source_nulls: int, cast_nulls: int, total_rows: int) -> tuple[int, int]:
    """Return the new-null count and source non-null denominator for a cast.

    Args:
        source_nulls: Null count before casts.
        cast_nulls: Null count after casts.
        total_rows: Row count of the data frame.

    Returns:
        ``(new_nulls, source_non_null)`` used in drift diagnostics.

    Raises:
        ValueError: If any count is negative.
    """
    if source_nulls < 0 or cast_nulls < 0 or total_rows < 0:
        raise ValueError("null and row counts must be non-negative")
    bounded_source: int = min(source_nulls, total_rows)
    source_non_null: int = total_rows - bounded_source
    new_nulls: int = max(0, cast_nulls - bounded_source)
    return new_nulls, source_non_null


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
    new_nulls: int
    source_non_null: int
    new_nulls, source_non_null = cast_null_drift_counts(source_nulls, cast_nulls, total_rows)
    if source_non_null <= 0:
        return 0.0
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


def silver_month_quality_violations(
    quality_rows: Sequence[Mapping[str, Any]],
    *,
    min_valid_rate: float,
    max_unknown_zone_rate: float,
) -> list[str]:
    """Build the per-service quality violations for one silver month.

    Args:
        quality_rows: Aggregate rows with ``service``, ``rows``, ``valid_rows``,
            ``pu_zone_unknown_rate`` and ``do_zone_unknown_rate``.
        min_valid_rate: Minimum valid-row rate per service.
        max_unknown_zone_rate: Maximum unknown-zone rate per pickup/dropoff column.

    Returns:
        The ordered violation messages; empty when the month passes.
    """
    violations: list[str] = []
    for quality_row in quality_rows:
        service_name: str = str(quality_row["service"])
        row_count: int = int(quality_row["rows"] or 0)
        valid_rate: float = int(quality_row["valid_rows"] or 0) / row_count if row_count else 0.0
        pu_unknown: float = float(quality_row.get("pu_zone_unknown_rate") or 0.0)
        do_unknown: float = float(quality_row.get("do_zone_unknown_rate") or 0.0)
        if row_count == 0 or valid_rate < min_valid_rate:
            violations.append(f"{service_name} validity {valid_rate:.4f} < {min_valid_rate}")
        if pu_unknown > max_unknown_zone_rate:
            violations.append(
                f"{service_name} pu_zone_unknown_rate {pu_unknown:.4f} > {max_unknown_zone_rate}"
            )
        if do_unknown > max_unknown_zone_rate:
            violations.append(
                f"{service_name} do_zone_unknown_rate {do_unknown:.4f} > {max_unknown_zone_rate}"
            )
    return violations


def assert_silver_month_quality(
    month: str,
    quality_rows: Sequence[Mapping[str, Any]],
    *,
    min_valid_rate: float,
    max_unknown_zone_rate: float,
) -> None:
    """Raise when one silver month violates the configured quality gate.

    Args:
        month: Month key, ``YYYY-MM``.
        quality_rows: Aggregate rows for the month.
        min_valid_rate: Minimum valid-row rate per service.
        max_unknown_zone_rate: Maximum unknown-zone rate per pickup/dropoff column.

    Raises:
        ValueError: If any service violates the configured thresholds.
    """
    violations: list[str] = silver_month_quality_violations(
        quality_rows,
        min_valid_rate=min_valid_rate,
        max_unknown_zone_rate=max_unknown_zone_rate,
    )
    if violations:
        raise ValueError(f"silver quality gate failed for {month}: " + "; ".join(violations))


def validity_gate_ok(validity_rows: Sequence[Mapping[str, Any]], min_valid_rate: float) -> bool:
    """Return whether every service meets the validity threshold.

    Args:
        validity_rows: Aggregate rows with ``rows`` and ``valid_for_count``.
        min_valid_rate: Minimum valid-row rate per service.

    Returns:
        True when rows exist and every service meets the threshold.
    """
    return bool(validity_rows) and all(
        (int(row["rows"] or 0) > 0)
        and (int(row["valid_for_count"] or 0) / int(row["rows"]) >= min_valid_rate)
        for row in validity_rows
    )


def zone_quality_gate_ok(
    zone_rows: Sequence[Mapping[str, Any]], max_unknown_zone_rate: float
) -> bool:
    """Return whether every service meets both unknown-zone thresholds.

    Args:
        zone_rows: Aggregate rows with pickup/dropoff unknown-zone rates.
        max_unknown_zone_rate: Maximum unknown-zone rate.

    Returns:
        True when rows exist and every service meets both thresholds.
    """
    return bool(zone_rows) and all(
        float(row.get("pu_zone_unknown_rate") or 0.0) <= max_unknown_zone_rate
        and float(row.get("do_zone_unknown_rate") or 0.0) <= max_unknown_zone_rate
        for row in zone_rows
    )


def duplicates_gate_ok(duplicate_rate: float, max_duplicate_rate: float) -> bool:
    """Return whether the validation duplicate rate is within threshold.

    Args:
        duplicate_rate: Observed duplicate rate for the sample.
        max_duplicate_rate: Maximum allowed duplicate rate.

    Returns:
        True when the observed rate is at or below the threshold.
    """
    return duplicate_rate <= max_duplicate_rate


def duplicate_rate(rows: int, distinct_rows: int) -> float:
    """Compute the exact-duplicate rate for a validation sample.

    Args:
        rows: Total sample rows.
        distinct_rows: Distinct sample rows.

    Returns:
        The duplicate rate, or zero when the sample is empty.
    """
    return (rows - distinct_rows) / rows if rows else 0.0
