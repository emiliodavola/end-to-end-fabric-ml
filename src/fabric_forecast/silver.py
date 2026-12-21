"""Pure contracts for the silver builder, ledger and validation result.

The Build_Silver and Validate_Silver notebooks share these deterministic
pieces: configuration parsing, the canonical column contract, per-service
source mappings, the build ledger and the validation checks/result schema.
Spark expressions live in :mod:`fabric_forecast.silver_spark`.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from fabric_forecast.quality import (
    QualityThresholds,
    ValidationSettings,
    duplicates_gate_ok,
    load_quality_thresholds,
    load_validation_settings,
    normalize_services,
    validity_gate_ok,
    zone_quality_gate_ok,
)
from fabric_forecast.timegrid import YEAR_MONTH_PATTERN, month_range
from fabric_forecast.validation import validate_table_name

CANONICAL_COLUMNS: list[str] = [
    "service",
    "year_month",
    "pickup_ts",
    "dropoff_ts",
    "request_ts",
    "on_scene_ts",
    "pu_zone",
    "do_zone",
    "trip_miles",
    "duration_seconds",
    "fare_amount",
    "tip_amount",
    "total_amount",
    "payment_type",
    "airport_fee",
    "cbd_fee",
    "vendor_id",
    "ratecode_id",
    "trip_type",
    "hvfhs_license_num",
    "sr_flag",
    "valid_for_count",
    "rejection_reasons",
    "_source_url",
    "_etag",
    "_ingested_at",
    "_batch_id",
]
CANONICAL_COLUMN_SET: frozenset[str] = frozenset(CANONICAL_COLUMNS)
D_MAX_SECONDS: int = 2 * 60 * 60
FH_HV_TOTAL_TOLERANCE: float = 1.0
FH_HV_TOTAL_COMPONENTS: tuple[str, ...] = (
    "base_passenger_fare",
    "tolls",
    "bcf",
    "sales_tax",
    "congestion_surcharge",
    "airport_fee",
    "tips",
    "cbd_congestion_fee",
)
LEDGER_COLUMNS: list[str] = [
    "service",
    "year_month",
    "source_fingerprint",
    "row_count",
    "status",
    "updated_at",
]
LEDGER_SCHEMA: str = (
    "service string, year_month string, source_fingerprint string, "
    "row_count long, status string, updated_at string"
)


@dataclass(frozen=True)
class FieldSpec:
    """Source candidates and Spark SQL type for one canonical field.

    Attributes:
        candidates: Source column names in priority order; empty means a typed
            null literal.
        data_type: Spark SQL type used to cast a source column or null literal.
    """

    candidates: tuple[str, ...]
    data_type: str


@dataclass(frozen=True)
class ServiceMapping:
    """Canonical silver mapping for one service source table.

    Attributes:
        pickup: Source pickup timestamp column name.
        dropoff: Source dropoff timestamp column name.
        fields: Canonical field specs keyed by output column name.
        total_components: fhvhv passenger-total components; empty for services
            whose total comes directly from ``fields["total_amount"]``.
    """

    pickup: str
    dropoff: str
    fields: Mapping[str, FieldSpec]
    total_components: tuple[str, ...] = ()


SERVICE_MAPPINGS: dict[str, ServiceMapping] = {
    "yellow": ServiceMapping(
        pickup="tpep_pickup_datetime",
        dropoff="tpep_dropoff_datetime",
        fields={
            "request_ts": FieldSpec((), "timestamp"),
            "on_scene_ts": FieldSpec((), "timestamp"),
            "pu_zone": FieldSpec(("PULocationID",), "int"),
            "do_zone": FieldSpec(("DOLocationID",), "int"),
            "trip_miles": FieldSpec(("trip_distance",), "double"),
            "fare_amount": FieldSpec(("fare_amount",), "double"),
            "tip_amount": FieldSpec(("tip_amount",), "double"),
            "total_amount": FieldSpec(("total_amount",), "double"),
            "payment_type": FieldSpec(("payment_type",), "int"),
            "airport_fee": FieldSpec(("Airport_fee", "airport_fee"), "double"),
            "cbd_fee": FieldSpec(("cbd_congestion_fee",), "double"),
            "vendor_id": FieldSpec(("VendorID",), "int"),
            "ratecode_id": FieldSpec(("RatecodeID",), "int"),
            "trip_type": FieldSpec((), "int"),
            "hvfhs_license_num": FieldSpec((), "string"),
            "sr_flag": FieldSpec((), "int"),
        },
    ),
    "green": ServiceMapping(
        pickup="lpep_pickup_datetime",
        dropoff="lpep_dropoff_datetime",
        fields={
            "request_ts": FieldSpec((), "timestamp"),
            "on_scene_ts": FieldSpec((), "timestamp"),
            "pu_zone": FieldSpec(("PULocationID",), "int"),
            "do_zone": FieldSpec(("DOLocationID",), "int"),
            "trip_miles": FieldSpec(("trip_distance",), "double"),
            "fare_amount": FieldSpec(("fare_amount",), "double"),
            "tip_amount": FieldSpec(("tip_amount",), "double"),
            "total_amount": FieldSpec(("total_amount",), "double"),
            "payment_type": FieldSpec(("payment_type",), "int"),
            "airport_fee": FieldSpec((), "double"),
            "cbd_fee": FieldSpec(("cbd_congestion_fee",), "double"),
            "vendor_id": FieldSpec(("VendorID",), "int"),
            "ratecode_id": FieldSpec(("RatecodeID",), "int"),
            "trip_type": FieldSpec(("trip_type",), "int"),
            "hvfhs_license_num": FieldSpec((), "string"),
            "sr_flag": FieldSpec((), "int"),
        },
    ),
    "fhv": ServiceMapping(
        pickup="pickup_datetime",
        dropoff="dropOff_datetime",
        fields={
            "request_ts": FieldSpec((), "timestamp"),
            "on_scene_ts": FieldSpec((), "timestamp"),
            "pu_zone": FieldSpec(("PUlocationID",), "int"),
            "do_zone": FieldSpec(("DOlocationID",), "int"),
            "trip_miles": FieldSpec((), "double"),
            "fare_amount": FieldSpec((), "double"),
            "tip_amount": FieldSpec((), "double"),
            "total_amount": FieldSpec((), "double"),
            "payment_type": FieldSpec((), "int"),
            "airport_fee": FieldSpec((), "double"),
            "cbd_fee": FieldSpec((), "double"),
            "vendor_id": FieldSpec((), "int"),
            "ratecode_id": FieldSpec((), "int"),
            "trip_type": FieldSpec((), "int"),
            "hvfhs_license_num": FieldSpec((), "string"),
            "sr_flag": FieldSpec(("SR_Flag",), "int"),
        },
    ),
    "fhvhv": ServiceMapping(
        pickup="pickup_datetime",
        dropoff="dropoff_datetime",
        fields={
            "request_ts": FieldSpec(("request_datetime",), "timestamp"),
            "on_scene_ts": FieldSpec(("on_scene_datetime",), "timestamp"),
            "pu_zone": FieldSpec(("PULocationID",), "int"),
            "do_zone": FieldSpec(("DOLocationID",), "int"),
            "trip_miles": FieldSpec(("trip_miles",), "double"),
            "fare_amount": FieldSpec(("base_passenger_fare",), "double"),
            "tip_amount": FieldSpec(("tips",), "double"),
            "total_amount": FieldSpec((), "double"),
            "payment_type": FieldSpec((), "int"),
            "airport_fee": FieldSpec(("airport_fee",), "double"),
            "cbd_fee": FieldSpec(("cbd_congestion_fee",), "double"),
            "vendor_id": FieldSpec((), "int"),
            "ratecode_id": FieldSpec((), "int"),
            "trip_type": FieldSpec((), "int"),
            "hvfhs_license_num": FieldSpec(("hvfhs_license_num",), "string"),
            "sr_flag": FieldSpec((), "int"),
        },
        total_components=FH_HV_TOTAL_COMPONENTS,
    ),
}


def service_mapping(service: str) -> ServiceMapping:
    """Return the canonical source mapping for one service.

    Args:
        service: Service name (yellow, green, fhv, fhvhv).

    Returns:
        The service source mapping.

    Raises:
        ValueError: If the service is not one of the four channels.
    """
    try:
        return SERVICE_MAPPINGS[service]
    except KeyError as exc:
        raise ValueError(f"unknown service: {service}") from exc


@dataclass(frozen=True)
class LedgerEntry:
    """One persisted silver build ledger row.

    Attributes:
        service: Service/channel name.
        year_month: Month key, ``YYYY-MM``.
        source_fingerprint: Fingerprint of the bronze source for the month.
        row_count: Silver rows written for the service-month.
        status: ``done`` or ``failed``.
        updated_at: UTC update timestamp.
    """

    service: str
    year_month: str
    source_fingerprint: str
    row_count: int
    status: str
    updated_at: str


def source_fingerprint(row_count: int, etag: str) -> str:
    """Build a deterministic bronze source fingerprint.

    Args:
        row_count: Bronze row count for the service-month.
        etag: Source ETag stored in bronze rows.

    Returns:
        A fingerprint string that changes when either input changes.

    Raises:
        ValueError: If the row count is negative.
    """
    if row_count < 0:
        raise ValueError("row_count must be non-negative")
    return f"{row_count}:{etag.strip()}"


def can_skip_service(
    service: str,
    year_month: str,
    fingerprint: str,
    silver_row_count: int,
    ledger: Mapping[tuple[str, str], LedgerEntry],
    reset_months: Collection[str],
) -> bool:
    """Return whether one service-month can be skipped safely.

    Args:
        service: Service/channel name.
        year_month: Month key, ``YYYY-MM``.
        fingerprint: Current bronze source fingerprint.
        silver_row_count: Existing rows in the silver target for the key.
        ledger: Ledger entries keyed by ``(service, year_month)``.
        reset_months: Months explicitly forced to rebuild.

    Returns:
        ``True`` only when the ledger says done with the same fingerprint,
        silver rows exist, and the month is not explicitly reset.
    """
    if year_month in reset_months or silver_row_count <= 0:
        return False
    entry: LedgerEntry | None = ledger.get((service, year_month))
    return entry is not None and entry.status == "done" and entry.source_fingerprint == fingerprint


def can_skip_month(
    services: Sequence[str],
    year_month: str,
    fingerprints: Mapping[str, str],
    silver_row_counts: Mapping[str, int],
    ledger: Mapping[tuple[str, str], LedgerEntry],
    reset_months: Collection[str],
) -> bool:
    """Return whether every service-month in a month can be skipped.

    Args:
        services: Services in scope for the run.
        year_month: Month key, ``YYYY-MM``.
        fingerprints: Current fingerprints per service.
        silver_row_counts: Existing silver row counts per service.
        ledger: Ledger entries keyed by ``(service, year_month)``.
        reset_months: Months explicitly forced to rebuild.

    Returns:
        ``True`` only when all services can be skipped safely.
    """
    if not services:
        return False
    return all(
        can_skip_service(
            service,
            year_month,
            fingerprints.get(service, ""),
            silver_row_counts.get(service, 0),
            ledger,
            reset_months,
        )
        for service in services
    )


def ledger_entry_from_mapping(data: Mapping[str, Any]) -> LedgerEntry:
    """Build a ledger entry from a Spark row mapping.

    Args:
        data: Row mapping with ledger columns.

    Returns:
        The normalized ledger entry.
    """
    return LedgerEntry(
        service=str(data.get("service", "")),
        year_month=str(data.get("year_month", "")),
        source_fingerprint=str(data.get("source_fingerprint", "")),
        row_count=int(data.get("row_count", 0) or 0),
        status=str(data.get("status", "")),
        updated_at=str(data.get("updated_at", "")),
    )


def ledger_rows(ledger: Mapping[tuple[str, str], LedgerEntry]) -> list[tuple[object, ...]]:
    """Build the ordered ledger row tuples for one Delta write.

    Args:
        ledger: Ledger entries keyed by ``(service, year_month)``.

    Returns:
        Row tuples in :data:`LEDGER_COLUMNS` order, sorted by key.
    """
    return [
        (
            service,
            month,
            entry.source_fingerprint,
            entry.row_count,
            entry.status,
            entry.updated_at,
        )
        for (service, month), entry in sorted(ledger.items())
    ]


@dataclass(frozen=True)
class SilverBuildSettings:
    """Validated Build_Silver configuration values.

    Attributes:
        services: Normalized services in scope.
        start_month: First month of the ingestion window.
        end_month: Last month of the ingestion window.
        months: Inclusive month list for the window.
        thresholds: Configured quality thresholds.
        target_table: Validated silver target table.
        reset_table: Whether the full target table is dropped before building.
        ledger_table: Validated ledger table name.
        skip_unchanged: Whether unchanged ledger months can be skipped.
        reset_months: Validated reset-month set used by skip decisions.
    """

    services: list[str]
    start_month: str
    end_month: str
    months: list[str]
    thresholds: QualityThresholds
    target_table: str
    reset_table: bool
    ledger_table: str
    skip_unchanged: bool
    reset_months: set[str]


def parse_silver_build_config(
    config: Mapping[str, Any],
    window: Mapping[str, Any],
    *,
    target_table: str,
) -> SilverBuildSettings:
    """Validate the Build_Silver configuration and window.

    Args:
        config: Parsed ``conf/silver.json`` mapping.
        window: Parsed ``window.json`` mapping.
        target_table: Already validated silver target table name.

    Returns:
        The validated build settings.

    Raises:
        ValueError: If services, window, thresholds, ledger or reset months are
            invalid.
    """
    services: list[str] = normalize_services(config.get("services"), lower=True)
    start_month: str = str(window.get("start_month", "")).strip()
    end_month: str = str(window.get("end_month", "")).strip()
    if not start_month or not end_month:
        raise ValueError("window.json requires start_month and end_month")
    thresholds: QualityThresholds = load_quality_thresholds(config)
    validated_target: str = validate_table_name(target_table)
    reset_table: bool = bool(config.get("reset_table", False))
    ledger_raw: object = config.get("ledger", {})
    if not isinstance(ledger_raw, dict):
        raise ValueError("silver.json ledger must be an object")
    ledger_config: dict[str, Any] = dict(ledger_raw)
    ledger_table: str = validate_table_name(str(ledger_config.get("table", "silver_build_ledger")))
    skip_unchanged: bool = bool(ledger_config.get("skip_unchanged", True))
    reset_months_raw: object = config.get("reset_months", [])
    if not isinstance(reset_months_raw, list):
        raise ValueError("silver.json reset_months must be a list")
    reset_months: set[str] = set()
    for reset_value in reset_months_raw:
        reset_month: str = str(reset_value).strip()
        if not YEAR_MONTH_PATTERN.fullmatch(reset_month):
            raise ValueError(f"invalid reset_months value: {reset_value!r}")
        reset_months.add(reset_month)
    months: list[str] = month_range(start_month, end_month)
    return SilverBuildSettings(
        services=services,
        start_month=start_month,
        end_month=end_month,
        months=months,
        thresholds=thresholds,
        target_table=validated_target,
        reset_table=reset_table,
        ledger_table=ledger_table,
        skip_unchanged=skip_unchanged,
        reset_months=reset_months,
    )


@dataclass(frozen=True)
class SilverValidationSettings:
    """Validated Validate_Silver configuration values.

    Attributes:
        target_table: Validated silver table to validate.
        services: Normalized services in scope.
        sample_month: Month used for duplicate/fhvhv total checks.
        duplicate_service: Service used for the duplicate sample.
        thresholds: Configured quality thresholds.
        expected_months: Inclusive expected window months.
    """

    target_table: str
    services: list[str]
    sample_month: str
    duplicate_service: str
    thresholds: QualityThresholds
    expected_months: list[str]


def parse_silver_validation_config(
    config: Mapping[str, Any],
    window: Mapping[str, Any],
) -> SilverValidationSettings:
    """Validate the Validate_Silver configuration and window.

    Args:
        config: Parsed ``conf/silver.json`` mapping.
        window: Parsed ``window.json`` mapping.

    Returns:
        The validated validation settings.

    Raises:
        ValueError: If validation settings, services or window bounds are invalid.
    """
    validation_settings: ValidationSettings = load_validation_settings(config)
    target_table: str = validate_table_name(str(config.get("target_table", "silver_trips")))
    services: list[str] = normalize_services(config.get("services"), lower=True)
    expected_start: str = str(window.get("start_month", "")).strip()
    expected_end: str = str(window.get("end_month", "")).strip()
    if not expected_start or not expected_end:
        raise ValueError("window.json requires start_month and end_month")
    expected_months: list[str] = month_range(expected_start, expected_end)
    return SilverValidationSettings(
        target_table=target_table,
        services=services,
        sample_month=validation_settings.sample_month,
        duplicate_service=validation_settings.duplicate_service,
        thresholds=validation_settings.thresholds,
        expected_months=expected_months,
    )


def build_silver_progress_payload(
    *,
    processed: int,
    skipped: int,
    failed: Sequence[Mapping[str, str]],
    current: str,
    total_months: int,
    updated_at: str,
) -> dict[str, object]:
    """Build the Build_Silver progress snapshot payload.

    Args:
        processed: Number of months built in this run.
        skipped: Number of months skipped in this run.
        failed: Failure records accumulated so far.
        current: Short label of the month being processed.
        total_months: Number of months in the window.
        updated_at: UTC update timestamp.

    Returns:
        The progress JSON payload.
    """
    return {
        "processed": processed,
        "skipped": skipped,
        "failed": len(failed),
        "last_error": failed[-1] if failed else None,
        "current": current,
        "total_months": total_months,
        "updated_at": updated_at,
    }


def build_silver_summary(
    *,
    months: Sequence[str],
    processed: int,
    skipped: int,
    failed: list[dict[str, str]],
    target_table: str,
    config: Mapping[str, Any],
    finished_at: str,
) -> dict[str, object]:
    """Build the Build_Silver run summary payload.

    Args:
        months: Months in the window.
        processed: Number of months built.
        skipped: Number of months skipped.
        failed: Failure records for the run.
        target_table: Silver target table.
        config: Raw silver configuration mapping.
        finished_at: UTC completion timestamp.

    Returns:
        The summary JSON payload.
    """
    return {
        "months": len(months),
        "processed": processed,
        "skipped": skipped,
        "failed": failed,
        "target_table": target_table,
        "config": config,
        "finished_at": finished_at,
    }


def build_validation_checks(
    *,
    schema_ok: bool,
    mismatch_count: int,
    missing_bronze: int,
    missing_silver: int,
    validity_rows: Sequence[Mapping[str, Any]],
    zone_rows: Sequence[Mapping[str, Any]],
    duplicate_rate: float,
    cdf_enabled: bool,
    total_difference: float,
    tolerance: float,
    min_valid_rate: float,
    max_unknown_zone_rate: float,
    max_duplicate_rate: float,
) -> dict[str, bool]:
    """Build the ordered silver validation check results.

    Args:
        schema_ok: Whether the actual schema matches the canonical contract.
        mismatch_count: Service-month row-count mismatches.
        missing_bronze: Expected bronze service-months missing.
        missing_silver: Expected silver service-months missing.
        validity_rows: Per-service validity aggregates.
        zone_rows: Per-service unknown-zone aggregates.
        duplicate_rate: Duplicate rate for the validation sample.
        cdf_enabled: Whether Delta CDF is enabled on the target table.
        total_difference: Absolute fhvhv total difference for the sample.
        tolerance: Allowed fhvhv total difference.
        min_valid_rate: Minimum valid-row rate.
        max_unknown_zone_rate: Maximum unknown-zone rate.
        max_duplicate_rate: Maximum duplicate rate.

    Returns:
        Ordered named boolean check results.
    """
    expected_coverage_ok: bool = missing_bronze == 0 and missing_silver == 0
    row_counts_ok: bool = mismatch_count == 0 and expected_coverage_ok
    return {
        "table_exists": True,
        "schema_ok": schema_ok,
        "row_counts_match": row_counts_ok,
        "expected_coverage_ok": expected_coverage_ok,
        "validity_ok": validity_gate_ok(validity_rows, min_valid_rate),
        "zone_quality_ok": zone_quality_gate_ok(zone_rows, max_unknown_zone_rate),
        "duplicates_ok": duplicates_gate_ok(duplicate_rate, max_duplicate_rate),
        "cdf_enabled": cdf_enabled,
        "fhvhv_total_formula_ok": total_difference <= tolerance,
    }


def validation_status(checks: Mapping[str, bool]) -> str:
    """Return ``passed`` when every validation check is true.

    Args:
        checks: Named boolean check results.

    Returns:
        ``passed`` or ``failed``.
    """
    return "passed" if all(checks.values()) else "failed"


def build_validation_result(
    *,
    target_table: str,
    checked_at: str,
    checks: Mapping[str, bool],
    schema_missing: Sequence[str],
    schema_extra: Sequence[str],
    mismatch_count: int,
    missing_bronze: int,
    missing_silver: int,
    mismatch_rows: list[dict[str, Any]],
    validity_rows: list[dict[str, Any]],
    reason_rows: list[dict[str, Any]],
    zone_rows: list[dict[str, Any]],
    min_valid_rate: float,
    max_unknown_zone_rate: float,
    max_duplicate_rate: float,
    duplicate_service: str,
    sample_month: str,
    duplicate_rows: int,
    distinct_rows: int,
    duplicate_rate: float,
    expected_total: float,
    actual_total: float,
    total_difference: float,
    tolerance: float,
) -> dict[str, Any]:
    """Build the silver validation result JSON mapping.

    Args:
        target_table: Validated silver table name.
        checked_at: UTC validation timestamp.
        checks: Named boolean check results.
        schema_missing: Expected columns missing from the table.
        schema_extra: Unexpected columns present in the table.
        mismatch_count: Service-month row-count mismatches.
        missing_bronze: Expected bronze service-months missing.
        missing_silver: Expected silver service-months missing.
        mismatch_rows: Sample of mismatching service-months.
        validity_rows: Per-service validity aggregates.
        reason_rows: Rejection reason distribution rows.
        zone_rows: Per-service unknown-zone aggregates.
        min_valid_rate: Minimum valid-row rate.
        max_unknown_zone_rate: Maximum unknown-zone rate.
        max_duplicate_rate: Maximum duplicate rate.
        duplicate_service: Service used for the duplicate sample.
        sample_month: Month used for duplicate/fhvhv checks.
        duplicate_rows: Rows in the duplicate sample.
        distinct_rows: Distinct rows in the duplicate sample.
        duplicate_rate: Duplicate rate for the sample.
        expected_total: Expected fhvhv total for the sample.
        actual_total: Actual silver fhvhv total for the sample.
        total_difference: Absolute difference between totals.
        tolerance: Allowed total difference.

    Returns:
        The validation result mapping with the stable output schema.
    """
    return {
        "status": validation_status(checks),
        "target_table": target_table,
        "checked_at": checked_at,
        "checks": dict(checks),
        "schema": {"missing": list(schema_missing), "extra": list(schema_extra)},
        "row_counts": {
            "mismatch_count": mismatch_count,
            "expected_bronze_missing": missing_bronze,
            "expected_silver_missing": missing_silver,
            "sample": mismatch_rows,
        },
        "validity": validity_rows,
        "rejections": reason_rows,
        "zone_quality": zone_rows,
        "thresholds": {
            "min_valid_rate": min_valid_rate,
            "max_unknown_zone_rate": max_unknown_zone_rate,
            "max_duplicate_rate": max_duplicate_rate,
        },
        "duplicates": {
            "service": duplicate_service,
            "year_month": sample_month,
            "rows": duplicate_rows,
            "distinct_rows": distinct_rows,
            "duplicate_rate": duplicate_rate,
        },
        "fhvhv_total": {
            "year_month": sample_month,
            "expected_total": expected_total,
            "actual_total": actual_total,
            "difference": total_difference,
            "tolerance": tolerance,
        },
    }
