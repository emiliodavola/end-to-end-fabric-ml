"""Pure contracts for the bronze ingestion audit log and manifest coverage.

The Ingest_Bronze notebook keeps only Fabric parameters and top-level calls.
This module owns the deterministic pieces: ingestion settings validation, the
manifest completeness/status gate, the log row shapes and the JSON payloads for
progress and the run summary.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from fabric_forecast.quality import normalize_services
from fabric_forecast.timegrid import month_range
from fabric_forecast.validation import (
    validate_manifest_url,
    validate_service,
    validate_year_month,
)

LOG_COLUMNS: tuple[str, ...] = (
    "service",
    "year_month",
    "url",
    "size_bytes",
    "etag",
    "last_modified",
    "row_count",
    "ingested_at",
    "batch_id",
    "status",
    "reason",
)
LOG_SCHEMA: str = (
    "service string, year_month string, url string, size_bytes long, "
    "etag string, last_modified string, row_count long, ingested_at string, "
    "batch_id string, status string, reason string"
)
REQUIRED_MANIFEST_COLUMNS: frozenset[str] = frozenset({"service", "year_month", "status"})
REQUIRED_MANIFEST_VALUE_COLUMNS: frozenset[str] = frozenset({"service", "year_month", "url"})


@dataclass(frozen=True)
class IngestSettings:
    """Validated bronze ingestion configuration values.

    Attributes:
        services: Configured service names, or all four channels by default.
        keep_landing: Whether downloaded landing files are kept after ingestion.
        max_cast_null_drift: Maximum allowed cast-null drift rate in ``[0, 1]``.
    """

    services: tuple[str, ...]
    keep_landing: bool
    max_cast_null_drift: float


@dataclass(frozen=True)
class ManifestSelection:
    """Manifest coverage result and the filtered present rows.

    Attributes:
        manifest: Present rows restricted to the configured services and window,
            sorted by service and month.
        missing_pairs: Expected ``(service, year_month)`` pairs absent from the
            manifest.
        not_present: Expected pairs whose manifest status is not ``present``.
    """

    manifest: Any
    missing_pairs: list[tuple[str, str]]
    not_present: list[tuple[str, str, str]]


def parse_ingest_config(config: Mapping[str, Any]) -> IngestSettings:
    """Validate the bronze ingestion configuration.

    Args:
        config: Parsed ``conf/ingest.json`` mapping.

    Returns:
        The validated ingestion settings.

    Raises:
        ValueError: If the quality drift threshold or service list is invalid.
    """
    quality_raw: object = config.get("quality", {})
    if not isinstance(quality_raw, dict):
        raise ValueError("ingest.json quality must be an object")
    quality_settings: dict[str, object] = dict(quality_raw)
    if "max_cast_null_drift" not in quality_settings:
        raise ValueError("ingest.json quality requires max_cast_null_drift")
    max_cast_null_drift: float = float(str(quality_settings["max_cast_null_drift"]))
    if not 0.0 <= max_cast_null_drift <= 1.0:
        raise ValueError("max_cast_null_drift must be between 0 and 1")

    services: list[str] = normalize_services(config.get("services", []), lower=False)
    return IngestSettings(
        services=tuple(services),
        keep_landing=bool(config.get("keep_landing", False)),
        max_cast_null_drift=max_cast_null_drift,
    )


def validate_manifest_entry(service: str, year_month: str, url: str) -> tuple[str, str, str]:
    """Validate one manifest row before any SQL, path or network operation.

    Args:
        service: Manifest service/channel value.
        year_month: Manifest month key.
        url: Manifest source URL.

    Returns:
        The validated ``(service, year_month, url)`` tuple.

    Raises:
        ValueError: If the service, month or URL is invalid.
    """
    validated_service: str = validate_service(service)
    validated_year_month: str = validate_year_month(year_month)
    validated_url: str = validate_manifest_url(url)
    return validated_service, validated_year_month, validated_url


def load_manifest(path: str) -> Any:
    """Read and validate the ingestion manifest CSV.

    Args:
        path: Lakehouse path of ``manifest.csv``.

    Returns:
        The manifest as a pandas DataFrame with string columns.

    Raises:
        ValueError: If required value columns are missing or any row has an
            invalid service, month or URL.
    """
    import pandas as pd

    manifest: Any = pd.read_csv(path, dtype=str).fillna("")
    missing_columns: set[str] = set(REQUIRED_MANIFEST_VALUE_COLUMNS) - set(manifest.columns)
    if missing_columns:
        raise ValueError(f"manifest is missing columns: {sorted(missing_columns)}")
    for index, row in enumerate(manifest.itertuples(index=False), start=1):
        try:
            validate_manifest_entry(
                service=str(row.service),
                year_month=str(row.year_month),
                url=str(row.url),
            )
        except ValueError as exc:
            raise ValueError(f"manifest row {index}: {exc}") from exc
    return manifest


def select_manifest(
    manifest: Any,
    window: Mapping[str, Any],
    services: Sequence[str],
) -> ManifestSelection:
    """Compute manifest coverage and filter the present rows.

    Args:
        manifest: Manifest DataFrame with ``service``, ``year_month`` and
            ``status`` columns.
        window: Parsed ``window.json`` mapping with ``start_month`` and
            ``end_month``.
        services: Services expected in the window.

    Returns:
        The coverage issues and the filtered, sorted present rows.

    Raises:
        ValueError: If required columns or window bounds are missing, or a month
            is malformed/reversed.
    """
    missing_columns: set[str] = set(REQUIRED_MANIFEST_COLUMNS) - set(manifest.columns)
    if missing_columns:
        raise ValueError(f"manifest is missing columns: {sorted(missing_columns)}")
    manifest_start: str = str(window.get("start_month", "")).strip()
    manifest_end: str = str(window.get("end_month", "")).strip()
    if not manifest_start or not manifest_end:
        raise ValueError("window.json requires start_month and end_month")
    expected_pairs: set[tuple[str, str]] = {
        (service, month)
        for service in services
        for month in month_range(manifest_start, manifest_end)
    }
    manifest_pairs: dict[tuple[str, str], str] = {
        (str(row.service), str(row.year_month)): str(row.status)
        for row in manifest.itertuples(index=False)
        if str(row.service) in services
    }
    missing_pairs: list[tuple[str, str]] = sorted(
        pair for pair in expected_pairs if pair not in manifest_pairs
    )
    not_present: list[tuple[str, str, str]] = sorted(
        (service, month, status)
        for (service, month), status in manifest_pairs.items()
        if (service, month) in expected_pairs and status != "present"
    )
    selected: Any = manifest[manifest["status"] == "present"]
    if services:
        selected = selected[selected["service"].isin(services)]
    selected = selected[
        (selected["year_month"] >= manifest_start) & (selected["year_month"] <= manifest_end)
    ]
    selected = selected.sort_values(["service", "year_month"]).reset_index(drop=True)
    return ManifestSelection(
        manifest=selected,
        missing_pairs=missing_pairs,
        not_present=not_present,
    )


def success_log_row(
    *,
    service: str,
    year_month: str,
    url: str,
    size_bytes: int,
    etag: str,
    last_modified: str,
    row_count: int,
    ingested_at: str,
    batch_id: str,
) -> tuple[object, ...]:
    """Build the audit row for a successfully ingested service-month.

    Args:
        service: Service/channel name.
        year_month: Month key, ``YYYY-MM``.
        url: Source file URL.
        size_bytes: Downloaded file size in bytes.
        etag: Source ETag.
        last_modified: Source Last-Modified header.
        row_count: Number of rows written to bronze.
        ingested_at: UTC ingestion timestamp.
        batch_id: Unique ingestion batch identifier.

    Returns:
        The row tuple matching :data:`LOG_SCHEMA`.
    """
    return (
        service,
        year_month,
        url,
        size_bytes,
        etag,
        last_modified,
        row_count,
        ingested_at,
        batch_id,
        "present",
        "",
    )


def failure_log_row(
    *,
    service: str,
    year_month: str,
    url: str,
    size_bytes: int,
    etag: str,
    last_modified: str,
    ingested_at: str,
    batch_id: str,
    reason: str,
) -> tuple[object, ...]:
    """Build the audit row for a failed ingestion attempt.

    Args:
        service: Service/channel name.
        year_month: Month key, ``YYYY-MM``.
        url: Source file URL.
        size_bytes: Bytes downloaded before failure, or zero.
        etag: Source ETag if observed.
        last_modified: Source Last-Modified header if observed.
        ingested_at: UTC failure timestamp.
        batch_id: Unique ingestion batch identifier.
        reason: Failure reason text.

    Returns:
        The row tuple matching :data:`LOG_SCHEMA`.
    """
    return (
        service,
        year_month,
        url,
        max(0, size_bytes),
        etag,
        last_modified,
        0,
        ingested_at,
        batch_id,
        "failed",
        reason,
    )


def keys_replaced_by(rows: Iterable[Sequence[object]]) -> set[tuple[str, str]]:
    """Return the ``(service, year_month)`` keys replaced by a batched write.

    Args:
        rows: New log row sequences in :data:`LOG_COLUMNS` order.

    Returns:
        The set of service-month keys whose old rows must be dropped.
    """
    return {(str(row[0]), str(row[1])) for row in rows}


def row_as_dict(row: Sequence[object]) -> dict[str, Any]:
    """Map one log row tuple to column names for assertions/debugging.

    Args:
        row: Row sequence in :data:`LOG_COLUMNS` order.

    Returns:
        A mapping of column name to value.

    Raises:
        ValueError: If the row length does not match :data:`LOG_COLUMNS`.
    """
    if len(row) != len(LOG_COLUMNS):
        raise ValueError(f"expected {len(LOG_COLUMNS)} log columns, got {len(row)}")
    return dict(zip(LOG_COLUMNS, row, strict=True))


def build_progress_payload(
    *,
    processed: int,
    skipped: int,
    failed: Sequence[Mapping[str, str]],
    current: str,
    per_service: Mapping[str, int],
    updated_at: str,
) -> dict[str, object]:
    """Build the bronze ingestion progress snapshot payload.

    Args:
        processed: Number of service-months ingested in this run.
        skipped: Number of service-months skipped in this run.
        failed: Failure records accumulated so far.
        current: Short label of the file being processed.
        per_service: Processed count per service.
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
        "per_service": per_service,
        "updated_at": updated_at,
    }


def build_ingest_summary(
    *,
    manifest_rows: int,
    processed: int,
    skipped: int,
    failed: list[dict[str, str]],
    per_service: Mapping[str, int],
    config: Mapping[str, Any],
    finished_at: str,
) -> dict[str, object]:
    """Build the bronze ingestion bulk summary payload.

    Args:
        manifest_rows: Number of selected manifest rows.
        processed: Number of service-months ingested.
        skipped: Number of service-months skipped.
        failed: Failure records for the run.
        per_service: Processed count per service.
        config: Raw ingestion configuration mapping.
        finished_at: UTC completion timestamp.

    Returns:
        The summary JSON payload.
    """
    return {
        "manifest_rows": manifest_rows,
        "processed": processed,
        "skipped": skipped,
        "failed": failed,
        "per_service": per_service,
        "config": config,
        "finished_at": finished_at,
    }
