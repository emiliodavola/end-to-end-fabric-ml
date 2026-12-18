"""Pure row builders for the bronze ingestion audit log.

The dataplatform notebook mirrors this contract because it cannot import the
repository's shared library. The module keeps success/failure log shapes and
run-level merge keys testable offline.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from typing import Any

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
