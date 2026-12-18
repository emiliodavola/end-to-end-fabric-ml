"""Pure helpers for the per-month silver build ledger and skip decisions."""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass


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
