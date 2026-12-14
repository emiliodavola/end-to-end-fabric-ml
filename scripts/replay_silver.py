"""Silver slice write contract for the August replay (D20).

A replay slot writes trip-grain rows: the affected pickup range of the service is
deleted and the canonical rows are appended, so processing the same slot twice
leaves the same rows. The canonicalization itself mirrors ``Build_Silver`` in the
replay notebook; the tests here pin the idempotency key and the counting rule.
"""

from __future__ import annotations

from replay_split import DEFAULT_SLICE_MINUTES, slice_bounds

D_MAX_SECONDS: int = 2 * 60 * 60


def is_valid_for_count(duration_seconds: float | None) -> bool:
    """Return whether a trip duration counts toward demand (D3/D25).

    Args:
        duration_seconds: Trip duration in seconds, or ``None`` when a timestamp
            is missing.

    Returns:
        ``True`` only when ``0 < duration <= D_max``.
    """
    if duration_seconds is None:
        return False
    return 0.0 < float(duration_seconds) <= D_MAX_SECONDS


def silver_delete_sql(
    table: str,
    service: str,
    label: str,
    *,
    slice_minutes: int = DEFAULT_SLICE_MINUTES,
) -> str:
    """Return the DELETE that clears one slot's trip range before the insert.

    Args:
        table: Target Delta table.
        service: Channel name.
        label: Slot label.
        slice_minutes: Slot width in minutes.

    Returns:
        The SQL text with half-open ``pickup_ts`` bounds.

    Raises:
        ValueError: If the service is empty or the label is invalid.
    """
    name: str = str(service).strip()
    if not name:
        raise ValueError("service must not be empty")
    start, end = slice_bounds(label, slice_minutes=slice_minutes)
    start_sql: str = start.strftime("%Y-%m-%d %H:%M:%S")
    end_sql: str = end.strftime("%Y-%m-%d %H:%M:%S")
    return (
        f"DELETE FROM {table} WHERE service = '{name}' "
        f"AND pickup_ts >= TIMESTAMP '{start_sql}' "
        f"AND pickup_ts < TIMESTAMP '{end_sql}'"
    )
