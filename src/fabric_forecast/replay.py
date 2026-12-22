"""Replay planner and ledger helpers for the 15-minute August replay.

The replay advances a persisted simulated slot (``slot_k = replay_start + k * 15 min``)
and never uses the wall clock as the data time. This module owns the shared pure
slot, lease and ledger logic used by the replay notebooks and the compatibility
scripts; the Fabric notebook persists rows with an upsert on ``(slice_id, service)``
and asks these helpers which slice to process next.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Any
from zoneinfo import ZoneInfo

from fabric_forecast.validation import VALID_SERVICES

DEFAULT_SLICE_MINUTES: int = 15
DEFAULT_RETRY_CAP: int = 3
DEFAULT_LEASE_MINUTES: int = 15
REPLAY_TIMEZONE: str = "America/New_York"

__all__: list[str] = [
    "DEFAULT_LEASE_MINUTES",
    "DEFAULT_RETRY_CAP",
    "DEFAULT_SLICE_MINUTES",
    "REPLAY_TIMEZONE",
    "LedgerRow",
    "ReplayPlan",
    "ReplayStatus",
    "apply_row",
    "as_utc",
    "assert_dst_free_window",
    "batch_limit",
    "crosses_dst_transition",
    "initial_ledger",
    "ledger_payload",
    "mark_done",
    "mark_failed",
    "mark_missing",
    "mark_running",
    "merge_ledger",
    "next_actionable",
    "quarantine",
    "quarantined_keys",
    "renew_lease",
    "requeue",
    "service_list",
    "stuck_window",
    "summarize",
    "window_complete",
]


def as_utc(value: datetime) -> datetime:
    """Normalize a timestamp to UTC.

    Args:
        value: Naive or aware timestamp.

    Returns:
        The UTC-aware timestamp.
    """
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def crosses_dst_transition(
    start: datetime,
    end: datetime,
    timezone: str = REPLAY_TIMEZONE,
) -> bool:
    """Return whether a window crosses a DST offset transition.

    Args:
        start: Window start (timezone-aware).
        end: Window end (timezone-aware).
        timezone: IANA timezone for local offset checks.

    Returns:
        ``True`` when the local UTC offset changes inside the window.
    """
    zone: ZoneInfo = ZoneInfo(timezone)
    start_utc: datetime = start.astimezone(UTC)
    end_utc: datetime = end.astimezone(UTC)
    probe: datetime = start_utc
    previous_offset: timedelta | None = probe.astimezone(zone).utcoffset()
    while probe < end_utc:
        probe = probe + timedelta(hours=1)
        offset: timedelta | None = probe.astimezone(zone).utcoffset()
        if offset != previous_offset:
            return True
        previous_offset = offset
    return False


def assert_dst_free_window(
    start: datetime,
    end: datetime,
    *,
    timezone: str = REPLAY_TIMEZONE,
) -> None:
    """Fail fast when a replay window crosses a US DST transition.

    Args:
        start: Replay window start (timezone-aware).
        end: Replay window end (timezone-aware).
        timezone: IANA timezone for local offset checks.

    Raises:
        ValueError: If the local UTC offset changes inside the window.
    """
    if crosses_dst_transition(start, end, timezone):
        raise ValueError(
            "replay window crosses a DST transition; split the window into DST-free ranges"
        )


def service_list(raw: str) -> list[str]:
    """Parse a services parameter, defaulting to the four channels.

    Args:
        raw: Comma-separated service names; empty for the default set.

    Returns:
        The validated service names.

    Raises:
        ValueError: If a name is unknown.
    """
    names: list[str] = [part.strip() for part in raw.split(",") if part.strip()]
    selected: list[str] = names or list(VALID_SERVICES)
    unknown: list[str] = [name for name in selected if name not in VALID_SERVICES]
    if unknown:
        raise ValueError(f"unknown services: {unknown}")
    return selected


class ReplayStatus(StrEnum):
    """Lifecycle states of one ``(slice_id, service)`` ledger row."""

    PENDING = "pending"
    RUNNING = "running"
    DONE = "done"
    FAILED = "failed"
    MISSING = "missing"
    QUARANTINED = "quarantined"


@dataclass(frozen=True)
class ReplayPlan:
    """The simulated replay window.

    Attributes:
        replay_start: First simulated slot start.
        replay_end: Last simulated slot start, inclusive.
        services: Channel names in scope.
        slice_minutes: Slot width in minutes.
    """

    replay_start: datetime
    replay_end: datetime
    services: tuple[str, ...]
    slice_minutes: int = DEFAULT_SLICE_MINUTES

    def __post_init__(self) -> None:
        """Validate the window and the slot width."""
        if self.replay_start.tzinfo is None or self.replay_end.tzinfo is None:
            raise ValueError("replay_start and replay_end must be timezone-aware")
        if self.replay_end < self.replay_start:
            raise ValueError("replay_end must not be before replay_start")
        if crosses_dst_transition(self.replay_start, self.replay_end):
            raise ValueError(
                "replay window crosses a DST transition; split the window into DST-free ranges"
            )
        if not self.services:
            raise ValueError("services must not be empty")
        if self.slice_minutes <= 0:
            raise ValueError("slice_minutes must be positive")
        span_minutes: int = int((self.replay_end - self.replay_start).total_seconds() // 60)
        if span_minutes % self.slice_minutes:
            raise ValueError("the replay window must be a multiple of slice_minutes")

    def slot_count(self) -> int:
        """Return the number of slots in the window.

        Returns:
            The inclusive slot count.
        """
        span_minutes: int = int((self.replay_end - self.replay_start).total_seconds() // 60)
        return span_minutes // self.slice_minutes + 1

    def slot_at(self, index: int) -> datetime:
        """Return the simulated slot start at ``index``.

        Args:
            index: Zero-based slot index.

        Returns:
            The slot start.

        Raises:
            ValueError: If the index is outside the window.
        """
        if index < 0 or index >= self.slot_count():
            raise ValueError("slot index outside the replay window")
        return self.replay_start + timedelta(minutes=index * self.slice_minutes)

    def ledger_keys(self) -> list[tuple[datetime, str]]:
        """Return the ``(slice_id, service)`` keys in processing order.

        Returns:
            Every service of a slot, then the next slot.
        """
        return [
            (self.slot_at(index), service)
            for index in range(self.slot_count())
            for service in self.services
        ]


@dataclass(frozen=True)
class LedgerRow:
    """One ``gold_replay_ledger`` row.

    Attributes:
        slice_id: Simulated slot start (``slot_k``).
        service: Channel name.
        slice_start: Simulated slot start; the schema keeps both D20 columns.
        status: Lifecycle state.
        attempts: Started attempts so far.
        started_at: Last start timestamp.
        ended_at: Last end timestamp.
        run_id: Last run identifier.
    """

    slice_id: datetime
    service: str
    slice_start: datetime
    status: ReplayStatus = ReplayStatus.PENDING
    attempts: int = 0
    started_at: datetime | None = None
    ended_at: datetime | None = None
    run_id: str | None = None

    def __post_init__(self) -> None:
        """Validate that the duplicated slot columns agree."""
        if self.slice_id != self.slice_start:
            raise ValueError("slice_id and slice_start must be the same simulated slot")

    @property
    def key(self) -> tuple[datetime, str]:
        """Return the ledger key ``(slice_id, service)``.

        Returns:
            The composite key.
        """
        return (self.slice_id, self.service)


def ledger_payload(row: LedgerRow) -> dict[str, Any]:
    """Build one persisted ledger row.

    Args:
        row: Ledger row.

    Returns:
        The payload with normalized timestamps.
    """
    return {
        "slice_id": as_utc(row.slice_id),
        "service": row.service,
        "slice_start": as_utc(row.slice_start),
        "status": row.status.value,
        "attempts": row.attempts,
        "started_at": None if row.started_at is None else as_utc(row.started_at),
        "ended_at": None if row.ended_at is None else as_utc(row.ended_at),
        "run_id": row.run_id,
    }


def batch_limit(mode: str, service_count: int, max_slices: int = 0) -> int:
    """Return how many ledger rows one run may process.

    ``slot`` processes one simulated slot (one row per service); ``accelerated``
    runs until the window is complete, optionally capped by ``max_slices``.

    Args:
        mode: ``slot`` or ``accelerated``.
        service_count: Number of services in the plan.
        max_slices: Optional accelerated cap; ``0`` means no cap.

    Returns:
        The batch size.

    Raises:
        ValueError: If the mode is unknown or the service count is not positive.
    """
    if mode not in ("slot", "accelerated"):
        raise ValueError("mode must be 'slot' or 'accelerated'")
    if service_count < 1:
        raise ValueError("service_count must be positive")
    if mode == "slot":
        return service_count
    return max_slices if max_slices > 0 else 10**9


def initial_ledger(plan: ReplayPlan) -> list[LedgerRow]:
    """Build the pending rows for a plan.

    Args:
        plan: Replay window.

    Returns:
        One pending row per ``(slice_id, service)`` key, in processing order.
    """
    return [
        LedgerRow(slice_id=slot, service=service, slice_start=slot)
        for slot in (plan.slot_at(index) for index in range(plan.slot_count()))
        for service in plan.services
    ]


def merge_ledger(plan: ReplayPlan, existing: Iterable[LedgerRow]) -> list[LedgerRow]:
    """Overlay persisted rows on the plan keys.

    Args:
        plan: Replay window.
        existing: Persisted ledger rows in any order; unknown keys are ignored.

    Returns:
        One row per plan key: the persisted row when present, otherwise pending.
    """
    by_key: dict[tuple[datetime, str], LedgerRow] = {row.key: row for row in existing}
    rows: list[LedgerRow] = []
    for slot, service in plan.ledger_keys():
        rows.append(
            by_key.get(
                (slot, service),
                LedgerRow(slice_id=slot, service=service, slice_start=slot),
            )
        )
    return rows


def next_actionable(
    rows: Iterable[LedgerRow],
    *,
    now: datetime,
    lease_minutes: int = DEFAULT_LEASE_MINUTES,
    retry_cap: int = DEFAULT_RETRY_CAP,
) -> LedgerRow | None:
    """Return the next row to process, in ledger order.

    A row is actionable when it is pending, missing, failed below the retry cap,
    or running with an expired lease. Done and quarantined rows are skipped, and a
    failed row at the cap is skipped so it never blocks the queue forever. A live
    running row blocks the window so slices are never processed out of order.

    Args:
        rows: Ledger rows, in processing order.
        now: Current timestamp, used only for lease expiry.
        lease_minutes: Lease lifetime in minutes.
        retry_cap: Attempts after which a failed row is skipped.

    Returns:
        The row to process, ``None`` when the window is complete, or ``None``
        while a live run holds the next slot.

    Raises:
        ValueError: If ``now`` is naive or ``retry_cap`` is below one.
    """
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    if retry_cap < 1:
        raise ValueError("retry_cap must be at least 1")
    for row in rows:
        if row.status in (ReplayStatus.DONE, ReplayStatus.QUARANTINED):
            continue
        if row.status is ReplayStatus.FAILED and row.attempts >= retry_cap:
            continue
        if row.status is ReplayStatus.RUNNING:
            if row.started_at is None or now >= row.started_at + timedelta(minutes=lease_minutes):
                return row
            return None
        return row
    return None


def mark_running(row: LedgerRow, *, run_id: str, now: datetime) -> LedgerRow:
    """Return a copy moved to running, counting the attempt.

    Args:
        row: Current ledger row.
        run_id: Unique run identifier.
        now: Start timestamp.

    Returns:
        The updated row.
    """
    return replace(
        row,
        status=ReplayStatus.RUNNING,
        attempts=row.attempts + 1,
        started_at=now,
        ended_at=None,
        run_id=run_id,
    )


def mark_done(row: LedgerRow, *, now: datetime) -> LedgerRow:
    """Return a copy marked done.

    Args:
        row: Current ledger row.
        now: End timestamp.

    Returns:
        The updated row.
    """
    return replace(row, status=ReplayStatus.DONE, ended_at=now)


def mark_failed(row: LedgerRow, *, now: datetime) -> LedgerRow:
    """Return a copy marked failed.

    Args:
        row: Current ledger row.
        now: End timestamp.

    Returns:
        The updated row.
    """
    return replace(row, status=ReplayStatus.FAILED, ended_at=now)


def mark_missing(row: LedgerRow) -> LedgerRow:
    """Return a copy marked missing.

    Args:
        row: Current ledger row.

    Returns:
        The updated row.
    """
    return replace(row, status=ReplayStatus.MISSING)


def quarantine(row: LedgerRow) -> LedgerRow:
    """Return a copy quarantined after the retry cap.

    Args:
        row: Current ledger row.

    Returns:
        The updated row.
    """
    return replace(row, status=ReplayStatus.QUARANTINED)


def renew_lease(row: LedgerRow, *, run_id: str, now: datetime) -> LedgerRow:
    """Return a running row with its lease timestamp extended by its owner.

    Renewal refreshes ``started_at`` so ``next_actionable`` and the ledger claim
    guard treat the lease as live for another lease window. Only the run that
    owns a running row can renew it, so a reclaimed row is never extended by its
    previous owner.

    Args:
        row: Current ledger row.
        run_id: Run that must own the row.
        now: Renewal timestamp.

    Returns:
        The row with ``started_at`` set to ``now``.

    Raises:
        ValueError: If ``now`` is naive, the row is not running, or another run
            owns it.
    """
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    if row.status is not ReplayStatus.RUNNING:
        raise ValueError(f"only running rows can renew a lease; got {row.status.value}")
    if row.run_id != run_id:
        raise ValueError(f"row is owned by {row.run_id!r}, not {run_id!r}")
    return replace(row, started_at=now)


def requeue(row: LedgerRow) -> LedgerRow:
    """Return a quarantined row reset to pending for a new attempt budget.

    Only quarantined rows can be reset; pending, running, failed, missing and
    done rows are rejected so an operator recovery never rewinds active work.

    Args:
        row: Current ledger row.

    Returns:
        A pending copy with zero attempts and cleared timestamps and run id.

    Raises:
        ValueError: If the row is not quarantined.
    """
    if row.status is not ReplayStatus.QUARANTINED:
        raise ValueError(f"only quarantined rows can be requeued; got {row.status.value}")
    return replace(
        row,
        status=ReplayStatus.PENDING,
        attempts=0,
        started_at=None,
        ended_at=None,
        run_id=None,
    )


def apply_row(rows: Iterable[LedgerRow], updated: LedgerRow) -> list[LedgerRow]:
    """Return the ledger with the row of the same key replaced.

    Args:
        rows: Ledger rows, in processing order.
        updated: Replacement row.

    Returns:
        The ledger with the replacement in place.
    """
    return [updated if row.key == updated.key else row for row in rows]


def summarize(rows: Iterable[LedgerRow]) -> dict[str, int]:
    """Count rows per status value.

    Args:
        rows: Ledger rows.

    Returns:
        A mapping of status value to row count, including zero counts.
    """
    counts: dict[str, int] = {status.value: 0 for status in ReplayStatus}
    for row in rows:
        counts[row.status.value] += 1
    return counts


def quarantined_keys(rows: Iterable[LedgerRow]) -> list[dict[str, str]]:
    """Return the ledger keys of quarantined rows, in ledger order.

    Args:
        rows: Ledger rows.

    Returns:
        Each quarantined key as ``{"slice_id": ISO-8601 UTC, "service": name}``.
    """
    return [
        {"slice_id": as_utc(row.slice_id).isoformat(), "service": row.service}
        for row in rows
        if row.status is ReplayStatus.QUARANTINED
    ]


def stuck_window(rows: Iterable[LedgerRow]) -> dict[str, Any]:
    """Describe quarantined rows that keep the replay window incomplete.

    Args:
        rows: Ledger rows.

    Returns:
        A mapping with ``stuck``, ``quarantined``, ``quarantined_keys`` and
        ``services`` in ledger order.
    """
    quarantined: list[LedgerRow] = [row for row in rows if row.status is ReplayStatus.QUARANTINED]
    return {
        "stuck": bool(quarantined),
        "quarantined": len(quarantined),
        "quarantined_keys": quarantined_keys(quarantined),
        "services": list(dict.fromkeys(row.service for row in quarantined)),
    }


def window_complete(rows: Iterable[LedgerRow]) -> bool:
    """Return whether every row is done.

    A quarantined row keeps the window incomplete so the run never reports full
    success while a slice is missing.

    Args:
        rows: Ledger rows.

    Returns:
        ``True`` only when every row is done.
    """
    return all(row.status is ReplayStatus.DONE for row in rows)
