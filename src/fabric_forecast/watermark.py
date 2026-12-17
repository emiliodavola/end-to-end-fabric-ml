"""Watermark and lease logic for the hourly job.

The origin is derived from the last finalized hour, not from the wall clock:
``H = f + (D_max + 1)``. When the replay lags, the forecast lags instead of
blocking or predicting from stale assumptions. The lease prevents overlapping
runs; the scheduler is not assumed to serialize executions.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, timezone

from fabric_forecast.horizon import DEFAULT_PRODUCT_HORIZON, ForecastOrigin

UTC: timezone = UTC
DEFAULT_LEASE_MINUTES: int = 120


@dataclass(frozen=True)
class Lease:
    """A run lease.

    Attributes:
        owner: Unique run identifier.
        until: Expiry timestamp in UTC.
    """

    owner: str
    until: datetime

    def is_active(self, now: datetime) -> bool:
        """Return whether the lease is still held at ``now``.

        Args:
            now: Current UTC timestamp.

        Returns:
            ``True`` when the lease has not expired.
        """
        return self.until > now


@dataclass(frozen=True)
class Watermark:
    """The persisted ``forecast_watermark`` row.

    Attributes:
        origin: Issuance hour ``H`` in UTC.
        data_through: Last finalized hour ``f`` in UTC.
        issued_at: Issuance timestamp in UTC.
        status: ``issued``, ``skipped`` or ``failed``.
        lag_minutes: Minutes between the effective clock and ``H``.
        run_id: Job run identifier.
        lease_owner: Lease holder, if any.
        lease_until: Lease expiry, if any.
        clock_source: Clock used for issuance, ``replay`` or ``wall``.
        issued_wall_at: Wall-clock production timestamp in UTC.
    """

    origin: datetime
    data_through: datetime
    issued_at: datetime
    status: str
    lag_minutes: int
    run_id: str
    lease_owner: str | None = None
    lease_until: datetime | None = None
    clock_source: str = "wall"
    issued_wall_at: datetime | None = None


def next_origin(
    last_finalized: datetime,
    d_max_hours: int = 2,
    product_horizon: int = DEFAULT_PRODUCT_HORIZON,
) -> ForecastOrigin:
    """Derive the issuance origin from the last finalized hour.

    Args:
        last_finalized: Last finalized hour ``f`` in UTC.
        d_max_hours: Maximum trip duration.
        product_horizon: Hourly product length.

    Returns:
        The forecast origin with ``H = f + (D_max + 1)``.

    Raises:
        ValueError: If ``last_finalized`` is naive or not on the hour.
    """
    value: datetime = last_finalized
    if value.tzinfo is None or value.utcoffset() != timedelta(0):
        raise ValueError("last_finalized must be a timezone-aware UTC datetime")
    if value.minute or value.second or value.microsecond:
        raise ValueError("last_finalized must be truncated to the hour")
    issuance: datetime = value + timedelta(hours=d_max_hours + 1)
    return ForecastOrigin(
        issuance_hour=issuance,
        d_max_hours=d_max_hours,
        product_horizon=product_horizon,
    )


def lag_minutes(origin: ForecastOrigin, now: datetime) -> int:
    """Return how far the wall clock is ahead of the derived origin.

    Args:
        origin: Forecast origin.
        now: Current UTC timestamp.

    Returns:
        ``0`` when the data is current; a positive value when the replay lags.
    """
    on_time: datetime = origin.issuance_hour
    return max(0, int((now - on_time).total_seconds() // 60))


def resolve_clock(
    wall_now: datetime,
    mode: str | None,
    simulated_now: datetime | None,
) -> tuple[datetime, str]:
    """Resolve the clock used for lag, lease and issuance.

    During the replay the simulated slot is the clock (D20/S9), so a
    time-shifted replay does not report months of lag against the wall clock.

    Args:
        wall_now: Current UTC wall clock.
        mode: Persisted replay mode; ``replay`` activates the simulated clock.
        simulated_now: Last processed simulated slot, naive or aware.

    Returns:
        ``(now, source)`` where source is ``replay`` or ``wall``.

    Raises:
        ValueError: If ``wall_now`` is naive.
    """
    if wall_now.tzinfo is None:
        raise ValueError("wall_now must be timezone-aware")
    if mode == "replay" and simulated_now is not None:
        value: datetime = simulated_now
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        return value.astimezone(UTC), "replay"
    return wall_now.astimezone(UTC), "wall"


def can_start(now: datetime, lease: Lease | None) -> bool:
    """Return whether a run may start under the current lease.

    Args:
        now: Current UTC timestamp.
        lease: Current lease, if any.

    Returns:
        ``True`` when no unexpired lease is held.
    """
    return lease is None or not lease.is_active(now)


def watermark_decision(
    existing: Watermark | None,
    now: datetime,
) -> str:
    """Decide whether the hourly job should run, skip or retry.

    Args:
        existing: Current watermark row for the origin, if any.
        now: Current UTC timestamp.

    Returns:
        ``skip`` when the origin was already issued or a running lease is held;
        ``run`` otherwise. A ``failed`` row is always retryable, even if its old
        lease has not expired.
    """
    if existing is None:
        return "run"
    if existing.status == "issued":
        return "skip"
    if (
        existing.status == "running"
        and existing.lease_owner
        and existing.lease_until is not None
        and existing.lease_until > now
    ):
        return "skip"
    return "run"


def claim_allowed(
    existing: Watermark | None,
    *,
    run_id: str,
    now: datetime,
) -> bool:
    """Return whether a run may atomically claim the origin watermark row.

    An issued origin is never claimed again. A running origin owned by another
    run is blocked while its lease is active; an expired lease, a failed row or
    a row owned by the same run can be claimed.

    Args:
        existing: Current watermark row for the origin, if any.
        run_id: Claiming run identifier.
        now: Current UTC timestamp of the claiming run.

    Returns:
        ``True`` when the claim is allowed.
    """
    if existing is None:
        return True
    if existing.status == "issued":
        return False
    return not (
        existing.status == "running"
        and existing.lease_owner
        and existing.lease_owner != run_id
        and existing.lease_until is not None
        and existing.lease_until > now
    )


def owns_watermark(existing: Watermark | None, run_id: str) -> bool:
    """Return whether a watermark row is owned by ``run_id``.

    Args:
        existing: Current watermark row, if any.
        run_id: Claiming run identifier.

    Returns:
        ``True`` when the row's ``run_id`` matches.
    """
    return existing is not None and existing.run_id == run_id


def new_lease(run_id: str, now: datetime, minutes: int = DEFAULT_LEASE_MINUTES) -> Lease:
    """Create a lease for a run.

    Args:
        run_id: Unique run identifier.
        now: Current UTC timestamp.
        minutes: Lease duration in minutes.

    Returns:
        The lease.
    """
    return Lease(owner=run_id, until=now + timedelta(minutes=minutes))


def build_watermark(
    origin: ForecastOrigin,
    *,
    issued_at: datetime,
    now: datetime,
    status: str,
    run_id: str,
    lease: Lease | None = None,
    clock_source: str = "wall",
    issued_wall_at: datetime | None = None,
) -> Watermark:
    """Build a persisted watermark row.

    Args:
        origin: Forecast origin.
        issued_at: Issuance timestamp on the effective (possibly replay) clock.
        now: Effective UTC timestamp used for lag and lease decisions.
        status: Run status.
        run_id: Unique run identifier.
        lease: Lease held by the run.
        clock_source: ``replay`` or ``wall``.
        issued_wall_at: Wall-clock production time; defaults to ``issued_at``
            for backwards compatibility.

    Returns:
        The watermark row.
    """
    return Watermark(
        origin=origin.issuance_hour,
        data_through=origin.last_finalized,
        issued_at=issued_at,
        status=status,
        lag_minutes=lag_minutes(origin, now),
        run_id=run_id,
        lease_owner=lease.owner if lease is not None else None,
        lease_until=lease.until if lease is not None else None,
        clock_source=clock_source,
        issued_wall_at=issued_wall_at if issued_wall_at is not None else issued_at,
    )
