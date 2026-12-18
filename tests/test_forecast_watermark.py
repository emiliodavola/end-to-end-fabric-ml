"""Tests for the watermark and lease logic."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from fabric_forecast.horizon import ForecastOrigin
from fabric_forecast.watermark import (
    Lease,
    Watermark,
    build_watermark,
    can_start,
    claim_allowed,
    lag_minutes,
    new_lease,
    next_origin,
    owns_watermark,
    resolve_clock,
    watermark_decision,
)

UTC: Any = UTC


def test_origin_is_derived_from_the_last_finalized_hour() -> None:
    """H = f + (D_max + 1)."""
    last: datetime = datetime(2026, 8, 1, 9, tzinfo=UTC)
    origin: ForecastOrigin = next_origin(last)
    assert origin.issuance_hour == datetime(2026, 8, 1, 12, tzinfo=UTC)
    assert origin.last_finalized == last


def test_origin_carries_the_configured_horizon() -> None:
    """The origin keeps the product horizon for the downstream job."""
    last: datetime = datetime(2026, 8, 1, 9, tzinfo=UTC)
    origin: ForecastOrigin = next_origin(last, product_horizon=672)
    assert origin.product_horizon == 672


def test_lag_is_zero_when_current_and_positive_when_behind() -> None:
    """The lag measures the wall clock against the derived origin."""
    origin: ForecastOrigin = next_origin(datetime(2026, 8, 1, 9, tzinfo=UTC))
    assert lag_minutes(origin, datetime(2026, 8, 1, 12, tzinfo=UTC)) == 0
    assert lag_minutes(origin, datetime(2026, 8, 1, 13, 30, tzinfo=UTC)) == 90


def test_lease_blocks_until_it_expires() -> None:
    """An active lease prevents a second run; an expired one does not."""
    now: datetime = datetime(2026, 8, 1, 12, tzinfo=UTC)
    lease: Lease = new_lease("run-1", now, minutes=30)
    assert not can_start(now + timedelta(minutes=10), lease)
    assert can_start(now + timedelta(minutes=31), lease)
    assert can_start(now, None)


def test_watermark_carries_the_lease_and_status() -> None:
    """The persisted row exposes origin, data_through and lease fields."""
    origin: ForecastOrigin = next_origin(datetime(2026, 8, 1, 9, tzinfo=UTC))
    now: datetime = datetime(2026, 8, 1, 12, tzinfo=UTC)
    lease: Lease = new_lease("run-1", now)
    watermark: Watermark = build_watermark(
        origin,
        issued_at=now,
        now=now,
        status="issued",
        run_id="run-1",
        lease=lease,
    )
    assert watermark.origin == origin.issuance_hour
    assert watermark.data_through == origin.last_finalized
    assert watermark.lag_minutes == 0
    assert watermark.lease_owner == "run-1"
    assert watermark.lease_until == lease.until


def test_naive_last_finalized_is_rejected() -> None:
    """A watermark cannot be built from a naive timestamp."""
    with pytest.raises(ValueError):
        next_origin(datetime(2026, 8, 1, 9))


def test_watermark_decision_skips_issued_and_active_leases() -> None:
    """Issued origins and live leases skip; a stale lease retries."""
    now: datetime = datetime(2026, 8, 1, 12, tzinfo=UTC)
    origin: ForecastOrigin = next_origin(datetime(2026, 8, 1, 9, tzinfo=UTC))
    issued: Watermark = build_watermark(
        origin, issued_at=now, now=now, status="issued", run_id="run-1"
    )
    assert watermark_decision(issued, now) == "skip"
    running: Watermark = build_watermark(
        origin,
        issued_at=now,
        now=now,
        status="running",
        run_id="run-1",
        lease=new_lease("run-1", now),
    )
    assert watermark_decision(running, now) == "skip"
    stale: Watermark = build_watermark(
        origin,
        issued_at=now,
        now=now,
        status="failed",
        run_id="run-1",
        lease=new_lease("run-1", now - timedelta(hours=3)),
    )
    assert watermark_decision(stale, now) == "run"
    failed_active: Watermark = build_watermark(
        origin,
        issued_at=now,
        now=now,
        status="failed",
        run_id="run-1",
        lease=new_lease("run-1", now),
    )
    assert watermark_decision(failed_active, now) == "run"
    assert watermark_decision(None, now) == "run"


def test_replay_clock_wins_while_replay_is_active() -> None:
    """S9: lag and leasing use the simulated slot during a replay."""
    wall: datetime = datetime(2026, 12, 9, tzinfo=UTC)
    simulated: datetime = datetime(2026, 8, 1, 3, 0, tzinfo=UTC)
    now: Any
    source: Any
    now, source = resolve_clock(wall, "replay", simulated)
    assert source == "replay"
    assert now == simulated


def test_replay_clock_attaches_utc_to_a_naive_slot() -> None:
    """Spark returns naive timestamps; the replay clock is UTC."""
    wall: datetime = datetime(2026, 12, 9, tzinfo=UTC)
    now: Any
    source: Any
    now, source = resolve_clock(wall, "replay", datetime(2026, 8, 1, 3, 0))
    assert source == "replay"
    assert now == datetime(2026, 8, 1, 3, 0, tzinfo=UTC)


def test_wall_clock_is_used_outside_the_replay() -> None:
    """An idle or missing replay clock never overrides the wall clock."""
    wall: datetime = datetime(2026, 12, 9, tzinfo=UTC)
    assert resolve_clock(wall, None, None) == (wall, "wall")
    assert resolve_clock(wall, "idle", datetime(2026, 8, 1)) == (wall, "wall")
    assert resolve_clock(wall, "replay", None) == (wall, "wall")


def test_resolve_clock_rejects_a_naive_wall_clock() -> None:
    """The wall clock must be aware."""
    with pytest.raises(ValueError):
        resolve_clock(datetime(2026, 12, 9), None, None)


def test_watermark_records_wall_clock_and_clock_source() -> None:
    """The watermark separates effective issuance from wall-clock production time."""
    origin: ForecastOrigin = next_origin(datetime(2026, 8, 1, 9, tzinfo=UTC))
    replay_now: datetime = datetime(2026, 8, 1, 12, tzinfo=UTC)
    wall_now: datetime = datetime(2026, 12, 9, 10, 0, tzinfo=UTC)
    watermark: Watermark = build_watermark(
        origin,
        issued_at=replay_now,
        now=replay_now,
        status="issued",
        run_id="run-1",
        clock_source="replay",
        issued_wall_at=wall_now,
    )
    assert watermark.clock_source == "replay"
    assert watermark.issued_at == replay_now
    assert watermark.issued_wall_at == wall_now
    default: Watermark = build_watermark(
        origin, issued_at=wall_now, now=wall_now, status="issued", run_id="run-2"
    )
    assert default.clock_source == "wall"
    assert default.issued_wall_at == wall_now


def test_claim_predicates_simulate_two_concurrent_runs() -> None:
    """Only one run can claim an active lease; an expired lease can be reclaimed."""
    origin: ForecastOrigin = next_origin(datetime(2026, 8, 1, 9, tzinfo=UTC))
    now: datetime = datetime(2026, 8, 1, 12, tzinfo=UTC)
    running: Watermark = build_watermark(
        origin,
        issued_at=now,
        now=now,
        status="running",
        run_id="run-a",
        lease=new_lease("run-a", now, minutes=30),
    )
    assert claim_allowed(None, run_id="run-a", now=now) is True
    assert claim_allowed(running, run_id="run-b", now=now) is False
    assert claim_allowed(running, run_id="run-a", now=now) is True
    assert claim_allowed(running, run_id="run-b", now=now + timedelta(minutes=31)) is True
    issued: Watermark = build_watermark(
        origin, issued_at=now, now=now, status="issued", run_id="run-a"
    )
    assert claim_allowed(issued, run_id="run-b", now=now) is False
    assert owns_watermark(issued, "run-a") is True
    assert owns_watermark(issued, "run-b") is False
    assert owns_watermark(None, "run-a") is False
