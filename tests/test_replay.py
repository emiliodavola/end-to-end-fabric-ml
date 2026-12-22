"""Tests for the replay slot planner and ledger helpers."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
import replay

from fabric_forecast import replay as shared_replay

UTC: Any = UTC
START: datetime = datetime(2026, 8, 1, 0, 0, tzinfo=UTC)


def _plan(
    start: datetime = START,
    end: datetime | None = None,
    services: tuple[str, ...] = ("yellow", "green"),
    slice_minutes: int = 15,
) -> replay.ReplayPlan:
    """Build a small replay plan, overriding fields when needed.

    Args:
        start: Value passed as ``start``.
        end: Value passed as ``end``.
        services: Value passed as ``services``.
        slice_minutes: Value passed as ``slice_minutes``.

    Returns:
        Result of ``_plan``.
    """
    return replay.ReplayPlan(
        replay_start=start,
        replay_end=end if end is not None else start + timedelta(minutes=30),
        services=services,
        slice_minutes=slice_minutes,
    )


def test_plan_rejects_naive_and_invalid_windows() -> None:
    """A plan needs aware timestamps, a positive window and whole slots."""
    with pytest.raises(ValueError):
        replay.ReplayPlan(
            replay_start=datetime(2026, 8, 1),
            replay_end=START,
            services=("yellow",),
        )
    with pytest.raises(ValueError):
        _plan(end=START - timedelta(minutes=15))
    with pytest.raises(ValueError):
        _plan(services=())
    with pytest.raises(ValueError):
        _plan(slice_minutes=0)
    with pytest.raises(ValueError):
        _plan(end=START + timedelta(minutes=10))


def test_slot_count_and_slot_at() -> None:
    """The window is inclusive of both ends and rejects out-of-range indexes."""
    plan: replay.ReplayPlan = _plan()
    assert plan.slot_count() == 3
    assert plan.slot_at(0) == START
    assert plan.slot_at(2) == START + timedelta(minutes=30)
    with pytest.raises(ValueError):
        plan.slot_at(3)
    with pytest.raises(ValueError):
        plan.slot_at(-1)


def test_keys_are_slot_major() -> None:
    """All services of a slot are processed before the next slot."""
    plan: replay.ReplayPlan = _plan()
    assert plan.ledger_keys() == [
        (START, "yellow"),
        (START, "green"),
        (START + timedelta(minutes=15), "yellow"),
        (START + timedelta(minutes=15), "green"),
        (START + timedelta(minutes=30), "yellow"),
        (START + timedelta(minutes=30), "green"),
    ]


def test_renew_lease_keeps_an_active_slice_from_being_reclaimed() -> None:
    """A renewed lease stays live after the original claim window expires."""
    rows: Any = replay.initial_ledger(_plan())
    running: Any = replay.mark_running(rows[0], run_id="run-1", now=START)
    rows = replay.apply_row(rows, running)
    assert replay.next_actionable(rows, now=START + timedelta(minutes=16)) == running
    renewed: Any = shared_replay.renew_lease(
        running, run_id="run-1", now=START + timedelta(minutes=10)
    )
    assert renewed.started_at == START + timedelta(minutes=10)
    assert renewed.status is replay.ReplayStatus.RUNNING
    assert renewed.attempts == 1
    assert renewed.ended_at is None
    assert renewed.run_id == "run-1"
    assert renewed.key == running.key
    rows = replay.apply_row(rows, renewed)
    assert replay.next_actionable(rows, now=START + timedelta(minutes=16)) is None
    assert replay.next_actionable(rows, now=START + timedelta(minutes=26)) == renewed


def test_renew_lease_rejects_other_owners_non_running_rows_and_naive_clock() -> None:
    """Only the run owning a running row can renew its lease with an aware clock."""
    rows: Any = replay.initial_ledger(_plan())
    running: Any = replay.mark_running(rows[0], run_id="run-1", now=START)
    renewed_at: Any = START + timedelta(minutes=5)
    with pytest.raises(ValueError):
        shared_replay.renew_lease(running, run_id="run-2", now=renewed_at)
    done: Any = replay.mark_done(running, now=renewed_at)
    with pytest.raises(ValueError):
        shared_replay.renew_lease(done, run_id="run-1", now=renewed_at)
    with pytest.raises(ValueError):
        shared_replay.renew_lease(running, run_id="run-1", now=renewed_at.replace(tzinfo=None))


def test_initial_ledger_is_pending_and_ordered() -> None:
    """Fresh rows are pending, keep the plan order and have zero attempts."""
    plan: replay.ReplayPlan = _plan()
    rows: Any = replay.initial_ledger(plan)
    assert [row.key for row in rows] == plan.ledger_keys()
    assert all(row.status is replay.ReplayStatus.PENDING for row in rows)
    assert all(row.attempts == 0 for row in rows)
    assert all(row.slice_id == row.slice_start for row in rows)


def test_merge_ledger_preserves_persisted_state() -> None:
    """Persisted rows win; unknown keys are dropped and order is preserved."""
    plan: replay.ReplayPlan = _plan()
    rows: Any = replay.initial_ledger(plan)
    done: Any = replay.mark_done(rows[0], now=START)
    ghost: Any = replay.LedgerRow(slice_id=START, service="ghost", slice_start=START)
    merged: Any = replay.merge_ledger(plan, [done, ghost])
    assert merged[0] == done
    assert merged[1].status is replay.ReplayStatus.PENDING
    assert [row.key for row in merged] == plan.ledger_keys()


def test_next_actionable_processes_in_order() -> None:
    """A done row is skipped and the next pending row is returned."""
    rows: Any = replay.initial_ledger(_plan())
    rows = replay.apply_row(rows, replay.mark_done(rows[0], now=START))
    assert replay.next_actionable(rows, now=START) == rows[1]


def test_next_actionable_blocks_on_a_live_lease_and_retries_a_stale_one() -> None:
    """A live running row blocks the window; an expired lease is retried."""
    rows: Any = replay.initial_ledger(_plan())
    running: Any = replay.mark_running(rows[0], run_id="run-1", now=START)
    rows = replay.apply_row(rows, running)
    assert replay.next_actionable(rows, now=START + timedelta(minutes=10)) is None
    assert replay.next_actionable(rows, now=START + timedelta(minutes=16)) == running


def test_failed_below_the_cap_is_retried_and_at_the_cap_is_skipped() -> None:
    """A failure under the cap is retried; a capped failure never blocks."""
    rows: Any = replay.initial_ledger(_plan())
    failed: Any = replay.mark_failed(
        replay.mark_running(rows[0], run_id="run-1", now=START), now=START
    )
    rows = replay.apply_row(rows, failed)
    assert replay.next_actionable(rows, now=START, retry_cap=3) == failed
    capped: Any = replace(failed, attempts=3)
    rows = replay.apply_row(rows, capped)
    assert replay.next_actionable(rows, now=START, retry_cap=3) == rows[1]
    all_capped: Any = [replace(row, status=replay.ReplayStatus.FAILED, attempts=3) for row in rows]
    assert replay.next_actionable(all_capped, now=START, retry_cap=3) is None


def test_mark_running_counts_the_attempt_and_mark_done_closes_it() -> None:
    """Starting counts an attempt; finishing records the end timestamp."""
    rows: Any = replay.initial_ledger(_plan())
    running: Any = replay.mark_running(rows[0], run_id="run-1", now=START)
    assert running.status is replay.ReplayStatus.RUNNING
    assert running.attempts == 1
    assert running.started_at == START
    assert running.ended_at is None
    assert running.run_id == "run-1"
    done: Any = replay.mark_done(running, now=START + timedelta(minutes=1))
    assert done.status is replay.ReplayStatus.DONE
    assert done.ended_at == START + timedelta(minutes=1)


def test_quarantined_rows_are_terminal_and_counted() -> None:
    """A quarantined row is skipped and summarized."""
    rows: Any = replay.initial_ledger(_plan())
    rows = replay.apply_row(rows, replay.quarantine(rows[0]))
    assert replay.next_actionable(rows, now=START) == rows[1]
    counts: Any = replay.summarize(rows)
    assert counts[replay.ReplayStatus.QUARANTINED.value] == 1
    assert counts[replay.ReplayStatus.PENDING.value] == len(rows) - 1


def test_window_is_complete_only_when_every_row_is_done() -> None:
    """A quarantined or pending row keeps the window incomplete."""
    rows: Any = replay.initial_ledger(_plan())
    assert not replay.window_complete(rows)
    terminal: Any = [replay.mark_done(row, now=START) for row in rows]
    assert replay.window_complete(terminal)
    mixed: list[Any] = [replay.quarantine(rows[0]), *rows[1:]]
    assert not replay.window_complete(mixed)


def test_dst_transition_windows_are_rejected_and_august_is_allowed() -> None:
    """Spring-forward and fall-back windows fail fast with a clear error."""
    spring_start: datetime = datetime(2026, 3, 8, 0, 0, tzinfo=UTC)
    fall_start: datetime = datetime(2026, 11, 1, 0, 0, tzinfo=UTC)
    with pytest.raises(ValueError):
        _plan(start=spring_start, end=spring_start + timedelta(hours=12))
    with pytest.raises(ValueError):
        _plan(start=fall_start, end=fall_start + timedelta(hours=12))
    august: replay.ReplayPlan = _plan(
        start=datetime(2026, 8, 1, 0, 0, tzinfo=UTC),
        end=datetime(2026, 8, 2, 0, 0, tzinfo=UTC),
    )
    assert august.slot_count() > 1
    assert replay.DEFAULT_LEASE_MINUTES == 15


def test_apply_row_replaces_in_place() -> None:
    """Updating a row keeps the ledger order unchanged."""
    rows: Any = replay.initial_ledger(_plan())
    updated: Any = replay.mark_done(rows[3], now=START)
    applied: Any = replay.apply_row(rows, updated)
    assert applied[3] == updated
    assert [row.key for row in applied] == [row.key for row in rows]


def test_retried_tick_resolves_to_the_same_slot() -> None:
    """Slot math is deterministic, so a retry re-processes the same value."""
    first: Any = _plan().slot_at(2)
    second: Any = _plan().slot_at(2)
    assert first == second == START + timedelta(minutes=30)


def test_batch_limit_matches_the_replay_mode() -> None:
    """A slot run processes one slot; accelerated runs the rest with an optional cap."""
    assert replay.batch_limit("slot", 4) == 4
    assert replay.batch_limit("slot", 1, 99) == 1
    assert replay.batch_limit("accelerated", 4, 0) == 10**9
    assert replay.batch_limit("accelerated", 4, 108) == 108
    with pytest.raises(ValueError):
        replay.batch_limit("other", 4)
    with pytest.raises(ValueError):
        replay.batch_limit("slot", 0)


def test_requeue_resets_a_quarantined_row_and_makes_it_actionable() -> None:
    """A quarantined row is reset to pending with a fresh attempt budget."""
    rows: Any = replay.initial_ledger(_plan())
    running: Any = replay.mark_running(rows[0], run_id="run-1", now=START)
    failed: Any = replace(
        replay.mark_failed(running, now=START + timedelta(minutes=1)),
        attempts=3,
    )
    quarantined: Any = replay.quarantine(failed)
    requeued: Any = shared_replay.requeue(quarantined)
    assert requeued.status is replay.ReplayStatus.PENDING
    assert requeued.attempts == 0
    assert requeued.started_at is None
    assert requeued.ended_at is None
    assert requeued.run_id is None
    assert requeued.key == quarantined.key
    rows = replay.apply_row(rows, requeued)
    assert replay.next_actionable(rows, now=START) == requeued


def test_requeue_rejects_rows_that_are_not_quarantined() -> None:
    """The reset helper only touches quarantined rows."""
    rows: Any = replay.initial_ledger(_plan())
    with pytest.raises(ValueError) as pending_error:
        shared_replay.requeue(rows[0])
    assert "quarantined" in str(pending_error.value)
    done: Any = replay.mark_done(rows[0], now=START)
    with pytest.raises(ValueError):
        shared_replay.requeue(done)


def test_stuck_window_reports_quarantined_keys_in_ledger_order() -> None:
    """A stuck window exposes the quarantined keys and affected services."""
    rows: Any = replay.initial_ledger(_plan())
    assert shared_replay.stuck_window(rows) == {
        "stuck": False,
        "quarantined": 0,
        "quarantined_keys": [],
        "services": [],
    }
    rows = replay.apply_row(rows, replay.quarantine(rows[1]))
    rows = replay.apply_row(rows, replay.quarantine(rows[0]))
    stuck: Any = shared_replay.stuck_window(rows)
    assert stuck["stuck"] is True
    assert stuck["quarantined"] == 2
    assert stuck["services"] == ["yellow", "green"]
    assert stuck["quarantined_keys"] == [
        {"slice_id": START.isoformat(), "service": "yellow"},
        {"slice_id": START.isoformat(), "service": "green"},
    ]
