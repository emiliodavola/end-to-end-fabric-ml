"""Tests for the replay pre-split slot labels and finality glue."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest
from replay_split import (
    chunk_path,
    finalized_local_hours,
    month_bounds,
    previous_month,
    slice_bounds,
    slot_from_label,
    slot_label,
    slot_to_aware,
)


def test_slot_label_floors_to_the_quarter_hour_without_colons() -> None:
    """The label is path-safe and floors the timestamp to the slot start."""
    assert slot_label(datetime(2026, 8, 1, 0, 7)) == "2026-08-01T0000"
    assert slot_label(datetime(2026, 8, 1, 0, 16)) == "2026-08-01T0015"
    assert slot_label(datetime(2026, 8, 1, 23, 59)) == "2026-08-01T2345"


def test_slot_label_respects_the_configured_width() -> None:
    """A five-minute width floors to the matching boundary."""
    assert slot_label(datetime(2026, 8, 1, 10, 7), slice_minutes=5) == "2026-08-01T1005"


def test_slot_label_rejects_invalid_inputs() -> None:
    """An aware timestamp or a non-positive width is a contract error."""
    with pytest.raises(ValueError):
        slot_label(datetime(2026, 8, 1, 0, 7, tzinfo=UTC))
    with pytest.raises(ValueError):
        slot_label(datetime(2026, 8, 1, 0, 7), slice_minutes=0)


def test_slot_label_round_trips() -> None:
    """A label parses back to the naive local slot start."""
    assert slot_from_label("2026-08-01T0015") == datetime(2026, 8, 1, 0, 15)
    with pytest.raises(ValueError):
        slot_from_label("2026-08-01 00:15")


def test_slice_bounds_are_half_open() -> None:
    """The slot covers 15 minutes and excludes the next slot."""
    start: Any
    end: Any
    start, end = slice_bounds("2026-08-01T0015")
    assert start == datetime(2026, 8, 1, 0, 15)
    assert end == datetime(2026, 8, 1, 0, 30)


def test_chunk_path_is_partitioned_by_slot_label() -> None:
    """Each service has one folder per slot label."""
    assert (
        chunk_path("yellow", "2026-08-01T0015")
        == "Files/_replay/yellow/slice_label=2026-08-01T0015"
    )
    with pytest.raises(ValueError):
        chunk_path("", "2026-08-01T0015")
    with pytest.raises(ValueError):
        chunk_path("yellow", "not-a-label")


def test_slot_to_aware_uses_new_york() -> None:
    """The slot is attached to America/New_York, not UTC."""
    value: datetime = slot_to_aware("2026-08-01T0015")
    offset: Any = value.utcoffset()
    assert offset is not None
    assert offset.total_seconds() == -4 * 3600


def test_finalized_local_hours_lag_by_three_hours() -> None:
    """A 10:00 slot finalizes the 07:00 local hour (D25)."""
    assert finalized_local_hours(None, "2026-08-01T1000") == [datetime(2026, 8, 1, 7, 0)]


def test_finalized_local_hours_advance_once_per_hour() -> None:
    """Consecutive quarter-hour slots write the hour once, at the :00 slot."""
    assert finalized_local_hours("2026-08-01T0945", "2026-08-01T1000") == [
        datetime(2026, 8, 1, 7, 0)
    ]
    assert finalized_local_hours("2026-08-01T1000", "2026-08-01T1015") == []


def test_finalized_local_hours_fill_an_accelerated_gap() -> None:
    """An accelerated jump writes every skipped hour."""
    assert finalized_local_hours("2026-08-01T0800", "2026-08-01T1000") == [
        datetime(2026, 8, 1, 6, 0),
        datetime(2026, 8, 1, 7, 0),
    ]


def test_finalized_local_hours_can_skip_the_previous_month() -> None:
    """The first August slot finalizes a July hour; the bound drops it."""
    assert finalized_local_hours(None, "2026-08-01T0000") == [datetime(2026, 7, 31, 21, 0)]
    assert (
        finalized_local_hours(
            None,
            "2026-08-01T0000",
            not_before=datetime(2026, 8, 1, 0, 0),
        )
        == []
    )


def test_finalized_local_hours_reject_backwards_labels() -> None:
    """A slot before the previous one is invalid."""
    with pytest.raises(ValueError):
        finalized_local_hours("2026-08-01T1000", "2026-08-01T0945")


def test_previous_month_rolls_the_year() -> None:
    """The month before January is December of the previous year."""
    assert previous_month("2026-01") == "2025-12"
    assert previous_month("2026-08") == "2026-07"
    with pytest.raises(ValueError):
        previous_month("2026-13")
    with pytest.raises(ValueError):
        previous_month("2026-8")


def test_month_bounds_are_half_open_and_roll_december() -> None:
    """The month range is [first day, next month first day)."""
    assert month_bounds("2026-01") == (datetime(2026, 1, 1), datetime(2026, 2, 1))
    assert month_bounds("2026-12") == (datetime(2026, 12, 1), datetime(2027, 1, 1))
    with pytest.raises(ValueError):
        month_bounds("2026-00")
