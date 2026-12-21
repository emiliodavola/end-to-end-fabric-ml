"""Tests for the replay gold slice write contract (D20/D25)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from replay_gold import (
    GOLD_HOURLY_COLUMNS,
    finalized_hour,
    finalized_hours_between,
    gold_hour_row,
    gold_rows,
    hourly_merge_sql,
    hours_from_watermark,
    hours_to_write,
)


def slot(hour: int, minute: int = 0) -> datetime:
    """Build a 2026-08-01 UTC replay slot.

    Args:
        hour: Slot hour.
        minute: Slot minute.

    Returns:
        The timezone-aware slot start.
    """
    return datetime(2026, 8, 1, hour, minute, tzinfo=UTC)


def test_finalized_hour_matches_d25() -> None:
    """Hour h is final at h + 1 h + D_max, so the slot lags by three hours."""
    assert finalized_hour(slot(10, 0)) == datetime(2026, 8, 1, 7, 0, tzinfo=UTC)
    assert finalized_hour(slot(10, 15)) == datetime(2026, 8, 1, 7, 0, tzinfo=UTC)
    assert finalized_hour(slot(10, 59)) == datetime(2026, 8, 1, 7, 0, tzinfo=UTC)
    assert finalized_hour(slot(11, 0)) == datetime(2026, 8, 1, 8, 0, tzinfo=UTC)


def test_finalized_hour_respects_the_configured_d_max() -> None:
    """With D_max = 0 the count of h is final one hour later."""
    assert finalized_hour(slot(10, 0), d_max_hours=0) == datetime(2026, 8, 1, 9, 0, tzinfo=UTC)


def test_finalized_hour_rejects_invalid_inputs() -> None:
    """A naive slot or a negative D_max is a contract error."""
    with pytest.raises(ValueError):
        finalized_hour(datetime(2026, 8, 1, 10, 0))
    with pytest.raises(ValueError):
        finalized_hour(slot(10, 0), d_max_hours=-1)


def test_hours_to_write_advances_one_hour_per_hour_boundary() -> None:
    """A 15-minute tick writes the next hour once, at the :00 slot."""
    assert hours_to_write(slot(9, 45), slot(10, 0)) == [datetime(2026, 8, 1, 7, 0, tzinfo=UTC)]
    assert hours_to_write(slot(10, 0), slot(10, 15)) == []


def test_hours_to_write_returns_the_first_hour_on_the_first_tick() -> None:
    """Without a previous slot only the current finalized hour is written."""
    assert hours_to_write(None, slot(10, 0)) == [datetime(2026, 8, 1, 7, 0, tzinfo=UTC)]


def test_hours_to_write_fills_an_accelerated_gap() -> None:
    """An accelerated pass writes every hour skipped between two slots."""
    assert hours_to_write(slot(8, 0), slot(10, 0)) == [
        datetime(2026, 8, 1, 6, 0, tzinfo=UTC),
        datetime(2026, 8, 1, 7, 0, tzinfo=UTC),
    ]


def test_hours_to_write_never_returns_a_future_hour() -> None:
    """No slot can finalize its own hour or any hour after it."""
    current: datetime = slot(10, 0)
    previous: datetime = slot(9, 45)
    for _ in range(16):
        for hour in hours_to_write(previous, current):
            assert hour < current.replace(minute=0, second=0, microsecond=0)
        previous, current = current, current + timedelta(minutes=15)


def test_hours_to_write_rejects_a_backwards_slice() -> None:
    """Processing a slot before the previous one is invalid."""
    with pytest.raises(ValueError):
        hours_to_write(slot(10, 0), slot(9, 45))


def test_finalized_hours_between_is_inclusive_and_ordered() -> None:
    """The range helper returns the ordered inclusive hours."""
    hours: list[datetime] = finalized_hours_between(slot(8, 0), slot(10, 0))
    assert hours == [
        datetime(2026, 8, 1, 5, 0, tzinfo=UTC),
        datetime(2026, 8, 1, 6, 0, tzinfo=UTC),
        datetime(2026, 8, 1, 7, 0, tzinfo=UTC),
    ]


def test_gold_hour_row_matches_the_bulk_builder_contract() -> None:
    """The row carries the documented columns and the local calendar fields."""
    row: dict[str, object] = gold_hour_row("yellow", datetime(2026, 8, 1, 13, 0), 42)
    assert tuple(row.keys()) == GOLD_HOURLY_COLUMNS
    assert row["service"] == "yellow"
    assert row["trips"] == 42
    assert row["year_month"] == "2026-08"
    assert row["hour_of_day"] == 13
    assert row["weekday_iso"] == 6
    assert row["iso_year"] == 2026
    assert row["iso_week"] == 31
    assert row["is_dst_fold"] is False


def test_gold_hour_row_allows_a_real_zero() -> None:
    """A complete hour with no trips is written with zero, not omitted."""
    row: dict[str, object] = gold_hour_row("green", datetime(2026, 8, 2, 4, 0), 0)
    assert row["trips"] == 0


def test_gold_hour_row_flags_the_fall_back_hour() -> None:
    """The duplicated fall-back 01:00 is flagged; a normal 01:00 is not."""
    fall: dict[str, object] = gold_hour_row("yellow", datetime(2026, 11, 1, 1, 0), 1)
    normal: dict[str, object] = gold_hour_row("yellow", datetime(2026, 8, 1, 1, 0), 1)
    assert fall["is_dst_fold"] is True
    assert normal["is_dst_fold"] is False


def test_gold_hour_row_rejects_invalid_rows() -> None:
    """A timezone-aware, partial hour, empty service or negative count fails."""
    with pytest.raises(ValueError):
        gold_hour_row("yellow", datetime(2026, 8, 1, 1, 0, tzinfo=UTC), 1)
    with pytest.raises(ValueError):
        gold_hour_row("yellow", datetime(2026, 8, 1, 1, 30), 1)
    with pytest.raises(ValueError):
        gold_hour_row("", datetime(2026, 8, 1, 1, 0), 1)
    with pytest.raises(ValueError):
        gold_hour_row("yellow", datetime(2026, 8, 1, 1, 0), -1)


def test_gold_rows_write_missing_hours_as_zero() -> None:
    """Every finalized hour gets a row; a missing count is a real zero."""
    hours: list[datetime] = [
        datetime(2026, 8, 1, 7, 0),
        datetime(2026, 8, 1, 8, 0),
    ]
    rows: list[dict[str, object]] = gold_rows("yellow", hours, {datetime(2026, 8, 1, 7, 0): 3})
    assert [row["trips"] for row in rows] == [3, 0]
    assert [row["pickup_hour"] for row in rows] == hours


def test_hourly_merge_sql_is_keyed_on_service_and_hour() -> None:
    """The upsert keys on the partition key and updates or inserts."""
    text: str = hourly_merge_sql()
    assert "MERGE INTO gold_demand_hourly" in text
    assert "target.service = source.service" in text
    assert "target.pickup_hour = source.pickup_hour" in text
    assert "WHEN MATCHED THEN UPDATE SET *" in text
    assert "WHEN NOT MATCHED THEN INSERT *" in text


def test_hourly_merge_sql_rejects_invalid_table_and_view_identifiers() -> None:
    """S39: the hourly MERGE validates its target table and staged view."""
    with pytest.raises(ValueError, match="invalid table name"):
        hourly_merge_sql("gold_demand_hourly; DROP TABLE x", "_replay_hourly")
    with pytest.raises(ValueError, match="invalid view"):
        hourly_merge_sql("gold_demand_hourly", "_replay_hourly; DROP TABLE x")


def test_watermark_none_writes_every_finalized_hour_in_the_month() -> None:
    """A missing watermark backfills from the month start to the finalized hour."""
    assert hours_from_watermark(
        None,
        datetime(2026, 8, 1, 1, 0),
        not_before=datetime(2026, 8, 1, 0, 0),
    ) == [datetime(2026, 8, 1, 0, 0), datetime(2026, 8, 1, 1, 0)]


def test_watermark_advances_only_the_missing_hours() -> None:
    """An existing watermark writes strictly after it, up to the finalized hour."""
    assert hours_from_watermark(datetime(2026, 8, 1, 0, 0), datetime(2026, 8, 1, 3, 0)) == [
        datetime(2026, 8, 1, 1, 0),
        datetime(2026, 8, 1, 2, 0),
        datetime(2026, 8, 1, 3, 0),
    ]


def test_watermark_caps_at_the_month_end() -> None:
    """Clock-only September slots finalize the last August hours and nothing more."""
    assert hours_from_watermark(
        datetime(2026, 8, 31, 20, 0),
        datetime(2026, 9, 1, 2, 0),
        not_after=datetime(2026, 8, 31, 23, 0),
    ) == [
        datetime(2026, 8, 31, 21, 0),
        datetime(2026, 8, 31, 22, 0),
        datetime(2026, 8, 31, 23, 0),
    ]


def test_watermark_at_or_after_the_finalized_hour_is_empty() -> None:
    """Re-processing a slot cannot rewrite an already written hour."""
    assert hours_from_watermark(datetime(2026, 8, 1, 3, 0), datetime(2026, 8, 1, 3, 0)) == []
    assert hours_from_watermark(datetime(2026, 8, 1, 4, 0), datetime(2026, 8, 1, 3, 0)) == []


def test_watermark_rejects_aware_or_partial_hours() -> None:
    """The watermark contract is naive local wall time truncated to the hour."""
    with pytest.raises(ValueError):
        hours_from_watermark(None, datetime(2026, 8, 1, 3, 0, tzinfo=UTC))
    with pytest.raises(ValueError):
        hours_from_watermark(None, datetime(2026, 8, 1, 3, 30))
