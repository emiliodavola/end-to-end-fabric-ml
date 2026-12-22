"""Tests for the replay silver slice write contract."""

from __future__ import annotations

import pytest
from replay_silver import is_valid_for_count, silver_delete_sql


def test_counting_rule_matches_d3_and_d25() -> None:
    """Only a positive duration up to two hours counts for demand."""
    assert is_valid_for_count(1.0) is True
    assert is_valid_for_count(7200.0) is True
    assert is_valid_for_count(0.0) is False
    assert is_valid_for_count(-5.0) is False
    assert is_valid_for_count(7201.0) is False
    assert is_valid_for_count(None) is False


def test_delete_is_scoped_to_the_replay_year_months() -> None:
    """The idempotent write clears exactly the year months it re-inserts."""
    sql: str = silver_delete_sql(
        "ws.lh_silver.dbo.silver_trips",
        "yellow",
        "2026-08-01T0015",
        ["2026-08", "2026-07"],
    )
    assert sql.startswith("DELETE FROM ws.lh_silver.dbo.silver_trips")
    assert "service = 'yellow'" in sql
    assert "year_month IN ('2026-07', '2026-08')" in sql
    assert "pickup_ts >= TIMESTAMP '2026-08-01 00:15:00'" in sql
    assert "pickup_ts < TIMESTAMP '2026-08-01 00:30:00'" in sql


def test_delete_dedupes_and_sorts_the_year_months() -> None:
    """A repeated month is rendered once, in ascending order."""
    sql: str = silver_delete_sql(
        "silver_trips", "green", "2026-08-01T0015", ["2026-08", "2026-08", "2026-07"]
    )
    assert "year_month IN ('2026-07', '2026-08')" in sql


def test_delete_rejects_an_empty_service() -> None:
    """The service is required to scope the delete."""
    with pytest.raises(ValueError):
        silver_delete_sql("silver_trips", "", "2026-08-01T0015", ["2026-08"])


def test_delete_rejects_an_empty_year_month_list() -> None:
    """A delete without a year-month scope would remove other months' rows."""
    with pytest.raises(ValueError):
        silver_delete_sql("silver_trips", "yellow", "2026-08-01T0015", [])


def test_delete_rejects_a_malformed_year_month() -> None:
    """Only ``YYYY-MM`` mapping keys are accepted."""
    with pytest.raises(ValueError):
        silver_delete_sql("silver_trips", "yellow", "2026-08-01T0015", ["2026-8"])


def test_delete_with_only_the_current_month_cannot_touch_a_foreign_month() -> None:
    """A current-month-only chunk never names a foreign month (#72)."""
    sql: str = silver_delete_sql("silver_trips", "yellow", "2026-08-01T0015", ["2026-08"])
    assert "year_month IN ('2026-08')" in sql
    assert "2026-07" not in sql
    assert "2026-06" not in sql


def test_delete_rejects_invalid_table_and_service_identifiers() -> None:
    """S39: the DELETE builder validates its table, service and slot label."""
    with pytest.raises(ValueError, match="invalid table name"):
        silver_delete_sql("silver_trips; DROP TABLE x", "yellow", "2026-08-01T0015", ["2026-08"])
    with pytest.raises(ValueError, match="invalid service"):
        silver_delete_sql("silver_trips", "yellow' OR '1'='1", "2026-08-01T0015", ["2026-08"])
    with pytest.raises(ValueError, match="invalid service"):
        silver_delete_sql("silver_trips", "tram", "2026-08-01T0015", ["2026-08"])
    with pytest.raises(ValueError):
        silver_delete_sql("silver_trips", "yellow", "not-a-label", ["2026-08"])
