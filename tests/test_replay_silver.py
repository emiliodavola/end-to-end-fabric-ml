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


def test_delete_is_keyed_on_the_service_and_the_slot_range() -> None:
    """The idempotent write clears exactly one half-open 15-minute range."""
    sql: str = silver_delete_sql("ws.lh_silver.dbo.silver_trips", "yellow", "2026-08-01T0015")
    assert sql.startswith("DELETE FROM ws.lh_silver.dbo.silver_trips")
    assert "service = 'yellow'" in sql
    assert "pickup_ts >= TIMESTAMP '2026-08-01 00:15:00'" in sql
    assert "pickup_ts < TIMESTAMP '2026-08-01 00:30:00'" in sql


def test_delete_rejects_an_empty_service() -> None:
    """The service is required to scope the delete."""
    with pytest.raises(ValueError):
        silver_delete_sql("silver_trips", "", "2026-08-01T0015")
