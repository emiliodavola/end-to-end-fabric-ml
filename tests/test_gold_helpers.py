"""Tests for the pure gold-layer config, grid and DST helpers."""

from __future__ import annotations

import json
from datetime import date, datetime
from pathlib import Path
from typing import Any

import gold_helpers
import pytest

ROOT: Path = Path(__file__).resolve().parents[1]
GOLD_CONFIG: Path = ROOT / "conf" / "gold.json"


def test_month_range_includes_endpoints_and_year_rollover() -> None:
    """The month list spans every month, inclusive, across a year boundary."""
    assert gold_helpers.month_range("2024-11", "2025-02") == [
        "2024-11",
        "2024-12",
        "2025-01",
        "2025-02",
    ]


def test_month_range_rejects_reversed_range() -> None:
    """A reversed range is an error, not an empty list."""
    with pytest.raises(ValueError):
        gold_helpers.month_range("2025-02", "2025-01")


def test_month_bounds_cover_the_first_and_last_hour() -> None:
    """The grid starts at the first and ends at the last hour of the range."""
    first: Any
    last: Any
    first, last = gold_helpers.month_bounds("2026-02", "2026-07")
    assert first == datetime(2026, 2, 1, 0)
    assert last == datetime(2026, 7, 31, 23)


def test_us_dst_dates_match_the_published_transitions() -> None:
    """The US DST dates match known 2019, 2025 and 2026 transitions."""
    assert gold_helpers.us_dst_transition_dates(2019) == (
        date(2019, 3, 10),
        date(2019, 11, 3),
    )
    assert gold_helpers.us_dst_transition_dates(2025) == (
        date(2025, 3, 9),
        date(2025, 11, 2),
    )
    assert gold_helpers.us_dst_transition_dates(2026) == (
        date(2026, 3, 8),
        date(2026, 11, 1),
    )


def test_dst_fold_and_skip_detection() -> None:
    """The 2026-11-01 fold and the 2026-03-08 gap are detected."""
    assert gold_helpers.is_dst_fold(datetime(2026, 11, 1, 1))
    assert gold_helpers.is_dst_fold(datetime(2026, 11, 1, 1, 30))
    assert not gold_helpers.is_dst_fold(datetime(2026, 11, 1, 2))
    assert not gold_helpers.is_dst_fold(datetime(2026, 10, 31, 1))
    assert gold_helpers.is_dst_skip(datetime(2026, 3, 8, 2))
    assert not gold_helpers.is_dst_skip(datetime(2026, 3, 8, 3))


def test_dst_hours_sets() -> None:
    """The fold and skip sets cover each year in the range."""
    folds: Any = gold_helpers.dst_hours(2025, 2026, fold=True)
    skips: Any = gold_helpers.dst_hours(2025, 2026, fold=False)
    assert datetime(2025, 11, 2, 1) in folds
    assert datetime(2026, 11, 1, 1) in folds
    assert datetime(2025, 3, 9, 2) in skips
    assert datetime(2026, 3, 8, 2) in skips


def test_origin_bounds_full_critical_path() -> None:
    """Origins leave a full 168-hour history and a full target window."""
    grid_start: datetime = datetime(2019, 2, 1, 0)
    grid_end: datetime = datetime(2026, 7, 31, 23)
    first: Any
    last: Any
    first, last = gold_helpers.origin_bounds(grid_start, grid_end)
    assert first == datetime(2019, 2, 9, 0)
    assert last == datetime(2026, 7, 25, 0)


def test_origin_bounds_rejects_short_grid() -> None:
    """A grid shorter than one horizon is an error."""
    with pytest.raises(ValueError):
        gold_helpers.origin_bounds(datetime(2026, 7, 1), datetime(2026, 7, 2))


def test_validate_gold_config_defaults() -> None:
    """An empty config resolves to all four services and the documented defaults."""
    normalized: Any = gold_helpers.validate_gold_config({})
    assert normalized["services"] == list(gold_helpers.VALID_SERVICES)
    assert normalized["start_month"] == "2019-02"
    assert normalized["end_month"] == "2026-07"
    assert normalized["horizon_hours"] == 168
    assert normalized["d_max_hours"] == 2


def test_validate_gold_config_subset() -> None:
    """A subset config keeps its services and the canonical window range."""
    normalized: Any = gold_helpers.validate_gold_config(
        {"services": ["yellow", "fhvhv"]},
        window={"start_month": "2026-07", "end_month": "2026-07"},
    )
    assert normalized["services"] == ["yellow", "fhvhv"]
    assert normalized["start_month"] == "2026-07"
    assert normalized["end_month"] == "2026-07"


def test_validate_gold_config_rejects_unknown_service() -> None:
    """An unknown service is an error."""
    with pytest.raises(ValueError):
        gold_helpers.validate_gold_config({"services": ["tram"]})


def test_validate_gold_config_rejects_bad_range() -> None:
    """A reversed month range is an error."""
    with pytest.raises(ValueError):
        gold_helpers.validate_gold_config(
            {},
            window={"start_month": "2026-07", "end_month": "2026-06"},
        )


def test_committed_gold_config_is_valid() -> None:
    """The committed conf/gold.json parses and validates."""
    config: Any = json.loads(GOLD_CONFIG.read_text(encoding="utf-8"))
    normalized: Any = gold_helpers.validate_gold_config(config)
    assert normalized["services"] == list(gold_helpers.VALID_SERVICES)
    assert normalized["horizon_hours"] == 168


def test_identifier_validators_reject_injection_and_traversal() -> None:
    """SQL/path identifiers reject quotes, semicolons and traversal."""
    assert gold_helpers.validate_identifier("silver_trips") == "silver_trips"
    assert gold_helpers.validate_table_name("ws.lh.dbo.table") == "ws.lh.dbo.table"
    assert gold_helpers.validate_table_suffix("_replay_test") == "_replay_test"
    assert gold_helpers.validate_table_suffix("") == ""
    assert gold_helpers.validate_service("YELLOW") == "yellow"
    assert gold_helpers.validate_slice_label("2026-08-01T0015") == "2026-08-01T0015"
    assert gold_helpers.validate_relative_path("Files/_replay") == "Files/_replay"
    assert gold_helpers.validate_reset_table("bronze_yellow") == "bronze_yellow"
    assert gold_helpers.validate_reset_table("bronze_ingest_log") == "bronze_ingest_log"
    for bad in ("gold_x; DROP TABLE gold", "x'", "a b", "a-b"):
        with pytest.raises(ValueError):
            gold_helpers.validate_table_name(bad)
    with pytest.raises(ValueError):
        gold_helpers.validate_service("yellow' OR 1=1")
    with pytest.raises(ValueError):
        gold_helpers.validate_slice_label("2026-08-01 0015")
    with pytest.raises(ValueError):
        gold_helpers.validate_table_suffix("; DROP TABLE x")
    for bad_path in ("../evil", "Files/../../etc", "/absolute", "Files/a\\b", "Files/a;b"):
        with pytest.raises(ValueError):
            gold_helpers.validate_relative_path(bad_path)
    with pytest.raises(ValueError):
        gold_helpers.validate_reset_table("silver_trips")
