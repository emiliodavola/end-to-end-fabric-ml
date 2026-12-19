"""Behavioral contracts for the shared validation and time-grid modules."""

from __future__ import annotations

import subprocess
import sys
from datetime import date, datetime
from typing import Any

import gold_helpers
import month_utils
import pytest

from fabric_forecast import timegrid, validation


def test_shared_modules_import_without_pyspark() -> None:
    """The pure shared modules import in an interpreter without PySpark."""
    script: str = (
        "import sys; "
        "import fabric_forecast.validation, fabric_forecast.timegrid; "
        "assert 'pyspark' not in sys.modules"
    )
    result: subprocess.CompletedProcess[str] = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_shared_validators_accept_and_trim_safe_values() -> None:
    """Safe identifiers, paths, services and reset targets keep their meaning."""
    assert validation.validate_identifier(" silver_trips ") == "silver_trips"
    assert validation.validate_identifier("trip_count", kind="column") == "trip_count"
    assert validation.validate_table_name(" ws.lh.dbo.table ") == "ws.lh.dbo.table"
    assert validation.validate_table_suffix("_replay_test") == "_replay_test"
    assert validation.validate_table_suffix("") == ""
    assert validation.validate_service(" YELLOW ") == "yellow"
    assert validation.validate_slice_label("2026-08-01T0015") == "2026-08-01T0015"
    assert validation.validate_path_component("slot_0015") == "slot_0015"
    assert validation.validate_relative_path(" Files/_replay ") == "Files/_replay"
    assert validation.validate_reset_table("bronze_yellow") == "bronze_yellow"
    assert validation.validate_reset_table("bronze_ingest_log") == "bronze_ingest_log"


def test_shared_validators_reject_unsafe_values_with_exact_messages() -> None:
    """Injection, traversal and unknown services fail with stable messages."""
    cases: list[tuple[Any, str, str]] = [
        (validation.validate_identifier, "a b", "invalid identifier: 'a b'"),
        (
            validation.validate_table_name,
            "gold_x; DROP TABLE x",
            "invalid table name: 'gold_x; DROP TABLE x'",
        ),
        (
            validation.validate_table_suffix,
            "; DROP TABLE x",
            "invalid table suffix: '; DROP TABLE x'",
        ),
        (validation.validate_service, "tram", "invalid service: 'tram'"),
        (
            validation.validate_slice_label,
            "2026-08-01 0015",
            "invalid slice label: '2026-08-01 0015'",
        ),
        (validation.validate_relative_path, "../evil", "invalid path component: '..'"),
        (validation.validate_reset_table, "silver_trips", "invalid reset table: 'silver_trips'"),
    ]
    for validator, value, message in cases:
        with pytest.raises(ValueError) as error:
            validator(value)
        assert str(error.value) == message


def test_shared_month_parsing_formatting_and_range() -> None:
    """Month parsing, formatting, listing and rollover stay strict and ordered."""
    year: int
    month: int
    year, month = timegrid.parse_month("2026-07")
    assert (year, month) == (2026, 7)
    assert timegrid.format_month(2026, 7) == "2026-07"
    assert timegrid.month_range("2024-11", "2025-02") == [
        "2024-11",
        "2024-12",
        "2025-01",
        "2025-02",
    ]
    assert timegrid.previous_month("2026-01") == "2025-12"
    assert timegrid.previous_month("2026-08") == "2026-07"


def test_shared_month_helpers_reject_malformed_and_reversed_values() -> None:
    """Malformed months and reversed ranges raise the documented errors."""
    for value in ("2026-8", "2026-13", "2026-00", "bad", ""):
        with pytest.raises(ValueError) as error:
            timegrid.parse_month(value)
        assert str(error.value) == f"invalid month {value!r}, expected YYYY-MM"
    with pytest.raises(ValueError) as range_error:
        timegrid.month_range("2026-02", "2026-01")
    assert str(range_error.value) == "start '2026-02' is after end '2026-01'"
    with pytest.raises(ValueError):
        timegrid.previous_month("2026-13")


def test_shared_month_bounds_are_distinct_for_single_and_range_cases() -> None:
    """Half-open single-month bounds and inclusive range bounds stay separate."""
    first: datetime
    last: datetime
    first, last = timegrid.month_bounds("2026-12")
    assert (first, last) == (datetime(2026, 12, 1), datetime(2027, 1, 1))
    grid_start: datetime
    grid_end: datetime
    grid_start, grid_end = timegrid.month_range_bounds("2026-02", "2026-07")
    assert grid_start == datetime(2026, 2, 1, 0)
    assert grid_end == datetime(2026, 7, 31, 23)
    leap_start: datetime
    leap_end: datetime
    leap_start, leap_end = timegrid.month_range_bounds("2024-02", "2024-02")
    assert (leap_start, leap_end) == (datetime(2024, 2, 1, 0), datetime(2024, 2, 29, 23))
    with pytest.raises(ValueError):
        timegrid.month_bounds("2026-00")
    with pytest.raises(ValueError):
        timegrid.month_range_bounds("2026-13", "2026-13")


def test_shared_dst_dates_hours_and_flags() -> None:
    """The US DST rule flags the exact fold and skip hours."""
    assert timegrid.nth_sunday(2026, 3, 2) == date(2026, 3, 8)
    assert timegrid.us_dst_transition_dates(2026) == (
        date(2026, 3, 8),
        date(2026, 11, 1),
    )
    folds: set[datetime] = timegrid.dst_hours(2025, 2026, fold=True)
    skips: set[datetime] = timegrid.dst_hours(2025, 2026, fold=False)
    assert folds == {datetime(2025, 11, 2, 1), datetime(2026, 11, 1, 1)}
    assert skips == {datetime(2025, 3, 9, 2), datetime(2026, 3, 8, 2)}
    assert timegrid.is_dst_fold(datetime(2026, 11, 1, 1, 30))
    assert not timegrid.is_dst_fold(datetime(2026, 11, 1, 2))
    assert timegrid.is_dst_skip(datetime(2026, 3, 8, 2))
    assert not timegrid.is_dst_skip(datetime(2026, 3, 8, 3))


def test_shared_origin_bounds_accepts_grid_and_rejects_short_grid() -> None:
    """Forecast origins leave warm-up history and cover the full horizon."""
    first: datetime
    last: datetime
    first, last = timegrid.origin_bounds(datetime(2019, 2, 1, 0), datetime(2026, 7, 31, 23))
    assert first == datetime(2019, 2, 9, 0)
    assert last == datetime(2026, 7, 25, 0)
    with pytest.raises(ValueError) as error:
        timegrid.origin_bounds(datetime(2026, 7, 1), datetime(2026, 7, 2))
    assert str(error.value) == (
        "grid 2026-07-01T00:00:00..2026-07-02T00:00:00 is too short for a 168-hour origin"
    )


def test_shared_gold_config_validation_normalizes_and_rejects() -> None:
    """Gold config normalization resolves services, window and numeric bounds."""
    window: dict[str, Any] = {"start_month": "2019-02", "end_month": "2026-07"}
    defaults: dict[str, Any] = validation.validate_gold_config({}, window)
    assert defaults == {
        "services": ["yellow", "green", "fhv", "fhvhv"],
        "start_month": "2019-02",
        "end_month": "2026-07",
        "horizon_hours": 168,
        "d_max_hours": 2,
        "reset_tables": False,
    }
    subset: dict[str, Any] = validation.validate_gold_config(
        {
            "services": ["yellow", "", "yellow", "fhvhv"],
            "horizon_hours": 24,
            "d_max_hours": 0,
            "reset_tables": True,
        },
        {"start_month": "2026-07", "end_month": "2026-07"},
    )
    assert subset["services"] == ["yellow", "fhvhv"]
    assert subset["horizon_hours"] == 24
    assert subset["d_max_hours"] == 0
    assert subset["reset_tables"] is True
    with pytest.raises(ValueError) as service_error:
        validation.validate_gold_config({"services": ["tram"]}, window)
    assert str(service_error.value) == "unknown service: 'tram'"
    with pytest.raises(ValueError) as window_error:
        validation.validate_gold_config({}, {"start_month": "", "end_month": "2026-07"})
    assert str(window_error.value) == "window requires start_month and end_month"
    with pytest.raises(ValueError):
        validation.validate_gold_config({}, {"start_month": "2026-07", "end_month": "2026-06"})
    with pytest.raises(ValueError) as horizon_error:
        validation.validate_gold_config({"horizon_hours": 0}, window)
    assert str(horizon_error.value) == "horizon_hours must be positive"
    with pytest.raises(ValueError) as d_max_error:
        validation.validate_gold_config({"d_max_hours": -1}, window)
    assert str(d_max_error.value) == "d_max_hours must be non-negative"


def test_script_shims_reexport_the_shared_contracts() -> None:
    """Existing script modules keep their public API backed by shared code."""
    assert month_utils.parse_month is timegrid.parse_month
    assert month_utils.format_month is timegrid.format_month
    assert month_utils.month_range is timegrid.month_range
    assert month_utils.previous_month is timegrid.previous_month
    assert month_utils.month_bounds is timegrid.month_bounds
    assert gold_helpers.parse_month is timegrid.parse_month
    assert gold_helpers.month_range is timegrid.month_range
    assert gold_helpers.month_bounds is timegrid.month_range_bounds
    assert gold_helpers.nth_sunday is timegrid.nth_sunday
    assert gold_helpers.us_dst_transition_dates is timegrid.us_dst_transition_dates
    assert gold_helpers.dst_hours is timegrid.dst_hours
    assert gold_helpers.is_dst_fold is timegrid.is_dst_fold
    assert gold_helpers.is_dst_skip is timegrid.is_dst_skip
    assert gold_helpers.origin_bounds is timegrid.origin_bounds
    assert gold_helpers.validate_table_name is validation.validate_table_name
    assert gold_helpers.validate_table_suffix is validation.validate_table_suffix
    assert gold_helpers.validate_relative_path is validation.validate_relative_path
    assert gold_helpers.validate_service is validation.validate_service
    assert gold_helpers.validate_reset_table is validation.validate_reset_table
    assert gold_helpers.VALID_SERVICES is validation.VALID_SERVICES
