"""Tests for the per-month silver build ledger."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
import silver_ledger

ROOT: Path = Path(__file__).resolve().parents[1]


def _entry(
    service: str = "yellow",
    year_month: str = "2026-07",
    fingerprint: str = "10:abc",
    status: str = "done",
) -> silver_ledger.LedgerEntry:
    """Build a ledger entry fixture.

    Args:
        service: Service name.
        year_month: Month key.
        fingerprint: Source fingerprint.
        status: Ledger status.

    Returns:
        The fixture entry.
    """
    return silver_ledger.LedgerEntry(
        service=service,
        year_month=year_month,
        source_fingerprint=fingerprint,
        row_count=10,
        status=status,
        updated_at="2026-12-18T00:00:00+00:00",
    )


def test_source_fingerprint_changes_with_count_or_etag() -> None:
    """The fingerprint captures both bronze row count and source ETag."""
    base: str = silver_ledger.source_fingerprint(10, "abc")
    assert base == "10:abc"
    assert silver_ledger.source_fingerprint(11, "abc") != base
    assert silver_ledger.source_fingerprint(10, "def") != base
    with pytest.raises(ValueError):
        silver_ledger.source_fingerprint(-1, "abc")


def test_can_skip_requires_done_matching_fingerprint_and_silver_rows() -> None:
    """Skip is safe only for an unchanged done entry with existing silver rows."""
    entry: silver_ledger.LedgerEntry = _entry()
    ledger: dict[tuple[str, str], silver_ledger.LedgerEntry] = {("yellow", "2026-07"): entry}
    assert silver_ledger.can_skip_service("yellow", "2026-07", "10:abc", 10, ledger, frozenset())
    assert not silver_ledger.can_skip_service(
        "yellow", "2026-07", "10:abc", 10, ledger, frozenset({"2026-07"})
    )
    assert not silver_ledger.can_skip_service(
        "yellow", "2026-07", "11:abc", 10, ledger, frozenset()
    )
    assert not silver_ledger.can_skip_service("yellow", "2026-07", "10:abc", 0, ledger, frozenset())
    assert not silver_ledger.can_skip_service(
        "yellow",
        "2026-07",
        "10:abc",
        10,
        {("yellow", "2026-07"): _entry(status="failed")},
        frozenset(),
    )


def test_can_skip_month_requires_all_services_to_match() -> None:
    """A changed or missing service forces the whole month to rebuild."""
    ledger: dict[tuple[str, str], silver_ledger.LedgerEntry] = {
        ("yellow", "2026-07"): _entry("yellow"),
        ("green", "2026-07"): _entry("green", fingerprint="20:def"),
    }
    fingerprints: dict[str, str] = {"yellow": "10:abc", "green": "20:def"}
    counts: dict[str, int] = {"yellow": 10, "green": 20}
    assert silver_ledger.can_skip_month(
        ["yellow", "green"],
        "2026-07",
        fingerprints,
        counts,
        ledger,
        frozenset(),
    )
    assert not silver_ledger.can_skip_month(
        ["yellow", "green"],
        "2026-07",
        {"yellow": "10:abc", "green": "21:def"},
        counts,
        ledger,
        frozenset(),
    )
    assert not silver_ledger.can_skip_month(
        [],
        "2026-07",
        fingerprints,
        counts,
        ledger,
        frozenset(),
    )


def test_committed_silver_config_enables_ledger_and_reset_months() -> None:
    """The committed silver config declares the ledger and selective resets."""
    config: dict[str, Any] = json.loads((ROOT / "conf" / "silver.json").read_text(encoding="utf-8"))
    assert config["ledger"]["table"] == "silver_build_ledger"
    assert config["ledger"]["skip_unchanged"] is True
    assert config["reset_months"] == []


def test_build_silver_notebook_wires_the_ledger() -> None:
    """The notebook delegates ledger wiring and skip decisions to shared code."""
    notebook_text: str = (
        ROOT / "fabric/dataplatform/silver/Build_Silver.Notebook/notebook-content.py"
    ).read_text(encoding="utf-8")
    adapter_text: str = (ROOT / "src/fabric_forecast/silver_spark.py").read_text(encoding="utf-8")
    shared_text: str = (ROOT / "src/fabric_forecast/silver.py").read_text(encoding="utf-8")
    assert "parse_silver_build_config" in notebook_text
    assert "run_silver_build" in notebook_text
    for needle in (
        "silver_build_ledger",
        "reset_months",
        "source_fingerprint",
        "can_skip_month",
        "ledger_dirty",
        "persist_ledger",
        "SKIP {month}",
        "status",
    ):
        assert needle in adapter_text or needle in shared_text, needle
