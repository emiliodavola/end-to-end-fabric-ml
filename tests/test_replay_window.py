"""Regression probes for replay window coverage (S4/S7/S8)."""

from __future__ import annotations

import re
from datetime import datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from replay import ReplayPlan
from replay_gold import finalized_hour, hours_from_watermark
from replay_split import slot_to_aware

NY: ZoneInfo = ZoneInfo("America/New_York")
NOTEBOOK: Path = (
    Path(__file__).resolve().parents[1]
    / "fabric"
    / "dataplatform"
    / "ops"
    / "Replay_Month.Notebook"
    / "notebook-content.py"
)


def _constant(name: str) -> str:
    """Read a string notebook parameter.

    Args:
        name: Parameter name.

    Returns:
        The committed value.

    Raises:
        AssertionError: If the parameter is missing.
    """
    match: re.Match[str] | None = re.search(
        rf'^{name}: str = "([^"]+)"',
        NOTEBOOK.read_text(encoding="utf-8"),
        re.MULTILINE,
    )
    assert match is not None, name
    return match.group(1)


def test_plan_reaches_the_last_august_hour() -> None:
    """S4/S8: the plan must finalize 2026-08-31 23:00, not stop at 20:00."""
    plan: Any = ReplayPlan(
        slot_to_aware(_constant("REPLAY_START")),
        slot_to_aware(_constant("REPLAY_END")),
        services=("yellow", "green", "fhv", "fhvhv"),
    )
    last: Any = plan.slot_at(plan.slot_count() - 1)
    local: Any = finalized_hour(last).astimezone(NY).replace(tzinfo=None)
    assert local == datetime(2026, 8, 31, 23, 0)


def test_leading_quarantine_does_not_drop_a_finalized_hour() -> None:
    """S7/S8: a missing watermark backfills the hours finalized during the gap."""
    written: Any = hours_from_watermark(
        None,
        datetime(2026, 8, 1, 1, 0),
        not_before=datetime(2026, 8, 1, 0, 0),
        not_after=datetime(2026, 8, 31, 23, 0),
    )
    assert datetime(2026, 8, 1, 0, 0) in written
    assert written[-1] == datetime(2026, 8, 1, 1, 0)


def test_clock_only_slots_write_the_last_august_hours() -> None:
    """S4: September clock ticks finalize 21:00-23:00 without writing September."""
    written: Any = hours_from_watermark(
        datetime(2026, 8, 31, 20, 0),
        datetime(2026, 9, 1, 2, 0),
        not_before=datetime(2026, 8, 1, 0, 0),
        not_after=datetime(2026, 8, 31, 23, 0),
    )
    assert written == [
        datetime(2026, 8, 31, 21, 0),
        datetime(2026, 8, 31, 22, 0),
        datetime(2026, 8, 31, 23, 0),
    ]
