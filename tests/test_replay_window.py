"""Regression probes for replay window coverage (S4/S7/S8)."""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pytest
from replay import ReplayPlan
from replay_gold import finalized_hour, hours_from_watermark
from replay_split import slot_to_aware

from fabric_forecast import replay as shared_replay
from fabric_forecast import replay_month as shared_month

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


class _FakeFrame:
    """Minimal frame stand-in for the requeue helper tests."""

    def __init__(self, records: list[dict[str, Any]], views: list[str] | None = None) -> None:
        """Store the fake rows and optional view sink.

        Args:
            records: Fake rows returned by ``collect``.
            views: Optional list that records registered temporary views.
        """
        self.records: list[dict[str, Any]] = records
        self.views: list[str] | None = views

    def collect(self) -> list[dict[str, Any]]:
        """Return the fake rows.

        Returns:
            The stored rows.
        """
        return self.records

    def createOrReplaceTempView(self, view: str) -> None:
        """Record a temporary view name.

        Args:
            view: Registered view name.
        """
        if self.views is not None:
            self.views.append(view)


class _FakeReader:
    """Reader stand-in returning the stored ledger rows."""

    def __init__(self, records: list[dict[str, Any]]) -> None:
        """Store the rows returned for every table.

        Args:
            records: Fake ledger rows.
        """
        self.records: list[dict[str, Any]] = records

    def table(self, name: str) -> _FakeFrame:
        """Return a frame over the stored rows.

        Args:
            name: Table name (ignored).

        Returns:
            A frame over the stored records.
        """
        return _FakeFrame(self.records)


class _FakeCatalog:
    """Catalog stand-in that reports every table as present."""

    def tableExists(self, name: str) -> bool:
        """Report that the requested table exists.

        Args:
            name: Table name (ignored).

        Returns:
            Always ``True``.
        """
        return True


class _FakeRequeueSpark:
    """Minimal Spark stand-in for the quarantined-row requeue helper tests."""

    def __init__(self, records: list[dict[str, Any]]) -> None:
        """Capture the fake ledger rows and SQL interactions.

        Args:
            records: Fake ledger rows.
        """
        self.records: list[dict[str, Any]] = records
        self.catalog: _FakeCatalog = _FakeCatalog()
        self.read: _FakeReader = _FakeReader(records)
        self.payloads: list[list[dict[str, Any]]] = []
        self.views: list[str] = []
        self.statements: list[str] = []

    def createDataFrame(self, data: list[dict[str, Any]], schema: Any = None) -> _FakeFrame:
        """Capture the staged payload and return a frame that records its view.

        Args:
            data: Row payloads staged for the MERGE.
            schema: Ignored schema.

        Returns:
            A frame bound to the view sink.
        """
        self.payloads.append(data)
        return _FakeFrame(data, self.views)

    def sql(self, statement: str) -> None:
        """Record an executed SQL statement.

        Args:
            statement: SQL text.
        """
        self.statements.append(statement)


def test_validation_reports_incomplete_hours_for_quarantined_rows() -> None:
    """S7: validation reports incomplete hour ranges instead of skipping them."""
    plan: Any = shared_replay.ReplayPlan(
        replay_start=slot_to_aware("2026-08-01T0300"),
        replay_end=slot_to_aware("2026-08-01T0900"),
        services=("yellow",),
    )
    ledger: list[Any] = shared_replay.initial_ledger(plan)
    ledger = shared_replay.apply_row(ledger, shared_replay.quarantine(ledger[0]))
    result: Any = shared_month.build_validation_result([], ledger, replay_end="2026-08-01T0900")
    assert result["ok"] is False
    assert result["missing"] == []
    assert result["quarantined_keys"] == [
        {
            "slice_id": slot_to_aware("2026-08-01T0300").astimezone(UTC).isoformat(),
            "service": "yellow",
        }
    ]
    assert result["incomplete_hours"] == [
        {
            "service": "yellow",
            "from_hour": "2026-08-01T03:00:00",
            "through_hour": "2026-08-01T06:00:00",
            "hour_count": 4,
        }
    ]
    clean: Any = shared_month.build_validation_result([], [], replay_end="2026-08-01T0900")
    assert clean == {"ok": True, "missing": [], "quarantined_keys": [], "incomplete_hours": []}
    mismatched: Any = shared_month.build_validation_result(
        [{"service": "yellow", "pickup_hour": "2026-08-01 04:00:00"}],
        [],
        replay_end="2026-08-01T0900",
    )
    assert mismatched["ok"] is False
    assert mismatched["missing"] == [{"service": "yellow", "pickup_hour": "2026-08-01 04:00:00"}]


def test_run_ledger_reports_stuck_window_and_still_validates(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """S7: a quarantined-only window is stuck, validated and persisted as summary.

    Args:
        tmp_path: Temporary result directory.
        monkeypatch: Pytest monkeypatch fixture.
    """
    config: Any = shared_month.ReplayConfig(
        replay_start="2026-08-01T0300",
        replay_end="2026-08-01T0600",
        services="yellow",
        mode="slot",
        result_dir=str(tmp_path),
    )
    plan: Any = shared_month.build_plan(config)
    ledger: list[Any] = [
        shared_replay.quarantine(row) for row in shared_replay.initial_ledger(plan)
    ]
    monkeypatch.setattr(shared_month, "load_ledger", lambda spark, plan_arg, **kwargs: ledger)
    calls: list[Any] = []

    def fake_validate(
        spark: Any,
        plan_arg: Any,
        *,
        config: Any,
        ledger: Any = None,
    ) -> dict[str, Any]:
        """Return a validation result from the real pure payload builder.

        Args:
            spark: Ignored Spark session.
            plan_arg: Replay plan.
            config: Replay configuration.
            ledger: Quarantined ledger rows.

        Returns:
            The pure validation payload.
        """
        calls.append(ledger)
        return shared_month.build_validation_result(
            [], ledger or [], replay_end=config.replay_end, d_max_hours=config.d_max_hours
        )

    monkeypatch.setattr(shared_month, "validate_replay_window", fake_validate)
    summary: Any = shared_month.main(object(), config)
    assert len(calls) == 1
    assert summary["status"] == "partial"
    assert summary["stuck"] is True
    assert summary["quarantined"] == len(ledger)
    assert summary["quarantined_keys"] == [
        {"slice_id": row.slice_id.astimezone(UTC).isoformat(), "service": "yellow"}
        for row in ledger
    ]
    assert summary["post_run_validation"]["ok"] is False
    assert summary["post_run_validation"]["incomplete_hours"] == [
        {
            "service": "yellow",
            "from_hour": "2026-08-01T03:00:00",
            "through_hour": "2026-08-01T03:00:00",
            "hour_count": 1,
        }
    ]
    persisted: Any = json.loads((tmp_path / "summary.json").read_text(encoding="utf-8"))
    assert persisted["stuck"] is True
    assert persisted["quarantined_keys"] == summary["quarantined_keys"]
    assert (tmp_path / "blocked.json").is_file()


def test_requeue_quarantined_helper_resets_only_quarantined_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """S7: the requeue helper returns keys and stages pending rows.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    start: datetime = slot_to_aware("2026-08-01T0300")
    records: list[dict[str, Any]] = [
        {
            "slice_id": start,
            "slice_start": start,
            "service": "yellow",
            "status": "quarantined",
            "attempts": 3,
            "started_at": start,
            "ended_at": start,
            "run_id": "run-old",
        },
        {
            "slice_id": start,
            "slice_start": start,
            "service": "green",
            "status": "done",
            "attempts": 1,
            "started_at": start,
            "ended_at": start,
            "run_id": "run-ok",
        },
    ]
    spark: _FakeRequeueSpark = _FakeRequeueSpark(records)
    monkeypatch.setattr(shared_month, "ledger_schema", lambda: None)
    requeued: list[dict[str, str]] = shared_month.requeue_quarantined(
        spark, ledger_table="gold_replay_ledger"
    )
    assert requeued == [{"slice_id": start.astimezone(UTC).isoformat(), "service": "yellow"}]
    assert len(spark.payloads) == 1
    staged: dict[str, Any] = spark.payloads[0][0]
    assert staged["slice_id"] == start.astimezone(UTC)
    assert staged["service"] == "yellow"
    assert staged["status"] == "pending"
    assert staged["attempts"] == 0
    assert staged["started_at"] is None
    assert staged["ended_at"] is None
    assert staged["run_id"] is None
    assert len(spark.views) == 1
    assert spark.statements == [
        shared_month.ledger_requeue_sql("gold_replay_ledger", spark.views[0])
    ]


def test_run_ledger_requeues_quarantined_rows_when_requested(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """S7: the notebook switch requeues quarantined rows before loading the ledger.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    config: Any = shared_month.ReplayConfig(
        replay_start="2026-08-01T0300",
        replay_end="2026-08-01T0300",
        services="yellow",
        mode="slot",
        requeue_quarantined=True,
    )
    requeue_calls: list[str] = []

    def fake_requeue(spark: Any, *, ledger_table: str) -> list[dict[str, str]]:
        """Record the requeue call and report one key.

        Args:
            spark: Ignored Spark session.
            ledger_table: Ledger table name.

        Returns:
            The requeued key list.
        """
        requeue_calls.append(ledger_table)
        return [{"slice_id": "2026-08-01T07:00:00+00:00", "service": "yellow"}]

    monkeypatch.setattr(shared_month, "requeue_quarantined", fake_requeue)
    plan: Any = shared_month.build_plan(config)
    done: list[Any] = [
        shared_replay.mark_done(row, now=datetime(2026, 8, 1, tzinfo=UTC))
        for row in shared_replay.initial_ledger(plan)
    ]
    monkeypatch.setattr(shared_month, "load_ledger", lambda spark, plan_arg, **kwargs: done)
    summary: Any = shared_month.run_ledger(object(), config)
    assert requeue_calls == ["ws_dataplatform_dev.lh_gold.dbo.gold_replay_ledger"]
    assert summary["requeued"] == [{"slice_id": "2026-08-01T07:00:00+00:00", "service": "yellow"}]


def test_progress_reports_stuck_window_and_quarantined_keys(tmp_path: Path) -> None:
    """S7: progress keeps existing counters and adds the stuck-window keys.

    Args:
        tmp_path: Temporary result directory.
    """
    plan: Any = shared_replay.ReplayPlan(
        replay_start=slot_to_aware("2026-08-01T0300"),
        replay_end=slot_to_aware("2026-08-01T0330"),
        services=("yellow", "green"),
    )
    rows: list[Any] = shared_replay.initial_ledger(plan)
    rows = shared_replay.apply_row(rows, shared_replay.quarantine(rows[0]))
    shared_month.write_progress("run-1", "accelerated", 10, [], rows, [], result_dir=str(tmp_path))
    progress: dict[str, Any] = json.loads((tmp_path / "progress.json").read_text(encoding="utf-8"))
    assert progress["processed"] == 0
    assert progress["ledger"]["quarantined"] == 1
    assert progress["stuck"] is True
    assert progress["quarantined_keys"] == [
        {
            "slice_id": slot_to_aware("2026-08-01T0300").astimezone(UTC).isoformat(),
            "service": "yellow",
        }
    ]


def test_replay_notebook_exposes_the_requeue_parameter() -> None:
    """S7: Replay_Month exposes REQUEUE_QUARANTINED and wires it into ReplayConfig."""
    source: str = NOTEBOOK.read_text(encoding="utf-8")
    assert "REQUEUE_QUARANTINED: bool = False" in source
    assert "requeue_quarantined=REQUEUE_QUARANTINED" in source
    config: Any = shared_month.ReplayConfig(
        replay_start="2026-08-01T0300",
        replay_end="2026-08-01T0600",
    )
    assert config.requeue_quarantined is False
