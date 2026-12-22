"""Regression probes for replay window coverage (S4/S7/S8)."""

from __future__ import annotations

import json
import re
import sys
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType, SimpleNamespace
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
REPLAY_TABLES: dict[str, Any] = {
    "silver_table": "ws_dataplatform_dev.lh_silver.dbo.silver_trips",
    "gold_table": "ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly",
    "daily_table": "ws_dataplatform_dev.lh_gold.dbo.gold_demand_daily",
    "ledger_table": "ws_dataplatform_dev.lh_gold.dbo.gold_replay_ledger",
    "watermark_table": "ws_dataplatform_dev.lh_gold.dbo.gold_replay_watermark",
    "clock_table": "ws_dataplatform_dev.lh_gold.dbo.gold_replay_clock",
}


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
        **REPLAY_TABLES,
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
        **REPLAY_TABLES,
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
        **REPLAY_TABLES,
    )
    assert config.requeue_quarantined is False


class _ColumnEquals:
    """Equality predicate for the fake Spark ``where`` filter."""

    def __init__(self, name: str, expected: Any) -> None:
        """Store the column name and expected value.

        Args:
            name: Column name.
            expected: Expected value.
        """
        self.name: str = name
        self.expected: Any = expected

    def matches(self, row: dict[str, Any]) -> bool:
        """Return whether a row matches the equality predicate.

        Args:
            row: Candidate row mapping.

        Returns:
            ``True`` when the column equals the expected value.
        """
        return bool(row.get(self.name) == self.expected)


class _FakeLiteral:
    """Literal value wrapper for the fake Spark functions."""

    def __init__(self, value: Any) -> None:
        """Store the literal value.

        Args:
            value: Literal value.
        """
        self.value: Any = value


class _FakeColumn:
    """Column handle supporting the equality comparisons used by ledger reads."""

    def __init__(self, name: str) -> None:
        """Store the column name.

        Args:
            name: Column name.
        """
        self.name: str = name

    def __eq__(self, other: object) -> Any:
        """Compare the column to a value or literal.

        Args:
            other: Expected value or ``_FakeLiteral``.

        Returns:
            The equality predicate.
        """
        value: Any = other.value if isinstance(other, _FakeLiteral) else other
        return _ColumnEquals(self.name, value)


def _fake_col(name: str) -> _FakeColumn:
    """Return a fake Spark column handle.

    Args:
        name: Column name.

    Returns:
        The column handle.
    """
    return _FakeColumn(name)


def _fake_lit(value: Any) -> _FakeLiteral:
    """Return a fake Spark literal.

    Args:
        value: Literal value.

    Returns:
        The literal wrapper.
    """
    return _FakeLiteral(value)


class _ReadFrame:
    """Filterable frame double for reading a fake table."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        """Store a copy of the rows.

        Args:
            rows: Rows to serve.
        """
        self._rows: list[dict[str, Any]] = [dict(row) for row in rows]

    def where(self, predicate: _ColumnEquals) -> _ReadFrame:
        """Filter rows by a predicate.

        Args:
            predicate: Column equality predicate.

        Returns:
            A frame with matching rows.
        """
        return _ReadFrame([row for row in self._rows if predicate.matches(row)])

    def collect(self) -> list[dict[str, Any]]:
        """Return the frame rows.

        Returns:
            The stored row mappings.
        """
        return self._rows


class _BackendState:
    """Shared in-memory tables for concurrent fake Spark sessions."""

    def __init__(self, tables: dict[str, list[dict[str, Any]]]) -> None:
        """Store copies of the shared tables.

        Args:
            tables: Table rows keyed by table name.
        """
        self.tables: dict[str, list[dict[str, Any]]] = {
            name: [dict(row) for row in rows] for name, rows in tables.items()
        }


class _PayloadWriter:
    """Delta writer double for payload frames."""

    def __init__(self, rows: list[dict[str, Any]], state: _BackendState) -> None:
        """Store the rows and shared backend state.

        Args:
            rows: Rows to write.
            state: Shared fake table state.
        """
        self._rows: list[dict[str, Any]] = [dict(row) for row in rows]
        self._state: _BackendState = state

    def format(self, format_name: str) -> _PayloadWriter:
        """Accept the output format.

        Args:
            format_name: Format name.

        Returns:
            This writer.
        """
        return self

    def saveAsTable(self, table: str) -> None:
        """Persist the payload rows into shared table state.

        Args:
            table: Target table name.
        """
        self._state.tables.setdefault(table, []).extend(dict(row) for row in self._rows)


class _PayloadFrame:
    """Frame double for rows staged by ``createDataFrame``."""

    def __init__(
        self,
        rows: list[dict[str, Any]],
        state: _BackendState,
        views: dict[str, list[dict[str, Any]]],
    ) -> None:
        """Store staged rows, shared state and the temp-view registry.

        Args:
            rows: Staged row payloads.
            state: Shared fake table state.
            views: Temp-view registry.
        """
        self._rows: list[dict[str, Any]] = [dict(row) for row in rows]
        self._state: _BackendState = state
        self._views: dict[str, list[dict[str, Any]]] = views

    def createOrReplaceTempView(self, view: str) -> None:
        """Register the staged rows as a temporary view.

        Args:
            view: View name.
        """
        self._views[view] = [dict(row) for row in self._rows]

    @property
    def write(self) -> _PayloadWriter:
        """Return a writer bound to the staged rows.

        Returns:
            The payload writer.
        """
        return _PayloadWriter(self._rows, self._state)


class _MemorySpark:
    """Fake Spark session over shared ledger and silver tables."""

    def __init__(self, state: _BackendState) -> None:
        """Bind the session to shared state.

        Args:
            state: Shared table state.
        """
        self.state: _BackendState = state
        self.views: dict[str, list[dict[str, Any]]] = {}
        self.statements: list[str] = []
        self.after_delete: Callable[[], None] | None = None
        self.catalog: Any = SimpleNamespace(tableExists=self._table_exists)
        self.read: Any = SimpleNamespace(table=self._read_table)

    def _table_exists(self, name: str) -> bool:
        """Return whether a fake table exists.

        Args:
            name: Table name.

        Returns:
            ``True`` when the table is in shared state.
        """
        return name in self.state.tables

    def _read_table(self, name: str) -> _ReadFrame:
        """Read rows from a fake table.

        Args:
            name: Table name.

        Returns:
            The table frame.
        """
        return _ReadFrame(self.state.tables.get(name, []))

    def createDataFrame(
        self,
        data: list[dict[str, Any]],
        schema: Any = None,
    ) -> _PayloadFrame:
        """Create a staged payload frame.

        Args:
            data: Row payloads.
            schema: Ignored schema.

        Returns:
            The staged frame.
        """
        return _PayloadFrame(data, self.state, self.views)

    def sql(self, statement: str) -> None:
        """Execute the fake ledger MERGE or silver DELETE statements.

        Args:
            statement: Spark SQL text emitted by the replay module.

        Raises:
            AssertionError: If the statement shape is unexpected.
        """
        self.statements.append(statement)
        if statement.startswith("DELETE FROM "):
            self._apply_delete(statement)
            return
        if statement.startswith("MERGE INTO "):
            self._apply_merge(statement)
            return
        raise AssertionError(f"unexpected SQL: {statement}")

    def _claim_allowed(
        self,
        target: dict[str, Any],
        source: dict[str, Any],
        lease_minutes: int,
    ) -> bool:
        """Return whether the claim MERGE guard allows replacing the target row.

        Args:
            target: Persisted row.
            source: Claim row.
            lease_minutes: Lease lifetime from the SQL statement.

        Returns:
            ``True`` when the target is claimable.
        """
        if str(target.get("status")) == "done":
            return False
        if str(target.get("status")) != "running":
            return True
        target_started: Any = target.get("started_at")
        if target_started is None:
            return True
        source_started: Any = source.get("started_at")
        if source_started is None:
            return False
        assert isinstance(target_started, datetime)
        assert isinstance(source_started, datetime)
        return shared_replay.as_utc(target_started) < shared_replay.as_utc(
            source_started
        ) - timedelta(minutes=lease_minutes)

    def _apply_merge(self, statement: str) -> None:
        """Apply a fake ledger MERGE statement to shared state.

        Args:
            statement: SQL text.

        Raises:
            AssertionError: If the statement is not a ledger MERGE shape.
        """
        match: re.Match[str] | None = re.match(
            r"MERGE INTO (\S+) AS target USING (\S+) AS source ", statement
        )
        if match is None:
            raise AssertionError(f"unexpected MERGE: {statement}")
        table_name: str = match.group(1)
        view: str = match.group(2)
        sources: list[dict[str, Any]] = [dict(row) for row in self.views[view]]
        table: list[dict[str, Any]] = self.state.tables.setdefault(table_name, [])
        is_claim: bool = "target.status <> 'done'" in statement
        is_renew: bool = "target.status = 'running'" in statement
        is_requeue: bool = "target.status = 'quarantined'" in statement
        is_write: bool = "target.run_id = source.run_id" in statement
        if not (is_claim or is_renew or is_requeue or is_write):
            raise AssertionError(f"unexpected MERGE guard: {statement}")
        lease_match: re.Match[str] | None = re.search(r"INTERVAL (\d+) MINUTES", statement)
        lease_minutes: int = int(lease_match.group(1)) if lease_match else 0
        for source in sources:
            target: dict[str, Any] | None = next(
                (
                    row
                    for row in table
                    if row.get("slice_id") == source.get("slice_id")
                    and row.get("service") == source.get("service")
                ),
                None,
            )
            if is_claim:
                if target is None:
                    table.append(dict(source))
                elif self._claim_allowed(target, source, lease_minutes):
                    target.clear()
                    target.update(source)
            elif is_renew:
                if (
                    target is not None
                    and str(target.get("status")) == "running"
                    and str(target.get("run_id")) == str(source.get("run_id"))
                ):
                    target.clear()
                    target.update(source)
            elif is_requeue:
                if target is not None and str(target.get("status")) == "quarantined":
                    target.clear()
                    target.update(source)
            elif target is None:
                table.append(dict(source))
            elif str(target.get("run_id")) == str(source.get("run_id")):
                target.clear()
                target.update(source)

    def _apply_delete(self, statement: str) -> None:
        """Apply the silver slice DELETE to shared state.

        Args:
            statement: SQL text.

        Raises:
            AssertionError: If the statement is not the silver delete shape.
        """
        match: re.Match[str] | None = re.match(
            r"DELETE FROM (\S+) WHERE service = '([^']+)' "
            r"AND year_month IN \(([^)]*)\) "
            r"AND pickup_ts >= TIMESTAMP '([^']+)' "
            r"AND pickup_ts < TIMESTAMP '([^']+)'$",
            statement,
        )
        if match is None:
            raise AssertionError(f"unexpected DELETE: {statement}")
        table_name: str = match.group(1)
        service: str = match.group(2)
        months: set[str] = set(re.findall(r"'([^']+)'", match.group(3)))
        start: datetime = datetime.fromisoformat(match.group(4))
        end: datetime = datetime.fromisoformat(match.group(5))
        table: list[dict[str, Any]] = self.state.tables.get(table_name, [])
        self.state.tables[table_name] = [
            row
            for row in table
            if not (
                row.get("service") == service
                and row.get("year_month") in months
                and isinstance(row.get("pickup_ts"), datetime)
                and start <= row["pickup_ts"] < end
            )
        ]
        if self.after_delete is not None:
            self.after_delete()


class _CanonicalDistinct:
    """Distinct year-month result for the fake canonical frame."""

    def __init__(self, values: list[str]) -> None:
        """Store the distinct values.

        Args:
            values: Distinct year_month values.
        """
        self._values: list[str] = values

    def collect(self) -> list[dict[str, str]]:
        """Return the distinct values as row mappings.

        Returns:
            One mapping per distinct year_month.
        """
        return [{"year_month": value} for value in self._values]


class _CanonicalSelection:
    """Selected column result for the fake canonical frame."""

    def __init__(self, values: list[str]) -> None:
        """Store the selected values.

        Args:
            values: Column values.
        """
        self._values: list[str] = values

    def distinct(self) -> _CanonicalDistinct:
        """Return the distinct selected values.

        Returns:
            The distinct result.
        """
        return _CanonicalDistinct(sorted(set(self._values)))


class _CanonicalWriter:
    """Delta writer double for the fake canonical frame."""

    def __init__(self, rows: list[dict[str, Any]], state: _BackendState) -> None:
        """Store rows and the shared table state.

        Args:
            rows: Canonical rows to write.
            state: Shared fake table state.
        """
        self._rows: list[dict[str, Any]] = [dict(row) for row in rows]
        self._state: _BackendState = state

    def mode(self, write_mode: str) -> _CanonicalWriter:
        """Accept the write mode.

        Args:
            write_mode: Write mode name.

        Returns:
            This writer.
        """
        return self

    def partitionBy(self, *columns: str) -> _CanonicalWriter:
        """Accept the partition columns.

        Args:
            *columns: Partition column names.

        Returns:
            This writer.
        """
        return self

    def format(self, format_name: str) -> _CanonicalWriter:
        """Accept the output format.

        Args:
            format_name: Format name.

        Returns:
            This writer.
        """
        return self

    def saveAsTable(self, table: str) -> None:
        """Append the canonical rows into shared table state.

        Args:
            table: Target table name.
        """
        self._state.tables.setdefault(table, []).extend(dict(row) for row in self._rows)


class _CanonicalFrame:
    """Fake canonical frame supporting ``write_silver`` operations."""

    def __init__(self, rows: list[dict[str, Any]], state: _BackendState) -> None:
        """Store canonical rows and shared state.

        Args:
            rows: Canonical row mappings.
            state: Shared fake table state.
        """
        self.rows: list[dict[str, Any]] = [dict(row) for row in rows]
        self.state: _BackendState = state

    def coalesce(self, partitions: int) -> _CanonicalFrame:
        """Return the frame unchanged.

        Args:
            partitions: Requested partition count.

        Returns:
            This frame.
        """
        return self

    def count(self) -> int:
        """Return the canonical row count.

        Returns:
            The number of rows.
        """
        return len(self.rows)

    def select(self, column: str) -> _CanonicalSelection:
        """Select one column from the frame.

        Args:
            column: Column name.

        Returns:
            The selected column result.
        """
        return _CanonicalSelection([str(row[column]) for row in self.rows])

    @property
    def write(self) -> _CanonicalWriter:
        """Return a writer bound to the canonical rows.

        Returns:
            The canonical writer.
        """
        return _CanonicalWriter(self.rows, self.state)


class _FakeDateTime:
    """Controllable replacement for the replay module's ``datetime`` symbol."""

    current: datetime = datetime(2026, 8, 1, tzinfo=UTC)

    @classmethod
    def now(cls, tz: Any = None) -> datetime:
        """Return the configured current time in the requested timezone.

        Args:
            tz: Optional target timezone.

        Returns:
            The configured instant, converted when ``tz`` is given.
        """
        return cls.current if tz is None else cls.current.astimezone(tz)


def _install_fake_pyspark(monkeypatch: pytest.MonkeyPatch) -> None:
    """Install a minimal fake ``pyspark.sql.functions`` module.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    pyspark_module: Any = ModuleType("pyspark")
    sql_module: Any = ModuleType("pyspark.sql")
    functions_module: Any = ModuleType("pyspark.sql.functions")
    functions_module.col = _fake_col
    functions_module.lit = _fake_lit
    sql_module.functions = functions_module
    pyspark_module.sql = sql_module
    monkeypatch.setitem(sys.modules, "pyspark", pyspark_module)
    monkeypatch.setitem(sys.modules, "pyspark.sql", sql_module)
    monkeypatch.setitem(sys.modules, "pyspark.sql.functions", functions_module)


def _single_slot_ledger(service: str = "yellow") -> Any:
    """Build the pending ledger row of a one-slot plan.

    Args:
        service: Channel name.

    Returns:
        The pending ledger row.
    """
    plan: Any = shared_replay.ReplayPlan(
        replay_start=slot_to_aware("2026-08-01T0000"),
        replay_end=slot_to_aware("2026-08-01T0000"),
        services=(service,),
    )
    return shared_replay.initial_ledger(plan)[0]


def test_claim_and_renew_keep_exclusive_ownership_until_lease_expiry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A live lease blocks a second claim; expiry reclaims and guards renewal.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    _install_fake_pyspark(monkeypatch)
    pending: Any = _single_slot_ledger()
    ledger_table: str = "gold_replay_ledger"
    start: datetime = shared_replay.as_utc(pending.slice_id)
    state: _BackendState = _BackendState({ledger_table: [shared_replay.ledger_payload(pending)]})
    spark_a: _MemorySpark = _MemorySpark(state)
    spark_b: _MemorySpark = _MemorySpark(state)
    monkeypatch.setattr(shared_month, "ledger_schema", lambda: None)
    candidate_a: Any = shared_replay.mark_running(pending, run_id="run-a", now=start)
    assert (
        shared_month.claim_ledger(spark_a, candidate_a, ledger_table=ledger_table, lease_minutes=15)
        is True
    )
    assert state.tables[ledger_table][0]["run_id"] == "run-a"
    live_b: Any = shared_replay.mark_running(
        pending, run_id="run-b", now=start + timedelta(minutes=10)
    )
    assert (
        shared_month.claim_ledger(spark_b, live_b, ledger_table=ledger_table, lease_minutes=15)
        is False
    )
    assert state.tables[ledger_table][0]["run_id"] == "run-a"
    renewed: Any = shared_replay.renew_lease(
        candidate_a, run_id="run-a", now=start + timedelta(minutes=5)
    )
    assert shared_month.renew_ledger(spark_a, renewed, ledger_table=ledger_table) is True
    assert state.tables[ledger_table][0]["started_at"] == start + timedelta(minutes=5)
    foreign: Any = shared_replay.mark_running(
        pending, run_id="run-b", now=start + timedelta(minutes=6)
    )
    assert shared_month.renew_ledger(spark_b, foreign, ledger_table=ledger_table) is False
    assert state.tables[ledger_table][0]["run_id"] == "run-a"
    expired_b: Any = shared_replay.mark_running(
        pending, run_id="run-b", now=start + timedelta(minutes=21)
    )
    assert (
        shared_month.claim_ledger(spark_b, expired_b, ledger_table=ledger_table, lease_minutes=15)
        is True
    )
    assert state.tables[ledger_table][0]["run_id"] == "run-b"
    assert shared_month.ledger_renew_sql("tbl", "view") == (
        "MERGE INTO tbl AS target USING view AS source "
        "ON target.slice_id = source.slice_id "
        "AND target.service = source.service "
        "WHEN MATCHED AND target.status = 'running' "
        "AND target.run_id = source.run_id "
        "THEN UPDATE SET *"
    )


def test_active_slice_renews_its_lease_while_processing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A long slice renews its lease at each stage so a peer cannot reclaim it.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    _install_fake_pyspark(monkeypatch)
    pending: Any = _single_slot_ledger()
    ledger_table: str = "gold_replay_ledger"
    start: datetime = shared_replay.as_utc(pending.slice_id)
    state: _BackendState = _BackendState({ledger_table: [shared_replay.ledger_payload(pending)]})
    spark_a: _MemorySpark = _MemorySpark(state)
    spark_b: _MemorySpark = _MemorySpark(state)
    monkeypatch.setattr(shared_month, "ledger_schema", lambda: None)
    _FakeDateTime.current = start + timedelta(minutes=10)
    monkeypatch.setattr(shared_month, "datetime", _FakeDateTime)
    candidate_a: Any = shared_replay.mark_running(pending, run_id="run-a", now=start)
    assert (
        shared_month.claim_ledger(spark_a, candidate_a, ledger_table=ledger_table, lease_minutes=15)
        is True
    )
    events: list[str] = []

    def fake_write_silver(
        spark: Any,
        service: str,
        label: str,
        frame: Any,
        *,
        silver_table: str,
        slice_minutes: int = 15,
        assert_owned: Callable[[], None] | None = None,
    ) -> int:
        """Exercise the ownership callback and attempt a concurrent claim.

        Args:
            spark: Active fake Spark session.
            service: Channel name.
            label: Slot label.
            frame: Fake slice frame.
            silver_table: Target silver table name.
            slice_minutes: Slot width in minutes.
            assert_owned: Ownership callback passed by the runner.

        Returns:
            A fixed silver row count.
        """
        assert assert_owned is not None
        _FakeDateTime.current = start + timedelta(minutes=16)
        assert_owned()
        competitor: Any = shared_replay.mark_running(
            pending, run_id="run-b", now=start + timedelta(minutes=17)
        )
        reclaimed: bool = shared_month.claim_ledger(
            spark_b,
            competitor,
            ledger_table=ledger_table,
            lease_minutes=15,
        )
        events.append("reclaimed" if reclaimed else "blocked")
        return 3

    config: Any = shared_month.ReplayConfig(
        replay_start="2026-08-01T0000",
        replay_end="2026-08-01T0000",
        services="yellow",
        **{**REPLAY_TABLES, "silver_table": "silver_trips", "ledger_table": ledger_table},
    )
    monkeypatch.setattr(shared_month, "read_slice", lambda *args, **kwargs: object())
    monkeypatch.setattr(shared_month, "write_silver", fake_write_silver)
    monkeypatch.setattr(shared_month, "read_watermark", lambda *args, **kwargs: None)
    monkeypatch.setattr(shared_month, "unfinished_horizon", lambda *args, **kwargs: None)
    monkeypatch.setattr(shared_month, "hours_from_watermark", lambda *args, **kwargs: [])
    result: Any = shared_month.process_row(spark_a, candidate_a, "run-a", config=config)
    assert events == ["blocked"]
    assert result["silver_rows"] == 3
    assert result["slice_id"] == shared_replay.as_utc(pending.slice_id).isoformat()
    persisted: dict[str, Any] = state.tables[ledger_table][0]
    assert persisted["run_id"] == "run-a"
    assert persisted["status"] == "running"
    assert persisted["started_at"] == start + timedelta(minutes=16)
    renewals: int = sum(
        1 for statement in spark_a.statements if "target.status = 'running'" in statement
    )
    assert renewals >= 2


def test_concurrent_claim_and_stale_writer_cannot_duplicate_silver_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A reclaimed owner cannot append after the new owner writes the same slice.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    _install_fake_pyspark(monkeypatch)
    pending: Any = _single_slot_ledger()
    ledger_table: str = "gold_replay_ledger"
    silver_table: str = "silver_trips"
    label: str = "2026-08-01T0000"
    start: datetime = shared_replay.as_utc(pending.slice_id)
    stale_rows: list[dict[str, Any]] = [
        {
            "service": "yellow",
            "year_month": "2026-08",
            "pickup_ts": datetime(2026, 8, 1, 0, 1),
        },
        {
            "service": "yellow",
            "year_month": "2026-08",
            "pickup_ts": datetime(2026, 8, 1, 0, 7),
        },
    ]
    canonical_rows: list[dict[str, Any]] = [
        {
            "service": "yellow",
            "year_month": "2026-08",
            "pickup_ts": datetime(2026, 8, 1, 0, 2),
        },
        {
            "service": "yellow",
            "year_month": "2026-08",
            "pickup_ts": datetime(2026, 8, 1, 0, 5),
        },
        {
            "service": "yellow",
            "year_month": "2026-08",
            "pickup_ts": datetime(2026, 8, 1, 0, 9),
        },
    ]
    state: _BackendState = _BackendState(
        {
            ledger_table: [shared_replay.ledger_payload(pending)],
            silver_table: stale_rows,
        }
    )
    spark_a: _MemorySpark = _MemorySpark(state)
    spark_b: _MemorySpark = _MemorySpark(state)
    monkeypatch.setattr(shared_month, "ledger_schema", lambda: None)
    monkeypatch.setattr(
        shared_month,
        "canonical_frame",
        lambda frame, service: _CanonicalFrame(canonical_rows, state),
    )
    candidate_a: Any = shared_replay.mark_running(pending, run_id="run-a", now=start)
    assert (
        shared_month.claim_ledger(spark_a, candidate_a, ledger_table=ledger_table, lease_minutes=15)
        is True
    )
    reclaim_time: datetime = start + timedelta(minutes=32)
    candidate_b: Any = shared_replay.mark_running(pending, run_id="run-b", now=reclaim_time)
    a_calls: list[int] = [0]

    def guard_a() -> None:
        """Renew run-a's lease or fail after run-b reclaims the row."""
        offset: int = 10 if a_calls[0] == 0 else 16
        a_calls[0] += 1
        renewed: Any = shared_replay.renew_lease(
            candidate_a, run_id="run-a", now=start + timedelta(minutes=offset)
        )
        if not shared_month.renew_ledger(spark_a, renewed, ledger_table=ledger_table):
            raise RuntimeError("lease ownership lost for run-a")

    def guard_b() -> None:
        """Renew run-b's lease and require ownership."""
        renewed: Any = shared_replay.renew_lease(candidate_b, run_id="run-b", now=reclaim_time)
        if not shared_month.renew_ledger(spark_b, renewed, ledger_table=ledger_table):
            raise RuntimeError("lease ownership lost for run-b")

    def reclaim_and_write() -> None:
        """Reclaim the expired lease and write the slice as the new owner."""
        assert (
            shared_month.claim_ledger(
                spark_b,
                candidate_b,
                ledger_table=ledger_table,
                lease_minutes=15,
            )
            is True
        )
        shared_month.write_silver(
            spark_b,
            "yellow",
            label,
            frame=object(),
            silver_table=silver_table,
            assert_owned=guard_b,
        )

    spark_a.after_delete = reclaim_and_write
    with pytest.raises(RuntimeError, match="lease ownership lost"):
        shared_month.write_silver(
            spark_a,
            "yellow",
            label,
            frame=object(),
            silver_table=silver_table,
            assert_owned=guard_a,
        )
    assert state.tables[silver_table] == canonical_rows
    assert state.tables[ledger_table][0]["run_id"] == "run-b"
    assert state.tables[ledger_table][0]["started_at"] == reclaim_time
    shared_month.write_silver(
        spark_b,
        "yellow",
        label,
        frame=object(),
        silver_table=silver_table,
        assert_owned=guard_b,
    )
    assert state.tables[silver_table] == canonical_rows


def test_write_silver_without_guard_replaces_the_slice_idempotently(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Manual slice writes keep delete-then-append without duplicating rows.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    silver_table: str = "silver_trips"
    stale_rows: list[dict[str, Any]] = [
        {
            "service": "yellow",
            "year_month": "2026-08",
            "pickup_ts": datetime(2026, 8, 1, 0, 7),
        }
    ]
    canonical_rows: list[dict[str, Any]] = [
        {
            "service": "yellow",
            "year_month": "2026-08",
            "pickup_ts": datetime(2026, 8, 1, 0, 5),
        }
    ]
    state: _BackendState = _BackendState({silver_table: stale_rows})
    spark: _MemorySpark = _MemorySpark(state)
    monkeypatch.setattr(
        shared_month,
        "canonical_frame",
        lambda frame, service: _CanonicalFrame(canonical_rows, state),
    )
    first: int = shared_month.write_silver(
        spark,
        "yellow",
        "2026-08-01T0000",
        frame=object(),
        silver_table=silver_table,
    )
    assert first == 1
    assert state.tables[silver_table] == canonical_rows
    second: int = shared_month.write_silver(
        spark,
        "yellow",
        "2026-08-01T0000",
        frame=object(),
        silver_table=silver_table,
    )
    assert second == 1
    assert state.tables[silver_table] == canonical_rows


class _ValidationExpr:
    """Chainable expression stub for the validation query builder."""

    def cast(self, data_type: str) -> _ValidationExpr:
        """Accept a cast and return this expression.

        Args:
            data_type: Target Spark SQL type name.

        Returns:
            This expression stub.
        """
        return self

    def alias(self, name: str) -> _ValidationExpr:
        """Accept an output alias and return this expression.

        Args:
            name: Output column name.

        Returns:
            This expression stub.
        """
        return self

    def __ge__(self, other: object) -> Any:
        """Accept a greater-or-equal filter predicate.

        Args:
            other: Right-hand expression or literal.

        Returns:
            This expression stub.
        """
        return self

    def __le__(self, other: object) -> Any:
        """Accept a less-or-equal filter predicate.

        Args:
            other: Right-hand expression or literal.

        Returns:
            This expression stub.
        """
        return self

    def __lt__(self, other: object) -> Any:
        """Accept a less-than filter predicate.

        Args:
            other: Right-hand expression or literal.

        Returns:
            This expression stub.
        """
        return self


class _ValidationFrame:
    """Chainable frame stub that yields configured validation mismatches."""

    def __init__(self, mismatched: list[dict[str, Any]]) -> None:
        """Store the mismatch rows returned by ``collect``.

        Args:
            mismatched: Rows a validation scan would report.
        """
        self.mismatched: list[dict[str, Any]] = mismatched

    def where(self, predicate: Any) -> _ValidationFrame:
        """Ignore a filter predicate.

        Args:
            predicate: Ignored filter expression.

        Returns:
            This frame stub.
        """
        return self

    def withColumn(self, name: str, expression: Any) -> _ValidationFrame:
        """Ignore a derived column.

        Args:
            name: Column name.
            expression: Column expression.

        Returns:
            This frame stub.
        """
        return self

    def groupBy(self, *columns: str) -> _ValidationFrame:
        """Ignore a grouping.

        Args:
            *columns: Grouping column names.

        Returns:
            This frame stub.
        """
        return self

    def agg(self, *expressions: Any) -> _ValidationFrame:
        """Ignore aggregations.

        Args:
            *expressions: Aggregate expressions.

        Returns:
            This frame stub.
        """
        return self

    def select(self, *columns: Any) -> _ValidationFrame:
        """Ignore a projection.

        Args:
            *columns: Selected columns or expressions.

        Returns:
            This frame stub.
        """
        return self

    def join(self, other: Any, on: Any, how: str) -> _ValidationFrame:
        """Ignore a join.

        Args:
            other: Right-hand frame.
            on: Join keys.
            how: Join type.

        Returns:
            This frame stub.
        """
        return self

    def fillna(self, value: Any, subset: Any = None) -> _ValidationFrame:
        """Ignore a null fill.

        Args:
            value: Replacement value.
            subset: Optional column subset.

        Returns:
            This frame stub.
        """
        return self

    def limit(self, count: int) -> _ValidationFrame:
        """Ignore a row limit.

        Args:
            count: Row limit.

        Returns:
            This frame stub.
        """
        return self

    def collect(self) -> list[dict[str, Any]]:
        """Return the configured mismatch rows.

        Returns:
            Copies of the mismatch rows.
        """
        return [dict(row) for row in self.mismatched]


class _ValidationSpark:
    """Spark stand-in serving validation scans and recording every call."""

    def __init__(self, mismatched: list[dict[str, Any]]) -> None:
        """Store the mismatch rows and call recorders.

        Args:
            mismatched: Rows a validation scan would report.
        """
        self.mismatched: list[dict[str, Any]] = mismatched
        self.parquet_reads: list[str] = []
        self.tables: list[str] = []
        self.table_exists_calls: list[str] = []
        self.catalog: Any = SimpleNamespace(tableExists=self._table_exists)
        self.read: Any = SimpleNamespace(parquet=self._parquet)

    def _table_exists(self, name: str) -> bool:
        """Record a table existence check and report it present.

        Args:
            name: Table name.

        Returns:
            Always ``True``.
        """
        self.table_exists_calls.append(name)
        return True

    def _parquet(self, path: str) -> _ValidationFrame:
        """Record a parquet read and return a mismatch frame.

        Args:
            path: Replay root path.

        Returns:
            A frame whose rows are the configured mismatches.
        """
        self.parquet_reads.append(path)
        return _ValidationFrame(self.mismatched)

    def table(self, name: str) -> _ValidationFrame:
        """Record a table read and return a mismatch frame.

        Args:
            name: Table name.

        Returns:
            A frame whose rows are the configured mismatches.
        """
        self.tables.append(name)
        return _ValidationFrame(self.mismatched)


def _install_validation_pyspark(
    monkeypatch: pytest.MonkeyPatch,
    literals: list[Any],
) -> None:
    """Install a minimal fake ``pyspark.sql.functions`` for validation probes.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        literals: Sink collecting every literal passed to ``lit``.
    """

    def lit(value: Any) -> Any:
        """Record a literal value.

        Args:
            value: Literal value.

        Returns:
            A placeholder expression stub.
        """
        literals.append(value)
        return _ValidationExpr()

    functions: Any = SimpleNamespace(
        col=lambda name: _ValidationExpr(),
        lit=lit,
        date_trunc=lambda fmt, column: _ValidationExpr(),
        count=lambda column: _ValidationExpr(),
    )
    pyspark_module: Any = ModuleType("pyspark")
    sql_module: Any = ModuleType("pyspark.sql")
    functions_module: Any = ModuleType("pyspark.sql.functions")
    functions_module.col = functions.col
    functions_module.lit = functions.lit
    functions_module.date_trunc = functions.date_trunc
    functions_module.count = functions.count
    sql_module.functions = functions_module
    pyspark_module.sql = sql_module
    monkeypatch.setitem(sys.modules, "pyspark", pyspark_module)
    monkeypatch.setitem(sys.modules, "pyspark.sql", sql_module)
    monkeypatch.setitem(sys.modules, "pyspark.sql.functions", functions_module)


def _patch_validation_io(
    monkeypatch: pytest.MonkeyPatch,
    mismatched: list[dict[str, Any]],
) -> None:
    """Make validation source checks succeed and return mismatch frames.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        mismatched: Rows a validation scan would report.
    """
    monkeypatch.setattr(
        shared_month,
        "os",
        SimpleNamespace(path=SimpleNamespace(exists=lambda path: True)),
    )
    monkeypatch.setattr(
        shared_month,
        "canonical_frame",
        lambda frame, service: _ValidationFrame(mismatched),
    )


def test_partial_cycle_skips_full_window_scan_and_unfinalized_mismatches(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#217: a partial ledger cycle neither scans the month nor reports future hours.

    Args:
        tmp_path: Temporary result directory.
        monkeypatch: Pytest monkeypatch fixture.
    """
    literals: list[Any] = []
    _install_validation_pyspark(monkeypatch, literals)
    mismatched: list[dict[str, Any]] = [
        {
            "pickup_hour": datetime(2026, 8, 1, 6, 0),
            "source_trips": 4,
            "gold_trips": 0,
        }
    ]
    _patch_validation_io(monkeypatch, mismatched)
    spark: _ValidationSpark = _ValidationSpark(mismatched)
    config: Any = shared_month.ReplayConfig(
        replay_start="2026-08-01T0300",
        replay_end="2026-08-01T0600",
        services="yellow",
        mode="accelerated",
        max_slices=1,
        result_dir=str(tmp_path),
        **REPLAY_TABLES,
    )
    plan: Any = shared_month.build_plan(config)
    ledger: list[Any] = shared_replay.initial_ledger(plan)

    def fake_process(
        spark_arg: Any,
        row: Any,
        run_id: str,
        *,
        config: Any,
    ) -> dict[str, Any]:
        """Return a minimal slice result without touching Spark.

        Args:
            spark_arg: Ignored Spark session.
            row: Claimed ledger row.
            run_id: Cycle run identifier.
            config: Replay configuration.

        Returns:
            A minimal slice result with its ledger key.
        """
        return {
            "slice_id": shared_replay.as_utc(row.slice_id).isoformat(),
            "service": row.service,
            "silver_rows": 1,
            "gold_rows": 1,
        }

    monkeypatch.setattr(shared_month, "load_ledger", lambda spark_arg, plan_arg, **kwargs: ledger)
    monkeypatch.setattr(shared_month, "claim_ledger", lambda *args, **kwargs: True)
    monkeypatch.setattr(shared_month, "write_ledger", lambda *args, **kwargs: None)
    monkeypatch.setattr(shared_month, "write_clock", lambda *args, **kwargs: None)
    monkeypatch.setattr(shared_month, "process_row", fake_process)
    summary: Any = shared_month.run_ledger(spark, config)
    assert summary["complete"] is False
    assert len(summary["processed"]) == 1
    assert spark.table_exists_calls == []
    assert spark.parquet_reads == []
    assert spark.tables == []
    assert summary["post_run_validation"] == {
        "ok": True,
        "missing": [],
        "quarantined_keys": [],
        "incomplete_hours": [],
    }
    assert summary["status"] == "ok"


def test_quarantined_partial_window_reports_incomplete_hours_without_scan(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#217: an incomplete quarantined window reports incomplete hours without scanning.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    literals: list[Any] = []
    _install_validation_pyspark(monkeypatch, literals)
    mismatched: list[dict[str, Any]] = [
        {
            "pickup_hour": datetime(2026, 8, 1, 4, 0),
            "source_trips": 2,
            "gold_trips": 0,
        }
    ]
    _patch_validation_io(monkeypatch, mismatched)
    spark: _ValidationSpark = _ValidationSpark(mismatched)
    plan: Any = shared_replay.ReplayPlan(
        replay_start=slot_to_aware("2026-08-01T0300"),
        replay_end=slot_to_aware("2026-08-01T0600"),
        services=("yellow",),
    )
    ledger: list[Any] = shared_replay.initial_ledger(plan)
    ledger = shared_replay.apply_row(ledger, shared_replay.quarantine(ledger[0]))
    config: Any = shared_month.ReplayConfig(
        replay_start="2026-08-01T0300",
        replay_end="2026-08-01T0600",
        services="yellow",
        **REPLAY_TABLES,
    )
    result: Any = shared_month.validate_replay_window(spark, plan, config=config, ledger=ledger)
    assert spark.table_exists_calls == []
    assert spark.parquet_reads == []
    assert spark.tables == []
    assert result["missing"] == []
    assert result["ok"] is False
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
            "through_hour": "2026-08-01T03:00:00",
            "hour_count": 1,
        }
    ]


def test_completed_window_validates_the_full_replay_month(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """#217: completing the window validates the full month and reports mismatches.

    Args:
        tmp_path: Temporary result directory.
        monkeypatch: Pytest monkeypatch fixture.
    """
    literals: list[Any] = []
    _install_validation_pyspark(monkeypatch, literals)
    mismatched: list[dict[str, Any]] = [
        {
            "pickup_hour": datetime(2026, 8, 31, 23, 0),
            "source_trips": 5,
            "gold_trips": 0,
        }
    ]
    _patch_validation_io(monkeypatch, mismatched)
    spark: _ValidationSpark = _ValidationSpark(mismatched)
    config: Any = shared_month.ReplayConfig(
        replay_start="2026-08-01T0300",
        replay_end="2026-08-01T0300",
        services="yellow",
        mode="slot",
        result_dir=str(tmp_path),
        **REPLAY_TABLES,
    )
    plan: Any = shared_month.build_plan(config)
    ledger: list[Any] = shared_replay.initial_ledger(plan)

    def fake_load(spark_arg: Any, plan_arg: Any, **kwargs: Any) -> list[Any]:
        """Return the initial pending ledger.

        Args:
            spark_arg: Ignored Spark session.
            plan_arg: Ignored replay plan.
            **kwargs: Ignored loader options.

        Returns:
            The pending ledger rows.
        """
        return list(ledger)

    def fake_process(
        spark_arg: Any,
        row: Any,
        run_id: str,
        *,
        config: Any,
    ) -> dict[str, Any]:
        """Return a minimal slice result for the final ledger row.

        Args:
            spark_arg: Ignored Spark session.
            row: Claimed ledger row.
            run_id: Cycle run identifier.
            config: Replay configuration.

        Returns:
            A minimal slice result with its ledger key.
        """
        return {
            "slice_id": shared_replay.as_utc(row.slice_id).isoformat(),
            "service": row.service,
            "silver_rows": 1,
            "gold_rows": 1,
        }

    monkeypatch.setattr(shared_month, "load_ledger", fake_load)
    monkeypatch.setattr(shared_month, "claim_ledger", lambda *args, **kwargs: True)
    monkeypatch.setattr(shared_month, "write_ledger", lambda *args, **kwargs: None)
    monkeypatch.setattr(shared_month, "write_clock", lambda *args, **kwargs: None)
    monkeypatch.setattr(shared_month, "process_row", fake_process)
    summary: Any = shared_month.run_ledger(spark, config)
    assert summary["complete"] is True
    assert spark.table_exists_calls == [config.gold_table]
    assert spark.parquet_reads == [f"{config.replay_root}/yellow"]
    assert datetime(2026, 8, 1, 0, 0) in literals
    assert datetime(2026, 8, 31, 23, 0) in literals
    assert summary["post_run_validation"] == {
        "ok": False,
        "missing": [
            {
                "service": "yellow",
                "pickup_hour": "2026-08-31 23:00:00",
                "source_trips": 5,
                "gold_trips": 0,
            }
        ],
        "quarantined_keys": [],
        "incomplete_hours": [],
    }
    assert summary["status"] == "partial"


def test_replay_month_sql_builders_validate_table_and_view_identifiers() -> None:
    """S39: every replay-month SQL builder rejects unsafe table and view names."""
    builders: list[Callable[[str, str], str]] = [
        shared_month.ledger_write_sql,
        shared_month.ledger_renew_sql,
        shared_month.ledger_requeue_sql,
        shared_month.watermark_merge_sql,
        shared_month.clock_merge_sql,
        shared_month.daily_merge_sql,
    ]
    for builder in builders:
        with pytest.raises(ValueError, match="invalid table name"):
            builder("gold_replay_ledger; DROP TABLE x", "view")
        with pytest.raises(ValueError, match="invalid view"):
            builder("gold_replay_ledger", "view; DROP TABLE x")
    with pytest.raises(ValueError, match="invalid table name"):
        shared_month.ledger_claim_sql("gold_replay_ledger; DROP TABLE x", "view", 15)
    with pytest.raises(ValueError, match="invalid view"):
        shared_month.ledger_claim_sql("gold_replay_ledger", "view; DROP TABLE x", 15)
    with pytest.raises(ValueError, match="invalid lease_minutes"):
        shared_month.ledger_claim_sql("gold_replay_ledger", "view", -1)
    injected_lease: Any = "15; DROP TABLE x"
    with pytest.raises(ValueError, match="invalid lease_minutes"):
        shared_month.ledger_claim_sql("gold_replay_ledger", "view", injected_lease)


def test_replay_config_and_adapters_validate_identifiers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """S39: replay config and Spark adapters reject unsafe names when called directly.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    with pytest.raises(ValueError, match="silver_table"):
        shared_month.ReplayConfig(
            replay_start="2026-08-01T0000",
            replay_end="2026-08-01T0030",
            **{**REPLAY_TABLES, "silver_table": "silver_trips; DROP TABLE x"},
        )
    _install_fake_pyspark(monkeypatch)
    spark: Any = SimpleNamespace(
        catalog=SimpleNamespace(tableExists=lambda name: False),
    )
    with pytest.raises(ValueError, match="invalid table name"):
        shared_month.read_watermark(spark, "yellow", watermark_table="watermark; DROP TABLE x")
    with pytest.raises(ValueError, match="invalid service"):
        shared_month.read_watermark(spark, "tram", watermark_table="gold_replay_watermark")
    plan: Any = shared_replay.ReplayPlan(
        replay_start=slot_to_aware("2026-08-01T0000"),
        replay_end=slot_to_aware("2026-08-01T0000"),
        services=("yellow",),
    )
    with pytest.raises(ValueError, match="invalid table name"):
        shared_month.load_ledger(
            spark,
            plan,
            ledger_table="gold_replay_ledger; DROP TABLE x",
            retry_cap=3,
        )
    with pytest.raises(ValueError, match="invalid table name"):
        shared_month.unfinished_horizon(
            spark,
            "yellow",
            "2026-08-01T0000",
            ledger_table="gold_replay_ledger; DROP TABLE x",
        )
    monkeypatch.setattr(
        shared_month,
        "canonical_frame",
        lambda frame, service: pytest.fail("canonical_frame must not run for an invalid table"),
    )
    with pytest.raises(ValueError, match="invalid table name"):
        shared_month.write_silver(
            spark,
            "yellow",
            "2026-08-01T0000",
            frame=object(),
            silver_table="silver_trips; DROP TABLE x",
        )
