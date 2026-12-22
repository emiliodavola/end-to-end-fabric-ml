"""Tests for the interval evaluation clock alignment."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import dashboard
import evaluate_intervals
import pandas as pd
import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.engine import Engine

from fabric_forecast.intervals import add_calendar_columns, interval_metrics


def _capture_sql(engine: Engine) -> list[str]:
    """Capture raw SQL statements executed against an engine.

    Args:
        engine: Engine to observe.

    Returns:
        A list that is appended with each executed statement.
    """
    statements: list[str] = []

    def _listener(
        conn: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        """Record one executed statement.

        Args:
            conn: DBAPI connection wrapper.
            cursor: DBAPI cursor.
            statement: Executed SQL text.
            parameters: Bind parameters.
            context: SQLAlchemy execution context.
            executemany: Whether the call used executemany.
        """
        statements.append(statement)

    event.listen(engine, "before_cursor_execute", _listener)
    return statements


PREDICTIONS_DDL: str = """
CREATE TABLE gold_predictions (
    origin TEXT,
    series TEXT,
    level TEXT,
    h INTEGER,
    target_start_utc TEXT,
    target_end_utc TEXT,
    target_start_local TEXT,
    target_end_local TEXT,
    y_hat REAL,
    lo_85 REAL,
    hi_85 REAL,
    lo_90 REAL,
    hi_90 REAL,
    variant TEXT,
    reconciliation TEXT,
    created_at TEXT
)
"""

DEMAND_DDL: str = """
CREATE TABLE gold_demand_hourly (
    service TEXT,
    pickup_hour TEXT,
    trips INTEGER
)
"""

ORIGIN: str = "2026-08-01 04:00:00"


def _engine(tmp_path: Path) -> Engine:
    """Build a SQLite fixture with UTC target bounds and New York local actuals.

    Args:
        tmp_path: Temporary directory fixture.

    Returns:
        Result of ``_engine``.
    """
    engine: Engine = create_engine(f"sqlite:///{tmp_path / 'intervals.db'}")
    with engine.begin() as connection:
        connection.execute(text(PREDICTIONS_DDL))
        connection.execute(text(DEMAND_DDL))
        for series in ("yellow", "total"):
            for h in (0, 1):
                start_utc: str = f"2026-08-01 0{4 + h}:00:00"
                end_utc: str = f"2026-08-01 0{5 + h}:00:00"
                connection.execute(
                    text(
                        "INSERT INTO gold_predictions VALUES ("
                        ":origin, :series, 'hour', :h, :start_utc, :end_utc, "
                        ":start_utc, :end_utc, 10.0, 5.0, 15.0, 4.0, 16.0, 'reconciled', "
                        "'bottom_up', '2026-08-01T02:00:00')"
                    ),
                    {
                        "origin": ORIGIN,
                        "series": series,
                        "h": h,
                        "start_utc": start_utc,
                        "end_utc": end_utc,
                    },
                )
        connection.execute(
            text("INSERT INTO gold_demand_hourly VALUES (:service, :pickup_hour, :trips)"),
            [
                {"service": "yellow", "pickup_hour": "2026-08-01 00:00:00", "trips": 10},
                {"service": "yellow", "pickup_hour": "2026-08-01 01:00:00", "trips": 20},
            ],
        )
    return engine


def test_load_evaluation_frame_aligns_utc_bounds_to_new_york_local(
    tmp_path: Path,
) -> None:
    """UTC target bounds join to the New York local pickup hours, not a 4h shift.

    Args:
        tmp_path: Temporary directory fixture.
    """
    engine: Engine = _engine(tmp_path)
    frame: pd.DataFrame = evaluate_intervals.load_evaluation_frame(
        engine, schema="main", origin=ORIGIN
    )
    assert len(frame) == 4
    yellow: pd.DataFrame = (
        frame.loc[frame["series"] == "yellow"].sort_values("h").reset_index(drop=True)
    )
    assert list(yellow["y"]) == [10.0, 20.0]
    assert list(yellow["target_start_local"]) == [
        pd.Timestamp("2026-08-01 00:00:00"),
        pd.Timestamp("2026-08-01 01:00:00"),
    ]
    with_calendar: pd.DataFrame = add_calendar_columns(yellow)
    assert list(with_calendar["hour_of_day"]) == [0, 1]
    assert list(with_calendar["weekday_iso"]) == [6, 6]


def test_load_evaluation_frame_empty_without_overlap(tmp_path: Path) -> None:
    """No actual rows in the local window yield the stable empty frame.

    Args:
        tmp_path: Temporary directory fixture.
    """
    engine: Engine = _engine(tmp_path)
    with engine.begin() as connection:
        connection.execute(text("DELETE FROM gold_demand_hourly"))
    frame: pd.DataFrame = evaluate_intervals.load_evaluation_frame(
        engine, schema="main", origin=ORIGIN
    )
    assert frame.empty
    assert list(frame.columns) == list(evaluate_intervals.EVALUATION_COLUMNS)


def test_missing_bounds_raise_a_clear_error() -> None:
    """Predictions without parseable bounds fail instead of shifting silently."""
    predictions: pd.DataFrame = pd.DataFrame(
        [{"series": "yellow", "level": "hour", "h": 0, "y_hat": 1.0}]
    )
    with pytest.raises(ValueError):
        evaluate_intervals.build_evaluation_frame(
            predictions, pd.DataFrame(columns=["service", "pickup_hour", "trips"])
        )


def test_load_evaluation_frame_pushes_origin_filter_and_validates_schema(
    tmp_path: Path,
) -> None:
    """The origin filter is a SQL predicate and an unsafe schema is rejected.

    Args:
        tmp_path: Temporary directory fixture.
    """
    engine: Engine = _engine(tmp_path)
    statements: list[str] = _capture_sql(engine)
    frame: pd.DataFrame = evaluate_intervals.load_evaluation_frame(
        engine, schema="main", origin=ORIGIN
    )
    assert not frame.empty
    assert any("p.origin = ?" in statement for statement in statements)
    assert any("p.reconciliation = ?" in statement for statement in statements)
    with pytest.raises(ValueError):
        evaluate_intervals.load_evaluation_frame(
            engine, schema="main; DROP TABLE gold_predictions", origin=ORIGIN
        )


def _method_engine(tmp_path: Path) -> Engine:
    """Build a SQLite fixture with two reconciliation methods across origins.

    Args:
        tmp_path: Temporary directory fixture.

    Returns:
        The engine.
    """
    engine: Engine = create_engine(f"sqlite:///{tmp_path / 'method_intervals.db'}")
    with engine.begin() as connection:
        connection.execute(text(PREDICTIONS_DDL))
        connection.execute(text(DEMAND_DDL))
        rows: list[dict[str, Any]] = [
            {
                "origin": "2026-07-31 04:00:00",
                "reconciliation": "bottom_up",
                "created_at": "2026-07-31T05:00:00",
                "y_hat": 99.0,
            },
            {
                "origin": ORIGIN,
                "reconciliation": "mint_ols",
                "created_at": "2026-08-01T05:00:00",
                "y_hat": 10.0,
            },
        ]
        for row in rows:
            for series in ("yellow", "total"):
                for h in (0, 1):
                    start_utc: str = f"2026-08-01 0{4 + h}:00:00"
                    end_utc: str = f"2026-08-01 0{5 + h}:00:00"
                    y_hat: float = float(row["y_hat"])
                    connection.execute(
                        text(
                            "INSERT INTO gold_predictions ("
                            "origin, series, level, h, target_start_utc, target_end_utc, "
                            "target_start_local, target_end_local, y_hat, lo_85, hi_85, "
                            "lo_90, hi_90, variant, reconciliation, created_at) VALUES ("
                            ":origin, :series, 'hour', :h, :start_utc, :end_utc, "
                            ":start_utc, :end_utc, :y_hat, :lo_85, :hi_85, :lo_90, :hi_90, "
                            "'reconciled', :reconciliation, :created_at)"
                        ),
                        {
                            "origin": row["origin"],
                            "series": series,
                            "h": h,
                            "start_utc": start_utc,
                            "end_utc": end_utc,
                            "y_hat": y_hat,
                            "lo_85": y_hat - 2.0,
                            "hi_85": y_hat + 2.0,
                            "lo_90": y_hat - 3.0,
                            "hi_90": y_hat + 3.0,
                            "reconciliation": row["reconciliation"],
                            "created_at": row["created_at"],
                        },
                    )
        connection.execute(
            text("INSERT INTO gold_demand_hourly VALUES (:service, :pickup_hour, :trips)"),
            [
                {"service": "yellow", "pickup_hour": "2026-08-01 00:00:00", "trips": 10},
                {"service": "yellow", "pickup_hour": "2026-08-01 01:00:00", "trips": 20},
            ],
        )
    return engine


def test_load_evaluation_frame_reads_only_active_reconciliation_method(
    tmp_path: Path,
) -> None:
    """The evaluation reads only the active reconciliation method across origins.

    Args:
        tmp_path: Temporary directory fixture.
    """
    engine: Engine = _method_engine(tmp_path)
    frame: pd.DataFrame = evaluate_intervals.load_evaluation_frame(engine, schema="main")
    assert set(frame["origin"]) == {ORIGIN}
    assert set(frame["y_hat"]) == {10.0}
    assert len(frame) == 4
    old_frame: pd.DataFrame = evaluate_intervals.load_evaluation_frame(
        engine, schema="main", origin="2026-07-31 04:00:00"
    )
    assert set(old_frame["origin"]) == {"2026-07-31 04:00:00"}
    assert set(old_frame["y_hat"]) == {99.0}


def test_main_rejects_invalid_schema_before_connecting(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """An invalid schema fails before any SQL endpoint connection is attempted.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest standard stream capture fixture.
    """
    monkeypatch.setenv("FABRIC_SQL_SCHEMA", "bad schema")
    exit_code: int = evaluate_intervals.main([])
    captured: Any = capsys.readouterr()
    assert exit_code == 1
    assert "invalid schema identifier" in captured.err


GAP_PREDICTIONS_DDL: str = """
CREATE TABLE gold_predictions (
    origin TEXT,
    origin_local TEXT,
    series TEXT,
    level TEXT,
    h INTEGER,
    target_start_local TEXT,
    target_end_local TEXT,
    target_start_utc TEXT,
    target_end_utc TEXT,
    y_hat REAL,
    lo_85 REAL,
    hi_85 REAL,
    lo_90 REAL,
    hi_90 REAL,
    variant TEXT,
    reconciliation TEXT,
    model_uri TEXT,
    run_id TEXT,
    created_at TEXT
)
"""

GAP_DEMAND_DDL: str = """
CREATE TABLE gold_demand_hourly (
    service TEXT,
    pickup_hour TEXT,
    trips INTEGER
)
"""


def _gap_engine(tmp_path: Path) -> Engine:
    """Build a SQLite fixture with complete and gapped target windows.

    Args:
        tmp_path: Temporary directory fixture.

    Returns:
        The engine.
    """
    engine: Engine = create_engine(f"sqlite:///{tmp_path / 'gap_intervals.db'}")
    with engine.begin() as connection:
        connection.execute(text(GAP_PREDICTIONS_DDL))
        connection.execute(text(GAP_DEMAND_DDL))
        rows: list[dict[str, Any]] = [
            {
                "h": 0,
                "start_utc": "2026-08-01 04:00:00",
                "end_utc": "2026-08-01 05:00:00",
                "y_hat": 10.0,
            },
            {
                "h": 1,
                "start_utc": "2026-08-01 05:00:00",
                "end_utc": "2026-08-01 07:00:00",
                "y_hat": 15.0,
            },
            {
                "h": 2,
                "start_utc": "2026-08-01 07:00:00",
                "end_utc": "2026-08-01 08:00:00",
                "y_hat": 25.0,
            },
        ]
        for row in rows:
            y_hat: float = float(row["y_hat"])
            connection.execute(
                text(
                    "INSERT INTO gold_predictions VALUES ("
                    ":origin, :origin_local, 'yellow', 'hour', :h, "
                    ":start_utc, :end_utc, :start_utc, :end_utc, :y_hat, "
                    ":lo_85, :hi_85, :lo_90, :hi_90, 'reconciled', 'bottom_up', "
                    "'models:/demand/Production', 'run-1', '2026-08-01T02:00:00')"
                ),
                {
                    "origin": ORIGIN,
                    "origin_local": ORIGIN,
                    "h": row["h"],
                    "start_utc": row["start_utc"],
                    "end_utc": row["end_utc"],
                    "y_hat": y_hat,
                    "lo_85": y_hat - 2.0,
                    "hi_85": y_hat + 2.0,
                    "lo_90": y_hat - 3.0,
                    "hi_90": y_hat + 3.0,
                },
            )
        connection.execute(
            text("INSERT INTO gold_demand_hourly VALUES (:service, :pickup_hour, :trips)"),
            [
                {"service": "yellow", "pickup_hour": "2026-08-01 00:00:00", "trips": 10},
                {"service": "yellow", "pickup_hour": "2026-08-01 01:00:00", "trips": 20},
                {"service": "yellow", "pickup_hour": "2026-08-01 03:00:00", "trips": 40},
            ],
        )
    return engine


def test_build_evaluation_frame_uses_dashboard_completeness_predicate() -> None:
    """Incomplete or out-of-span windows are excluded like the dashboard."""
    predictions: pd.DataFrame = pd.DataFrame(
        [
            {
                "origin": ORIGIN,
                "series": "yellow",
                "level": "hour",
                "h": 0,
                "target_start_utc": "2026-08-01 04:00:00",
                "target_end_utc": "2026-08-01 05:00:00",
                "y_hat": 10.0,
                "lo_85": 8.0,
                "hi_85": 12.0,
                "lo_90": 7.0,
                "hi_90": 13.0,
            },
            {
                "origin": ORIGIN,
                "series": "yellow",
                "level": "hour",
                "h": 1,
                "target_start_utc": "2026-08-01 05:00:00",
                "target_end_utc": "2026-08-01 07:00:00",
                "y_hat": 15.0,
                "lo_85": 13.0,
                "hi_85": 17.0,
                "lo_90": 12.0,
                "hi_90": 18.0,
            },
            {
                "origin": ORIGIN,
                "series": "yellow",
                "level": "hour",
                "h": 2,
                "target_start_utc": "2026-08-01 07:00:00",
                "target_end_utc": "2026-08-01 08:00:00",
                "y_hat": 25.0,
                "lo_85": 23.0,
                "hi_85": 27.0,
                "lo_90": 22.0,
                "hi_90": 28.0,
            },
            {
                "origin": ORIGIN,
                "series": "yellow",
                "level": "hour",
                "h": 3,
                "target_start_utc": "2026-08-01 03:30:00",
                "target_end_utc": "2026-08-01 04:30:00",
                "y_hat": 30.0,
                "lo_85": 28.0,
                "hi_85": 32.0,
                "lo_90": 27.0,
                "hi_90": 33.0,
            },
        ]
    )
    actuals: pd.DataFrame = pd.DataFrame(
        [
            {"service": "yellow", "pickup_hour": "2026-08-01 00:00:00", "trips": 10},
            {"service": "yellow", "pickup_hour": "2026-08-01 01:00:00", "trips": 20},
            {"service": "yellow", "pickup_hour": "2026-08-01 03:00:00", "trips": 40},
        ]
    )
    frame: pd.DataFrame = evaluate_intervals.build_evaluation_frame(predictions, actuals)
    assert list(frame["h"]) == [0, 2]
    assert list(frame["y"]) == [10.0, 40.0]


def test_cli_and_dashboard_metrics_agree_on_gapped_data(tmp_path: Path) -> None:
    """Gapped windows are excluded identically by CLI and dashboard metrics.

    Args:
        tmp_path: Temporary directory fixture.
    """
    engine: Engine = _gap_engine(tmp_path)
    cli_frame: pd.DataFrame = add_calendar_columns(
        evaluate_intervals.load_evaluation_frame(engine, schema="main", origin=ORIGIN)
    )
    assert list(cli_frame["h"]) == [0, 2]
    assert list(cli_frame["y"]) == [10.0, 40.0]
    cli_metrics: dict[str, float] = interval_metrics(cli_frame)
    predictions: pd.DataFrame = dashboard.load_predictions(engine, origin=ORIGIN, schema="main")
    actuals: pd.DataFrame = dashboard.load_actuals(engine, origin=ORIGIN, schema="main")
    joined: pd.DataFrame = dashboard.attach_actuals(predictions, actuals)
    complete: pd.DataFrame = joined.dropna(subset=["y"])
    assert list(complete["h"]) == [0, 2]
    dashboard_metrics: dict[str, float] = dashboard.accuracy_metrics(joined)
    assert dashboard_metrics["n"] == cli_metrics["n"] == 2.0
    for key, value in cli_metrics.items():
        assert dashboard_metrics[key] == pytest.approx(value)
