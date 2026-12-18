"""Tests for the interval evaluation clock alignment."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import evaluate_intervals
import pandas as pd
import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.engine import Engine

from fabric_forecast.intervals import add_calendar_columns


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
    variant TEXT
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
                        ":start_utc, :end_utc, 10.0, 5.0, 15.0, 4.0, 16.0, 'reconciled')"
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
    assert "p.origin = ?" in statements[0]
    with pytest.raises(ValueError):
        evaluate_intervals.load_evaluation_frame(
            engine, schema="main; DROP TABLE gold_predictions", origin=ORIGIN
        )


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
