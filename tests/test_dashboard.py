"""Tests for the dashboard data contract against an in-memory SQLite table."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import dashboard
import pandas as pd
import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.engine import Engine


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


DDL: str = """
CREATE TABLE gold_predictions (
    origin TEXT,
    origin_local TEXT,
    series TEXT,
    level TEXT,
    h INTEGER,
    target_start_local TEXT,
    target_end_local TEXT,
    y_hat REAL,
    lo_85 REAL,
    hi_85 REAL,
    lo_90 REAL,
    hi_90 REAL,
    base_y_hat REAL,
    variant TEXT,
    reconciliation TEXT,
    model_uri TEXT,
    run_id TEXT,
    created_at TEXT,
    target_start_utc TEXT,
    target_end_utc TEXT
)
"""

ORIGIN_A: str = "2026-08-01T00:00:00"
ORIGIN_B: str = "2026-08-01T01:00:00"


def _engine(tmp_path: Path) -> Engine:
    """Build a SQLite engine with a small gold_predictions table.

    Args:
        tmp_path: Temporary directory fixture.

    Returns:
        Result of ``_engine``.
    """
    engine: Engine = create_engine(f"sqlite:///{tmp_path / 'dashboard.db'}")
    rows: list[dict[str, Any]] = [
        {
            "origin": ORIGIN_A,
            "series": "yellow",
            "level": "hour",
            "h": 0,
            "y_hat": 10.0,
        },
        {
            "origin": ORIGIN_A,
            "series": "green",
            "level": "hour",
            "h": 0,
            "y_hat": 2.0,
        },
        {
            "origin": ORIGIN_A,
            "series": "yellow",
            "level": "hour",
            "h": 0,
            "y_hat": 99.0,
            "variant": "base",
        },
        {
            "origin": ORIGIN_B,
            "series": "yellow",
            "level": "hour",
            "h": 1,
            "y_hat": 11.0,
        },
        {
            "origin": ORIGIN_B,
            "series": "yellow",
            "level": "day",
            "h": 0,
            "y_hat": 240.0,
        },
    ]
    with engine.begin() as connection:
        connection.execute(text(DDL))
        for row in rows:
            values: dict[str, Any] = {
                "origin": row["origin"],
                "origin_local": row["origin"],
                "series": row["series"],
                "level": row["level"],
                "h": row["h"],
                "target_start_local": row["origin"],
                "target_end_local": row["origin"],
                "y_hat": row["y_hat"],
                "lo_85": 1.0,
                "hi_85": 2.0,
                "lo_90": 0.5,
                "hi_90": 2.5,
                "base_y_hat": row["y_hat"],
                "variant": row.get("variant", "reconciled"),
                "reconciliation": "bottom_up",
                "model_uri": "models:/demand/Production",
                "run_id": "run-1",
                "created_at": "2026-08-01T02:00:00",
                "target_start_utc": None,
                "target_end_utc": None,
            }
            wildcard_columns: str = ", ".join(f":{name}" for name in values)
            connection.execute(
                text(f"INSERT INTO gold_predictions VALUES ({wildcard_columns})"),
                values,
            )
    return engine


def test_table_name_qualifies_and_validates() -> None:
    """The schema is qualified and must be a plain identifier."""
    assert dashboard.table_name("dbo") == "dbo.gold_predictions"
    assert dashboard.table_name("") == "gold_predictions"
    with pytest.raises(ValueError):
        dashboard.table_name("dbo; drop table x")


def test_latest_origin_ignores_base_rows(tmp_path: Path) -> None:
    """The newest reconciled origin wins and base rows do not move it.

    Args:
        tmp_path: Temporary directory fixture.
    """
    engine: Engine = _engine(tmp_path)
    assert dashboard.latest_origin(engine, schema="") == ORIGIN_B


def test_recent_origins_are_newest_first(tmp_path: Path) -> None:
    """Origins are ordered descending and capped by the limit.

    Args:
        tmp_path: Temporary directory fixture.
    """
    engine: Engine = _engine(tmp_path)
    assert dashboard.recent_origins(engine, schema="") == [ORIGIN_B, ORIGIN_A]
    assert dashboard.recent_origins(engine, limit=1, schema="") == [ORIGIN_B]
    with pytest.raises(ValueError):
        dashboard.recent_origins(engine, limit=0, schema="")


def test_load_predictions_defaults_to_the_latest_reconciled_origin(
    tmp_path: Path,
) -> None:
    """The default load uses the newest origin and drops base rows.

    Args:
        tmp_path: Temporary directory fixture.
    """
    engine: Engine = _engine(tmp_path)
    frame: Any = dashboard.load_predictions(engine, schema="")
    assert list(frame.columns) == list(dashboard.DASHBOARD_COLUMNS)
    assert set(frame["origin"]) == {ORIGIN_B}
    assert set(frame["variant"]) == {"reconciled"}
    assert len(frame) == 2


def test_load_predictions_filters_series_and_level(tmp_path: Path) -> None:
    """Series and level filters narrow the frame in memory.

    Args:
        tmp_path: Temporary directory fixture.
    """
    engine: Engine = _engine(tmp_path)
    green: Any = dashboard.load_predictions(engine, origin=ORIGIN_A, series="green", schema="")
    assert len(green) == 1
    assert green["y_hat"].iloc[0] == 2.0
    hourly: Any = dashboard.load_predictions(engine, origin=ORIGIN_B, level="hour", schema="")
    assert len(hourly) == 1
    assert hourly["h"].iloc[0] == 1


def test_load_predictions_on_an_empty_table(tmp_path: Path) -> None:
    """An empty table returns the stable empty shape.

    Args:
        tmp_path: Temporary directory fixture.
    """
    engine: Engine = create_engine(f"sqlite:///{tmp_path / 'empty.db'}")
    with engine.begin() as connection:
        connection.execute(text(DDL))
    frame: Any = dashboard.load_predictions(engine, schema="")
    assert frame.empty
    assert list(frame.columns) == list(dashboard.DASHBOARD_COLUMNS)


def test_recent_origins_limit_is_pushed_into_sql(tmp_path: Path) -> None:
    """Origin selection caps rows in SQL instead of slicing in Python.

    Args:
        tmp_path: Temporary directory fixture.
    """
    engine: Engine = _engine(tmp_path)
    statements: list[str] = _capture_sql(engine)
    origins: list[object] = dashboard.recent_origins(engine, limit=1, schema="")
    assert origins == [ORIGIN_B]
    assert "LIMIT" in statements[-1].upper()


def test_load_predictions_pushes_series_and_level_filters_into_sql(tmp_path: Path) -> None:
    """Series and level predicates are applied by SQL, not after collection.

    Args:
        tmp_path: Temporary directory fixture.
    """
    engine: Engine = _engine(tmp_path)
    statements: list[str] = _capture_sql(engine)
    frame: Any = dashboard.load_predictions(
        engine, origin=ORIGIN_A, series="yellow", level="hour", schema=""
    )
    sql: str = statements[-1]
    assert re.search(r"\bseries\s*=", sql, re.IGNORECASE)
    assert re.search(r"\blevel\s*=", sql, re.IGNORECASE)
    assert len(frame) == 1
    assert float(frame["y_hat"].iloc[0]) == 10.0


def test_row_limit_helper_uses_the_engine_dialect() -> None:
    """SQL Server gets TOP and other dialects get LIMIT."""
    plain: str = "SELECT * FROM t ORDER BY x DESC"
    assert dashboard._with_row_limit(plain, 5, dialect_name="mssql") == (
        "SELECT TOP (5) * FROM t ORDER BY x DESC"
    )
    assert dashboard._with_row_limit(plain, 5, dialect_name="sqlite") == (
        "SELECT * FROM t ORDER BY x DESC LIMIT 5"
    )
    distinct: str = (
        "SELECT DISTINCT origin FROM t WHERE variant = 'reconciled' ORDER BY origin DESC"
    )
    assert dashboard._with_row_limit(distinct, 12, dialect_name="mssql") == (
        "SELECT DISTINCT TOP (12) origin FROM t WHERE variant = 'reconciled' ORDER BY origin DESC"
    )
    with pytest.raises(ValueError):
        dashboard._with_row_limit(plain, 0, dialect_name="sqlite")


def test_complete_window_totals_requires_full_hour_coverage() -> None:
    """Complete windows sum demand; gaps and out-of-span windows are excluded."""
    hourly: pd.Series = pd.Series(
        [10.0, 20.0, 40.0],
        index=pd.to_datetime(["2026-08-01 00:00:00", "2026-08-01 01:00:00", "2026-08-01 03:00:00"]),
    )
    windows: pd.DataFrame = pd.DataFrame(
        {
            "start_local": pd.to_datetime(
                [
                    "2026-08-01 00:00:00",
                    "2026-08-01 01:00:00",
                    "2026-08-01 03:00:00",
                    "2026-07-31 23:30:00",
                ]
            ),
            "end_local": pd.to_datetime(
                [
                    "2026-08-01 01:00:00",
                    "2026-08-01 03:00:00",
                    "2026-08-01 04:00:00",
                    "2026-08-01 00:30:00",
                ]
            ),
        }
    )
    totals: pd.Series
    covered: pd.Series
    totals, covered = dashboard.complete_window_totals(windows, hourly)
    assert totals.tolist() == [10.0, 20.0, 40.0, 10.0]
    assert covered.tolist() == [True, False, True, False]
