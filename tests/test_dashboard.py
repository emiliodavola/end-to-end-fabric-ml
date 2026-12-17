"""Tests for the dashboard data contract against an in-memory SQLite table."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import dashboard
import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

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
    """Build a SQLite engine with a small gold_predictions table."""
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
    """The newest reconciled origin wins and base rows do not move it."""
    engine: Engine = _engine(tmp_path)
    assert dashboard.latest_origin(engine, schema="") == ORIGIN_B


def test_recent_origins_are_newest_first(tmp_path: Path) -> None:
    """Origins are ordered descending and capped by the limit."""
    engine: Engine = _engine(tmp_path)
    assert dashboard.recent_origins(engine, schema="") == [ORIGIN_B, ORIGIN_A]
    assert dashboard.recent_origins(engine, limit=1, schema="") == [ORIGIN_B]
    with pytest.raises(ValueError):
        dashboard.recent_origins(engine, limit=0, schema="")


def test_load_predictions_defaults_to_the_latest_reconciled_origin(
    tmp_path: Path,
) -> None:
    """The default load uses the newest origin and drops base rows."""
    engine: Engine = _engine(tmp_path)
    frame = dashboard.load_predictions(engine, schema="")
    assert list(frame.columns) == list(dashboard.DASHBOARD_COLUMNS)
    assert set(frame["origin"]) == {ORIGIN_B}
    assert set(frame["variant"]) == {"reconciled"}
    assert len(frame) == 2


def test_load_predictions_filters_series_and_level(tmp_path: Path) -> None:
    """Series and level filters narrow the frame in memory."""
    engine: Engine = _engine(tmp_path)
    green = dashboard.load_predictions(engine, origin=ORIGIN_A, series="green", schema="")
    assert len(green) == 1
    assert green["y_hat"].iloc[0] == 2.0
    hourly = dashboard.load_predictions(engine, origin=ORIGIN_B, level="hour", schema="")
    assert len(hourly) == 1
    assert hourly["h"].iloc[0] == 1


def test_load_predictions_on_an_empty_table(tmp_path: Path) -> None:
    """An empty table returns the stable empty shape."""
    engine: Engine = create_engine(f"sqlite:///{tmp_path / 'empty.db'}")
    with engine.begin() as connection:
        connection.execute(text(DDL))
    frame = dashboard.load_predictions(engine, schema="")
    assert frame.empty
    assert list(frame.columns) == list(dashboard.DASHBOARD_COLUMNS)
