"""Data contract for the external forecast dashboard.

The dashboard reads the reconciled 168-hour path from the Fabric SQL analytics
endpoint. This module owns the query and the DataFrame shape; the Streamlit UI
lives in ``app/`` and is not imported here.
"""

from __future__ import annotations

from typing import Any

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

DASHBOARD_COLUMNS: tuple[str, ...] = (
    "origin",
    "origin_local",
    "series",
    "level",
    "h",
    "target_start_local",
    "target_end_local",
    "y_hat",
    "lo_85",
    "hi_85",
    "lo_90",
    "hi_90",
    "variant",
    "model_uri",
    "run_id",
    "created_at",
)

_LATEST_ORIGIN_SQL = text(
    "SELECT MAX(origin) AS origin FROM gold_predictions WHERE variant = 'reconciled'"
)
_RECENT_ORIGINS_SQL = text(
    "SELECT DISTINCT origin FROM gold_predictions WHERE variant = 'reconciled' ORDER BY origin DESC"
)
_PREDICTIONS_SQL = text(
    """
    SELECT origin, origin_local, series, level, h,
           target_start_local, target_end_local,
           y_hat, lo_85, hi_85, lo_90, hi_90,
           variant, model_uri, run_id, created_at
    FROM gold_predictions
    WHERE origin = :origin AND variant = 'reconciled'
    ORDER BY series, level, h
    """
)


def latest_origin(engine: Engine) -> Any | None:
    """Return the newest reconciled origin.

    Args:
        engine: SQLAlchemy engine for the SQL analytics endpoint.

    Returns:
        The newest origin, or ``None`` when the table is empty.
    """
    with engine.connect() as connection:
        row: Any = connection.execute(_LATEST_ORIGIN_SQL).first()
    return None if row is None else row[0]


def recent_origins(engine: Engine, limit: int = 12) -> list[Any]:
    """Return the newest reconciled origins, newest first.

    Args:
        engine: SQLAlchemy engine for the SQL analytics endpoint.
        limit: Maximum number of origins.

    Returns:
        The origins.

    Raises:
        ValueError: If ``limit`` is below one.
    """
    if limit < 1:
        raise ValueError("limit must be at least 1")
    with engine.connect() as connection:
        rows: list[Any] = list(connection.execute(_RECENT_ORIGINS_SQL).fetchall())
    return [row[0] for row in rows[:limit]]


def load_predictions(
    engine: Engine,
    *,
    origin: Any | None = None,
    series: str | None = None,
    level: str | None = None,
) -> pd.DataFrame:
    """Load the reconciled path for one origin.

    Args:
        engine: SQLAlchemy engine for the SQL analytics endpoint.
        origin: Origin to load; the newest when omitted.
        series: Optional series filter.
        level: Optional level filter.

    Returns:
        The rows with a stable column order; empty when the table has no data.
    """
    target: Any = origin if origin is not None else latest_origin(engine)
    if target is None:
        return pd.DataFrame(columns=list(DASHBOARD_COLUMNS))
    with engine.connect() as connection:
        frame: pd.DataFrame = pd.read_sql(_PREDICTIONS_SQL, connection, params={"origin": target})
    if frame.empty:
        return pd.DataFrame(columns=list(DASHBOARD_COLUMNS))
    if series is not None:
        frame = frame.loc[frame["series"] == series]
    if level is not None:
        frame = frame.loc[frame["level"] == level]
    return frame.loc[:, list(DASHBOARD_COLUMNS)].reset_index(drop=True)
