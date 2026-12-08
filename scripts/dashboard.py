"""Data contract for the external forecast dashboard.

The dashboard reads the reconciled 168-hour path from the Fabric SQL analytics
endpoint. This module owns the query and the DataFrame shape; the Streamlit UI
lives in ``app/`` and is not imported here.
"""

from __future__ import annotations

import re
from typing import Any

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

DEFAULT_SCHEMA: str = "dbo"
TABLE: str = "gold_predictions"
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

_SCHEMA_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_LATEST_ORIGIN_TEMPLATE = "SELECT MAX(origin) AS origin FROM {table} WHERE variant = 'reconciled'"
_RECENT_ORIGINS_TEMPLATE = (
    "SELECT DISTINCT origin FROM {table} WHERE variant = 'reconciled' ORDER BY origin DESC"
)
_PREDICTIONS_TEMPLATE = """
    SELECT origin, origin_local, series, level, h,
           target_start_local, target_end_local,
           y_hat, lo_85, hi_85, lo_90, hi_90,
           variant, model_uri, run_id, created_at
    FROM {table}
    WHERE origin = :origin AND variant = 'reconciled'
    ORDER BY series, level, h
"""


def table_name(schema: str = DEFAULT_SCHEMA) -> str:
    """Return the qualified table name.

    Args:
        schema: Schema name; an empty string uses the connection default.

    Returns:
        ``<schema>.gold_predictions`` or ``gold_predictions``.

    Raises:
        ValueError: If the schema is not a plain SQL identifier.
    """
    if not schema:
        return TABLE
    if not _SCHEMA_PATTERN.match(schema):
        raise ValueError(f"invalid schema identifier: {schema!r}")
    return f"{schema}.{TABLE}"


def latest_origin(engine: Engine, *, schema: str = DEFAULT_SCHEMA) -> Any | None:
    """Return the newest reconciled origin.

    Args:
        engine: SQLAlchemy engine for the SQL analytics endpoint.
        schema: Schema that holds ``gold_predictions``.

    Returns:
        The newest origin, or ``None`` when the table is empty.
    """
    query = text(_LATEST_ORIGIN_TEMPLATE.format(table=table_name(schema)))
    with engine.connect() as connection:
        row: Any = connection.execute(query).first()
    return None if row is None else row[0]


def recent_origins(engine: Engine, limit: int = 12, *, schema: str = DEFAULT_SCHEMA) -> list[Any]:
    """Return the newest reconciled origins, newest first.

    Args:
        engine: SQLAlchemy engine for the SQL analytics endpoint.
        limit: Maximum number of origins.
        schema: Schema that holds ``gold_predictions``.

    Returns:
        The origins.

    Raises:
        ValueError: If ``limit`` is below one.
    """
    if limit < 1:
        raise ValueError("limit must be at least 1")
    query = text(_RECENT_ORIGINS_TEMPLATE.format(table=table_name(schema)))
    with engine.connect() as connection:
        rows: list[Any] = list(connection.execute(query).fetchall())
    return [row[0] for row in rows[:limit]]


def load_predictions(
    engine: Engine,
    *,
    origin: Any | None = None,
    series: str | None = None,
    level: str | None = None,
    schema: str = DEFAULT_SCHEMA,
) -> pd.DataFrame:
    """Load the reconciled path for one origin.

    Args:
        engine: SQLAlchemy engine for the SQL analytics endpoint.
        origin: Origin to load; the newest when omitted.
        series: Optional series filter.
        level: Optional level filter.
        schema: Schema that holds ``gold_predictions``.

    Returns:
        The rows with a stable column order; empty when the table has no data.
    """
    target: Any = origin if origin is not None else latest_origin(engine, schema=schema)
    if target is None:
        return pd.DataFrame(columns=list(DASHBOARD_COLUMNS))
    query = text(_PREDICTIONS_TEMPLATE.format(table=table_name(schema)))
    with engine.connect() as connection:
        frame: pd.DataFrame = pd.read_sql(query, connection, params={"origin": target})
    if frame.empty:
        return pd.DataFrame(columns=list(DASHBOARD_COLUMNS))
    if series is not None:
        frame = frame.loc[frame["series"] == series]
    if level is not None:
        frame = frame.loc[frame["level"] == level]
    return frame.loc[:, list(DASHBOARD_COLUMNS)].reset_index(drop=True)
