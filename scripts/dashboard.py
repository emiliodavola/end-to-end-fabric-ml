"""Data contract and analytical helpers for the external forecast dashboard.

The dashboard reads the reconciled path from the Fabric SQL analytics
endpoint. This module owns the queries, the DataFrame shapes and the pure
analytics helpers; the Streamlit UI lives in ``app/`` and is not imported here.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

import pandas as pd
from sqlalchemy import text
from sqlalchemy.engine import Engine

from fabric_forecast.config import VALID_SERVICES
from fabric_forecast.intervals import interval_metrics

DEFAULT_SCHEMA: str = "dbo"
NEW_YORK_TIMEZONE: str = "America/New_York"
TABLE: str = "gold_predictions"
GOLD_DEMAND_TABLE: str = "gold_demand_hourly"
MONITORING_TABLE: str = "gold_monitoring"
WATERMARK_TABLE: str = "forecast_watermark"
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
ACTUAL_COLUMNS: tuple[str, ...] = ("origin", "series", "level", "h", "y")
MONITORING_COLUMNS: tuple[str, ...] = (
    "series",
    "level",
    "window_start",
    "window_end",
    "hours",
    "actual",
    "predicted",
    "baseline",
    "r_k",
    "r0",
    "threshold",
    "breach",
    "consecutive_breaches",
    "alert",
    "complete",
    "dq_alert",
    "dq_reason",
    "model_uri",
    "run_id",
    "created_at",
)
WATERMARK_REQUIRED_COLUMNS: tuple[str, ...] = (
    "origin",
    "data_through",
    "issued_at",
    "status",
    "lag_minutes",
    "run_id",
    "lease_owner",
    "lease_until",
)
WATERMARK_OPTIONAL_COLUMNS: tuple[str, ...] = ("clock_source", "issued_wall_at")
WATERMARK_COLUMNS: tuple[str, ...] = WATERMARK_REQUIRED_COLUMNS + WATERMARK_OPTIONAL_COLUMNS
LEVELS: tuple[str, ...] = ("hour", "day", "week")
VIEWS: tuple[str, ...] = ("Forecast", "Accuracy", "Monitoring")
SERIES_ORDER: tuple[str, ...] = ("total", "yellow", "green", "fhv", "fhvhv")
LAG_ALERT_MINUTES: int = 90
WALL_STALE_MINUTES: int = 90
MONITORING_LOOKBACK_DAYS: int = 35
ACCURACY_COLUMNS: tuple[str, ...] = (
    "y",
    "y_hat",
    "lo_85",
    "hi_85",
    "lo_90",
    "hi_90",
)
_KPI_WINDOWS: dict[str, int | None] = {"hour": 24, "day": 7, "week": None}

_SCHEMA_PATTERN: re.Pattern[str] = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_LATEST_ORIGIN_TEMPLATE: str = (
    "SELECT MAX(origin) AS origin FROM {table} WHERE variant = 'reconciled'"
)
_RECENT_ORIGINS_TEMPLATE: str = (
    "SELECT DISTINCT origin FROM {table} WHERE variant = 'reconciled' ORDER BY origin DESC"
)
_PREDICTIONS_TEMPLATE: str = """
    SELECT origin, origin_local, series, level, h,
           target_start_local, target_end_local,
           target_start_utc, target_end_utc,
           y_hat, lo_85, hi_85, lo_90, hi_90,
           variant, model_uri, run_id, created_at
    FROM {table}
    WHERE {where}
    ORDER BY series, level, h
"""
_PREDICTION_WINDOWS_TEMPLATE: str = """
    SELECT origin, series, level, h, target_start_utc, target_end_utc
    FROM {table}
    WHERE {where}
    ORDER BY series, level, h
"""
_ACTUAL_ROWS_TEMPLATE: str = """
    SELECT service, pickup_hour, trips
    FROM {table}
    WHERE pickup_hour >= :start_local AND pickup_hour < :end_local{service_filter}
    ORDER BY pickup_hour, service
"""
_MONITORING_LATEST_TEMPLATE: str = "SELECT MAX(window_end) FROM {table}"
_MONITORING_WINDOWED_TEMPLATE: str = (
    "SELECT {columns} FROM {table} WHERE window_end >= :cutoff ORDER BY window_end"
)
_MONITORING_RECENT_TEMPLATE: str = (
    "SELECT {columns} FROM {table} WHERE window_end >= :cutoff ORDER BY window_end DESC"
)
_WATERMARK_TEMPLATE: str = "SELECT * FROM {table} ORDER BY origin DESC"


def qualified_table(name: str, schema: str = DEFAULT_SCHEMA) -> str:
    """Return a validated qualified table name.

    Args:
        name: Table identifier.
        schema: Schema name; an empty string uses the connection default.

    Returns:
        ``<schema>.<name>`` or ``<name>``.

    Raises:
        ValueError: If the schema is not a plain SQL identifier.
    """
    if not schema:
        return name
    if not _SCHEMA_PATTERN.match(schema):
        raise ValueError(f"invalid schema identifier: {schema!r}")
    return f"{schema}.{name}"


def table_name(schema: str = DEFAULT_SCHEMA) -> str:
    """Return the qualified predictions table name.

    Args:
        schema: Schema name; an empty string uses the connection default.

    Returns:
        ``<schema>.gold_predictions`` or ``gold_predictions``.

    Raises:
        ValueError: If the schema is not a plain SQL identifier.
    """
    return qualified_table(TABLE, schema)


def latest_origin(engine: Engine, *, schema: str = DEFAULT_SCHEMA) -> Any | None:
    """Return the newest reconciled origin.

    Args:
        engine: SQLAlchemy engine for the SQL analytics endpoint.
        schema: Schema that holds ``gold_predictions``.

    Returns:
        The newest origin, or ``None`` when the table is empty.
    """
    query: Any = text(_LATEST_ORIGIN_TEMPLATE.format(table=table_name(schema)))
    with engine.connect() as connection:
        row: Any = connection.execute(query).first()
    return None if row is None else row[0]


def _with_row_limit(query: str, limit: int, *, dialect_name: str) -> str:
    """Apply a validated row limit to a SELECT for the engine's SQL dialect.

    T-SQL (the Fabric SQL analytics endpoint) uses ``TOP`` while SQLite and
    other dialects use ``LIMIT``. The limit is an integer validated here, so
    interpolating it cannot inject SQL.

    Args:
        query: SELECT statement without an existing row limit.
        limit: Maximum number of rows; must be at least 1.
        dialect_name: SQLAlchemy dialect name of the target engine.

    Returns:
        The statement with the dialect-appropriate row limit.

    Raises:
        ValueError: If ``limit`` is below one.
    """
    if limit < 1:
        raise ValueError("limit must be at least 1")
    if dialect_name in {"mssql", "sqlserver"}:
        if query.startswith("SELECT DISTINCT "):
            return query.replace("SELECT DISTINCT ", f"SELECT DISTINCT TOP ({limit}) ", 1)
        return query.replace("SELECT ", f"SELECT TOP ({limit}) ", 1)
    return f"{query} LIMIT {limit}"


def _origin_where(
    origin: Any,
    *,
    series: str | None = None,
    level: str | None = None,
) -> tuple[str, dict[str, Any]]:
    """Build the parameterized WHERE predicate for reconciled rows of one origin.

    Args:
        origin: Target origin value.
        series: Optional series filter.
        level: Optional level filter.

    Returns:
        The predicate SQL and its bound parameters.
    """
    clauses: list[str] = ["origin = :origin", "variant = 'reconciled'"]
    params: dict[str, Any] = {"origin": origin}
    if series is not None:
        clauses.append("series = :series")
        params["series"] = series
    if level is not None:
        clauses.append("level = :level")
        params["level"] = level
    return " AND ".join(clauses), params


def recent_origins(engine: Engine, limit: int = 12, *, schema: str = DEFAULT_SCHEMA) -> list[Any]:
    """Return the newest reconciled origins, newest first.

    The limit is applied by SQL instead of slicing the full origin list in
    Python.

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
    query_sql: str = _RECENT_ORIGINS_TEMPLATE.format(table=table_name(schema))
    query: Any = text(_with_row_limit(query_sql, limit, dialect_name=engine.dialect.name))
    with engine.connect() as connection:
        rows: list[Any] = list(connection.execute(query).fetchall())
    return [row[0] for row in rows]


def to_new_york_naive(values: pd.Series) -> pd.Series:
    """Convert UTC timestamps to naive New York wall time.

    Args:
        values: UTC timestamp-like values.

    Returns:
        Naive New York timestamps, or ``NaT`` for unparseable values.
    """
    stamps: pd.Series = pd.to_datetime(values, utc=True, errors="coerce")
    return stamps.dt.tz_convert(NEW_YORK_TIMEZONE).dt.tz_localize(None)


def _to_new_york_naive(values: pd.Series) -> pd.Series:
    """Backward-compatible private alias for :func:`to_new_york_naive`.

    Args:
        values: UTC timestamp-like values.

    Returns:
        Naive New York timestamps.
    """
    return to_new_york_naive(values)


def _localize_prediction_times(frame: pd.DataFrame) -> pd.DataFrame:
    """Replace SQL local timestamp columns with true New York local times.

    Fabric/Delta stores timezone-aware ``target_start_local``/``target_end_local``
    values as UTC instants, so the SQL endpoint returns UTC wall time in those
    columns. When the UTC columns exist they are authoritative.

    Args:
        frame: Prediction rows with optional UTC columns.

    Returns:
        A copy with local columns derived from UTC when available.
    """
    result: pd.DataFrame = frame.copy()
    for local_column, utc_column in (
        ("target_start_local", "target_start_utc"),
        ("target_end_local", "target_end_utc"),
    ):
        if utc_column in result.columns:
            converted: pd.Series = _to_new_york_naive(result[utc_column])
            if converted.notna().any():
                result[local_column] = converted
    if "origin" in result.columns and "origin_local" in result.columns:
        origins: pd.Series = _to_new_york_naive(result["origin"])
        if origins.notna().any():
            result["origin_local"] = origins
    return result


def load_predictions(
    engine: Engine,
    *,
    origin: Any | None = None,
    series: str | None = None,
    level: str | None = None,
    schema: str = DEFAULT_SCHEMA,
) -> pd.DataFrame:
    """Load the reconciled path for one origin.

    Local timestamp columns are re-derived from ``target_start_utc`` and
    ``target_end_utc`` because the SQL endpoint stores the timezone-aware local
    columns as UTC instants. Optional series and level predicates are pushed
    into SQL before collection.

    Args:
        engine: SQLAlchemy engine for the SQL analytics endpoint.
        origin: Origin to load; the newest when omitted.
        series: Optional series filter applied in SQL.
        level: Optional level filter applied in SQL.
        schema: Schema that holds ``gold_predictions``.

    Returns:
        The rows with a stable column order; empty when the table has no data.
    """
    target: Any = origin if origin is not None else latest_origin(engine, schema=schema)
    if target is None:
        return pd.DataFrame(columns=list(DASHBOARD_COLUMNS))
    where: str
    params: dict[str, Any]
    where, params = _origin_where(target, series=series, level=level)
    query: Any = text(_PREDICTIONS_TEMPLATE.format(table=table_name(schema), where=where))
    with engine.connect() as connection:
        frame: pd.DataFrame = pd.read_sql(query, connection, params=params)
    if frame.empty:
        return pd.DataFrame(columns=list(DASHBOARD_COLUMNS))
    frame = _localize_prediction_times(frame)
    return frame.loc[:, list(DASHBOARD_COLUMNS)].reset_index(drop=True)


def complete_window_totals(
    windows: pd.DataFrame,
    hourly: pd.Series,
) -> tuple[pd.Series, pd.Series]:
    """Sum observed hourly demand for windows with complete hour coverage.

    A window is covered only when its local bounds lie inside the observed
    hourly span and every expected local hour is present. A missing interior
    hour leaves the window uncovered even when its first and last hours exist.

    Args:
        windows: Window rows with ``start_local`` and ``end_local`` naive local
            timestamps.
        hourly: Non-empty observed demand indexed by sorted hourly buckets.

    Returns:
        ``(sums, covered)`` aligned to ``windows.index``: the summed demand per
        window and the boolean completeness predicate.
    """
    index: pd.DatetimeIndex = pd.DatetimeIndex(hourly.index)
    prefix: pd.Series = pd.concat([pd.Series([0.0]), hourly.reset_index(drop=True)]).cumsum()
    left: Any = index.searchsorted(windows["start_local"], side="left")
    right: Any = index.searchsorted(windows["end_local"], side="left")
    sums: pd.Series = pd.Series(
        prefix.iloc[right].to_numpy() - prefix.iloc[left].to_numpy(),
        index=windows.index,
        dtype="float64",
    )
    observed_start: pd.Timestamp = index.min()
    observed_end: pd.Timestamp = index.max() + pd.Timedelta(1, unit="h")
    expected_hours: pd.Series = (
        (windows["end_local"] - windows["start_local"]).dt.total_seconds() // 3600
    ).astype(int)
    present_hours: pd.Series = pd.Series(right - left, index=windows.index, dtype="int64")
    covered: pd.Series = (
        (windows["start_local"] >= observed_start)
        & (windows["end_local"] <= observed_end)
        & (present_hours == expected_hours)
    )
    return sums, covered


def _complete_total_hourly(service_hourly: Mapping[str, pd.Series]) -> pd.Series:
    """Sum expected channels only over hours where every channel is present.

    Args:
        service_hourly: Per-service hourly demand series indexed by hour bucket.

    Returns:
        Hourly total demand for complete hours only; empty when any expected
        channel is absent from the loaded window.
    """
    missing: list[str] = [name for name in VALID_SERVICES if name not in service_hourly]
    if missing:
        return pd.Series(dtype="float64")
    aligned: pd.DataFrame = pd.concat(
        {name: service_hourly[name] for name in VALID_SERVICES},
        axis=1,
        join="outer",
    )
    complete: pd.Series = aligned.notna().all(axis=1)
    total: pd.Series = aligned.loc[complete].sum(axis=1).sort_index().astype("float64")
    return total


def load_actuals(
    engine: Engine,
    *,
    origin: Any | None = None,
    series: str | None = None,
    level: str | None = None,
    schema: str = DEFAULT_SCHEMA,
) -> pd.DataFrame:
    """Load observed demand aligned by UTC target windows for one origin.

    ``gold_predictions.target_start_utc``/``target_end_utc`` define the target
    window, while ``gold_demand_hourly.pickup_hour`` is naive New York local
    wall time. Each window is converted from UTC to naive New York time and the
    observed local hours are summed for the matching channel (``total`` sums
    every expected channel and only over hours where all of them are present,
    so an hour missing a channel is excluded from ``total``). Windows without
    full observed-hour coverage are omitted. Optional
    series and level predicates are pushed into SQL, and a non-total series also
    restricts the observed service rows in SQL.

    Args:
        engine: SQLAlchemy engine for the endpoint that exposes both tables.
        origin: Origin to load; the newest reconciled origin when omitted.
        series: Optional series filter applied in SQL.
        level: Optional level filter applied in SQL.
        schema: Schema that holds both tables.

    Returns:
        Columns ``origin``, ``series``, ``level``, ``h`` and ``y``; empty when
        there is no overlapping actual data.

    Raises:
        ValueError: If a prediction window lacks UTC target bounds.
    """
    target: Any = origin if origin is not None else latest_origin(engine, schema=schema)
    empty: pd.DataFrame = pd.DataFrame(columns=list(ACTUAL_COLUMNS))
    if target is None:
        return empty
    where: str
    params: dict[str, Any]
    where, params = _origin_where(target, series=series, level=level)
    windows_query: Any = text(
        _PREDICTION_WINDOWS_TEMPLATE.format(table=table_name(schema), where=where)
    )
    with engine.connect() as connection:
        windows: pd.DataFrame = pd.read_sql(windows_query, connection, params=params)
    if windows.empty:
        return empty
    starts: pd.Series = pd.to_datetime(windows["target_start_utc"], utc=True, errors="coerce")
    ends: pd.Series = pd.to_datetime(windows["target_end_utc"], utc=True, errors="coerce")
    if starts.isna().any() or ends.isna().any():
        raise ValueError("prediction rows are missing target_start_utc/target_end_utc bounds")
    windows = windows.assign(
        start_local=starts.dt.tz_convert(NEW_YORK_TIMEZONE).dt.tz_localize(None),
        end_local=ends.dt.tz_convert(NEW_YORK_TIMEZONE).dt.tz_localize(None),
    )
    start_text: str = windows["start_local"].min().strftime("%Y-%m-%d %H:%M:%S")
    end_text: str = windows["end_local"].max().strftime("%Y-%m-%d %H:%M:%S")
    service_filter: str = ""
    actual_params: dict[str, Any] = {"start_local": start_text, "end_local": end_text}
    if series is not None and series != "total":
        service_filter = " AND service = :service"
        actual_params["service"] = series
    actuals_query: Any = text(
        _ACTUAL_ROWS_TEMPLATE.format(
            table=qualified_table(GOLD_DEMAND_TABLE, schema),
            service_filter=service_filter,
        )
    )
    with engine.connect() as connection:
        actuals: pd.DataFrame = pd.read_sql(
            actuals_query,
            connection,
            params=actual_params,
        )
    if actuals.empty:
        return empty
    actuals["pickup_hour"] = pd.to_datetime(actuals["pickup_hour"], errors="coerce")
    actuals["trips"] = pd.to_numeric(actuals["trips"], errors="coerce")
    actuals = actuals.dropna(subset=["pickup_hour", "trips"])
    if actuals.empty:
        return empty
    actuals["hour_bucket"] = actuals["pickup_hour"].dt.floor("h")
    service_hourly: dict[str, pd.Series] = {
        str(service): group.groupby("hour_bucket")["trips"].sum().sort_index()
        for service, group in actuals.groupby("service", sort=False)
    }
    actuals_by_series: dict[str, pd.Series] = {
        **service_hourly,
        "total": _complete_total_hourly(service_hourly),
    }
    outputs: list[pd.DataFrame] = []
    for series_name, group in windows.groupby("series", sort=False):
        hourly: pd.Series | None = actuals_by_series.get(str(series_name))
        if hourly is None or hourly.empty:
            continue
        sums: pd.Series
        covered: pd.Series
        sums, covered = complete_window_totals(group, hourly)
        selected: pd.DataFrame = group.loc[covered, ["origin", "series", "level", "h"]].copy()
        selected["y"] = sums[covered.to_numpy()].to_numpy()
        outputs.append(selected)
    if not outputs:
        return empty
    result: pd.DataFrame = (
        pd.concat(outputs, ignore_index=True)
        .sort_values(["series", "level", "h"])
        .reset_index(drop=True)
    )
    return result.loc[:, list(ACTUAL_COLUMNS)]


def attach_actuals(predictions: pd.DataFrame, actuals: pd.DataFrame) -> pd.DataFrame:
    """Left-join observed demand onto prediction rows by series, level and horizon.

    Args:
        predictions: Prediction rows with the key columns.
        actuals: Rows from :func:`load_actuals`.

    Returns:
        Prediction rows with an added ``y`` column (NaN where no actual exists).
    """
    if predictions.empty:
        result: pd.DataFrame = predictions.copy()
        result["y"] = pd.Series(dtype="float64")
        return result
    if actuals.empty:
        result = predictions.copy()
        result["y"] = float("nan")
        return result
    y_values: pd.DataFrame = actuals.loc[:, ["origin", "series", "level", "h", "y"]]
    merged: pd.DataFrame = predictions.drop(columns=["y"], errors="ignore").merge(
        y_values,
        on=["origin", "series", "level", "h"],
        how="left",
        validate="many_to_one",
    )
    return merged


def load_monitoring(
    engine: Engine,
    *,
    schema: str = DEFAULT_SCHEMA,
    lookback_days: int = MONITORING_LOOKBACK_DAYS,
) -> pd.DataFrame:
    """Load monitoring windows inside the current lookback from the latest window.

    Args:
        engine: SQLAlchemy engine that exposes ``gold_monitoring``.
        schema: Schema that holds the table.
        lookback_days: Days before the latest window to include.

    Returns:
        The scoped monitoring rows in stable column order; empty when none.

    Raises:
        ValueError: If the schema or lookback is invalid or a required column is missing.
    """
    if lookback_days < 1:
        raise ValueError("lookback_days must be at least 1")
    table: str = qualified_table(MONITORING_TABLE, schema)
    columns: str = ", ".join(MONITORING_COLUMNS)
    with engine.connect() as connection:
        latest: Any = connection.execute(
            text(_MONITORING_LATEST_TEMPLATE.format(table=table))
        ).scalar()
        if latest is None:
            return pd.DataFrame(columns=list(MONITORING_COLUMNS))
        cutoff: pd.Timestamp = pd.to_datetime(latest) - pd.Timedelta(lookback_days, unit="D")
        query: Any = text(_MONITORING_WINDOWED_TEMPLATE.format(columns=columns, table=table))
        frame: pd.DataFrame = pd.read_sql(
            query, connection, params={"cutoff": cutoff.strftime("%Y-%m-%d %H:%M:%S")}
        )
    if frame.empty:
        return pd.DataFrame(columns=list(MONITORING_COLUMNS))
    missing: set[str] = set(MONITORING_COLUMNS) - set(frame.columns)
    if missing:
        raise ValueError(f"missing monitoring columns: {sorted(missing)}")
    return frame.loc[:, list(MONITORING_COLUMNS)].reset_index(drop=True)


def load_monitoring_recent(
    engine: Engine,
    *,
    schema: str = DEFAULT_SCHEMA,
    lookback_days: int = MONITORING_LOOKBACK_DAYS,
    limit: int = 100,
) -> pd.DataFrame:
    """Load the newest monitoring windows inside the lookback from SQL.

    The lookback cutoff and the row limit both run in SQL, newest ``window_end``
    first, so the UI table does not page through the full lookback frame.

    Args:
        engine: SQLAlchemy engine that exposes ``gold_monitoring``.
        schema: Schema that holds the table.
        lookback_days: Days before the latest window to include.
        limit: Maximum number of newest rows; must be at least 1.

    Returns:
        Up to ``limit`` monitoring rows ordered newest first; empty when none.

    Raises:
        ValueError: If the schema, lookback or limit is invalid or a required
            column is missing.
    """
    if lookback_days < 1:
        raise ValueError("lookback_days must be at least 1")
    table: str = qualified_table(MONITORING_TABLE, schema)
    columns: str = ", ".join(MONITORING_COLUMNS)
    query_sql: str = _with_row_limit(
        _MONITORING_RECENT_TEMPLATE.format(columns=columns, table=table),
        limit,
        dialect_name=engine.dialect.name,
    )
    with engine.connect() as connection:
        latest: Any = connection.execute(
            text(_MONITORING_LATEST_TEMPLATE.format(table=table))
        ).scalar()
        if latest is None:
            return pd.DataFrame(columns=list(MONITORING_COLUMNS))
        cutoff: pd.Timestamp = pd.to_datetime(latest) - pd.Timedelta(lookback_days, unit="D")
        frame: pd.DataFrame = pd.read_sql(
            text(query_sql),
            connection,
            params={"cutoff": cutoff.strftime("%Y-%m-%d %H:%M:%S")},
        )
    if frame.empty:
        return pd.DataFrame(columns=list(MONITORING_COLUMNS))
    missing: set[str] = set(MONITORING_COLUMNS) - set(frame.columns)
    if missing:
        raise ValueError(f"missing monitoring columns: {sorted(missing)}")
    return frame.loc[:, list(MONITORING_COLUMNS)].reset_index(drop=True)


def load_watermark(engine: Engine, *, schema: str = DEFAULT_SCHEMA) -> pd.DataFrame:
    """Load the latest serving watermark row, newest origin first.

    Only the newest origin row is transferred. Legacy tables without the
    wall-clock metadata columns are returned with ``clock_source`` and
    ``issued_wall_at`` as ``None`` so the UI can degrade gracefully.

    Args:
        engine: SQLAlchemy engine that exposes ``forecast_watermark``.
        schema: Schema that holds the table.

    Returns:
        The newest watermark row in stable column order; empty when there is none.

    Raises:
        ValueError: If the schema is invalid or a required base column is missing.
    """
    table: str = qualified_table(WATERMARK_TABLE, schema)
    query_sql: str = _with_row_limit(
        _WATERMARK_TEMPLATE.format(table=table), 1, dialect_name=engine.dialect.name
    )
    with engine.connect() as connection:
        frame: pd.DataFrame = pd.read_sql(text(query_sql), connection)
    if frame.empty:
        return pd.DataFrame(columns=list(WATERMARK_COLUMNS))
    missing: set[str] = set(WATERMARK_REQUIRED_COLUMNS) - set(frame.columns)
    if missing:
        raise ValueError(f"missing watermark columns: {sorted(missing)}")
    for column in WATERMARK_OPTIONAL_COLUMNS:
        if column not in frame.columns:
            frame[column] = None
    return frame.loc[:, list(WATERMARK_COLUMNS)].reset_index(drop=True)


def accuracy_metrics(frame: pd.DataFrame) -> dict[str, float]:
    """Compute accuracy and interval quality metrics for observed rows.

    The interval coverage, width and pinball definitions come from
    ``fabric_forecast.intervals.interval_metrics``; MAE and WAPE are added for
    the dashboard accuracy panel.

    Args:
        frame: Rows with ``y``, ``y_hat``, ``lo_85``, ``hi_85``, ``lo_90`` and
            ``hi_90``.

    Returns:
        Metrics keyed by name.

    Raises:
        ValueError: If a required column is missing or no complete row remains.
    """
    metrics: dict[str, float] = interval_metrics(frame)
    clean: pd.DataFrame = frame.dropna(subset=list(ACCURACY_COLUMNS))
    actual: pd.Series = clean["y"].astype(float)
    point: pd.Series = clean["y_hat"].astype(float)
    absolute_error: pd.Series = (actual - point).abs()
    denominator: float = float(actual.sum())
    wape: float = float(absolute_error.sum() / denominator) if denominator else float("nan")
    metrics["mae"] = float(absolute_error.mean())
    metrics["wape"] = wape
    return metrics


def accuracy_by(frame: pd.DataFrame, by: Sequence[str]) -> pd.DataFrame:
    """Compute :func:`accuracy_metrics` per group.

    Args:
        frame: Rows with the accuracy and grouping columns.
        by: Grouping columns, for example ``("series",)``.

    Returns:
        One row per group with the grouping columns and metrics.

    Raises:
        ValueError: If ``by`` is empty or no complete row remains.
    """
    columns: list[str] = list(by)
    if not columns:
        raise ValueError("by must contain at least one column")
    clean: pd.DataFrame = frame.dropna(subset=list(ACCURACY_COLUMNS))
    if clean.empty:
        raise ValueError("the frame has no complete rows")
    rows: list[dict[str, Any]] = []
    for keys, group in clean.groupby(columns, dropna=False):
        values: tuple[Any, ...] = keys if isinstance(keys, tuple) else (keys,)
        row: dict[str, Any] = dict(zip(columns, values, strict=True))
        row.update(accuracy_metrics(group))
        rows.append(row)
    return pd.DataFrame(rows)


def forecast_kpis(rows: pd.DataFrame, level: str) -> dict[str, float]:
    """Compute the contextual KPI strip for the selected forecast slice.

    Args:
        rows: One series at one level, with `h`, `y_hat`, `lo_85` and `hi_85`.
        level: Selected level (``hour``, ``day`` or ``week``).

    Returns:
        ``window`` (number of horizon rows), ``total``, ``peak``, ``trough`` and
        ``band_width_85`` (mean relative 85% width over positive forecasts).

    Raises:
        ValueError: If the level is unknown or the frame is empty.
    """
    if level not in _KPI_WINDOWS:
        raise ValueError(f"unknown level: {level!r}")
    if rows.empty:
        raise ValueError("the frame has no rows")
    ordered: pd.DataFrame = rows.sort_values("h")
    window: int | None = _KPI_WINDOWS[level]
    subset: pd.DataFrame = ordered if window is None else ordered.head(window)
    point: pd.Series = subset["y_hat"].astype(float)
    low: pd.Series = subset["lo_85"].astype(float)
    high: pd.Series = subset["hi_85"].astype(float)
    relative: pd.Series = ((high - low) / point.where(point > 0)).dropna()
    band_width: float = float(relative.mean()) if not relative.empty else float("nan")
    return {
        "window": float(len(subset)),
        "total": float(point.sum()),
        "peak": float(point.max()),
        "trough": float(point.min()),
        "band_width_85": band_width,
    }


def compare_origins(
    primary: pd.DataFrame,
    secondary: pd.DataFrame,
    *,
    keys: Sequence[str] = ("series", "level", "h"),
) -> pd.DataFrame:
    """Compare two origins' point forecasts by key.

    Args:
        primary: Rows of the selected origin.
        secondary: Rows of the comparison origin.
        keys: Join columns identifying a forecast node.

    Returns:
        Outer-joined rows with ``y_hat_compare`` and ``delta``
        (``secondary - primary``) columns, sorted by key.
    """
    key_columns: list[str] = list(keys)
    if not key_columns:
        raise ValueError("keys must contain at least one column")
    left: pd.DataFrame = primary.copy()
    right: pd.DataFrame = secondary.loc[:, [*key_columns, "y_hat"]].rename(
        columns={"y_hat": "y_hat_compare"}
    )
    merged: pd.DataFrame = left.merge(right, on=key_columns, how="outer", sort=False)
    merged["delta"] = merged["y_hat_compare"].astype(float) - merged["y_hat"].astype(float)
    return merged.sort_values(key_columns).reset_index(drop=True)


def parse_query_state(
    params: Mapping[str, Any],
    *,
    origins: Sequence[Any],
    levels: Sequence[str] = LEVELS,
    series: Sequence[str] = SERIES_ORDER,
    views: Sequence[str] = VIEWS,
) -> dict[str, Any]:
    """Validate dashboard state read from URL query parameters.

    Args:
        params: Mapping such as ``st.query_params``.
        origins: Available reconciled origins, newest first.
        levels: Available levels.
        series: Available series names.
        views: Available views.

    Returns:
        Validated state with ``origin``, ``level``, ``series``, ``view`` and
        optional ``origin2``; invalid or missing values fall back safely.
    """
    origin: Any = _match_option(params.get("origin"), origins, origins[0] if origins else None)
    level: str = str(_match_option(params.get("level"), levels, "hour"))
    default_series: str = "total" if "total" in series else (series[0] if series else "total")
    series_name: str = str(_match_option(params.get("series"), series, default_series))
    view: str = str(_match_option(params.get("view"), views, views[0] if views else "Forecast"))
    raw_compare: str | None = _param_value(params.get("origin2"))
    origin2: Any | None = None
    if raw_compare:
        candidate: Any = _match_option(raw_compare, origins, None)
        if candidate is not None and str(candidate) != str(origin):
            origin2 = candidate
    return {
        "origin": origin,
        "level": level,
        "series": series_name,
        "view": view,
        "origin2": origin2,
    }


def query_params_for_state(state: Mapping[str, Any]) -> dict[str, str]:
    """Serialize dashboard state into URL query parameters.

    Args:
        state: Validated dashboard state.

    Returns:
        String-valued query parameters; ``origin2`` is omitted when unset.
    """
    params: dict[str, str] = {
        "origin": str(state.get("origin", "")),
        "level": str(state.get("level", "hour")),
        "series": str(state.get("series", "total")),
        "view": str(state.get("view", "Forecast")),
    }
    origin2: Any | None = state.get("origin2")
    if origin2 is not None:
        params["origin2"] = str(origin2)
    return params


def latest_monitoring(frame: pd.DataFrame) -> pd.DataFrame:
    """Return the latest monitoring window per series.

    Args:
        frame: Rows from :func:`load_monitoring`.

    Returns:
        One row per series (the latest by ``window_end``/``window_start``),
        ordered by series.
    """
    if frame.empty:
        return frame.copy()
    order_column: str = "window_end" if "window_end" in frame.columns else "window_start"
    ordered: pd.DataFrame = frame.assign(
        _order=pd.to_datetime(frame[order_column], errors="coerce")
    ).sort_values(["series", "_order"], kind="mergesort")
    latest: pd.DataFrame = ordered.groupby("series", sort=False).tail(1)
    return latest.drop(columns=["_order"]).reset_index(drop=True)


def summarize_monitoring(frame: pd.DataFrame) -> dict[str, Any]:
    """Summarize the current monitoring state for the dashboard panel.

    Alert and data-quality counts reflect only the latest state per series, not
    any historical breach retained in the lookback.

    Args:
        frame: Rows from :func:`load_monitoring`, already scoped to the lookback.

    Returns:
        Window count, latest-state alert and data-quality counts, derived
        ``retrain_requested`` and the latest window end.
    """
    if frame.empty:
        return {
            "windows": 0,
            "alerts": 0,
            "dq_alerts": 0,
            "retrain_requested": False,
            "latest_window": None,
        }
    latest_rows: pd.DataFrame = latest_monitoring(frame)
    alerts: pd.Series = latest_rows.get("alert", pd.Series(False, index=latest_rows.index)).fillna(
        False
    )
    dq_alerts: pd.Series = latest_rows.get(
        "dq_alert", pd.Series(False, index=latest_rows.index)
    ).fillna(False)
    end_column: str = "window_end" if "window_end" in frame.columns else "window_start"
    latest: Any = pd.to_datetime(frame[end_column]).max()
    return {
        "windows": len(frame),
        "alerts": int(alerts.astype(bool).sum()),
        "dq_alerts": int(dq_alerts.astype(bool).sum()),
        "retrain_requested": bool(alerts.astype(bool).any()),
        "latest_window": None if pd.isna(latest) else latest.isoformat(),
    }


def _utc_timestamp(value: Any) -> pd.Timestamp | None:
    """Parse a watermark timestamp as UTC-aware, returning ``None`` if absent.

    Args:
        value: Timestamp-like scalar or ``None``.

    Returns:
        The UTC-aware timestamp, or ``None`` when missing or unparseable.
    """
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        return None
    parsed: pd.Timestamp = pd.to_datetime(value, errors="coerce", utc=True)
    return None if pd.isna(parsed) else parsed


def watermark_freshness(
    latest: Mapping[str, Any] | None,
    *,
    now: datetime | pd.Timestamp | None = None,
) -> dict[str, Any]:
    """Compute wall-clock freshness and replay-clock metadata from a watermark row.

    The stored ``lag_minutes`` measures the replay-relative lag; staleness here
    is independent wall-clock age since the forecast was actually produced.
    Rows from before the schema extension fall back to ``issued_at`` and are
    flagged ``legacy`` so the UI degrades gracefully. A missing or empty
    watermark row is reported as ``unavailable`` and is never marked stale.

    Args:
        latest: Latest watermark row as a mapping, or ``None`` when unavailable.
        now: Current wall-clock instant; defaults to the current UTC time.

    Returns:
        Mapping with ``available``, ``state`` (``fresh``, ``stale`` or
        ``unavailable``), ``clock_source``, ``wall_issued_at`` (ISO string or
        None), ``age_minutes`` (float or None), ``stale`` and ``legacy``.
    """
    available: bool = latest is not None and len(latest) > 0
    clock_source: str = "unknown"
    wall_issued: pd.Timestamp | None = None
    legacy: bool = False
    if latest is not None:
        source_value: Any = latest.get("clock_source")
        if isinstance(source_value, str) and source_value.strip():
            clock_source = source_value.strip()
        wall_issued = _utc_timestamp(latest.get("issued_wall_at"))
        if wall_issued is None:
            wall_issued = _utc_timestamp(latest.get("issued_at"))
            legacy = wall_issued is not None
    current_raw: pd.Timestamp = pd.Timestamp(now) if now is not None else pd.Timestamp.now(tz="UTC")
    current: pd.Timestamp = (
        current_raw.tz_localize("UTC")
        if current_raw.tzinfo is None
        else current_raw.tz_convert("UTC")
    )
    age_minutes: float | None = None
    if wall_issued is not None:
        age_minutes = max(0.0, float((current - wall_issued).total_seconds() / 60.0))
    if available:
        stale: bool = True if age_minutes is None else age_minutes > WALL_STALE_MINUTES
        state: str = "stale" if stale else "fresh"
    else:
        stale = False
        state = "unavailable"
    return {
        "available": available,
        "state": state,
        "clock_source": clock_source,
        "wall_issued_at": None if wall_issued is None else wall_issued.isoformat(),
        "age_minutes": age_minutes,
        "stale": stale,
        "legacy": legacy,
    }


def series_options(frame: pd.DataFrame) -> list[str]:
    """Return available series in the canonical product order.

    Args:
        frame: Prediction rows with a ``series`` column.

    Returns:
        Known series in :data:`SERIES_ORDER` order followed by any extra sorted
        names.
    """
    if "series" not in frame.columns or frame.empty:
        return list(SERIES_ORDER)
    available: set[str] = {str(value) for value in frame["series"].dropna().unique()}
    ordered: list[str] = [name for name in SERIES_ORDER if name in available]
    ordered.extend(sorted(available - set(ordered)))
    return ordered


def _param_value(value: Any) -> str | None:
    """Return the first string value from a Streamlit query parameter.

    Args:
        value: Raw parameter value (string, sequence or None).

    Returns:
        The first value as text, or ``None``.
    """
    if value is None:
        return None
    if isinstance(value, (list, tuple)):
        return None if not value else str(value[0])
    return str(value)


def _match_option(value: Any, choices: Sequence[Any], default: Any) -> Any:
    """Return the choice matching a query value, or the default.

    Args:
        value: Raw value from the query parameters.
        choices: Allowed choices.
        default: Fallback when no choice matches.

    Returns:
        The matched choice or ``default``.
    """
    text_value: str | None = _param_value(value)
    if text_value is None or text_value == "":
        return default
    for choice in choices:
        if str(choice) == text_value:
            return choice
    folded: str = text_value.casefold()
    for choice in choices:
        if str(choice).casefold() == folded:
            return choice
    return default
