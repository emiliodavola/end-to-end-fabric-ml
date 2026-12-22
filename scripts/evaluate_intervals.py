"""Evaluate the 85/90 interval coverage and pinball loss.

Reads ``gold_predictions`` (reconciled) and the actual ``gold_demand_hourly``
from the ``lh_gold`` SQL endpoint (the shortcut exposes the predictions) and
prints the metrics by level and series, by horizon ``h``, by ``hour_of_day``
and by ``weekday_iso``. Target windows are converted from their UTC bounds to
naive New York local wall time before joining against ``pickup_hour``, matching
the dashboard alignment. The script is read-only.

Environment:

* ``FABRIC_GOLD_SQL_SERVER``: the ``lh_gold`` SQL endpoint host.
* ``FABRIC_GOLD_SQL_DATABASE``: database name, default ``lh_gold``.
* ``FABRIC_SQL_SCHEMA``: schema, default ``dbo``.
* ``FABRIC_SQL_DRIVER``: ODBC driver, default ``ODBC Driver 18 for SQL Server``.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import struct
import sys
from typing import Any
from urllib.parse import quote_plus

import dashboard
import pandas as pd
from azure.identity import DefaultAzureCredential
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

from fabric_forecast.intervals import add_calendar_columns, interval_metrics, metrics_by

SCHEMA_PATTERN: re.Pattern[str] = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
PREDICTIONS_QUERY_TEMPLATE: str = """
    SELECT p.origin, p.series, p.level, p.h,
           p.y_hat, p.lo_85, p.hi_85, p.lo_90, p.hi_90,
           p.target_start_utc, p.target_end_utc,
           p.target_start_local, p.target_end_local
    FROM {table} AS p
    WHERE p.variant = 'reconciled'
      AND p.reconciliation = :reconciliation
    {origin_filter}
    ORDER BY p.origin, p.level, p.series, p.h
"""
ACTIVE_ORIGIN_QUERY_TEMPLATE: str = """
    SELECT MAX(origin) AS origin
    FROM {table}
    WHERE variant = 'reconciled'
"""
ACTIVE_RECONCILIATION_QUERY_TEMPLATE: str = """
    SELECT reconciliation, MAX(created_at) AS latest_created_at
    FROM {table}
    WHERE variant = 'reconciled' AND origin = :origin
    GROUP BY reconciliation
    ORDER BY latest_created_at DESC, reconciliation DESC
"""
ACTUALS_QUERY_TEMPLATE: str = """
    SELECT a.service, a.pickup_hour, a.trips
    FROM {table} AS a
    WHERE a.pickup_hour >= :start_local AND a.pickup_hour < :end_local
    ORDER BY a.pickup_hour, a.service
"""
EVALUATION_COLUMNS: tuple[str, ...] = (
    "origin",
    "series",
    "level",
    "h",
    "target_start_local",
    "y",
    "y_hat",
    "lo_85",
    "hi_85",
    "lo_90",
    "hi_90",
)


def fabric_engine() -> Engine:
    """Build a SQLAlchemy engine for the ``lh_gold`` SQL endpoint.

    Returns:
        The engine.

    Raises:
        KeyError: If ``FABRIC_GOLD_SQL_SERVER`` is missing.
    """
    server: str = os.environ["FABRIC_GOLD_SQL_SERVER"]
    database: str = os.environ.get("FABRIC_GOLD_SQL_DATABASE", "lh_gold")
    driver: str = os.environ.get("FABRIC_SQL_DRIVER", "ODBC Driver 18 for SQL Server")
    token: str = DefaultAzureCredential().get_token("https://database.windows.net/.default").token
    encoded: bytes = token.encode("utf-16-le")
    attrs: dict[int, bytes] = {1256: struct.pack(f"<I{len(encoded)}s", len(encoded), encoded)}
    connection_string: str = (
        f"DRIVER={{{driver}}};SERVER={server};DATABASE={database};"
        "Encrypt=yes;TrustServerCertificate=no"
    )
    return create_engine(
        f"mssql+pyodbc:///?odbc_connect={quote_plus(connection_string)}",
        connect_args={"attrs_before": attrs},
    )


def _local_window_bounds(predictions: pd.DataFrame) -> pd.DataFrame:
    """Add naive New York local start/end columns from the UTC target bounds.

    ``target_start_local``/``target_end_local`` are returned as UTC instants by
    the SQL endpoint; the authoritative UTC columns are used when present and
    the local columns are treated as UTC instants as a fallback.

    Args:
        predictions: Prediction rows with target bound columns.

    Returns:
        A copy with ``start_local`` and ``end_local`` naive New York columns.

    Raises:
        ValueError: If target bounds are missing or unparseable.
    """
    result: pd.DataFrame = predictions.copy()
    for utc_column, local_column, output in (
        ("target_start_utc", "target_start_local", "start_local"),
        ("target_end_utc", "target_end_local", "end_local"),
    ):
        raw: pd.Series | None = None
        if utc_column in result.columns:
            candidate: pd.Series = pd.to_datetime(result[utc_column], utc=True, errors="coerce")
            if candidate.notna().all():
                raw = candidate
        if raw is None and local_column in result.columns:
            raw = pd.to_datetime(result[local_column], utc=True, errors="coerce")
        if raw is None or raw.isna().any():
            raise ValueError(f"prediction rows are missing {utc_column}/{local_column} bounds")
        result[output] = dashboard.to_new_york_naive(raw).to_numpy()
    return result


def build_evaluation_frame(predictions: pd.DataFrame, actuals: pd.DataFrame) -> pd.DataFrame:
    """Align prediction windows and sum actual demand on the New York local clock.

    Args:
        predictions: Reconciled prediction rows with UTC and local bounds.
        actuals: ``gold_demand_hourly`` rows (``service``, ``pickup_hour``,
            ``trips``) in naive New York local wall time.

    Returns:
        Evaluation rows with ``target_start_local`` (naive New York), ``y`` and
        the interval bounds; empty with the stable columns when no overlap.

    Raises:
        ValueError: If prediction bounds are missing or unparseable.
    """
    if predictions.empty:
        return pd.DataFrame(columns=list(EVALUATION_COLUMNS))
    windows: pd.DataFrame = _local_window_bounds(predictions)
    if actuals.empty:
        return pd.DataFrame(columns=list(EVALUATION_COLUMNS))
    actual: pd.DataFrame = actuals.copy()
    actual["pickup_hour"] = pd.to_datetime(actual["pickup_hour"], errors="coerce")
    actual["trips"] = pd.to_numeric(actual["trips"], errors="coerce")
    actual = actual.dropna(subset=["pickup_hour", "trips"])
    if actual.empty:
        return pd.DataFrame(columns=list(EVALUATION_COLUMNS))
    actual["hour_bucket"] = actual["pickup_hour"].dt.floor("h")
    by_series: dict[str, pd.Series] = {
        "total": actual.groupby("hour_bucket")["trips"].sum().sort_index()
    }
    for service, group in actual.groupby("service", sort=False):
        by_series[str(service)] = group.groupby("hour_bucket")["trips"].sum().sort_index()
    outputs: list[pd.DataFrame] = []
    for series_name, group in windows.groupby("series", sort=False):
        hourly: pd.Series | None = by_series.get(str(series_name))
        if hourly is None or hourly.empty:
            continue
        sums: pd.Series
        covered: pd.Series
        sums, covered = dashboard.complete_window_totals(group, hourly)
        selected: pd.DataFrame = group.loc[
            covered,
            [
                "origin",
                "series",
                "level",
                "h",
                "start_local",
                "y_hat",
                "lo_85",
                "hi_85",
                "lo_90",
                "hi_90",
            ],
        ].copy()
        if selected.empty:
            continue
        selected["target_start_local"] = selected["start_local"]
        selected["y"] = sums[covered.to_numpy()].to_numpy()
        outputs.append(selected.loc[:, list(EVALUATION_COLUMNS)])
    if not outputs:
        return pd.DataFrame(columns=list(EVALUATION_COLUMNS))
    return (
        pd.concat(outputs, ignore_index=True)
        .sort_values(["origin", "level", "series", "h"])
        .reset_index(drop=True)
    )


def _active_reconciliation(
    connection: Any,
    *,
    table: str,
    origin: str | None,
) -> tuple[str | None, str | None]:
    """Resolve the active reconciliation method for the rows being read.

    The active method is the newest reconciliation recorded for the requested
    origin, or for the newest reconciled origin when no origin filter is given.
    When an origin has legacy rows from several methods, the method with the
    latest ``created_at`` wins.

    Args:
        connection: SQLAlchemy connection for the SQL endpoint.
        table: Validated qualified predictions table.
        origin: Explicit origin filter, or ``None`` to use the newest origin.

    Returns:
        ``(origin, reconciliation)``; both ``None`` when no reconciled rows exist.
    """
    target_origin: Any = origin
    if target_origin is None:
        origin_row: Any = connection.execute(
            text(ACTIVE_ORIGIN_QUERY_TEMPLATE.format(table=table))
        ).first()
        if origin_row is None or origin_row[0] is None:
            return None, None
        target_origin = origin_row[0]
    rows: list[Any] = list(
        connection.execute(
            text(ACTIVE_RECONCILIATION_QUERY_TEMPLATE.format(table=table)),
            {"origin": target_origin},
        ).fetchall()
    )
    if not rows or rows[0][0] is None:
        return None, None
    return str(target_origin), str(rows[0][0])


def load_evaluation_frame(
    engine: Engine,
    *,
    schema: str = dashboard.DEFAULT_SCHEMA,
    origin: str | None = None,
) -> pd.DataFrame:
    """Read predictions and actuals from the SQL endpoint and align them locally.

    The predictions read is restricted to the active reconciliation method so
    rows from different methods are never mixed in the metrics.

    Args:
        engine: SQLAlchemy engine for the ``lh_gold`` endpoint.
        schema: Schema holding both tables.
        origin: Optional origin filter.

    Returns:
        The evaluation frame from :func:`build_evaluation_frame`.

    Raises:
        ValueError: If prediction bounds are missing or the schema is invalid.
    """
    predictions_table: str = dashboard.qualified_table("gold_predictions", schema)
    actuals_table: str = dashboard.qualified_table("gold_demand_hourly", schema)
    with engine.connect() as connection:
        active_origin: str | None
        reconciliation: str | None
        active_origin, reconciliation = _active_reconciliation(
            connection, table=predictions_table, origin=origin
        )
        if active_origin is None or reconciliation is None:
            return pd.DataFrame(columns=list(EVALUATION_COLUMNS))
        origin_filter: str = "AND p.origin = :origin" if origin else ""
        params: dict[str, Any] = {"reconciliation": reconciliation}
        if origin:
            params["origin"] = origin
        predictions: pd.DataFrame = pd.read_sql(
            text(
                PREDICTIONS_QUERY_TEMPLATE.format(
                    table=predictions_table, origin_filter=origin_filter
                )
            ),
            connection,
            params=params,
        )
        if predictions.empty:
            return pd.DataFrame(columns=list(EVALUATION_COLUMNS))
        windows: pd.DataFrame = _local_window_bounds(predictions)
        start_text: str = pd.Timestamp(windows["start_local"].min()).strftime("%Y-%m-%d %H:%M:%S")
        end_text: str = pd.Timestamp(windows["end_local"].max()).strftime("%Y-%m-%d %H:%M:%S")
        actuals: pd.DataFrame = pd.read_sql(
            text(ACTUALS_QUERY_TEMPLATE.format(table=actuals_table)),
            connection,
            params={"start_local": start_text, "end_local": end_text},
        )
    return build_evaluation_frame(predictions, actuals)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the command-line arguments.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.

    Returns:
        The parsed arguments.
    """
    parser: argparse.ArgumentParser = argparse.ArgumentParser(
        description="Evaluate the forecast interval coverage and pinball loss."
    )
    parser.add_argument("--origin", default=None, help="Only this origin (ISO timestamp)")
    parser.add_argument("--json", action="store_true", help="Print the raw report as JSON")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Run the evaluation and print the report.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.

    Returns:
        ``0`` on success, ``1`` on a missing configuration, and ``0`` when there
        is no actual overlap yet.
    """
    args: argparse.Namespace = parse_args(argv)
    schema: str = os.environ.get("FABRIC_SQL_SCHEMA", dashboard.DEFAULT_SCHEMA)
    if not SCHEMA_PATTERN.match(schema):
        sys.stderr.write(f"invalid schema identifier: {schema!r}\n")
        return 1
    try:
        frame: pd.DataFrame = load_evaluation_frame(
            fabric_engine(), schema=schema, origin=args.origin
        )
    except Exception as exc:
        sys.stderr.write(f"Cannot read the SQL endpoint: {exc}\n")
        return 1
    if frame.empty:
        print(
            "No overlapping actuals. The August replay (#35) must produce the month first, "
            "or the origin is outside the realized data."
        )
        return 0
    frame = add_calendar_columns(frame)
    overall: dict[str, float] = interval_metrics(frame)
    by: pd.DataFrame = metrics_by(frame, ("level", "series"))
    by_h: pd.DataFrame = metrics_by(frame, ("level", "series", "h"))
    by_hour: pd.DataFrame = metrics_by(frame, ("level", "series", "hour_of_day"))
    by_weekday: pd.DataFrame = metrics_by(frame, ("level", "series", "weekday_iso"))
    if args.json:
        sys.stdout.write(
            json.dumps(
                {
                    "overall": overall,
                    "by": by.to_dict(orient="records"),
                    "by_h": by_h.to_dict(orient="records"),
                    "by_hour": by_hour.to_dict(orient="records"),
                    "by_weekday": by_weekday.to_dict(orient="records"),
                },
                indent=2,
            )
            + "\n"
        )
    else:
        print("overall:")
        for key, value in overall.items():
            print(f"  {key}: {value:.4f}")
        print("\nby level and series:")
        print(by.to_string(index=False))
        print("\nby hour of day:")
        print(by_hour.to_string(index=False))
        print("\nby weekday:")
        print(by_weekday.to_string(index=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
