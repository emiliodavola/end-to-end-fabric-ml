"""Evaluate the 85/90 interval coverage and pinball loss.

Reads ``gold_predictions`` (reconciled) and the actual ``gold_demand_hourly``
from the ``lh_gold`` SQL endpoint (the shortcut exposes the predictions) and
prints the metrics by level and series, by horizon ``h``, by ``hour_of_day``
and by ``weekday_iso``. The script is read-only.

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

import pandas as pd
from azure.identity import DefaultAzureCredential
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

from fabric_forecast.intervals import add_calendar_columns, interval_metrics, metrics_by

SCHEMA_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
QUERY_TEMPLATE = """
    SELECT p.origin, p.series, p.level, p.h,
           p.y_hat, p.lo_85, p.hi_85, p.lo_90, p.hi_90,
           MIN(p.target_start_local) AS target_start_local,
           SUM(a.trips) AS y
    FROM {schema}.gold_predictions AS p
    JOIN {schema}.gold_demand_hourly AS a
      ON a.pickup_hour >= p.target_start_local
     AND a.pickup_hour < p.target_end_local
     AND (p.series = 'total' OR a.service = p.series)
    WHERE p.variant = 'reconciled'
    {origin_filter}
    GROUP BY p.origin, p.series, p.level, p.h,
             p.y_hat, p.lo_85, p.hi_85, p.lo_90, p.hi_90
    ORDER BY p.origin, p.level, p.series, p.h
"""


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
    schema: str = os.environ.get("FABRIC_SQL_SCHEMA", "dbo")
    if not SCHEMA_PATTERN.match(schema):
        sys.stderr.write(f"invalid schema identifier: {schema!r}\n")
        return 1
    origin_filter: str = "AND p.origin = :origin" if args.origin else ""
    query = text(QUERY_TEMPLATE.format(schema=schema, origin_filter=origin_filter))
    params: dict[str, Any] = {"origin": args.origin} if args.origin else {}
    try:
        with fabric_engine().connect() as connection:
            frame: pd.DataFrame = pd.read_sql(query, connection, params=params)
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
