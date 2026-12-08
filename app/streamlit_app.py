"""Streamlit dashboard for the reconciled forecast.

Run with::

    uv sync --group app
    uv run streamlit run app/streamlit_app.py

Configuration comes from the environment, never from Git:

* ``FABRIC_SQL_SERVER``: the lakehouse SQL analytics endpoint host.
* ``FABRIC_SQL_DATABASE``: the lakehouse name (for example ``lh_analytics``).
* ``FABRIC_SQL_SCHEMA``: schema that holds ``gold_predictions``, default ``dbo``.
* ``FABRIC_SQL_DRIVER``: ODBC driver, default ``ODBC Driver 18 for SQL Server``.

The app authenticates with ``DefaultAzureCredential`` and a
``https://database.windows.net/.default`` token.
"""

from __future__ import annotations

import os
import struct
import sys
from pathlib import Path
from urllib.parse import quote_plus

import altair as alt
import pandas as pd
import streamlit as st
from azure.identity import DefaultAzureCredential
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine

ROOT: Path = Path(__file__).resolve().parents[1]
SCRIPTS: Path = ROOT / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import dashboard  # noqa: E402

SCHEMA: str = os.environ.get("FABRIC_SQL_SCHEMA", "dbo")
LEVELS: tuple[str, ...] = ("hour", "day", "week")
NUMERIC_COLUMNS: tuple[str, ...] = ("y_hat", "lo_85", "hi_85", "lo_90", "hi_90")
# d3-format gives 1,234.5; swap the separators to 1.234,5 for the axis labels.
EURO_LABEL_EXPR: str = (
    "replace(replace(replace(format(datum.value, ',.1f'), "
    "regexp(',', 'g'), 'X'), regexp('[.]', 'g'), ','), regexp('X', 'g'), '.')"
)


def fabric_engine() -> Engine:
    """Build a SQLAlchemy engine for the Fabric SQL analytics endpoint.

    Returns:
        The engine.

    Raises:
        KeyError: If ``FABRIC_SQL_SERVER`` or ``FABRIC_SQL_DATABASE`` is missing.
    """
    server: str = os.environ["FABRIC_SQL_SERVER"]
    database: str = os.environ["FABRIC_SQL_DATABASE"]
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


@st.cache_resource
def engine() -> Engine:
    """Return the cached Fabric engine.

    Returns:
        The engine.
    """
    return fabric_engine()


@st.cache_data(ttl=300)
def load(origin: object | None = None) -> pd.DataFrame:
    """Load one origin through the shared data contract.

    Args:
        origin: Origin to load; the newest when omitted.

    Returns:
        The predictions.
    """
    return dashboard.load_predictions(engine(), origin=origin, schema=SCHEMA)


def format_number(value: float) -> str:
    """Format one decimal with dot thousands and comma decimals.

    Args:
        value: Numeric value.

    Returns:
        The formatted string, or an empty string for a missing value.
    """
    if pd.isna(value):
        return ""
    return f"{value:,.1f}".replace(",", "X").replace(".", ",").replace("X", ".")


def render_line(
    rows: pd.DataFrame,
    series: str,
    *,
    x_title: str,
    x_format: str,
    day_rules: bool = False,
) -> None:
    """Render the point forecast and the 85/90 bands on a local time axis.

    Args:
        rows: One series at the selected level.
        series: Series name, for the caption.
        x_title: X-axis title.
        x_format: d3 time format for the x labels.
        day_rules: Draw a dashed line and a date label at each local midnight.
    """
    display: pd.DataFrame = rows.copy()
    display["target_start_local"] = pd.to_datetime(display["target_start_local"])
    display["y_hat_label"] = display["y_hat"].map(format_number)
    display["lo_85_label"] = display["lo_85"].map(format_number)
    display["hi_85_label"] = display["hi_85"].map(format_number)
    display["lo_90_label"] = display["lo_90"].map(format_number)
    display["hi_90_label"] = display["hi_90"].map(format_number)
    y_axis = alt.Axis(format=",.1f", labelExpr=EURO_LABEL_EXPR)
    x_axis = alt.Axis(format=x_format, labelAngle=-30, tickCount=14)
    tooltip: list[alt.Tooltip] = [
        alt.Tooltip("target_start_local:T", title="Local time", format="%d %b %H:%M"),
        alt.Tooltip("h:Q", title="h", format="d"),
        alt.Tooltip("y_hat_label:N", title="Forecast"),
        alt.Tooltip("lo_85_label:N", title="85% low"),
        alt.Tooltip("hi_85_label:N", title="85% high"),
        alt.Tooltip("lo_90_label:N", title="90% low"),
        alt.Tooltip("hi_90_label:N", title="90% high"),
    ]
    x = alt.X("target_start_local:T", title=x_title, axis=x_axis)
    band_90 = (
        alt.Chart(display)
        .mark_area(opacity=0.15)
        .encode(
            x=x,
            y=alt.Y("lo_90:Q", title="Trips (forecast)", axis=y_axis),
            y2="hi_90:Q",
        )
    )
    band_85 = (
        alt.Chart(display)
        .mark_area(opacity=0.15, color="gray")
        .encode(
            x=x,
            y=alt.Y("lo_85:Q", axis=y_axis),
            y2="hi_85:Q",
        )
    )
    line = (
        alt.Chart(display)
        .mark_line()
        .encode(
            x=x,
            y=alt.Y("y_hat:Q", title="Trips (forecast)", axis=y_axis),
            tooltip=tooltip,
        )
    )
    chart = band_90 + band_85 + line
    if day_rules:
        times: pd.Series = display["target_start_local"]
        boundaries: pd.DatetimeIndex = pd.date_range(
            times.min().normalize(), times.max().normalize(), freq="D"
        )[1:]
        if len(boundaries) > 0:
            guides: pd.DataFrame = pd.DataFrame(
                {
                    "target_start_local": boundaries,
                    "day_label": [value.strftime("%d %b") for value in boundaries],
                }
            )
            chart = (
                chart
                + alt.Chart(guides)
                .mark_rule(strokeDash=[4, 4], color="#999999")
                .encode(x=alt.X("target_start_local:T", axis=x_axis))
                + alt.Chart(guides)
                .mark_text(
                    align="left",
                    baseline="top",
                    dx=3,
                    color="#666666",
                    fontSize=10,
                )
                .encode(
                    x=alt.X("target_start_local:T", axis=x_axis),
                    y=alt.value(6),
                    text="day_label:N",
                )
            )
    if len(display) == 1:
        chart = chart + (
            alt.Chart(display)
            .mark_rule(color="black")
            .encode(
                x=alt.X("target_start_local:T", axis=x_axis),
                y=alt.Y("lo_90:Q", axis=y_axis),
                y2="hi_90:Q",
            )
        )
    st.altair_chart(chart.properties(height=360), use_container_width=True)
    st.caption(f"{series}: line is the point forecast; bands are the 85% (gray) and 90% intervals.")


def main() -> None:
    """Render the dashboard."""
    st.set_page_config(page_title="Fabric demand forecast", layout="wide")
    st.title("Demand forecast")
    st.caption(
        "Reconciled forecast (`variant=reconciled`). Bands are the 85/90 conformal "
        "intervals. Actuals are not shown; they live in `gold_demand_hourly`."
    )
    try:
        origins: list[object] = dashboard.recent_origins(engine(), schema=SCHEMA)
    except Exception as exc:
        st.error(f"Cannot read the SQL endpoint: {exc}")
        st.stop()
        return
    if not origins:
        st.warning("No reconciled rows in gold_predictions.")
        st.stop()
        return
    origin: object = st.selectbox("Origin", origins, format_func=str)
    frame: pd.DataFrame = load(origin)
    level: str = st.selectbox("Level", LEVELS, index=0)
    level_frame: pd.DataFrame = frame.loc[frame["level"] == level]
    if level_frame.empty:
        st.warning(f"No {level} rows for this origin.")
        return
    series: str = st.selectbox("Series", sorted(level_frame["series"].unique()))
    rows: pd.DataFrame = level_frame.loc[level_frame["series"] == series].sort_values("h")
    if level == "hour":
        render_line(
            rows,
            series,
            x_title="Local time",
            x_format="%H:%M",
            day_rules=True,
        )
    else:
        render_line(
            rows,
            series,
            x_title="Local date",
            x_format="%d %b",
        )
    st.caption(
        f"origin {origin} · model {rows['model_uri'].iloc[0]} · level {level} · series {series}"
    )
    styled = rows.style.format({column: format_number for column in NUMERIC_COLUMNS})
    st.dataframe(styled, use_container_width=True, height=320)


if __name__ == "__main__":
    main()
