"""Streamlit dashboard for the reconciled 168-hour forecast.

Run with::

    uv sync --group app
    uv run streamlit run app/streamlit_app.py

Configuration comes from the environment, never from Git:

* ``FABRIC_SQL_SERVER``: the lakehouse SQL analytics endpoint host.
* ``FABRIC_SQL_DATABASE``: the lakehouse name (for example ``lh_analytics``).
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
    return dashboard.load_predictions(engine(), origin=origin)


def main() -> None:
    """Render the dashboard."""
    st.set_page_config(page_title="Fabric 168h forecast", layout="wide")
    st.title("168-hour forecast")
    try:
        origins: list[object] = dashboard.recent_origins(engine())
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
    hourly: pd.DataFrame = frame.loc[frame["level"] == "hour"]
    if hourly.empty:
        st.warning("No hourly rows for this origin.")
        return
    series: str = st.selectbox("Series", sorted(hourly["series"].unique()))
    subset: pd.DataFrame = hourly.loc[hourly["series"] == series]
    band: alt.Chart = (
        alt.Chart(subset)
        .mark_area(opacity=0.18)
        .encode(
            x=alt.X("h:Q", title="Horizon (hours)"),
            y=alt.Y("lo_90:Q", title="Trips"),
            y2="hi_90:Q",
        )
    )
    inner: alt.Chart = (
        alt.Chart(subset)
        .mark_area(opacity=0.18, color="gray")
        .encode(x="h:Q", y="lo_85:Q", y2="hi_85:Q")
    )
    line: alt.Chart = alt.Chart(subset).mark_line().encode(x="h:Q", y="y_hat:Q")
    st.altair_chart(band + inner + line, use_container_width=True)
    st.caption(f"origin {origin} · model {subset['model_uri'].iloc[0]}")
    st.dataframe(frame, use_container_width=True)


if __name__ == "__main__":
    main()
