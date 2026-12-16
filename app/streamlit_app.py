"""Streamlit dashboard for the reconciled forecast.

Run with::

    uv sync --group app
    uv run streamlit run app/streamlit_app.py

Configuration comes from the environment, never from Git:

* ``FABRIC_SQL_SERVER``: the lakehouse SQL analytics endpoint host.
* ``FABRIC_SQL_DATABASE``: the lakehouse name (for example ``lh_analytics``).
* ``FABRIC_SQL_SCHEMA``: schema that holds ``gold_predictions``, default ``dbo``.
* ``FABRIC_SQL_DRIVER``: ODBC driver, default ``ODBC Driver 18 for SQL Server``.
* ``FABRIC_GOLD_SQL_SERVER``: optional ``lh_gold`` endpoint host for actuals
  (defaults to ``FABRIC_SQL_SERVER``).
* ``FABRIC_GOLD_SQL_DATABASE``: database for actuals, default ``lh_gold``
  when ``FABRIC_GOLD_SQL_SERVER`` is set.

The app authenticates with ``DefaultAzureCredential`` and a
``https://database.windows.net/.default`` token.
"""

from __future__ import annotations

import html
import os
import struct
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import quote_plus

import altair as alt
import pandas as pd
import streamlit as st

ROOT: Path = Path(__file__).resolve().parents[1]
SCRIPTS: Path = ROOT / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import dashboard  # noqa: E402

if TYPE_CHECKING:
    from sqlalchemy.engine import Engine

SCHEMA: str = os.environ.get("FABRIC_SQL_SCHEMA", "dbo")
LEVELS: tuple[str, ...] = dashboard.LEVELS
VIEWS: tuple[str, ...] = dashboard.VIEWS
NUMERIC_COLUMNS: tuple[str, ...] = (
    "y_hat",
    "lo_85",
    "hi_85",
    "lo_90",
    "hi_90",
    "y",
    "y_hat_compare",
    "delta",
)
CHART_HEIGHT: int = 560
SMALL_CHART_HEIGHT: int = 260
FORECAST_COLOR: str = "#1d4ed8"
BAND_90_COLOR: str = "#93c5fd"
BAND_85_COLOR: str = "#60a5fa"
ACTUAL_COLOR: str = "#0f766e"
COMPARE_COLOR: str = "#64748b"
KPI_TITLES: dict[str, tuple[str, str, str, str]] = {
    "hour": ("Next 24 h total", "Peak (24 h)", "Trough (24 h)", "85% band width"),
    "day": ("Next 7 d total", "Peak (7 d)", "Trough (7 d)", "85% band width"),
    "week": ("4-week total", "Peak week", "Trough week", "85% band width"),
}
# d3-format gives 1,234.5; swap the separators to 1.234,5 for the axis labels.
EURO_LABEL_EXPR: str = (
    "replace(replace(replace(format(datum.value, ',.1f'), "
    "regexp(',', 'g'), 'X'), regexp('[.]', 'g'), ','), regexp('X', 'g'), '.')"
)


def _build_engine(server: str, database: str) -> Engine:
    """Build a SQLAlchemy engine for a Fabric SQL endpoint.

    Args:
        server: Endpoint host.
        database: Lakehouse database name.

    Returns:
        The engine.
    """
    from azure.identity import DefaultAzureCredential
    from sqlalchemy import create_engine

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


def fabric_engine() -> Engine:
    """Build the engine for the endpoint that serves ``gold_predictions``.

    Returns:
        The engine.
    """
    return _build_engine(os.environ["FABRIC_SQL_SERVER"], os.environ["FABRIC_SQL_DATABASE"])


def gold_fabric_engine() -> Engine:
    """Build the engine used for actuals.

    When ``FABRIC_GOLD_SQL_SERVER`` is set, the connection targets that endpoint
    and defaults the database to ``lh_gold``; otherwise it falls back to the
    primary ``FABRIC_SQL_*`` endpoint.

    Returns:
        The engine.
    """
    gold_server: str | None = os.environ.get("FABRIC_GOLD_SQL_SERVER")
    if gold_server:
        database: str = os.environ.get("FABRIC_GOLD_SQL_DATABASE", "lh_gold")
        return _build_engine(gold_server, database)
    return _build_engine(
        os.environ["FABRIC_SQL_SERVER"],
        os.environ.get("FABRIC_GOLD_SQL_DATABASE", os.environ["FABRIC_SQL_DATABASE"]),
    )


@st.cache_resource
def engine() -> Engine:
    """Return the cached primary Fabric engine.

    Returns:
        The engine.
    """
    return fabric_engine()


@st.cache_resource
def gold_engine() -> Engine:
    """Return the cached engine for actuals tables.

    Returns:
        The engine.
    """
    return gold_fabric_engine()


@st.cache_data(ttl=300)
def load_origins() -> list[object]:
    """Load the recent reconciled origins, newest first.

    Returns:
        The origins.
    """
    return dashboard.recent_origins(engine(), schema=SCHEMA)


@st.cache_data(ttl=300)
def load(origin: object | None = None) -> pd.DataFrame:
    """Load one origin through the shared data contract.

    Args:
        origin: Origin to load; the newest when omitted.

    Returns:
        The predictions.
    """
    return dashboard.load_predictions(engine(), origin=origin, schema=SCHEMA)


@st.cache_data(ttl=300)
def load_actuals(origin: object | None = None) -> pd.DataFrame:
    """Load observed demand for one origin when the gold endpoint is available.

    Args:
        origin: Origin to load.

    Returns:
        The actuals rows.
    """
    return dashboard.load_actuals(gold_engine(), origin=origin, schema=SCHEMA)


@st.cache_data(ttl=300)
def load_monitoring() -> pd.DataFrame:
    """Load the monitoring windows from the analytics endpoint.

    Returns:
        The monitoring rows.
    """
    return dashboard.load_monitoring(engine(), schema=SCHEMA)


@st.cache_data(ttl=300)
def load_watermark() -> pd.DataFrame:
    """Load the serving watermark rows from the analytics endpoint.

    Returns:
        The watermark rows, newest origin first.
    """
    return dashboard.load_watermark(engine(), schema=SCHEMA)


def format_decimal(value: float, digits: int = 2) -> str:
    """Format a decimal with dot thousands and comma decimals.

    Args:
        value: Numeric value.
        digits: Number of decimal digits.

    Returns:
        The formatted string, or ``-`` for a missing value.
    """
    if pd.isna(value):
        return "-"
    return f"{value:,.{digits}f}".replace(",", "X").replace(".", ",").replace("X", ".")


def format_number(value: float) -> str:
    """Format one decimal with dot thousands and comma decimals.

    Args:
        value: Numeric value.

    Returns:
        The formatted string, or an empty string for a missing value.
    """
    if pd.isna(value):
        return ""
    return format_decimal(value, 1)


def format_percent(value: float) -> str:
    """Format a fraction as a percentage with a comma decimal separator.

    Args:
        value: Fraction (for example ``0.861``).

    Returns:
        The formatted percentage, or ``-`` for a missing value.
    """
    if pd.isna(value):
        return "-"
    return f"{value * 100:,.1f}%".replace(",", "X").replace(".", ",").replace("X", ".")


def format_timestamp(value: Any) -> str:
    """Format a timestamp for metadata and monitoring display.

    Args:
        value: Timestamp-like scalar.

    Returns:
        A compact UTC string or ``-``.
    """
    if value is None or pd.isna(value):
        return "-"
    parsed: pd.Timestamp = pd.to_datetime(value, errors="coerce")
    if pd.isna(parsed):
        return "-"
    return parsed.strftime("%Y-%m-%d %H:%M UTC")


def render_chips(items: list[tuple[str, str]]) -> None:
    """Render compact metadata chips.

    Args:
        items: Label/value pairs.
    """
    chips: list[str] = []
    for label, value in items:
        chips.append(
            '<span style="display:inline-flex;align-items:baseline;gap:0.35rem;'
            "padding:0.2rem 0.55rem;border:1px solid #e2e8f0;border-radius:999px;"
            'background:#f8fafc;font-size:0.78rem;color:#334155;margin:0 0.35rem 0.35rem 0;">'
            f'<span style="font-weight:650;color:#64748b;text-transform:uppercase;'
            f'letter-spacing:0.04em;font-size:0.68rem;">{html.escape(label)}</span>'
            f"<span>{html.escape(value)}</span></span>"
        )
    st.markdown(
        f'<div style="display:flex;flex-wrap:wrap;align-items:center;gap:0.1rem;">'
        f"{''.join(chips)}</div>",
        unsafe_allow_html=True,
    )


def render_legend(*, has_actual: bool, has_compare: bool) -> None:
    """Render the chart legend with colored swatches.

    Args:
        has_actual: Whether the actuals series is present.
        has_compare: Whether the comparison origin series is present.
    """
    line_style: str = (
        "display:inline-block;width:18px;height:3px;vertical-align:middle;margin-right:0.35rem;"
    )
    box_style: str = (
        "display:inline-block;width:16px;height:11px;vertical-align:middle;margin-right:0.35rem;"
        "border-radius:2px;"
    )
    items: list[str] = [
        f'<span><span style="{line_style}background:{FORECAST_COLOR};"></span>Forecast</span>',
        f'<span><span style="{box_style}background:{BAND_85_COLOR};opacity:0.55;"></span>'
        "85% interval</span>",
        f'<span><span style="{box_style}background:{BAND_90_COLOR};opacity:0.75;"></span>'
        "90% interval</span>",
    ]
    if has_actual:
        items.append(
            f'<span><span style="{line_style}background:{ACTUAL_COLOR};"></span>Actuals</span>'
        )
    if has_compare:
        items.append(
            f'<span><span style="{line_style}background:{COMPARE_COLOR};'
            'border-top:2px dashed transparent;"></span>Comparison origin</span>'
        )
    st.markdown(
        '<div style="display:flex;flex-wrap:wrap;gap:1rem;align-items:center;color:#475569;'
        'font-size:0.82rem;margin:0.15rem 0 0.35rem 0;">'
        f"{''.join(items)}</div>",
        unsafe_allow_html=True,
    )


def _display_frame(rows: pd.DataFrame) -> pd.DataFrame:
    """Prepare a forecast frame with display labels.

    Args:
        rows: Forecast rows.

    Returns:
        The copy with timestamp parsed and formatted label columns.
    """
    display: pd.DataFrame = rows.copy()
    display["target_start_local"] = pd.to_datetime(display["target_start_local"])
    for column in ("y_hat", "lo_85", "hi_85", "lo_90", "hi_90"):
        if column in display.columns:
            display[f"{column}_label"] = display[column].map(format_number)
    if "y" in display.columns:
        display["actual_label"] = display["y"].map(format_number)
    if "y_hat_compare" in display.columns:
        display["y_hat_compare_label"] = display["y_hat_compare"].map(format_number)
    return display


def _y_channel(
    field: str, *, title: str, axis: alt.Axis, y_domain: tuple[float, float] | None
) -> Any:
    """Build a y encoding, optionally with a shared domain.

    Args:
        field: Field name.
        title: Axis title.
        axis: Axis configuration.
        y_domain: Optional shared domain.

    Returns:
        The Altair y encoding.
    """
    if y_domain is None:
        return alt.Y(field, title=title, axis=axis)
    return alt.Y(field, title=title, axis=axis, scale=alt.Scale(domain=list(y_domain)))


def build_forecast_chart(
    rows: pd.DataFrame,
    *,
    series: str,
    x_title: str,
    x_format: str,
    day_rules: bool = False,
    height: int = CHART_HEIGHT,
    y_domain: tuple[float, float] | None = None,
) -> Any:
    """Build the layered Altair forecast chart.

    Args:
        rows: One series at the selected level, optionally with actuals and a
            comparison origin.
        series: Series name, used for the chart identity.
        x_title: X-axis title.
        x_format: d3 time format for x labels.
        day_rules: Draw dashed midnight guides and day labels.
        height: Chart height in pixels.
        y_domain: Optional shared y domain for small multiples.

    Returns:
        The Altair chart.
    """
    display: pd.DataFrame = _display_frame(rows)
    y_axis: alt.Axis = alt.Axis(format=",.1f", labelExpr=EURO_LABEL_EXPR, title="Trips")
    x_axis: alt.Axis = alt.Axis(format=x_format, labelAngle=-30, tickCount=14, title=x_title)
    x: alt.X = alt.X("target_start_local:T", title=x_title, axis=x_axis)
    tooltip: list[alt.Tooltip] = [
        alt.Tooltip("target_start_local:T", title="Local time", format="%d %b %H:%M"),
        alt.Tooltip("h:Q", title="h", format="d"),
        alt.Tooltip("y_hat_label:N", title="Forecast"),
        alt.Tooltip("lo_85_label:N", title="85% low"),
        alt.Tooltip("hi_85_label:N", title="85% high"),
        alt.Tooltip("lo_90_label:N", title="90% low"),
        alt.Tooltip("hi_90_label:N", title="90% high"),
    ]
    has_actual: bool = "y" in display.columns and display["y"].notna().any()
    has_compare: bool = (
        "y_hat_compare" in display.columns and display["y_hat_compare"].notna().any()
    )
    if has_actual:
        tooltip.append(alt.Tooltip("actual_label:N", title="Actual"))
    if has_compare:
        tooltip.append(alt.Tooltip("y_hat_compare_label:N", title="Comparison origin"))
    band_90 = (
        alt.Chart(display)
        .mark_area(opacity=0.18, color=BAND_90_COLOR, interpolate="monotone")
        .encode(
            x=x,
            y=_y_channel("lo_90:Q", title="Trips", axis=y_axis, y_domain=y_domain),
            y2="hi_90:Q",
        )
    )
    band_85 = (
        alt.Chart(display)
        .mark_area(opacity=0.22, color=BAND_85_COLOR, interpolate="monotone")
        .encode(
            x=x,
            y=_y_channel("lo_85:Q", title="Trips", axis=y_axis, y_domain=y_domain),
            y2="hi_85:Q",
        )
    )
    layers: list[Any] = [band_90, band_85]
    if has_compare:
        layers.append(
            alt.Chart(display)
            .mark_line(
                color=COMPARE_COLOR,
                strokeDash=[6, 4],
                strokeWidth=1.6,
                interpolate="monotone",
            )
            .encode(
                x=x,
                y=_y_channel("y_hat_compare:Q", title="Trips", axis=y_axis, y_domain=y_domain),
            )
        )
    layers.append(
        alt.Chart(display)
        .mark_line(color=FORECAST_COLOR, strokeWidth=2.4, interpolate="monotone")
        .encode(x=x, y=_y_channel("y_hat:Q", title="Trips", axis=y_axis, y_domain=y_domain))
    )
    if has_actual:
        actual_display: pd.DataFrame = display.loc[display["y"].notna()]
        layers.append(
            alt.Chart(actual_display)
            .mark_line(color=ACTUAL_COLOR, strokeWidth=2.0, interpolate="monotone")
            .encode(x=x, y=_y_channel("y:Q", title="Trips", axis=y_axis, y_domain=y_domain))
        )
        layers.append(
            alt.Chart(actual_display)
            .mark_point(filled=True, size=26, color=ACTUAL_COLOR)
            .encode(x=x, y=_y_channel("y:Q", title="Trips", axis=y_axis, y_domain=y_domain))
        )
    hover = alt.selection_point(
        fields=["target_start_local"], nearest=True, on="pointerover", empty=False
    )
    layers.append(
        alt.Chart(display)
        .mark_circle(size=80, opacity=0.001)
        .encode(
            x=x,
            y=_y_channel("y_hat:Q", title="Trips", axis=y_axis, y_domain=y_domain),
            tooltip=tooltip,
        )
        .add_params(hover)
    )
    chart: Any = layers[0]
    for layer in layers[1:]:
        chart = chart + layer
    if day_rules:
        times: pd.Series = pd.to_datetime(display["target_start_local"])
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
                .mark_rule(strokeDash=[4, 4], color="#cbd5e1")
                .encode(x=alt.X("target_start_local:T", axis=x_axis))
                + alt.Chart(guides)
                .mark_text(
                    align="left",
                    baseline="top",
                    dx=3,
                    color="#64748b",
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
            .mark_rule(color=FORECAST_COLOR, strokeWidth=2)
            .encode(
                x=alt.X("target_start_local:T", axis=x_axis),
                y=_y_channel("lo_90:Q", title="Trips", axis=y_axis, y_domain=y_domain),
                y2="hi_90:Q",
            )
        )
    return (
        chart.properties(height=height, title=f"{series.title()} forecast")
        .configure_view(stroke=None)
        .configure_axis(
            gridColor="#e2e8f0",
            gridOpacity=0.65,
            domainColor="#cbd5e1",
            labelColor="#475569",
            titleColor="#334155",
        )
    )


def render_kpis(rows: pd.DataFrame, level: str) -> None:
    """Render the contextual KPI strip for one series and level.

    Args:
        rows: One series at one level.
        level: Selected level.
    """
    kpis: dict[str, float] = dashboard.forecast_kpis(rows, level)
    titles: tuple[str, str, str, str] = KPI_TITLES[level]
    columns: list[Any] = list(st.columns(4, gap="small"))
    values: tuple[tuple[str, str], ...] = (
        (titles[0], format_number(kpis["total"])),
        (titles[1], format_number(kpis["peak"])),
        (titles[2], format_number(kpis["trough"])),
        (titles[3], format_percent(kpis["band_width_85"])),
    )
    for column, (label, value) in zip(columns, values, strict=True):
        with column, st.container(border=True):
            st.metric(label, value)


def render_forecast_table(
    rows: pd.DataFrame,
    *,
    series: str,
    level: str,
) -> None:
    """Render the collapsible slice table with CSV download.

    Args:
        rows: Selected slice with optional actuals and comparison columns.
        series: Selected series.
        level: Selected level.
    """
    with st.expander("Data table", expanded=False):
        numeric: list[str] = [column for column in NUMERIC_COLUMNS if column in rows.columns]
        display: pd.DataFrame = rows.copy()
        display["target_start_local"] = pd.to_datetime(display["target_start_local"])
        table_columns: list[str] = [
            column
            for column in (
                "target_start_local",
                "target_end_local",
                "h",
                *numeric,
            )
            if column in display.columns
        ]
        table: pd.DataFrame = display.loc[:, table_columns]
        styled = table.style.format(
            {column: format_number for column in numeric},
            na_rep="",
        )
        st.dataframe(styled, width="stretch", height=280)
        csv_bytes: bytes = table.to_csv(index=False).encode("utf-8")
        st.download_button(
            "Download CSV",
            data=csv_bytes,
            file_name=f"forecast_{series}_{level}.csv",
            mime="text/csv",
            key="download_forecast_csv",
        )


def _safe_actuals(origin: object) -> tuple[pd.DataFrame | None, str | None]:
    """Load actuals for one origin without breaking the page.

    Args:
        origin: Selected origin.

    Returns:
        ``(frame, error)``; ``frame`` is ``None`` when the query failed.
    """
    try:
        return load_actuals(origin), None
    except Exception as exc:
        return None, str(exc)


def _actual_rows_error() -> str:
    """Return the guidance shown when the actuals endpoint is unavailable.

    Returns:
        The guidance text.
    """
    return (
        "Actuals are unavailable on this connection. Configure "
        "`FABRIC_GOLD_SQL_SERVER` / `FABRIC_GOLD_SQL_DATABASE` (for example the `lh_gold` "
        "endpoint) to enable the overlay, accuracy metrics and comparison metrics."
    )


def _sync_query_params(
    *,
    origin: object,
    level: str,
    series: str,
    view: str,
    origin2: object | None,
) -> None:
    """Write the current dashboard state into URL query parameters.

    Args:
        origin: Selected origin.
        level: Selected level.
        series: Selected series.
        view: Selected view.
        origin2: Optional comparison origin.
    """
    desired: dict[str, str] = dashboard.query_params_for_state(
        {"origin": origin, "level": level, "series": series, "view": view, "origin2": origin2}
    )
    for key, value in desired.items():
        if st.query_params.get(key) != value:
            st.query_params[key] = value
    for key in ("origin", "level", "series", "view", "origin2"):
        if key not in desired and key in st.query_params:
            del st.query_params[key]


def _compare_origin_select(
    *,
    selected_origin: object,
    origins: list[object],
    state: dict[str, Any],
) -> object | None:
    """Render the optional second-origin selector.

    Args:
        selected_origin: Primary origin.
        origins: Available origins, newest first.
        state: Parsed dashboard state.

    Returns:
        The selected comparison origin, or ``None``.
    """
    options: list[str] = [str(origin) for origin in origins if str(origin) != str(selected_origin)]
    if not options:
        st.caption("Only one origin is available to compare.")
        return None
    labels: list[str] = ["None", *options]
    default_label: str = str(state.get("origin2")) if state.get("origin2") is not None else "None"
    if default_label not in labels:
        default_label = "None"
    selected_label: str = st.selectbox(
        "Second origin",
        labels,
        index=labels.index(default_label),
        key="compare_origin_select",
    )
    if selected_label == "None":
        return None
    return next((origin for origin in origins if str(origin) == selected_label), None)


def render_forecast_view(
    *,
    frame: pd.DataFrame,
    origins: list[object],
    selected_origin: object,
    selected_level: str,
    selected_series: str,
    state: dict[str, Any],
    show_all_series: bool,
) -> None:
    """Render the Forecast view.

    Args:
        frame: Predictions for the selected origin.
        origins: Available origins.
        selected_origin: Selected origin.
        selected_level: Selected level.
        selected_series: Selected series.
        state: Parsed dashboard state.
        show_all_series: Whether to render all series as small multiples.
    """
    level_frame: pd.DataFrame = frame.loc[frame["level"] == selected_level].copy()
    if level_frame.empty:
        st.warning(f"No {selected_level} rows for this origin.")
        return
    series_available: list[str] = dashboard.series_options(level_frame)
    active_series: str = (
        selected_series if selected_series in series_available else series_available[0]
    )
    rows: pd.DataFrame = (
        level_frame.loc[level_frame["series"] == active_series]
        .sort_values("h")
        .reset_index(drop=True)
    )
    actuals_frame, _actuals_error = _safe_actuals(selected_origin)
    rows_with_actual: pd.DataFrame
    if actuals_frame is not None:
        rows_with_actual = dashboard.attach_actuals(rows, actuals_frame)
    else:
        rows_with_actual = rows.assign(y=float("nan"))

    compare_expander = st.expander(
        "Compare with another origin", expanded=state.get("origin2") is not None
    )
    with compare_expander:
        compare_origin: object | None = _compare_origin_select(
            selected_origin=selected_origin,
            origins=origins,
            state=state,
        )
    _sync_query_params(
        origin=selected_origin,
        level=selected_level,
        series=active_series,
        view=str(state["view"]),
        origin2=compare_origin,
    )
    chart_rows: pd.DataFrame = rows_with_actual.copy()
    has_compare: bool = False
    if compare_origin is not None:
        try:
            secondary_frame: pd.DataFrame = load(compare_origin)
        except Exception as exc:
            st.warning(f"Cannot load comparison origin {compare_origin}: {exc}")
        else:
            secondary: pd.DataFrame = (
                secondary_frame.loc[
                    (secondary_frame["series"] == active_series)
                    & (secondary_frame["level"] == selected_level)
                ]
                .sort_values("h")
                .reset_index(drop=True)
            )
            if secondary.empty:
                st.info(
                    f"Comparison origin {compare_origin} has no {active_series} "
                    f"{selected_level} rows."
                )
            else:
                chart_rows = dashboard.compare_origins(chart_rows, secondary, keys=["h"])
                has_compare = bool(chart_rows["y_hat_compare"].notna().any())

    render_kpis(rows, selected_level)
    if actuals_frame is None:
        st.caption(_actual_rows_error())
    elif not rows_with_actual["y"].notna().any():
        st.caption("No actuals yet for this origin (the replay clock ends at 2026-09-01).")

    if show_all_series:
        render_legend(has_actual=actuals_frame is not None, has_compare=False)
        global_max: float = float(level_frame["hi_90"].max())
        y_domain: tuple[float, float] = (0.0, global_max if pd.notna(global_max) else 1.0)
        columns: list[Any] = list(st.columns(2, gap="medium"))
        for index, series_name in enumerate(series_available):
            series_rows: pd.DataFrame = (
                level_frame.loc[level_frame["series"] == series_name]
                .sort_values("h")
                .reset_index(drop=True)
            )
            if actuals_frame is not None:
                series_rows = dashboard.attach_actuals(series_rows, actuals_frame)
            else:
                series_rows = series_rows.assign(y=float("nan"))
            with columns[index % 2]:
                chart = build_forecast_chart(
                    series_rows,
                    series=series_name,
                    x_title="Local time" if selected_level == "hour" else "Local date",
                    x_format="%H:%M" if selected_level == "hour" else "%d %b",
                    day_rules=selected_level == "hour",
                    height=SMALL_CHART_HEIGHT,
                    y_domain=y_domain,
                )
                st.altair_chart(chart, width="stretch", key=f"small_chart_{series_name}")
    else:
        render_legend(has_actual=rows_with_actual["y"].notna().any(), has_compare=has_compare)
        chart = build_forecast_chart(
            chart_rows,
            series=active_series,
            x_title="Local time" if selected_level == "hour" else "Local date",
            x_format="%H:%M" if selected_level == "hour" else "%d %b",
            day_rules=selected_level == "hour",
        )
        st.altair_chart(chart, width="stretch", key="forecast_chart")
        if has_compare:
            deltas: pd.Series = chart_rows["delta"].dropna()
            if not deltas.empty:
                st.caption(
                    f"Comparison vs origin {compare_origin}: total delta "
                    f"{format_number(float(deltas.sum()))} · mean delta "
                    f"{format_number(float(deltas.mean()))} · max abs delta "
                    f"{format_number(float(deltas.abs().max()))} (comparison minus current)."
                )
    render_forecast_table(chart_rows, series=active_series, level=selected_level)


def render_accuracy_cards(metrics: dict[str, float]) -> None:
    """Render the accuracy KPI cards.

    Args:
        metrics: Result of :func:`dashboard.accuracy_metrics`.
    """
    first_row: list[Any] = list(st.columns(4, gap="small"))
    first_values: tuple[tuple[str, str], ...] = (
        ("MAE", format_number(metrics["mae"])),
        ("WAPE", format_percent(metrics["wape"])),
        ("Coverage 85", format_percent(metrics["coverage_85"])),
        ("Coverage 90", format_percent(metrics["coverage_90"])),
    )
    for column, (label, value) in zip(first_row, first_values, strict=True):
        with column, st.container(border=True):
            st.metric(label, value)
    second_row: list[Any] = list(st.columns(4, gap="small"))
    second_values: tuple[tuple[str, str], ...] = (
        ("Pinball 85", format_decimal(metrics["pinball_85"])),
        ("Pinball 90", format_decimal(metrics["pinball_90"])),
        ("Observations", format_decimal(metrics["n"], 0)),
        ("Avg width 85", format_number(metrics["width_85"])),
    )
    for column, (label, value) in zip(second_row, second_values, strict=True):
        with column, st.container(border=True):
            st.metric(label, value)


def render_accuracy_view(
    *,
    frame: pd.DataFrame,
    selected_origin: object,
    selected_level: str,
    selected_series: str,
    state: dict[str, Any],
) -> None:
    """Render the Accuracy view.

    Args:
        frame: Predictions for the selected origin.
        selected_origin: Selected origin.
        selected_level: Selected level.
        selected_series: Selected series.
        state: Parsed dashboard state.
    """
    level_frame: pd.DataFrame = frame.loc[frame["level"] == selected_level].copy()
    if level_frame.empty:
        st.warning(f"No {selected_level} rows for this origin.")
        return
    series_available: list[str] = dashboard.series_options(level_frame)
    active_series: str = (
        selected_series if selected_series in series_available else series_available[0]
    )
    rows: pd.DataFrame = (
        level_frame.loc[level_frame["series"] == active_series]
        .sort_values("h")
        .reset_index(drop=True)
    )
    actuals_frame, actuals_error = _safe_actuals(selected_origin)
    if actuals_frame is None:
        st.info(_actual_rows_error())
        if actuals_error:
            st.caption(f"Details: {actuals_error}")
        return
    if actuals_frame.empty:
        st.info(
            "No overlapping actuals for this origin. The latest replay origin "
            "(`2026-09-01 06:00`) has no future actuals yet."
        )
        return
    joined: pd.DataFrame = dashboard.attach_actuals(rows, actuals_frame)
    joined = joined.dropna(subset=["y"])
    if joined.empty:
        st.info("No overlapping actuals for the selected series and level.")
        return
    overall: dict[str, float] = dashboard.accuracy_metrics(joined)
    st.subheader(f"Accuracy · {active_series.title()} · {selected_level.title()}")
    render_accuracy_cards(overall)

    level_joined: pd.DataFrame = dashboard.attach_actuals(level_frame, actuals_frame)
    level_joined = level_joined.dropna(subset=["y"])
    if not level_joined.empty:
        by_series: pd.DataFrame = dashboard.accuracy_by(level_joined, ("series",))
        st.markdown("**Metrics by series**")
        formatters: dict[str, Any] = {
            "mae": format_number,
            "wape": format_percent,
            "coverage_85": format_percent,
            "coverage_90": format_percent,
            "width_85": format_number,
            "width_90": format_number,
            "pinball_85": lambda value: format_decimal(value, 1),
            "pinball_90": lambda value: format_decimal(value, 1),
            "n": lambda value: format_decimal(value, 0),
        }
        st.dataframe(by_series.style.format(formatters, na_rep="-"), width="stretch")

    compare_origin: object | None = state.get("origin2")
    if compare_origin is not None:
        st.markdown(f"**Delta vs origin {compare_origin}**")
        try:
            compare_frame: pd.DataFrame = load(compare_origin)
            compare_actuals: pd.DataFrame = load_actuals(compare_origin)
            compare_rows: pd.DataFrame = (
                compare_frame.loc[
                    (compare_frame["level"] == selected_level)
                    & (compare_frame["series"] == active_series)
                ]
                .sort_values("h")
                .reset_index(drop=True)
            )
            compare_joined: pd.DataFrame = dashboard.attach_actuals(compare_rows, compare_actuals)
            compare_joined = compare_joined.dropna(subset=["y"])
        except Exception as exc:
            st.info(f"Cannot evaluate comparison origin {compare_origin}: {exc}")
        else:
            if compare_joined.empty:
                st.info("The comparison origin has no overlapping actuals for this slice.")
            else:
                compare_metrics: dict[str, float] = dashboard.accuracy_metrics(compare_joined)
                labels: tuple[tuple[str, str, str], ...] = (
                    ("mae", "MAE", "number"),
                    ("wape", "WAPE", "percent"),
                    ("coverage_85", "Coverage 85", "percent"),
                    ("coverage_90", "Coverage 90", "percent"),
                    ("pinball_85", "Pinball 85", "decimal"),
                    ("pinball_90", "Pinball 90", "decimal"),
                )
                delta_rows: list[dict[str, str]] = []
                for key, label, kind in labels:
                    if kind == "percent":
                        current_text = format_percent(overall[key])
                        other_text = format_percent(compare_metrics[key])
                        delta_text = format_percent(compare_metrics[key] - overall[key])
                    elif kind == "decimal":
                        current_text = format_decimal(overall[key])
                        other_text = format_decimal(compare_metrics[key])
                        delta_text = format_decimal(compare_metrics[key] - overall[key])
                    else:
                        current_text = format_number(overall[key])
                        other_text = format_number(compare_metrics[key])
                        delta_text = format_number(compare_metrics[key] - overall[key])
                    delta_rows.append(
                        {
                            "metric": label,
                            "current": current_text,
                            "comparison": other_text,
                            "delta (comparison - current)": delta_text,
                        }
                    )
                st.dataframe(pd.DataFrame(delta_rows), hide_index=True, width="stretch")
    else:
        st.caption("Select a second origin in the Forecast view to compare metric deltas here.")


def render_monitoring_view() -> None:
    """Render the Monitoring view."""
    st.subheader("Serving watermark")
    try:
        watermark: pd.DataFrame = load_watermark()
    except Exception as exc:
        watermark = pd.DataFrame(columns=list(dashboard.WATERMARK_COLUMNS))
        watermark_error: str = str(exc)
    else:
        watermark_error = ""
    if watermark.empty:
        st.info("`forecast_watermark` is unavailable or empty on this connection.")
        if watermark_error:
            st.caption(f"Details: {watermark_error}")
    else:
        latest = watermark.iloc[0]
        lag: float = (
            float(latest["lag_minutes"]) if pd.notna(latest["lag_minutes"]) else float("nan")
        )
        lag_alert: bool = bool(pd.notna(lag) and lag > dashboard.LAG_ALERT_MINUTES)
        columns: list[Any] = list(st.columns(5, gap="small"))
        values: tuple[tuple[str, str], ...] = (
            ("Origin", format_timestamp(latest["origin"])),
            ("Data through", format_timestamp(latest["data_through"])),
            ("Status", str(latest["status"])),
            ("Lag (minutes)", format_decimal(lag, 0)),
            ("Lag alert", "Yes" if lag_alert else "No"),
        )
        for column, (label, value) in zip(columns, values, strict=True):
            with column, st.container(border=True):
                st.metric(label, value)

    st.subheader("Monitoring windows")
    try:
        monitoring: pd.DataFrame = load_monitoring()
    except Exception as exc:
        monitoring = pd.DataFrame(columns=list(dashboard.MONITORING_COLUMNS))
        monitoring_error: str = str(exc)
    else:
        monitoring_error = ""
    if monitoring.empty:
        st.info("`gold_monitoring` is unavailable or empty on this connection.")
        if monitoring_error:
            st.caption(f"Details: {monitoring_error}")
        return
    summary: dict[str, Any] = dashboard.summarize_monitoring(monitoring)
    columns = list(st.columns(5, gap="small"))
    values = (
        ("Windows", format_decimal(summary["windows"], 0)),
        ("Alerts", format_decimal(summary["alerts"], 0)),
        ("DQ alerts", format_decimal(summary["dq_alerts"], 0)),
        ("Retrain requested", "Yes" if summary["retrain_requested"] else "No"),
        ("Latest window", format_timestamp(summary["latest_window"])),
    )
    for column, (label, value) in zip(columns, values, strict=True):
        with column, st.container(border=True):
            st.metric(label, value)
    if summary["retrain_requested"]:
        st.warning("At least one series has an active monitoring alert; retraining is requested.")
    display: pd.DataFrame = monitoring.sort_values("window_end", ascending=False).head(100).copy()
    for column in ("window_start", "window_end", "created_at"):
        if column in display.columns:
            display[column] = pd.to_datetime(display[column]).dt.strftime("%Y-%m-%d %H:%M")
    st.dataframe(display, width="stretch", height=380)


def main() -> None:
    """Render the dashboard."""
    st.set_page_config(page_title="Fabric demand forecast", layout="wide")
    try:
        origins: list[object] = load_origins()
    except Exception as exc:
        st.error(f"Cannot read the SQL endpoint: {exc}")
        st.stop()
        return
    if not origins:
        st.warning("No reconciled rows in gold_predictions.")
        st.stop()
        return
    state: dict[str, Any] = dashboard.parse_query_state(
        st.query_params, origins=origins, series=dashboard.SERIES_ORDER
    )
    header_left, header_right = st.columns([4, 2], vertical_alignment="bottom")
    with header_left:
        st.title("Demand forecast")
    with header_right:
        view_choice: str | None = st.segmented_control(
            "View",
            options=list(VIEWS),
            default=str(state["view"]),
            label_visibility="collapsed",
            key="view_nav",
        )
    selected_view: str = view_choice if view_choice is not None else str(state["view"])

    origin_column, level_column, series_column, spacer_column, refresh_column = st.columns(
        [1.1, 0.95, 1.7, 2.6, 0.75], vertical_alignment="bottom"
    )
    with origin_column:
        origin_labels: list[str] = [str(origin) for origin in origins]
        default_origin: str = str(state["origin"])
        origin_index: int = (
            origin_labels.index(default_origin) if default_origin in origin_labels else 0
        )
        selected_origin: object = st.selectbox(
            "Origin",
            origins,
            index=origin_index,
            format_func=str,
            key="origin_select",
        )
    with level_column:
        level_choice: str | None = st.segmented_control(
            "Level",
            options=list(LEVELS),
            default=str(state["level"]),
            format_func=lambda value: str(value).capitalize(),
            key="level_select",
        )
        selected_level: str = str(level_choice) if level_choice is not None else str(state["level"])
    with series_column:
        series_choice: str | None = st.pills(
            "Series",
            options=list(dashboard.SERIES_ORDER),
            default=str(state["series"]),
            format_func=lambda value: str(value).capitalize(),
            wrap=True,
            key="series_select",
        )
        selected_series: str = (
            str(series_choice) if series_choice is not None else str(state["series"])
        )
    show_all_series: bool = False
    if selected_view == "Forecast":
        with spacer_column:
            show_all_series = st.toggle("Compare all series", value=False, key="compare_all_series")
    with refresh_column:
        if st.button("Refresh data", width="stretch", key="refresh_button"):
            st.cache_data.clear()
            st.rerun()

    try:
        frame: pd.DataFrame = load(selected_origin)
    except Exception as exc:
        st.error(f"Cannot read the SQL endpoint: {exc}")
        st.stop()
        return
    if frame.empty:
        st.warning("No reconciled rows in gold_predictions for this origin.")
        st.stop()
        return
    updated_at: Any = pd.to_datetime(frame["created_at"], errors="coerce").max()
    render_chips(
        [
            ("Origin", str(selected_origin)),
            ("Model", str(frame["model_uri"].iloc[0])),
            ("Updated", format_timestamp(updated_at)),
        ]
    )
    _sync_query_params(
        origin=selected_origin,
        level=selected_level,
        series=selected_series,
        view=selected_view,
        origin2=state.get("origin2"),
    )
    current_state: dict[str, Any] = {
        **state,
        "origin": selected_origin,
        "level": selected_level,
        "series": selected_series,
        "view": selected_view,
    }
    if selected_view == "Forecast":
        render_forecast_view(
            frame=frame,
            origins=origins,
            selected_origin=selected_origin,
            selected_level=selected_level,
            selected_series=selected_series,
            state=current_state,
            show_all_series=show_all_series,
        )
    elif selected_view == "Accuracy":
        render_accuracy_view(
            frame=frame,
            selected_origin=selected_origin,
            selected_level=selected_level,
            selected_series=selected_series,
            state=current_state,
        )
    else:
        render_monitoring_view()


if __name__ == "__main__":
    main()
