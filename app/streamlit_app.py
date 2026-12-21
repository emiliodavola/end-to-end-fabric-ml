"""Streamlit dashboard for the reconciled forecast.

Run with::

    uv sync --frozen --group app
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
* ``DASHBOARD_USERNAME`` / ``DASHBOARD_PASSWORD_HASH``: optional access gate
  (PBKDF2 hash from ``app/access_control.py --hash``); unset keeps the app public.

The app authenticates with ``DefaultAzureCredential`` and a
``https://database.windows.net/.default`` token.
"""

from __future__ import annotations

import html
import logging
import os
import struct
import sys
import uuid
from collections.abc import Mapping
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import altair as alt
import pandas as pd
import streamlit as st

ROOT: Path = Path(__file__).resolve().parents[1]
SCRIPTS: Path = ROOT / "scripts"
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import access_control  # noqa: E402
import dashboard  # noqa: E402

if TYPE_CHECKING:
    from sqlalchemy.engine import Engine

SCHEMA: str = os.environ.get("FABRIC_SQL_SCHEMA", "dbo")
TOKEN_SCOPE: str = "https://database.windows.net/.default"
POOL_RECYCLE_SECONDS: int = 1500
READINESS_TIMEOUT_SECONDS: int = 10
LOCAL_TIMEZONE_LABEL: str = dashboard.NEW_YORK_TIMEZONE
UTC_LABEL: str = "UTC"
LOGGER: logging.Logger = logging.getLogger("fabric_forecast.dashboard")
AUTH_STATE_KEY: str = "dashboard_authenticated"
AUTH_WARNING_STATE_KEY: str = "_dashboard_access_warning_logged"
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


@st.cache_resource
def _credential() -> Any:
    """Return the cached Azure credential used for SQL connections.

    Returns:
        The ``DefaultAzureCredential`` instance.
    """
    from azure.identity import DefaultAzureCredential

    return DefaultAzureCredential()


def _token_attrs(token: str) -> dict[int, bytes]:
    """Build the ``attrs_before`` mapping that passes a SQL access token to ODBC.

    Args:
        token: Entra ID access token for the Fabric SQL endpoint.

    Returns:
        The pyodbc ``attrs_before`` mapping.
    """
    encoded: bytes = token.encode("utf-16-le")
    return {1256: struct.pack(f"<I{len(encoded)}s", len(encoded), encoded)}


def _connection_creator(
    connection_string: str,
    credential: Any,
    *,
    timeout_seconds: int | None = None,
) -> Any:
    """Return a SQLAlchemy creator that refreshes the access token per connection.

    Args:
        connection_string: ODBC connection string without credentials.
        credential: Cached Azure credential object.
        timeout_seconds: Optional connection and query timeout in seconds.

    Returns:
        A zero-argument callable opening a DBAPI connection.
    """

    def create_connection() -> Any:
        """Open a database connection with a fresh access token.

        Returns:
            Result of ``create_connection``.
        """
        token: str = str(credential.get_token(TOKEN_SCOPE).token)
        if timeout_seconds is None:
            return _open_connection(connection_string, token)
        return _open_connection(connection_string, token, timeout_seconds=timeout_seconds)

    return create_connection


def _open_connection(
    connection_string: str,
    token: str,
    *,
    timeout_seconds: int | None = None,
) -> Any:
    """Open a pyodbc connection with a fresh access token.

    Args:
        connection_string: ODBC connection string.
        token: Fresh access token.
        timeout_seconds: Optional login and query timeout in seconds.

    Returns:
        The pyodbc connection.
    """
    import pyodbc

    kwargs: dict[str, Any] = {"attrs_before": _token_attrs(token)}
    if timeout_seconds is not None:
        kwargs["timeout"] = timeout_seconds
    return pyodbc.connect(connection_string, **kwargs)


def _build_engine(
    server: str,
    database: str,
    *,
    credential: Any | None = None,
    timeout_seconds: int | None = None,
) -> Engine:
    """Build a SQLAlchemy engine for a Fabric SQL endpoint.

    The token is fetched inside the SQLAlchemy ``creator`` hook, so every new
    pooled connection gets a fresh token while the credential object itself is
    cached. ``pool_pre_ping`` and ``pool_recycle`` avoid stale connections.

    Args:
        server: Endpoint host.
        database: Lakehouse database name.
        credential: Optional credential object; defaults to the cached one.
        timeout_seconds: Optional connection and query timeout in seconds.

    Returns:
        The engine.
    """
    from sqlalchemy import create_engine

    driver: str = os.environ.get("FABRIC_SQL_DRIVER", "ODBC Driver 18 for SQL Server")
    connection_string: str = (
        f"DRIVER={{{driver}}};SERVER={server};DATABASE={database};"
        "Encrypt=yes;TrustServerCertificate=no"
    )
    credential_object: Any = credential if credential is not None else _credential()
    return create_engine(
        "mssql+pyodbc://",
        creator=_connection_creator(
            connection_string,
            credential_object,
            timeout_seconds=timeout_seconds,
        ),
        pool_pre_ping=True,
        pool_recycle=POOL_RECYCLE_SECONDS,
    )


def dispose_engines() -> None:
    """Dispose the cached engine pools so the next query opens fresh connections."""
    for getter in (engine, gold_engine):
        try:
            getter().dispose()
        except Exception:
            continue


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


def _readiness_engine(timeout_seconds: int) -> Engine:
    """Build a dedicated short-timeout engine for the readiness probe.

    Args:
        timeout_seconds: Connection and query timeout in seconds.

    Returns:
        A new engine for the primary SQL endpoint.

    Raises:
        KeyError: If ``FABRIC_SQL_SERVER`` or ``FABRIC_SQL_DATABASE`` is missing.
    """
    server: str = os.environ["FABRIC_SQL_SERVER"]
    database: str = os.environ["FABRIC_SQL_DATABASE"]
    return _build_engine(server, database, timeout_seconds=timeout_seconds)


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


def require_authentication() -> None:
    """Require configured dashboard credentials before rendering or querying.

    When ``DASHBOARD_USERNAME`` and ``DASHBOARD_PASSWORD_HASH`` are unset, the
    dashboard remains public and logs one clear warning per session. When they
    are set, a visitor must sign in before any loader or view runs; partial or
    malformed configuration fails closed with a sanitized error.
    """
    config: access_control.AccessConfig = access_control.load_access_config()
    if not config.auth_required:
        if not st.session_state.get(AUTH_WARNING_STATE_KEY, False):
            LOGGER.warning(
                "Dashboard access control disabled: DASHBOARD_USERNAME and "
                "DASHBOARD_PASSWORD_HASH are not set; the dashboard is public."
            )
            st.session_state[AUTH_WARNING_STATE_KEY] = True
        return
    if config.error is not None:
        LOGGER.error("Dashboard access control misconfigured: %s", config.error)
        st.error(config.error)
        st.stop()
        return
    if st.session_state.get(AUTH_STATE_KEY) is True:
        return
    st.title("Demand forecast")
    st.subheader("Sign in")
    with st.form("dashboard_login"):
        username: str = st.text_input("Username", key="login_username")
        password: str = st.text_input("Password", type="password", key="login_password")
        submitted: bool = st.form_submit_button("Sign in")
    if submitted:
        if access_control.verify_credentials(username, password, config):
            st.session_state[AUTH_STATE_KEY] = True
            st.rerun()
        else:
            st.error("Invalid username or password.")
    st.stop()


@st.cache_data(ttl=300)
def load_origins() -> list[object]:
    """Load the recent reconciled origins, newest first.

    Returns:
        The origins.
    """
    return dashboard.recent_origins(engine(), schema=SCHEMA)


@st.cache_data(ttl=300)
def load(
    origin: object | None = None,
    *,
    series: str | None = None,
    level: str | None = None,
) -> pd.DataFrame:
    """Load one origin through the shared data contract.

    Args:
        origin: Origin to load; the newest when omitted.
        series: Optional series filter pushed into SQL.
        level: Optional level filter pushed into SQL.

    Returns:
        The predictions.
    """
    return dashboard.load_predictions(
        engine(), origin=origin, series=series, level=level, schema=SCHEMA
    )


@st.cache_data(ttl=300)
def load_actuals(
    origin: object | None = None,
    *,
    series: str | None = None,
    level: str | None = None,
) -> pd.DataFrame:
    """Load observed demand for one origin when the gold endpoint is available.

    Args:
        origin: Origin to load.
        series: Optional series filter pushed into SQL.
        level: Optional level filter pushed into SQL.

    Returns:
        The actuals rows.
    """
    return dashboard.load_actuals(
        gold_engine(), origin=origin, series=series, level=level, schema=SCHEMA
    )


@st.cache_data(ttl=300)
def load_monitoring() -> pd.DataFrame:
    """Load the monitoring windows from the analytics endpoint.

    Returns:
        The monitoring rows.
    """
    return dashboard.load_monitoring(engine(), schema=SCHEMA)


@st.cache_data(ttl=300)
def load_recent_monitoring() -> pd.DataFrame:
    """Load the newest monitoring windows for the display table.

    Returns:
        Up to the dashboard display cap of rows, newest first.
    """
    return dashboard.load_monitoring_recent(engine(), schema=SCHEMA)


@st.cache_data(ttl=300)
def load_watermark() -> pd.DataFrame:
    """Load the latest serving watermark row from the analytics endpoint.

    Returns:
        The newest watermark row.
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
    """Format a timestamp as an explicitly labeled UTC value.

    Args:
        value: Timestamp-like scalar (naive values are interpreted as UTC).

    Returns:
        A compact ``YYYY-MM-DD HH:MM UTC`` string or ``-``.
    """
    if value is None:
        return "-"
    try:
        if pd.isna(value):
            return "-"
    except (TypeError, ValueError):
        return "-"
    parsed: pd.Timestamp = pd.to_datetime(value, errors="coerce", utc=True)
    if pd.isna(parsed):
        return "-"
    return parsed.tz_convert(UTC_LABEL).strftime("%Y-%m-%d %H:%M UTC")


def format_local_timestamp(value: Any) -> str:
    """Format a UTC timestamp in America/New_York with an explicit label.

    Args:
        value: UTC timestamp-like scalar.

    Returns:
        A compact labeled local timestamp or ``-``.
    """
    if value is None:
        return "-"
    try:
        if pd.isna(value):
            return "-"
    except (TypeError, ValueError):
        return "-"
    parsed: pd.Timestamp = pd.to_datetime(value, errors="coerce", utc=True)
    if pd.isna(parsed):
        return "-"
    return parsed.tz_convert(LOCAL_TIMEZONE_LABEL).strftime("%Y-%m-%d %H:%M %Z")


def _coerce_utc_timestamps(values: pd.Series) -> pd.Series:
    """Coerce timestamp-like values to UTC, mapping malformed values to ``NaT``.

    Mixed formats and timezone offsets are accepted so one bad row or driver
    type value cannot raise during rendering.

    Args:
        values: Timestamp-like values as strings, datetimes or a mix.

    Returns:
        A timezone-aware UTC datetime series; unparseable values become ``NaT``.
    """
    return pd.to_datetime(values, utc=True, errors="coerce", format="mixed")


def _coerce_naive_timestamps(values: pd.Series) -> pd.Series:
    """Coerce timestamp values to timezone-naive wall times, tolerating bad input.

    Existing naive values keep their displayed wall-clock time, timezone-aware
    values are normalized to UTC before the offset is dropped, and malformed
    values become ``NaT``.

    Args:
        values: Timestamp-like values as strings, datetimes or a mix.

    Returns:
        A timezone-naive datetime series with ``NaT`` for unparseable values.
    """
    return _coerce_utc_timestamps(values).dt.tz_localize(None)


def _coerce_monitoring_timestamps(frame: pd.DataFrame) -> pd.DataFrame:
    """Return a monitoring frame copy with timestamp columns coerced to UTC.

    Args:
        frame: Monitoring rows with optional ``window_start``, ``window_end``
            and ``created_at`` columns.

    Returns:
        A copy whose present timestamp columns are timezone-aware UTC datetimes
        with malformed values mapped to ``NaT``.
    """
    normalized: pd.DataFrame = frame.copy()
    for column in ("window_start", "window_end", "created_at"):
        if column in normalized.columns:
            normalized[column] = _coerce_utc_timestamps(normalized[column])
    return normalized


@dataclass(frozen=True)
class DashboardError:
    """A sanitized user-facing error with a server-log correlation reference.

    Attributes:
        category: Failure category (``configuration``, ``missing_table``,
            ``authentication``, ``endpoint``, ``unavailable`` or ``unknown``).
        message: Sanitized guidance safe to render publicly.
        reference: Correlation identifier also logged server-side.
    """

    category: str
    message: str
    reference: str


@dataclass(frozen=True)
class ReadinessResult:
    """Structured outcome of the dashboard SQL readiness probe.

    Attributes:
        status: ``ready`` or ``not_ready``.
        category: ``ok`` when ready, otherwise the sanitized dashboard failure
            category (``configuration``, ``authentication``, ``endpoint``,
            ``missing_table`` or ``unknown``).
        timeout_seconds: Connection and query timeout applied to the probe.
        reference: Server-log correlation reference on failure; ``None`` when ready.
    """

    status: str
    category: str
    timeout_seconds: int
    reference: str | None = None

    @property
    def ready(self) -> bool:
        """Return whether the probe succeeded.

        Returns:
            ``True`` when the status is ``ready``.
        """
        return self.status == "ready"

    def log_line(self) -> str:
        """Return one structured readiness log line without secrets or raw errors.

        Returns:
            A key-value line with status, category, timeout and reference.
        """
        reference: str = self.reference if self.reference is not None else "-"
        return (
            f"dashboard readiness status={self.status} category={self.category} "
            f"timeout_seconds={self.timeout_seconds} reference={reference}"
        )


_CATEGORY_MESSAGES: dict[str, str] = {
    "configuration": (
        "The SQL endpoint is not configured. Set FABRIC_SQL_SERVER and "
        "FABRIC_SQL_DATABASE (and the optional FABRIC_GOLD_SQL_* variables), "
        "then reload the page."
    ),
    "missing_table": (
        "The configured SQL endpoint does not expose a required forecast table. "
        "Verify the SQL database, schema and that the gold tables are published."
    ),
    "authentication": (
        "Authentication to the SQL endpoint failed. Check the service principal "
        "credentials and workspace permissions."
    ),
    "endpoint": (
        "The SQL endpoint could not be reached. Check the Fabric SQL server host "
        "and network connectivity, then try Refresh data."
    ),
    "unknown": "The request could not be completed. Try Refresh data in a moment.",
}


def classify_exception(exc: BaseException) -> str:
    """Classify an exception into a user-facing failure category.

    Args:
        exc: The caught exception (inspected server-side only).

    Returns:
        One of ``configuration``, ``missing_table``, ``authentication``,
        ``endpoint`` or ``unknown``.
    """
    if isinstance(exc, KeyError):
        return "configuration"
    text: str = str(exc).lower()
    if any(
        marker in text
        for marker in (
            "invalid object name",
            "does not exist",
            "no such table",
            "42s02",
        )
    ):
        return "missing_table"
    if any(
        marker in text
        for marker in (
            "login failed",
            "aadsts",
            "authentication",
            "failed to retrieve a token",
            "invalid client secret",
            "invalid_client",
            "unauthorized",
            "401",
            "credentials",
        )
    ):
        return "authentication"
    if any(
        marker in text
        for marker in (
            "timed out",
            "timeout",
            "could not connect",
            "unable to connect",
            "couldn't connect",
            "server not found",
            "name or service",
            "can't open",
            "cannot open",
            "08001",
            "hyt00",
            "connection",
            "network",
        )
    ):
        return "endpoint"
    return "unknown"


def safe_error(exc: BaseException, *, context: str) -> DashboardError:
    """Log a sanitized failure category and reference, then return user guidance.

    Raw exception text and tracebacks are never logged because they can contain
    SQL hosts, tenant or client identifiers, or credential detail. Only the
    correlation reference, the failure category and a static operation context
    are recorded so an operator can correlate the public reference with the
    server log.

    Args:
        exc: Caught exception (inspected only for classification).
        context: Static short description of the failed operation; never raw
            exception text.

    Returns:
        The sanitized :class:`DashboardError` with a correlation reference.
    """
    reference: str = uuid.uuid4().hex[:12]
    category: str = classify_exception(exc)
    LOGGER.error(
        "dashboard error reference=%s category=%s context=%s",
        reference,
        category,
        context,
    )
    message: str = f"{_CATEGORY_MESSAGES[category]} Reference: {reference}."
    return DashboardError(category=category, message=message, reference=reference)


def _unavailable_watermark_error() -> DashboardError:
    """Build sanitized guidance and a reference for an empty watermark table.

    Returns:
        A :class:`DashboardError` marked ``unavailable`` with guidance and a
        server-log correlation reference.
    """
    reference: str = uuid.uuid4().hex[:12]
    LOGGER.warning(
        "dashboard watermark unavailable reference=%s category=unavailable context=load watermark",
        reference,
    )
    message: str = (
        "Forecast freshness cannot be verified because `forecast_watermark` is empty. "
        "Verify the SQL database and schema expose the table, then try Refresh data. "
        f"Reference: {reference}."
    )
    return DashboardError(category="unavailable", message=message, reference=reference)


def readiness_probe(
    *,
    timeout_seconds: int = READINESS_TIMEOUT_SECONDS,
    engine: Engine | None = None,
) -> ReadinessResult:
    """Run a bounded SQL readiness probe against the primary endpoint.

    The probe executes ``SELECT 1`` with a connection and query timeout. It
    distinguishes missing configuration, authentication and endpoint failures
    without returning or logging raw exception text. A supplied engine is used
    as-is (tests/custom probes); otherwise a dedicated timeout engine is built
    and disposed.

    Args:
        timeout_seconds: Positive connection and query timeout in seconds.
        engine: Optional prebuilt engine.

    Returns:
        Structured readiness result.

    Raises:
        ValueError: If ``timeout_seconds`` is below one.
    """
    if timeout_seconds < 1:
        raise ValueError("timeout_seconds must be at least 1")
    created: bool = engine is None
    probe_engine: Engine | None = None
    try:
        probe_engine = _readiness_engine(timeout_seconds) if engine is None else engine
        target_engine: Engine = probe_engine
        from sqlalchemy import text

        with target_engine.connect() as connection:
            value: Any = connection.execute(text("SELECT 1")).scalar()
        if value != 1:
            raise RuntimeError("readiness probe returned an unexpected result")
    except Exception as exc:
        category: str = classify_exception(exc)
        reference: str = uuid.uuid4().hex[:12]
        LOGGER.error(
            "dashboard readiness reference=%s category=%s timeout_seconds=%s",
            reference,
            category,
            timeout_seconds,
        )
        return ReadinessResult(
            status="not_ready",
            category=category,
            timeout_seconds=timeout_seconds,
            reference=reference,
        )
    finally:
        if created and probe_engine is not None:
            with suppress(Exception):
                probe_engine.dispose()
    return ReadinessResult(
        status="ready",
        category="ok",
        timeout_seconds=timeout_seconds,
        reference=None,
    )


def _no_overlap_message(origin: Any) -> str:
    """Build the no-overlap actuals message without hardcoded replay dates.

    Args:
        origin: Selected origin timestamp.

    Returns:
        The dynamic user-facing message.
    """
    return (
        f"No overlapping actuals for origin {format_timestamp(origin)} yet. "
        "Actuals appear when gold_demand_hourly finalizes the forecast window."
    )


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
    display["target_start_local"] = _coerce_naive_timestamps(display["target_start_local"])
    for column in ("y_hat", "lo_85", "hi_85", "lo_90", "hi_90"):
        if column in display.columns:
            display[f"{column}_label"] = display[column].map(format_number)
    if "y" in display.columns:
        display["actual_label"] = display["y"].map(format_number)
    if "y_hat_compare" in display.columns:
        display["y_hat_compare_label"] = display["y_hat_compare"].map(format_number)
    return display


def series_y_domain(rows: pd.DataFrame) -> tuple[float, float]:
    """Compute a readable per-series y domain from forecast, bounds and actuals.

    Args:
        rows: Rows for one series at one level.

    Returns:
        ``(low, high)`` covering all displayed numeric columns.
    """
    values: list[float] = []
    for column in ("lo_90", "lo_85", "y_hat", "hi_85", "hi_90", "y_hat_compare", "y"):
        if column not in rows.columns:
            continue
        numeric: pd.Series = pd.to_numeric(rows[column], errors="coerce").dropna()
        values.extend(float(value) for value in numeric.tolist())
    if not values:
        return 0.0, 1.0
    low: float = min(0.0, min(values))
    high: float = max(values)
    if high <= low:
        high = low + 1.0
    return low, high


def series_rows_for_display(
    level_frame: pd.DataFrame,
    *,
    series_name: str,
    level: str,
    actuals_frame: pd.DataFrame | None,
    secondary_frame: pd.DataFrame | None,
) -> pd.DataFrame:
    """Prepare one series' rows for a small multiple with actuals and comparison.

    Args:
        level_frame: Primary-origin rows at the selected level.
        series_name: Series to select.
        level: Selected level.
        actuals_frame: Optional actuals frame.
        secondary_frame: Optional comparison-origin predictions.

    Returns:
        Rows sorted by horizon with optional ``y``, ``y_hat_compare`` and
        ``delta`` columns.
    """
    rows: pd.DataFrame = (
        level_frame.loc[level_frame["series"] == series_name]
        .sort_values("h")
        .reset_index(drop=True)
    )
    if actuals_frame is not None:
        rows = dashboard.attach_actuals(rows, actuals_frame)
    else:
        rows = rows.assign(y=float("nan"))
    if secondary_frame is not None:
        secondary: pd.DataFrame = (
            secondary_frame.loc[
                (secondary_frame["series"] == series_name) & (secondary_frame["level"] == level)
            ]
            .sort_values("h")
            .reset_index(drop=True)
        )
        if not secondary.empty:
            rows = dashboard.compare_origins(rows, secondary, keys=["h"])
    return rows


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
        alt.Tooltip(
            "target_start_local:T",
            title=f"{LOCAL_TIMEZONE_LABEL} time",
            format="%d %b %H:%M",
        ),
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
    band_90: Any = (
        alt.Chart(display)
        .mark_area(opacity=0.18, color=BAND_90_COLOR, interpolate="monotone")
        .encode(
            x=x,
            y=_y_channel("lo_90:Q", title="Trips", axis=y_axis, y_domain=y_domain),
            y2="hi_90:Q",
        )
    )
    band_85: Any = (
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
    hover: Any = alt.selection_point(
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
        times: pd.Series = _coerce_naive_timestamps(display["target_start_local"])
        valid_times: pd.Series = times.dropna()
        boundaries: pd.DatetimeIndex = pd.DatetimeIndex([])
        if not valid_times.empty:
            boundaries = pd.date_range(
                valid_times.min().normalize(), valid_times.max().normalize(), freq="D"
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
    """Render the collapsible slice table with timezone-labeled headers and CSV download.

    Args:
        rows: Selected slice with optional actuals and comparison columns.
        series: Selected series.
        level: Selected level.
    """
    with st.expander("Data table", expanded=False):
        numeric: list[str] = [column for column in NUMERIC_COLUMNS if column in rows.columns]
        display: pd.DataFrame = rows.copy()
        display["target_start_local"] = _coerce_naive_timestamps(display["target_start_local"])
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
        table: pd.DataFrame = display.loc[:, table_columns].rename(
            columns={
                "target_start_local": f"target_start_local ({LOCAL_TIMEZONE_LABEL})",
                "target_end_local": f"target_end_local ({LOCAL_TIMEZONE_LABEL})",
            }
        )
        styled: Any = table.style.format(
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


def _safe_actuals(
    origin: object,
    *,
    series: str | None = None,
    level: str | None = None,
) -> tuple[pd.DataFrame | None, DashboardError | None]:
    """Load actuals for one origin without breaking the page.

    Args:
        origin: Selected origin.
        series: Optional series filter pushed into SQL.
        level: Optional level filter pushed into SQL.

    Returns:
        ``(frame, error)``; ``frame`` is ``None`` when the query failed and
        ``error`` carries the sanitized failure classification.
    """
    try:
        return load_actuals(origin, series=series, level=level), None
    except Exception as exc:
        return None, safe_error(exc, context="load actuals")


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
    options: list[object] = [origin for origin in origins if str(origin) != str(selected_origin)]
    if not options:
        st.caption("Only one origin is available to compare.")
        return None
    choices: list[object | None] = [None, *options]
    default_value: object | None = state.get("origin2")
    default_index: int = 0
    if default_value is not None:
        for index, option in enumerate(choices):
            if option is not None and str(option) == str(default_value):
                default_index = index
                break
    selected: object | None = st.selectbox(
        "Second origin",
        choices,
        index=default_index,
        format_func=lambda value: "None" if value is None else format_timestamp(value),
        key="compare_origin_select",
    )
    return selected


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
    actuals_frame: pd.DataFrame | None
    _actuals_error: DashboardError | None
    actuals_frame, _actuals_error = _safe_actuals(
        selected_origin,
        series=None if show_all_series else active_series,
        level=selected_level,
    )
    rows_with_actual: pd.DataFrame
    if actuals_frame is not None:
        rows_with_actual = dashboard.attach_actuals(rows, actuals_frame)
    else:
        rows_with_actual = rows.assign(y=float("nan"))

    compare_expander: Any = st.expander(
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
    secondary_frame: pd.DataFrame | None = None
    if compare_origin is not None:
        try:
            secondary_data: pd.DataFrame = load(
                compare_origin, series=active_series, level=selected_level
            )
        except Exception as exc:
            st.warning(safe_error(exc, context="load comparison origin").message)
        else:
            secondary_frame = secondary_data
            secondary: pd.DataFrame = (
                secondary_data.loc[
                    (secondary_data["series"] == active_series)
                    & (secondary_data["level"] == selected_level)
                ]
                .sort_values("h")
                .reset_index(drop=True)
            )
            if secondary.empty:
                st.info(
                    f"Comparison origin {format_timestamp(compare_origin)} has no "
                    f"{active_series} {selected_level} rows."
                )
            else:
                chart_rows = dashboard.compare_origins(chart_rows, secondary, keys=["h"])
                has_compare = bool(chart_rows["y_hat_compare"].notna().any())

    axis_timezone_title: str = (
        f"{LOCAL_TIMEZONE_LABEL} time"
        if selected_level == "hour"
        else f"{LOCAL_TIMEZONE_LABEL} date"
    )
    render_kpis(rows, selected_level)
    if actuals_frame is None:
        st.caption(
            _actuals_error.message if _actuals_error is not None else _CATEGORY_MESSAGES["unknown"]
        )
    elif not rows_with_actual["y"].notna().any():
        st.caption(_no_overlap_message(selected_origin))

    if show_all_series:
        series_frames: list[tuple[str, pd.DataFrame]] = [
            (
                series_name,
                series_rows_for_display(
                    level_frame,
                    series_name=series_name,
                    level=selected_level,
                    actuals_frame=actuals_frame,
                    secondary_frame=secondary_frame,
                ),
            )
            for series_name in series_available
        ]
        has_actual_all: bool = any(
            "y" in series_rows.columns and bool(series_rows["y"].notna().any())
            for _, series_rows in series_frames
        )
        has_compare_all: bool = any(
            "y_hat_compare" in series_rows.columns
            and bool(series_rows["y_hat_compare"].notna().any())
            for _, series_rows in series_frames
        )
        render_legend(has_actual=has_actual_all, has_compare=has_compare_all)
        columns: list[Any] = list(st.columns(2, gap="medium"))
        for index, (series_name, series_rows) in enumerate(series_frames):
            series_domain: tuple[float, float] = series_y_domain(series_rows)
            with columns[index % 2]:
                chart: Any = build_forecast_chart(
                    series_rows,
                    series=series_name,
                    x_title=axis_timezone_title,
                    x_format="%H:%M" if selected_level == "hour" else "%d %b",
                    day_rules=selected_level == "hour",
                    height=SMALL_CHART_HEIGHT,
                    y_domain=series_domain,
                )
                st.altair_chart(chart, width="stretch", key=f"small_chart_{series_name}")
    else:
        render_legend(has_actual=rows_with_actual["y"].notna().any(), has_compare=has_compare)
        chart = build_forecast_chart(
            chart_rows,
            series=active_series,
            x_title=axis_timezone_title,
            x_format="%H:%M" if selected_level == "hour" else "%d %b",
            day_rules=selected_level == "hour",
        )
        st.altair_chart(chart, width="stretch", key="forecast_chart")
        if has_compare:
            deltas: pd.Series = chart_rows["delta"].dropna()
            if not deltas.empty:
                st.caption(
                    f"Comparison vs origin {format_timestamp(compare_origin)}: total delta "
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
    actuals_frame: pd.DataFrame | None
    actuals_error: DashboardError | None
    actuals_frame, actuals_error = _safe_actuals(selected_origin, level=selected_level)
    if actuals_frame is None:
        st.info(
            actuals_error.message if actuals_error is not None else _CATEGORY_MESSAGES["unknown"]
        )
        return
    if actuals_frame.empty:
        st.info(_no_overlap_message(selected_origin))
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
        st.markdown(f"**Delta vs origin {format_timestamp(compare_origin)}**")
        try:
            compare_frame: pd.DataFrame = load(
                compare_origin, series=active_series, level=selected_level
            )
            compare_actuals: pd.DataFrame = load_actuals(
                compare_origin, series=active_series, level=selected_level
            )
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
            st.info(safe_error(exc, context="evaluate comparison origin").message)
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
                        current_text: str = format_percent(overall[key])
                        other_text: str = format_percent(compare_metrics[key])
                        delta_text: str = format_percent(compare_metrics[key] - overall[key])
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


def _render_metric_grid(items: list[tuple[str, str]], *, per_row: int = 5) -> None:
    """Render metric cards in wrapped rows of ``per_row`` columns.

    Args:
        items: Label/value pairs.
        per_row: Number of cards per row.
    """
    for start in range(0, len(items), per_row):
        columns: list[Any] = list(st.columns(per_row, gap="small"))
        for column, (label, value) in zip(columns, items[start : start + per_row], strict=False):
            with column, st.container(border=True):
                st.metric(label, value)


def monitoring_latest_display(monitoring: pd.DataFrame) -> pd.DataFrame:
    """Build the per-series latest monitoring table with UTC labels.

    Args:
        monitoring: Rows from ``dashboard.load_monitoring``.

    Returns:
        One display row per series with the current R_k, breach, alert and
        data-quality status, excluding internal model/run identifiers.
    """
    normalized: pd.DataFrame = _coerce_monitoring_timestamps(monitoring)
    latest: pd.DataFrame = dashboard.latest_monitoring(normalized)
    columns: list[str] = [
        column
        for column in (
            "series",
            "window_start",
            "window_end",
            "r_k",
            "threshold",
            "breach",
            "alert",
            "dq_alert",
            "dq_reason",
        )
        if column in latest.columns
    ]
    display: pd.DataFrame = latest.loc[:, columns].copy()
    for column in ("window_start", "window_end"):
        if column in display.columns:
            display[column] = _coerce_utc_timestamps(display[column]).dt.strftime(
                "%Y-%m-%d %H:%M UTC"
            )
    renames: dict[str, str] = {
        "window_start": "window_start (UTC)",
        "window_end": "window_end (UTC)",
    }
    return display.rename(columns=renames).reset_index(drop=True)


def render_monitoring_view() -> None:
    """Render the Monitoring view."""
    st.subheader("Serving watermark")
    try:
        watermark: pd.DataFrame = load_watermark()
    except Exception as exc:
        watermark = pd.DataFrame(columns=list(dashboard.WATERMARK_COLUMNS))
        watermark_error: DashboardError | None = safe_error(exc, context="load watermark")
    else:
        watermark_error = None
    if watermark.empty:
        unavailable: DashboardError = (
            watermark_error if watermark_error is not None else _unavailable_watermark_error()
        )
        st.info("`forecast_watermark` is unavailable or empty on this connection.")
        st.caption(unavailable.message)
    else:
        latest: Any = watermark.iloc[0]
        latest_mapping: Mapping[str, Any] = {str(key): value for key, value in latest.items()}
        freshness: dict[str, Any] = dashboard.watermark_freshness(latest_mapping)
        lag: float = (
            float(latest["lag_minutes"]) if pd.notna(latest["lag_minutes"]) else float("nan")
        )
        lag_alert: bool = bool(pd.notna(lag) and lag > dashboard.LAG_ALERT_MINUTES)
        age: float | None = freshness["age_minutes"]
        values: list[tuple[str, str]] = [
            ("Watermark state", str(freshness["state"])),
            ("Origin (UTC)", format_timestamp(latest["origin"])),
            ("Data through (UTC)", format_timestamp(latest["data_through"])),
            ("Status", str(latest["status"])),
            ("Clock source", str(freshness["clock_source"])),
            ("Wall issued (UTC)", format_timestamp(latest_mapping.get("issued_wall_at"))),
            ("Wall age (minutes)", "-" if age is None else format_decimal(age, 0)),
            ("Wall stale", "Yes" if freshness["stale"] else "No"),
            ("Replay lag (minutes)", format_decimal(lag, 0)),
            ("Replay lag alert", "Yes" if lag_alert else "No"),
        ]
        _render_metric_grid(values)
        if freshness["stale"]:
            st.warning(
                "The serving watermark is stale by wall clock: no forecast has been issued "
                "recently."
            )
        if freshness["legacy"]:
            st.caption(
                "This watermark row predates the wall-clock metadata columns; issued_at is "
                "used as a fallback."
            )
        if str(freshness["clock_source"]).lower() == "replay":
            st.info(
                "Replay clock active: the issuance timestamps above reflect the simulated "
                "replay slot, while wall-clock staleness is computed independently."
            )

    st.subheader("Monitoring windows")
    try:
        monitoring: pd.DataFrame = load_monitoring()
    except Exception as exc:
        monitoring = pd.DataFrame(columns=list(dashboard.MONITORING_COLUMNS))
        monitoring_error: DashboardError | None = safe_error(exc, context="load monitoring")
    else:
        monitoring_error = None
    if monitoring.empty:
        st.info("`gold_monitoring` is unavailable or empty on this connection.")
        if monitoring_error is not None:
            st.caption(monitoring_error.message)
        return
    monitoring = _coerce_monitoring_timestamps(monitoring)
    summary: dict[str, Any] = dashboard.summarize_monitoring(monitoring)
    values = [
        ("Windows", format_decimal(summary["windows"], 0)),
        ("Current alerts", format_decimal(summary["alerts"], 0)),
        ("Current DQ alerts", format_decimal(summary["dq_alerts"], 0)),
        ("Retrain requested", "Yes" if summary["retrain_requested"] else "No"),
        ("Latest window (UTC)", format_timestamp(summary["latest_window"])),
    ]
    _render_metric_grid(values)
    if summary["retrain_requested"]:
        st.warning("At least one series has an active monitoring alert; retraining is requested.")
    st.markdown("**Latest state by series**")
    st.dataframe(monitoring_latest_display(monitoring), width="stretch", height=240)
    try:
        recent_monitoring: pd.DataFrame = load_recent_monitoring()
    except Exception as exc:
        safe_error(exc, context="load recent monitoring")
        recent_monitoring = monitoring.sort_values("window_end", ascending=False).head(100)
    if recent_monitoring.empty:
        recent_monitoring = monitoring.sort_values("window_end", ascending=False).head(100)
    display: pd.DataFrame = recent_monitoring.drop(
        columns=["model_uri", "run_id"], errors="ignore"
    ).copy()
    for column in ("window_start", "window_end", "created_at"):
        if column in display.columns:
            display[column] = _coerce_utc_timestamps(display[column]).dt.strftime(
                "%Y-%m-%d %H:%M UTC"
            )
    display = display.rename(
        columns={
            "window_start": "window_start (UTC)",
            "window_end": "window_end (UTC)",
            "created_at": "created_at (UTC)",
        }
    )
    st.dataframe(display, width="stretch", height=380)


def main() -> None:
    """Render the dashboard behind a sanitized top-level error guard.

    Uncaught rendering errors become generic sanitized guidance with a
    server-log correlation reference instead of a traceback or raw exception
    text.
    """
    st.set_page_config(page_title="Fabric demand forecast", layout="wide")
    try:
        _render_dashboard()
    except Exception as exc:
        st.error(safe_error(exc, context="render dashboard").message)


def _render_view_selector(default_view: str) -> str:
    """Render the dashboard title and view selector.

    Args:
        default_view: View selected when the widget has no session state.

    Returns:
        The selected view name.
    """
    header_left: Any
    header_right: Any
    header_left, header_right = st.columns([4, 2], vertical_alignment="bottom")
    with header_left:
        st.title("Demand forecast")
    with header_right:
        view_choice: str | None = st.segmented_control(
            "View",
            options=list(VIEWS),
            default=default_view,
            label_visibility="collapsed",
            key="view_nav",
        )
    return view_choice if view_choice is not None else default_view


def _render_dashboard() -> None:
    """Render the authenticated dashboard and the selected view."""
    require_authentication()
    initial_state: dict[str, Any] = dashboard.parse_query_state(
        st.query_params, origins=[], series=dashboard.SERIES_ORDER
    )
    selected_view: str = _render_view_selector(str(initial_state["view"]))
    if selected_view == "Monitoring":
        if st.query_params.get("view") != selected_view:
            st.query_params["view"] = selected_view
        render_monitoring_view()
        return
    try:
        origins: list[object] = load_origins()
    except Exception as exc:
        st.error(safe_error(exc, context="read origins from the SQL endpoint").message)
        st.stop()
        return
    if not origins:
        st.warning("No reconciled rows in gold_predictions.")
        st.stop()
        return
    state: dict[str, Any] = dashboard.parse_query_state(
        st.query_params, origins=origins, series=dashboard.SERIES_ORDER
    )

    origin_column: Any
    level_column: Any
    series_column: Any
    spacer_column: Any
    refresh_column: Any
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
            "Origin (UTC)",
            origins,
            index=origin_index,
            format_func=format_timestamp,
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
            dispose_engines()
            st.rerun()

    frame: pd.DataFrame
    try:
        if selected_view == "Forecast" and not show_all_series:
            frame = load(selected_origin, series=selected_series, level=selected_level)
            if frame.empty:
                frame = load(selected_origin, level=selected_level)
        else:
            frame = load(selected_origin, level=selected_level)
    except Exception as exc:
        st.error(safe_error(exc, context="load predictions from the SQL endpoint").message)
        st.stop()
        return
    if frame.empty:
        st.warning(f"No {selected_level} rows for this origin.")
        st.stop()
        return
    updated_at: Any = pd.to_datetime(frame["created_at"], errors="coerce", utc=True).max()
    latest_watermark: Mapping[str, Any] | None = None
    watermark_rows: pd.DataFrame
    watermark_error: DashboardError | None = None
    try:
        watermark_rows = load_watermark()
    except Exception as exc:
        watermark_error = safe_error(exc, context="load watermark")
        watermark_rows = pd.DataFrame(columns=list(dashboard.WATERMARK_COLUMNS))
    if watermark_rows.empty and watermark_error is None:
        watermark_error = _unavailable_watermark_error()
    if not watermark_rows.empty:
        latest_watermark = {str(key): value for key, value in watermark_rows.iloc[0].items()}
    freshness: dict[str, Any] = dashboard.watermark_freshness(latest_watermark)
    updated_value: Any = (
        freshness["wall_issued_at"] if freshness["wall_issued_at"] is not None else updated_at
    )
    chip_items: list[tuple[str, str]] = [
        ("Origin (UTC)", format_timestamp(selected_origin)),
        ("Updated (UTC)", format_timestamp(updated_value)),
        ("Watermark", str(freshness["state"])),
    ]
    if latest_watermark is not None:
        chip_items.append(("Clock", str(freshness["clock_source"])))
    render_chips(chip_items)
    if not freshness["available"]:
        guidance: str = (
            watermark_error.message
            if watermark_error is not None
            else _CATEGORY_MESSAGES["unknown"]
        )
        st.info(
            "`forecast_watermark` is unavailable on this connection; "
            "forecast freshness cannot be verified."
        )
        st.caption(guidance)
    elif freshness["stale"]:
        age: float | None = freshness["age_minutes"]
        st.warning(
            "The latest forecast is stale by wall clock"
            + (
                f" (last issued {format_decimal(age, 0)} minutes ago)."
                if age is not None
                else " (no issuance timestamp available)."
            )
        )
    if str(freshness["clock_source"]).lower() == "replay":
        st.caption("Replay clock active; timestamps reflect the simulated replay slot.")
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
