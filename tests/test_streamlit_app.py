"""Tests for the Streamlit dashboard helpers and sanitized error rendering."""

from __future__ import annotations

import logging
import sys
import tomllib
from contextlib import nullcontext
from pathlib import Path
from typing import Any

import pandas as pd
import pytest
import sqlalchemy

ROOT: Path = Path(__file__).resolve().parents[1]
APP_DIR: Path = ROOT / "app"
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

import streamlit_app  # noqa: E402
from streamlit.testing.v1 import AppTest  # noqa: E402

_ORIGIN: str = "2026-09-01 06:00:00"
_OTHER_ORIGIN: str = "2026-08-25 06:00:00"
_PREDICTION_ROWS: list[dict[str, Any]] = [
    {
        "origin": _ORIGIN,
        "origin_local": _ORIGIN,
        "series": series,
        "level": "hour",
        "h": h,
        "target_start_local": f"2026-09-01 0{7 + h}:00:00",
        "target_end_local": f"2026-09-01 0{8 + h}:00:00",
        "y_hat": y_hat,
        "lo_85": y_hat - 1.0,
        "hi_85": y_hat + 1.0,
        "lo_90": y_hat - 2.0,
        "hi_90": y_hat + 2.0,
        "variant": "reconciled",
        "model_uri": "models:/demand/Production",
        "run_id": "run-1",
        "created_at": "2026-09-01 07:00:00",
    }
    for series, base in (("yellow", 10.0), ("total", 100.0))
    for h in (0, 1)
    for y_hat in (base + h * 10.0,)
]
_ACTUAL_ROWS: list[dict[str, Any]] = [
    {
        "origin": _ORIGIN,
        "series": series,
        "level": "hour",
        "h": h,
        "y": base + h * 9.0,
    }
    for series, base in (("yellow", 11.0), ("total", 111.0))
    for h in (0, 1)
]
_MONITORING_ROWS: list[dict[str, Any]] = [
    {
        "series": "yellow",
        "level": "hour",
        "window_start": "2026-09-01 00:00:00",
        "window_end": "2026-09-02 00:00:00",
        "hours": 24,
        "actual": 100.0,
        "predicted": 90.0,
        "baseline": 80.0,
        "r_k": 0.5,
        "r0": 0.4,
        "threshold": 0.48,
        "breach": False,
        "consecutive_breaches": 0,
        "alert": False,
        "complete": True,
        "dq_alert": False,
        "dq_reason": "",
        "model_uri": "models:/demand/Production",
        "run_id": "run-1",
        "created_at": "2026-09-02 01:00:00",
    }
]
_WATERMARK_ROWS: list[dict[str, Any]] = [
    {
        "origin": _ORIGIN,
        "data_through": "2026-09-01 03:00:00",
        "issued_at": "2099-01-01 00:00:00",
        "status": "issued",
        "lag_minutes": 45,
        "run_id": "run-1",
        "lease_owner": None,
        "lease_until": None,
        "clock_source": "wall",
        "issued_wall_at": "2099-01-01 00:00:00",
    }
]


def _app_script(extra: str = "") -> str:
    """Build an offline AppTest script with mocked dashboard loaders.

    Args:
        extra: Optional top-level Python lines overriding mocked loaders before
            ``main()`` runs.

    Returns:
        The script source for ``AppTest.from_string``.
    """
    return f"""
import sys
sys.path.insert(0, {str(APP_DIR)!r})
import pandas as pd
import streamlit_app as app

ORIGIN = {_ORIGIN!r}
OTHER_ORIGIN = {_OTHER_ORIGIN!r}
PREDICTIONS = pd.DataFrame({_PREDICTION_ROWS!r})
ACTUALS = pd.DataFrame({_ACTUAL_ROWS!r})
MONITORING = pd.DataFrame({_MONITORING_ROWS!r})
WATERMARK = pd.DataFrame({_WATERMARK_ROWS!r})


def fake_load_origins():
    return [ORIGIN, OTHER_ORIGIN]


def fake_load(origin=None, *, series=None, level=None):
    frame = PREDICTIONS.copy()
    frame["origin"] = origin or ORIGIN
    frame["origin_local"] = frame["origin"]
    if series is not None:
        frame = frame.loc[frame["series"] == series]
    if level is not None:
        frame = frame.loc[frame["level"] == level]
    return frame.reset_index(drop=True)


def fake_load_actuals(origin=None, *, series=None, level=None):
    frame = ACTUALS.copy()
    frame["origin"] = origin or ORIGIN
    if series is not None:
        frame = frame.loc[frame["series"] == series]
    if level is not None:
        frame = frame.loc[frame["level"] == level]
    return frame.reset_index(drop=True)


def fake_load_monitoring():
    return MONITORING.copy()


def fake_load_recent_monitoring():
    return MONITORING.copy()


def fake_load_watermark():
    return WATERMARK.copy()


app.load_origins = fake_load_origins
app.load = fake_load
app.load_actuals = fake_load_actuals
app.load_monitoring = fake_load_monitoring
app.load_recent_monitoring = fake_load_recent_monitoring
app.load_watermark = fake_load_watermark
{extra}
app.main()
"""


def _run_app(
    *,
    extra: str = "",
    params: dict[str, str] | None = None,
) -> AppTest:
    """Run the dashboard AppTest with optional overrides and query parameters.

    Args:
        extra: Optional top-level Python lines overriding mocked loaders.
        params: Query parameters set before the first run.

    Returns:
        The executed AppTest instance.
    """
    app_test: AppTest = AppTest.from_string(_app_script(extra))
    if params:
        app_test.query_params.update(params)
    return app_test.run(timeout=10)


def _run_all_series_app(
    *,
    extra: str = "",
    params: dict[str, str] | None = None,
) -> AppTest:
    """Run the Forecast view with the all-series toggle enabled.

    Args:
        extra: Optional top-level Python lines overriding mocked loaders.
        params: Query parameters set before the first run.

    Returns:
        The re-executed AppTest instance showing small multiples.
    """
    app_test: AppTest = _run_app(extra=extra, params=params)
    app_test.toggle(key="compare_all_series").set_value(True)
    return app_test.run(timeout=10)


def _legend_markdown(app_test: AppTest) -> str:
    """Return the rendered chart legend HTML from an executed AppTest.

    Args:
        app_test: Executed AppTest instance.

    Returns:
        The legend markdown HTML, or an empty string when no legend rendered.
    """
    for item in app_test.markdown:
        value: str = str(item.value)
        if "85% interval" in value and "Forecast" in value:
            return value
    return ""


def _total_hour_rows() -> pd.DataFrame:
    """Return the default total-series hourly fixture rows sorted by horizon.

    Returns:
        Two forecast rows for the ``total`` series at the ``hour`` level.
    """
    rows: pd.DataFrame = pd.DataFrame(_PREDICTION_ROWS)
    return (
        rows.loc[(rows["series"] == "total") & (rows["level"] == "hour")]
        .sort_values("h")
        .reset_index(drop=True)
    )


def _capture_forecast_table(
    monkeypatch: pytest.MonkeyPatch,
    rows: pd.DataFrame,
    *,
    series: str = "total",
    level: str = "hour",
) -> dict[str, Any]:
    """Render the forecast table while capturing its table and CSV outputs.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
        rows: Forecast rows to render.
        series: Series name passed to the renderer.
        level: Level name passed to the renderer.

    Returns:
        Mapping with ``table`` (DataFrame sent to ``st.dataframe``), ``csv``
        (downloaded bytes) and ``file_name``.
    """
    captured: dict[str, Any] = {}

    def fake_expander(*args: Any, **kwargs: Any) -> Any:
        """Return a context manager for the expander.

        Args:
            *args: Positional arguments passed to ``st.expander``.
            **kwargs: Keyword arguments passed to ``st.expander``.

        Returns:
            A null context manager.
        """
        return nullcontext()

    def fake_dataframe(data: Any, **kwargs: Any) -> None:
        """Capture the table passed to ``st.dataframe``.

        Args:
            data: Styled table or DataFrame.
            **kwargs: Keyword arguments passed to ``st.dataframe``.
        """
        captured["table"] = data.data if hasattr(data, "data") else data

    def fake_download_button(label: str, *, data: bytes, **kwargs: Any) -> None:
        """Capture the CSV bytes passed to ``st.download_button``.

        Args:
            label: Button label.
            data: CSV payload.
            **kwargs: Keyword arguments passed to ``st.download_button``.
        """
        captured["csv"] = data
        captured["file_name"] = kwargs.get("file_name")

    monkeypatch.setattr(streamlit_app.st, "expander", fake_expander)
    monkeypatch.setattr(streamlit_app.st, "dataframe", fake_dataframe)
    monkeypatch.setattr(streamlit_app.st, "download_button", fake_download_button)
    streamlit_app.render_forecast_table(rows, series=series, level=level)
    return captured


class FakeToken:
    """Simple token object with a ``token`` attribute."""

    def __init__(self, token: str) -> None:
        """Store the token value.

        Args:
            token: Token string.
        """
        self.token: str = token


class FakeCredential:
    """Credential that returns a queued sequence of tokens."""

    def __init__(self, tokens: list[str]) -> None:
        """Store the queued tokens.

        Args:
            tokens: Tokens returned in order by ``get_token``.
        """
        self.tokens: list[str] = list(tokens)
        self.calls: int = 0

    def get_token(self, scope: str) -> FakeToken:
        """Return the next queued token.

        Args:
            scope: Token scope (unused).

        Returns:
            The next token.
        """
        self.calls += 1
        return FakeToken(self.tokens.pop(0))


def test_build_engine_configures_pool_and_token_creator(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The engine uses pre-ping, recycling and a per-connection token creator.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    captured: dict[str, Any] = {}

    def fake_create_engine(url: str, **kwargs: Any) -> str:
        """Return a fake value for the test.

        Args:
            url: Value passed as ``url``.
            **kwargs: Value passed as ``kwargs``.

        Returns:
            Result of ``fake_create_engine``.
        """
        captured["url"] = url
        captured.update(kwargs)
        return "engine"

    monkeypatch.setattr(sqlalchemy, "create_engine", fake_create_engine)
    credential: FakeCredential = FakeCredential(["token-1"])
    result: Any = streamlit_app._build_engine("server", "db", credential=credential)
    assert result == "engine"
    assert captured["pool_pre_ping"] is True
    assert captured["pool_recycle"] == streamlit_app.POOL_RECYCLE_SECONDS
    assert captured["pool_recycle"] > 0
    assert callable(captured["creator"])
    assert "connect_args" not in captured


def test_connection_creator_fetches_a_fresh_token_per_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A new connection after token expiry receives the refreshed token.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    opened: list[tuple[str, str]] = []

    def fake_open(connection_string: str, token: str) -> object:
        """Return a fake value for the test.

        Args:
            connection_string: Value passed as ``connection_string``.
            token: Value passed as ``token``.

        Returns:
            Result of ``fake_open``.
        """
        opened.append((connection_string, token))
        return object()

    monkeypatch.setattr(streamlit_app, "_open_connection", fake_open)
    credential: FakeCredential = FakeCredential(["expired-token", "fresh-token"])
    creator: Any = streamlit_app._connection_creator("DRIVER=test", credential)
    creator()
    creator()
    assert opened == [("DRIVER=test", "expired-token"), ("DRIVER=test", "fresh-token")]
    assert credential.calls == 2


def test_dispose_engines_disposes_both_cached_pools(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Refresh disposes the pooled engines without rebuilding the credential.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    disposed: list[str] = []

    class FakeEngine:
        """Test double ``FakeEngine``."""

        def __init__(self, name: str) -> None:
            """Initialize the test double.

            Args:
                name: Name value.
            """
            self.name: str = name

        def dispose(self) -> None:
            """Dispose the fake engine."""
            disposed.append(self.name)

    monkeypatch.setattr(streamlit_app, "engine", lambda: FakeEngine("primary"))
    monkeypatch.setattr(streamlit_app, "gold_engine", lambda: FakeEngine("gold"))
    streamlit_app.dispose_engines()
    assert disposed == ["primary", "gold"]


def test_format_timestamp_converts_and_labels_utc() -> None:
    """Every formatted timestamp is converted to UTC and labeled."""
    assert streamlit_app.format_timestamp("2026-08-01 04:00:00") == "2026-08-01 04:00 UTC"
    assert streamlit_app.format_timestamp("2026-08-01T00:00:00-04:00") == "2026-08-01 04:00 UTC"
    assert streamlit_app.format_timestamp("2026-11-01T05:30:00Z") == "2026-11-01 05:30 UTC"
    assert streamlit_app.format_timestamp(None) == "-"


def test_format_local_timestamp_handles_a_dst_boundary() -> None:
    """Local formatting converts to America/New_York and labels the zone."""
    assert streamlit_app.format_local_timestamp("2026-08-01 04:00:00") == ("2026-08-01 00:00 EDT")
    assert streamlit_app.format_local_timestamp("2026-11-01 05:30:00Z") == ("2026-11-01 01:30 EDT")
    assert streamlit_app.format_local_timestamp("2026-11-01 06:30:00Z") == ("2026-11-01 01:30 EST")


def test_classify_exception_distinguishes_failure_categories() -> None:
    """Configuration, table, auth and endpoint failures get distinct categories."""
    assert streamlit_app.classify_exception(KeyError("FABRIC_SQL_SERVER")) == "configuration"
    assert (
        streamlit_app.classify_exception(RuntimeError("Invalid object name 'gold_demand_hourly'"))
        == "missing_table"
    )
    assert (
        streamlit_app.classify_exception(RuntimeError("Login failed: AADSTS7000215"))
        == "authentication"
    )
    assert streamlit_app.classify_exception(TimeoutError("connection timed out")) == "endpoint"
    assert streamlit_app.classify_exception(ValueError("boom")) == "unknown"


def test_safe_error_sanitizes_ui_and_logs_reference(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """UI guidance and logs carry only a sanitized category and reference.

    Args:
        caplog: Pytest log capture fixture.
    """
    caplog.set_level(logging.ERROR, logger="fabric_forecast.dashboard")
    raw_message: str = (
        "Login failed for server example.database.windows.net tenant "
        "11111111-1111-1111-1111-111111111111 password=SECRET-INTERNAL-HOST"
    )
    error: Any = streamlit_app.safe_error(RuntimeError(raw_message), context="load predictions")
    assert "SECRET-INTERNAL-HOST" not in error.message
    assert "example.database.windows.net" not in error.message
    assert error.reference in error.message
    assert error.category == "authentication"
    assert "SECRET-INTERNAL-HOST" not in caplog.text
    assert "example.database.windows.net" not in caplog.text
    assert "11111111-1111-1111-1111-111111111111" not in caplog.text
    assert "RuntimeError" not in caplog.text
    assert "Traceback" not in caplog.text
    assert error.reference in caplog.text
    assert "category=authentication" in caplog.text
    assert "context=load predictions" in caplog.text
    assert all(record.exc_info is None for record in caplog.records)
    assert all(record.exc_text is None for record in caplog.records)


def test_category_guidance_is_distinct() -> None:
    """Each failure category produces distinct guidance."""
    messages: set[str] = {
        streamlit_app._CATEGORY_MESSAGES[name]
        for name in ("configuration", "missing_table", "authentication", "endpoint", "unknown")
    }
    assert len(messages) == 5


def test_app_does_not_render_raw_exception_text(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A mocked failure renders only sanitized guidance with a reference.

    Args:
        caplog: Pytest log capture fixture.
    """
    from streamlit.testing.v1 import AppTest

    code: str = f"""
import sys
sys.path.insert(0, {str(APP_DIR)!r})
import streamlit_app as app

def boom():
    raise RuntimeError("SECRET-INTERNAL-HOST-DO-NOT-SHOW")

app.load_origins = boom
app.main()
"""
    with caplog.at_level(logging.ERROR, logger="fabric_forecast.dashboard"):
        app_test: Any = AppTest.from_string(code).run(timeout=10)
    rendered: str = " ".join(str(item.value) for item in app_test.error)
    assert rendered
    assert "SECRET-INTERNAL-HOST-DO-NOT-SHOW" not in rendered
    assert "Reference:" in rendered
    assert "SECRET-INTERNAL-HOST-DO-NOT-SHOW" not in caplog.text
    assert "Traceback" not in caplog.text
    assert "reference=" in caplog.text


def test_series_rows_for_display_overlays_comparison_per_series() -> None:
    """All-series small multiples receive the comparison forecast per series."""
    level_frame: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow", "yellow", "total", "total"],
            "level": ["hour"] * 4,
            "h": [0, 1, 0, 1],
            "y_hat": [10.0, 20.0, 100.0, 200.0],
        }
    )
    secondary: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow", "yellow", "total", "total"],
            "level": ["hour"] * 4,
            "h": [0, 1, 0, 1],
            "y_hat": [12.0, 25.0, 110.0, 210.0],
        }
    )
    rows: pd.DataFrame = streamlit_app.series_rows_for_display(
        level_frame,
        series_name="yellow",
        level="hour",
        actuals_frame=None,
        secondary_frame=secondary,
    )
    assert rows["y_hat_compare"].notna().all()
    assert list(rows["y_hat_compare"]) == [12.0, 25.0]
    assert list(rows["delta"]) == [2.0, 5.0]


def test_series_y_domain_is_per_series_not_dominated_by_total() -> None:
    """A channel domain uses its own scale, not the total series scale."""
    channel: pd.DataFrame = pd.DataFrame({"y_hat": [10.0, 20.0], "hi_90": [12.0, 22.0]})
    assert streamlit_app.series_y_domain(channel) == (0.0, 22.0)
    assert streamlit_app.series_y_domain(pd.DataFrame({"hi_90": [1000.0]})) == (0.0, 1000.0)
    assert streamlit_app.series_y_domain(pd.DataFrame()) == (0.0, 1.0)


def test_monitoring_latest_display_excludes_internal_ids_and_labels_utc() -> None:
    """The Monitoring table shows one current row per series without run/model ids."""
    frame: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow", "yellow", "green"],
            "window_start": ["2026-08-01", "2026-08-02", "2026-08-02"],
            "window_end": ["2026-08-02", "2026-08-03", "2026-08-03"],
            "r_k": [0.5, 0.9, 0.4],
            "threshold": [0.6, 0.6, 0.6],
            "breach": [False, True, False],
            "alert": [False, True, False],
            "dq_alert": [False, False, True],
            "dq_reason": ["", "", "incomplete-window"],
            "model_uri": ["models:/demand/Production"] * 3,
            "run_id": ["run-1"] * 3,
        }
    )
    display: pd.DataFrame = streamlit_app.monitoring_latest_display(frame)
    assert len(display) == 2
    assert "model_uri" not in display.columns
    assert "run_id" not in display.columns
    assert "window_start (UTC)" in display.columns
    assert all(str(value).endswith("UTC") for value in display["window_start (UTC)"])
    yellow: pd.Series = display.loc[display["series"] == "yellow"].iloc[0]
    assert float(yellow["r_k"]) == 0.9
    assert bool(yellow["alert"]) is True


def test_no_overlap_message_uses_the_dynamic_origin() -> None:
    """The actuals no-overlap guidance derives the date from the origin."""
    message: str = streamlit_app._no_overlap_message("2026-10-05 06:00:00")
    assert "2026-10-05 06:00 UTC" in message
    assert "2026-09-01" not in message


def test_app_renders_forecast_view_with_mocked_loaders() -> None:
    """The default Forecast view renders the hero chart, KPIs and table offline."""
    app_test: AppTest = _run_app()
    assert not app_test.exception
    assert not app_test.error
    assert not app_test.warning
    assert [title.value for title in app_test.title] == ["Demand forecast"]
    metric_labels: list[str] = [metric.label for metric in app_test.metric]
    assert "Next 24 h total" in metric_labels
    assert len(app_test.dataframe) == 1
    rendered_table: pd.DataFrame = app_test.dataframe[0].value
    assert "target_start_local (America/New_York)" in rendered_table.columns
    assert "target_end_local (America/New_York)" in rendered_table.columns


def test_forecast_table_and_csv_label_timestamp_timezones(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The forecast table and CSV headers name the timezone of timestamp columns.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    rows: pd.DataFrame = _total_hour_rows()
    captured: dict[str, Any] = _capture_forecast_table(monkeypatch, rows)
    table: pd.DataFrame = captured["table"]
    assert list(table.columns) == [
        "target_start_local (America/New_York)",
        "target_end_local (America/New_York)",
        "h",
        "y_hat",
        "lo_85",
        "hi_85",
        "lo_90",
        "hi_90",
    ]
    assert list(table["target_start_local (America/New_York)"]) == [
        pd.Timestamp("2026-09-01 07:00:00"),
        pd.Timestamp("2026-09-01 08:00:00"),
    ]
    assert list(table["target_end_local (America/New_York)"]) == [
        "2026-09-01 08:00:00",
        "2026-09-01 09:00:00",
    ]
    csv_lines: list[str] = captured["csv"].decode("utf-8").splitlines()
    assert csv_lines == [
        "target_start_local (America/New_York),target_end_local (America/New_York),"
        "h,y_hat,lo_85,hi_85,lo_90,hi_90",
        "2026-09-01 07:00:00,2026-09-01 08:00:00,0,100.0,99.0,101.0,98.0,102.0",
        "2026-09-01 08:00:00,2026-09-01 09:00:00,1,110.0,109.0,111.0,108.0,112.0",
    ]
    assert captured["file_name"] == "forecast_total_hour.csv"


def test_forecast_table_keeps_local_values_and_download_metadata(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Timezone labels preserve timestamp values, numeric values and CSV rows.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    rows: pd.DataFrame = _total_hour_rows()
    captured: dict[str, Any] = _capture_forecast_table(monkeypatch, rows)
    table: pd.DataFrame = captured["table"]
    start_column: str = next(
        column for column in table.columns if column.startswith("target_start_local")
    )
    end_column: str = next(
        column for column in table.columns if column.startswith("target_end_local")
    )
    assert list(table[start_column]) == [
        pd.Timestamp("2026-09-01 07:00:00"),
        pd.Timestamp("2026-09-01 08:00:00"),
    ]
    assert list(table[end_column]) == [
        "2026-09-01 08:00:00",
        "2026-09-01 09:00:00",
    ]
    assert list(table["y_hat"]) == [100.0, 110.0]
    assert list(table["hi_90"]) == [102.0, 112.0]
    csv_lines: list[str] = captured["csv"].decode("utf-8").splitlines()
    assert len(csv_lines) == 3
    assert csv_lines[1].split(",")[:3] == ["2026-09-01 07:00:00", "2026-09-01 08:00:00", "0"]
    assert csv_lines[2].split(",")[:3] == ["2026-09-01 08:00:00", "2026-09-01 09:00:00", "1"]
    assert captured["file_name"] == "forecast_total_hour.csv"


def test_app_renders_compare_origin_forecast_caption() -> None:
    """A comparison origin adds the delta caption to the Forecast view."""
    app_test: AppTest = _run_app(params={"origin2": _OTHER_ORIGIN})
    assert not app_test.exception
    assert not app_test.error
    captions: str = " ".join(str(item.value) for item in app_test.caption)
    assert "Comparison vs origin 2026-08-25 06:00 UTC" in captions


def test_all_series_legend_hides_actuals_when_the_actuals_frame_is_empty() -> None:
    """An empty actuals frame renders no Actuals legend entry in small multiples."""
    extra: str = """app.load_actuals = lambda *args, **kwargs: pd.DataFrame(
    columns=["origin", "series", "level", "h", "y"]
)"""
    app_test: AppTest = _run_all_series_app(extra=extra)
    assert not app_test.exception
    assert not app_test.error
    legend: str = _legend_markdown(app_test)
    assert legend
    assert "Forecast" in legend
    assert "Actuals" not in legend


def test_all_series_legend_hides_comparison_when_no_rows_match() -> None:
    """A comparison frame with no matching rows renders no Comparison legend entry."""
    extra: str = """_base_load = app.load


def load_with_unmatched_compare(origin=None, *, series=None, level=None):
    if origin == OTHER_ORIGIN:
        return PREDICTIONS.assign(origin=OTHER_ORIGIN, series="ghost")
    return _base_load(origin, series=series, level=level)


app.load = load_with_unmatched_compare"""
    app_test: AppTest = _run_all_series_app(extra=extra, params={"origin2": _OTHER_ORIGIN})
    assert not app_test.exception
    assert not app_test.error
    legend: str = _legend_markdown(app_test)
    assert legend
    assert "Forecast" in legend
    assert "Comparison origin" not in legend


def test_all_series_legend_shows_entries_for_non_null_values() -> None:
    """Populated actuals and comparison frames still show both legend entries."""
    app_test: AppTest = _run_all_series_app(params={"origin2": _OTHER_ORIGIN})
    assert not app_test.exception
    assert not app_test.error
    legend: str = _legend_markdown(app_test)
    assert "Actuals" in legend
    assert "Comparison origin" in legend


def test_single_series_legend_still_matches_non_null_values() -> None:
    """Single-series mode keeps deriving legend entries from non-null values."""
    populated: AppTest = _run_app(params={"origin2": _OTHER_ORIGIN})
    populated_legend: str = _legend_markdown(populated)
    assert "Actuals" in populated_legend
    assert "Comparison origin" in populated_legend
    empty_extra: str = """app.load_actuals = lambda *args, **kwargs: pd.DataFrame(
    columns=["origin", "series", "level", "h", "y"]
)"""
    empty: AppTest = _run_app(extra=empty_extra, params={"origin2": _OTHER_ORIGIN})
    empty_legend: str = _legend_markdown(empty)
    assert "Actuals" not in empty_legend
    assert "Comparison origin" in empty_legend


def test_app_renders_accuracy_view_with_metrics_and_comparison() -> None:
    """The Accuracy view renders overall cards, per-series metrics and deltas."""
    app_test: AppTest = _run_app(params={"view": "Accuracy", "origin2": _OTHER_ORIGIN})
    assert not app_test.exception
    assert not app_test.error
    subheaders: str = " ".join(str(item.value) for item in app_test.subheader)
    assert "Accuracy" in subheaders
    metric_labels: set[str] = {metric.label for metric in app_test.metric}
    assert {"MAE", "WAPE", "Coverage 85", "Coverage 90", "Pinball 85", "Pinball 90"} <= (
        metric_labels
    )
    markdown: str = " ".join(str(item.value) for item in app_test.markdown)
    assert "Metrics by series" in markdown
    assert "Delta vs origin 2026-08-25 06:00 UTC" in markdown
    assert len(app_test.dataframe) == 2


def test_app_renders_monitoring_view_with_watermark_and_windows() -> None:
    """The Monitoring view renders the watermark, summary and tables offline."""
    app_test: AppTest = _run_app(params={"view": "Monitoring"})
    assert not app_test.exception
    assert not app_test.error
    assert not app_test.warning
    subheaders: list[str] = [str(item.value) for item in app_test.subheader]
    assert "Serving watermark" in subheaders
    assert "Monitoring windows" in subheaders
    metric_labels: set[str] = {metric.label for metric in app_test.metric}
    assert {"Origin (UTC)", "Wall age (minutes)", "Wall stale"} <= metric_labels
    markdown: str = " ".join(str(item.value) for item in app_test.markdown)
    assert "Latest state by series" in markdown
    assert len(app_test.dataframe) == 2


def test_app_warns_when_no_origins_are_available() -> None:
    """An empty origin list stops with a clear warning instead of crashing."""
    app_test: AppTest = _run_app(extra="app.load_origins = lambda: []")
    assert not app_test.exception
    assert not app_test.error
    warnings: list[str] = [str(item.value) for item in app_test.warning]
    assert warnings == ["No reconciled rows in gold_predictions."]


def test_app_warns_when_predictions_are_empty() -> None:
    """An empty prediction frame stops with a clear origin warning."""
    extra: str = """def empty_load(*args, **kwargs):
    return pd.DataFrame()

app.load = empty_load"""
    app_test: AppTest = _run_app(extra=extra)
    assert not app_test.exception
    assert not app_test.error
    warnings: list[str] = [str(item.value) for item in app_test.warning]
    assert len(warnings) == 1
    assert warnings[0].startswith("No ")
    assert "origin." in warnings[0]


def test_app_sanitizes_prediction_load_failure() -> None:
    """A prediction load failure renders sanitized guidance with a reference."""
    extra: str = """def failing_load(*args, **kwargs):
    raise RuntimeError("SECRET-PREDICTION-HOST")

app.load = failing_load"""
    app_test: AppTest = _run_app(extra=extra)
    assert not app_test.exception
    rendered: str = " ".join(str(item.value) for item in app_test.error)
    assert "Reference:" in rendered
    assert "SECRET-PREDICTION-HOST" not in rendered


def test_app_sanitizes_actuals_failure_without_breaking_the_view() -> None:
    """An actuals failure leaves the forecast visible with sanitized guidance."""
    extra: str = """def failing_actuals(*args, **kwargs):
    raise RuntimeError("SECRET-ACTUALS-HOST")

app.load_actuals = failing_actuals"""
    app_test: AppTest = _run_app(extra=extra)
    assert not app_test.exception
    assert not app_test.error
    captions: str = " ".join(str(item.value) for item in app_test.caption)
    assert "Reference:" in captions
    assert "SECRET-ACTUALS-HOST" not in captions
    assert len(app_test.dataframe) == 1


def test_app_shows_no_overlap_guidance_when_actuals_are_empty() -> None:
    """Empty actuals show the dynamic no-overlap caption without an error."""
    extra: str = """app.load_actuals = lambda *args, **kwargs: pd.DataFrame(
    columns=["origin", "series", "level", "h", "y"]
)"""
    app_test: AppTest = _run_app(extra=extra)
    assert not app_test.exception
    assert not app_test.error
    captions: str = " ".join(str(item.value) for item in app_test.caption)
    assert "No overlapping actuals for origin 2026-09-01 06:00 UTC yet." in captions


def test_app_sanitizes_monitoring_unavailable_state() -> None:
    """A monitoring failure renders the unavailable state and a reference."""
    extra: str = """def failing_monitoring():
    raise RuntimeError("SECRET-MONITORING-HOST")

app.load_monitoring = failing_monitoring"""
    app_test: AppTest = _run_app(extra=extra, params={"view": "Monitoring"})
    assert not app_test.exception
    assert not app_test.error
    infos: str = " ".join(str(item.value) for item in app_test.info)
    captions: str = " ".join(str(item.value) for item in app_test.caption)
    assert "`gold_monitoring` is unavailable or empty on this connection." in infos
    assert "Reference:" in captions
    assert "SECRET-MONITORING-HOST" not in captions


def _assert_monitoring_rendered_without_prediction_queries(app_test: AppTest) -> None:
    """Assert the Monitoring view rendered with no origin or prediction query.

    Args:
        app_test: Executed AppTest instance for the Monitoring view.
    """
    assert not app_test.exception
    assert not app_test.error
    subheaders: list[str] = [str(item.value) for item in app_test.subheader]
    assert "Serving watermark" in subheaders
    assert "Monitoring windows" in subheaders
    metric_labels: set[str] = {metric.label for metric in app_test.metric}
    assert {"Watermark state", "Origin (UTC)", "Windows"} <= metric_labels
    markdown: str = " ".join(str(item.value) for item in app_test.markdown)
    assert "Latest state by series" in markdown
    assert len(app_test.dataframe) == 2
    assert app_test.session_state["origin_queries"] == 0
    assert app_test.session_state["prediction_queries"] == 0


def test_app_monitoring_renders_with_empty_predictions_without_querying_them() -> None:
    """Monitoring renders watermark and windows when prediction queries are empty."""
    extra: str = """import streamlit as st

st.session_state["origin_queries"] = 0
st.session_state["prediction_queries"] = 0


def empty_origins():
    st.session_state["origin_queries"] += 1
    return []


def empty_predictions(origin=None, *, series=None, level=None):
    st.session_state["prediction_queries"] += 1
    return pd.DataFrame()


app.load_origins = empty_origins
app.load = empty_predictions"""
    app_test: AppTest = _run_app(extra=extra, params={"view": "Monitoring"})
    _assert_monitoring_rendered_without_prediction_queries(app_test)


def test_app_monitoring_renders_when_predictions_fail_without_querying_them() -> None:
    """Monitoring renders watermark and windows when prediction queries fail."""
    extra: str = """import streamlit as st

st.session_state["origin_queries"] = 0
st.session_state["prediction_queries"] = 0


def failing_origins():
    st.session_state["origin_queries"] += 1
    raise RuntimeError("SECRET-PREDICTION-HOST")


def failing_predictions(origin=None, *, series=None, level=None):
    st.session_state["prediction_queries"] += 1
    raise RuntimeError("SECRET-PREDICTION-HOST")


app.load_origins = failing_origins
app.load = failing_predictions"""
    app_test: AppTest = _run_app(extra=extra, params={"view": "Monitoring"})
    _assert_monitoring_rendered_without_prediction_queries(app_test)
    rendered: str = " ".join(
        str(item.value) for item in [*app_test.error, *app_test.warning, *app_test.caption]
    )
    assert "SECRET-PREDICTION-HOST" not in rendered


@pytest.mark.parametrize(
    ("params", "expected_metric"),
    [(None, "Next 24 h total"), ({"view": "Accuracy"}, "MAE")],
    ids=["forecast", "accuracy"],
)
def test_app_forecast_and_accuracy_views_still_query_predictions(
    params: dict[str, str] | None,
    expected_metric: str,
) -> None:
    """Forecast and Accuracy keep loading origins and predictions.

    Args:
        params: Query parameters selecting the rendered view.
        expected_metric: Metric label that proves the expected view rendered.
    """
    extra: str = """import streamlit as st

st.session_state["origin_queries"] = 0
st.session_state["prediction_queries"] = 0
_base_load_origins = app.load_origins
_base_load = app.load


def tracked_load_origins():
    st.session_state["origin_queries"] += 1
    return _base_load_origins()


def tracked_load(origin=None, *, series=None, level=None):
    st.session_state["prediction_queries"] += 1
    return _base_load(origin, series=series, level=level)


app.load_origins = tracked_load_origins
app.load = tracked_load"""
    app_test: AppTest = _run_app(extra=extra, params=params)
    assert not app_test.exception
    assert not app_test.error
    assert app_test.session_state["origin_queries"] >= 1
    assert app_test.session_state["prediction_queries"] >= 1
    metric_labels: set[str] = {metric.label for metric in app_test.metric}
    assert expected_metric in metric_labels


@pytest.mark.parametrize(
    "params",
    [None, {"view": "Accuracy"}],
    ids=["forecast", "accuracy"],
)
def test_app_renders_unavailable_watermark_state_without_claiming_stale(
    params: dict[str, str] | None,
) -> None:
    """An empty watermark renders unavailable guidance instead of a stale warning.

    Args:
        params: Query parameters selecting the rendered view.
    """
    extra: str = """WATERMARK = pd.DataFrame(columns=[
    "origin", "data_through", "issued_at", "status", "lag_minutes",
    "run_id", "lease_owner", "lease_until", "clock_source", "issued_wall_at",
])"""
    app_test: AppTest = _run_app(extra=extra, params=params)
    assert not app_test.exception
    assert not app_test.error
    warnings: str = " ".join(str(item.value) for item in app_test.warning)
    infos: str = " ".join(str(item.value) for item in app_test.info)
    captions: str = " ".join(str(item.value) for item in app_test.caption)
    markdown: str = " ".join(str(item.value) for item in app_test.markdown)
    assert "stale" not in warnings.lower()
    assert "unavailable" in infos.lower()
    assert "forecast_watermark" in infos
    assert "Refresh data" in captions
    assert "unavailable" in markdown.lower()


def test_app_sanitizes_failed_watermark_state_with_reference() -> None:
    """A failed watermark query renders unavailable guidance with a sanitized reference."""
    extra: str = """def failing_watermark():
    raise RuntimeError("Invalid object name 'forecast_watermark' SECRET-WATERMARK-HOST")

app.load_watermark = failing_watermark"""
    app_test: AppTest = _run_app(extra=extra)
    assert not app_test.exception
    assert not app_test.error
    warnings: str = " ".join(str(item.value) for item in app_test.warning)
    infos: str = " ".join(str(item.value) for item in app_test.info)
    captions: str = " ".join(str(item.value) for item in app_test.caption)
    rendered: str = " ".join(
        [warnings, infos, captions, " ".join(str(item.value) for item in app_test.markdown)]
    )
    assert "stale" not in warnings.lower()
    assert "unavailable" in infos.lower()
    assert "Reference:" in captions
    assert "Verify the SQL database, schema" in captions
    assert "SECRET-WATERMARK-HOST" not in rendered


def test_app_renders_stale_and_fresh_watermark_states() -> None:
    """Present old watermarks render stale and fresh watermarks render fresh."""
    stale_extra: str = """WATERMARK = WATERMARK.assign(
    issued_at="2020-01-01 00:00:00",
    issued_wall_at="2020-01-01 00:00:00",
    clock_source="wall",
)"""
    stale_app: AppTest = _run_app(extra=stale_extra)
    assert not stale_app.exception
    stale_warnings: str = " ".join(str(item.value) for item in stale_app.warning)
    stale_markdown: str = " ".join(str(item.value) for item in stale_app.markdown)
    assert "stale" in stale_warnings.lower()
    assert "stale" in stale_markdown.lower()

    fresh_app: AppTest = _run_app()
    assert not fresh_app.exception
    assert not fresh_app.warning
    fresh_markdown: str = " ".join(str(item.value) for item in fresh_app.markdown)
    assert "fresh" in fresh_markdown.lower()


def test_app_monitoring_renders_stale_and_fresh_watermark_states() -> None:
    """The Monitoring view surfaces the watermark state for present rows."""
    stale_extra: str = """WATERMARK = WATERMARK.assign(
    issued_at="2020-01-01 00:00:00",
    issued_wall_at="2020-01-01 00:00:00",
    clock_source="wall",
)"""
    stale_app: AppTest = _run_app(extra=stale_extra, params={"view": "Monitoring"})
    assert not stale_app.exception
    stale_metrics: dict[str, str] = {
        str(metric.label): str(metric.value) for metric in stale_app.metric
    }
    assert stale_metrics["Watermark state"].lower() == "stale"
    assert "stale" in " ".join(str(item.value) for item in stale_app.warning).lower()

    fresh_app: AppTest = _run_app(params={"view": "Monitoring"})
    assert not fresh_app.exception
    fresh_metrics: dict[str, str] = {
        str(metric.label): str(metric.value) for metric in fresh_app.metric
    }
    assert fresh_metrics["Watermark state"].lower() == "fresh"
    assert not fresh_app.warning


def test_streamlit_config_disables_client_error_details() -> None:
    """The committed Streamlit config hides client error details."""
    config_path: Path = ROOT / ".streamlit" / "config.toml"
    config: dict[str, Any] = tomllib.loads(config_path.read_text(encoding="utf-8"))
    assert config["client"]["showErrorDetails"] == "none"


def test_forecast_table_tolerates_malformed_and_tz_aware_timestamps(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Malformed or timezone-aware forecast timestamps coerce without raising.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    rows: pd.DataFrame = _total_hour_rows()
    rows["target_start_local"] = ["not-a-timestamp", "2026-09-01T08:00:00-04:00"]
    captured: dict[str, Any] = _capture_forecast_table(monkeypatch, rows)
    table: pd.DataFrame = captured["table"]
    start_column: str = next(
        column for column in table.columns if column.startswith("target_start_local")
    )
    assert pd.isna(table[start_column].iloc[0])
    assert table[start_column].iloc[1] == pd.Timestamp("2026-09-01 12:00:00")
    csv_text: str = captured["csv"].decode("utf-8")
    assert "Traceback" not in csv_text
    assert "not-a-timestamp" not in csv_text


def test_build_forecast_chart_tolerates_malformed_timestamps() -> None:
    """A forecast chart builds even when every display timestamp is malformed."""
    rows: pd.DataFrame = _total_hour_rows()
    rows["target_start_local"] = ["not-a-timestamp", None]
    chart: Any = streamlit_app.build_forecast_chart(
        rows,
        series="total",
        x_title="America/New_York time",
        x_format="%H:%M",
        day_rules=True,
    )
    assert chart is not None


def test_monitoring_latest_display_tolerates_malformed_and_tz_aware_timestamps() -> None:
    """Monitoring timestamps coerce malformed values and normalize timezones."""
    frame: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow", "yellow", "green"],
            "window_start": [
                "2026-07-31T00:00:00Z",
                "not-a-timestamp",
                "2026-08-02T00:00:00-04:00",
            ],
            "window_end": [
                "2026-08-02 00:00:00+00:00",
                "2026-08-03 00:00:00+00:00",
                "2026-08-03 00:00:00+00:00",
            ],
            "r_k": [0.5, 0.9, 0.4],
            "threshold": [0.6, 0.6, 0.6],
            "breach": [False, True, False],
            "alert": [False, True, False],
            "dq_alert": [False, False, True],
            "dq_reason": ["", "", "incomplete-window"],
        }
    )
    display: pd.DataFrame = streamlit_app.monitoring_latest_display(frame)
    assert len(display) == 2
    yellow: pd.Series = display.loc[display["series"] == "yellow"].iloc[0]
    green: pd.Series = display.loc[display["series"] == "green"].iloc[0]
    assert pd.isna(yellow["window_start (UTC)"])
    assert yellow["window_end (UTC)"] == "2026-08-03 00:00 UTC"
    assert green["window_start (UTC)"] == "2026-08-02 04:00 UTC"


@pytest.mark.parametrize(
    ("window_start", "window_end", "created_at"),
    [
        ("not-a-timestamp", "2026-09-02T00:00:00Z", "not-a-timestamp"),
        (
            "2026-09-01T00:00:00-04:00",
            "2026-09-02T00:00:00+00:00",
            "2026-09-02T01:00:00Z",
        ),
    ],
    ids=["malformed", "tz_aware"],
)
def test_app_monitoring_tolerates_bad_timestamps(
    window_start: str,
    window_end: str,
    created_at: str,
) -> None:
    """Malformed or timezone-aware monitoring timestamps do not break the view.

    Args:
        window_start: Window start value injected into the fixture.
        window_end: Window end value injected into the fixture.
        created_at: Creation timestamp injected into the fixture.
    """
    extra: str = f"""MONITORING = MONITORING.assign(
    window_start={window_start!r},
    window_end={window_end!r},
    created_at={created_at!r},
)"""
    app_test: AppTest = _run_app(extra=extra, params={"view": "Monitoring"})
    assert not app_test.exception
    assert not app_test.error
    rendered: str = " ".join(
        str(item.value) for item in [*app_test.warning, *app_test.error, *app_test.caption]
    )
    assert "Traceback" not in rendered


def test_app_forecast_view_tolerates_malformed_and_tz_aware_timestamps() -> None:
    """Malformed forecast timestamps render without an exception or traceback."""
    extra: str = """PREDICTIONS = PREDICTIONS.assign(
    target_start_local=[
        "not-a-timestamp",
        "2026-09-01T07:00:00-04:00",
        "not-a-timestamp",
        "2026-09-01T08:00:00Z",
    ]
)"""
    app_test: AppTest = _run_app(extra=extra)
    assert not app_test.exception
    assert not app_test.error
    rendered: str = " ".join(str(item.value) for item in app_test.exception)
    assert "Traceback" not in rendered


def test_app_sanitizes_injected_render_exception(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """An uncaught render error renders sanitized guidance without a traceback.

    Args:
        caplog: Pytest log capture fixture.
    """
    extra: str = """def failing_chart(*args, **kwargs):
    raise RuntimeError("SECRET-RENDER-TRACE-DO-NOT-SHOW")

app.build_forecast_chart = failing_chart"""
    with caplog.at_level(logging.ERROR, logger="fabric_forecast.dashboard"):
        app_test: AppTest = _run_app(extra=extra)
    assert not app_test.exception
    rendered: str = " ".join(str(item.value) for item in app_test.error)
    assert "Reference:" in rendered
    assert "SECRET-RENDER-TRACE-DO-NOT-SHOW" not in rendered
    assert "Traceback" not in rendered
    assert "Traceback" not in " ".join(str(item.value) for item in app_test.exception)
    assert "SECRET-RENDER-TRACE-DO-NOT-SHOW" not in caplog.text
    assert "Traceback" not in caplog.text
    assert "reference=" in caplog.text
