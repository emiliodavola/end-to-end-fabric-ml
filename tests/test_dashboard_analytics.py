"""Tests for the dashboard analytical helpers and extended data loaders."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import dashboard
import pandas as pd
import pytest
from sqlalchemy import create_engine, event, text
from sqlalchemy.engine import Engine

from fabric_forecast.intervals import interval_metrics


def _capture_sql(engine: Engine) -> list[str]:
    """Capture raw SQL statements executed against an engine.

    Args:
        engine: Engine to observe.

    Returns:
        A list that is appended with each executed statement.
    """
    statements: list[str] = []

    def _listener(
        conn: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        """Record one executed statement.

        Args:
            conn: DBAPI connection wrapper.
            cursor: DBAPI cursor.
            statement: Executed SQL text.
            parameters: Bind parameters.
            context: SQLAlchemy execution context.
            executemany: Whether the call used executemany.
        """
        statements.append(statement)

    event.listen(engine, "before_cursor_execute", _listener)
    return statements


PREDICTIONS_DDL: str = """
CREATE TABLE gold_predictions (
    origin TEXT,
    origin_local TEXT,
    series TEXT,
    level TEXT,
    h INTEGER,
    target_start_local TEXT,
    target_end_local TEXT,
    target_start_utc TEXT,
    target_end_utc TEXT,
    y_hat REAL,
    lo_85 REAL,
    hi_85 REAL,
    lo_90 REAL,
    hi_90 REAL,
    base_y_hat REAL,
    variant TEXT,
    reconciliation TEXT,
    model_uri TEXT,
    run_id TEXT,
    created_at TEXT
)
"""

DEMAND_DDL: str = """
CREATE TABLE gold_demand_hourly (
    service TEXT,
    pickup_hour TEXT,
    trips INTEGER
)
"""

MONITORING_DDL: str = """
CREATE TABLE gold_monitoring (
    series TEXT,
    level TEXT,
    window_start TEXT,
    window_end TEXT,
    hours INTEGER,
    actual REAL,
    predicted REAL,
    baseline REAL,
    r_k REAL,
    r0 REAL,
    threshold REAL,
    breach INTEGER,
    consecutive_breaches INTEGER,
    alert INTEGER,
    complete INTEGER,
    dq_alert INTEGER,
    dq_reason TEXT,
    model_uri TEXT,
    run_id TEXT,
    created_at TEXT
)
"""

WATERMARK_DDL: str = """
CREATE TABLE forecast_watermark (
    origin TEXT,
    data_through TEXT,
    issued_at TEXT,
    status TEXT,
    lag_minutes INTEGER,
    run_id TEXT,
    lease_owner TEXT,
    lease_until TEXT
)
"""

ORIGIN: str = "2026-08-01 00:00:00"


def _insert_prediction(
    connection: Any,
    *,
    series: str,
    level: str,
    h: int,
    start: str,
    end: str,
    start_utc: str | None = None,
    end_utc: str | None = None,
    origin: str = ORIGIN,
    y_hat: float = 10.0,
    variant: str = "reconciled",
) -> None:
    """Insert one prediction row into the fixture database.

    Args:
        connection: SQLAlchemy connection.
        series: Series name.
        level: Level name.
        h: Horizon index.
        start: Target start timestamp stored in the SQL local column.
        end: Target end timestamp stored in the SQL local column.
        start_utc: UTC target start; defaults to ``start``.
        end_utc: UTC target end; defaults to ``end``.
        origin: Issuance origin.
        y_hat: Point forecast.
        variant: Row variant.
    """
    values: dict[str, Any] = {
        "origin": origin,
        "origin_local": origin,
        "series": series,
        "level": level,
        "h": h,
        "target_start_local": start,
        "target_end_local": end,
        "target_start_utc": start if start_utc is None else start_utc,
        "target_end_utc": end if end_utc is None else end_utc,
        "y_hat": y_hat,
        "lo_85": y_hat - 1.0,
        "hi_85": y_hat + 1.0,
        "lo_90": y_hat - 2.0,
        "hi_90": y_hat + 2.0,
        "base_y_hat": y_hat,
        "variant": variant,
        "reconciliation": "bottom_up",
        "model_uri": "models:/demand/Production",
        "run_id": "run-1",
        "created_at": "2026-08-01T02:00:00",
    }
    names: str = ", ".join(values)
    placeholders: str = ", ".join(f":{name}" for name in values)
    connection.execute(
        text(f"INSERT INTO gold_predictions ({names}) VALUES ({placeholders})"), values
    )


def _analytics_engine(tmp_path: Path) -> Engine:
    """Build a SQLite fixture with predictions, actuals, monitoring and watermark.

    Args:
        tmp_path: Pytest temporary directory.

    Returns:
        The engine.
    """
    engine: Engine = create_engine(f"sqlite:///{tmp_path / 'dashboard_analytics.db'}")
    with engine.begin() as connection:
        for statement in (PREDICTIONS_DDL, DEMAND_DDL, MONITORING_DDL, WATERMARK_DDL):
            connection.execute(text(statement))
        hour_zero_start: str = "2026-08-01 04:00:00"
        hour_zero_end: str = "2026-08-01 05:00:00"
        hour_one_end: str = "2026-08-01 06:00:00"
        for series in ("yellow", "green", "total"):
            _insert_prediction(
                connection,
                series=series,
                level="hour",
                h=0,
                start=hour_zero_start,
                end=hour_zero_end,
            )
            _insert_prediction(
                connection,
                series=series,
                level="hour",
                h=1,
                start=hour_zero_end,
                end=hour_one_end,
            )
            _insert_prediction(
                connection,
                series=series,
                level="day",
                h=0,
                start=ORIGIN,
                end="2026-08-02 00:00:00",
                variant="base",
            )
        connection.execute(
            text("INSERT INTO gold_demand_hourly VALUES (:service, :pickup_hour, :trips)"),
            [
                {"service": "yellow", "pickup_hour": "2026-08-01 00:00:00", "trips": 10},
                {"service": "yellow", "pickup_hour": "2026-08-01 00:30:00", "trips": 5},
                {"service": "green", "pickup_hour": "2026-08-01 00:00:00", "trips": 3},
                {"service": "fhv", "pickup_hour": "2026-08-01 00:00:00", "trips": 4},
                {"service": "fhvhv", "pickup_hour": "2026-08-01 00:00:00", "trips": 1},
                {"service": "yellow", "pickup_hour": "2026-08-01 01:00:00", "trips": 7},
                {"service": "green", "pickup_hour": "2026-08-01 01:00:00", "trips": 2},
                {"service": "fhv", "pickup_hour": "2026-08-01 01:00:00", "trips": 1},
                {"service": "fhvhv", "pickup_hour": "2026-08-01 01:00:00", "trips": 1},
            ],
        )
        connection.execute(
            text(
                "INSERT INTO gold_monitoring VALUES ("
                ":series, :level, :window_start, :window_end, :hours, :actual, :predicted, "
                ":baseline, :r_k, :r0, :threshold, :breach, :consecutive_breaches, :alert, "
                ":complete, :dq_alert, :dq_reason, :model_uri, :run_id, :created_at)"
            ),
            [
                {
                    "series": "yellow",
                    "level": "hour",
                    "window_start": "2026-08-01 00:00:00",
                    "window_end": "2026-08-02 00:00:00",
                    "hours": 24,
                    "actual": 100.0,
                    "predicted": 90.0,
                    "baseline": 80.0,
                    "r_k": 0.5,
                    "r0": 0.4,
                    "threshold": 0.48,
                    "breach": 1,
                    "consecutive_breaches": 1,
                    "alert": 0,
                    "complete": 1,
                    "dq_alert": 0,
                    "dq_reason": "",
                    "model_uri": "models:/demand/Production",
                    "run_id": "run-1",
                    "created_at": "2026-08-02 01:00:00",
                },
                {
                    "series": "yellow",
                    "level": "hour",
                    "window_start": "2026-08-02 00:00:00",
                    "window_end": "2026-08-03 00:00:00",
                    "hours": 24,
                    "actual": 120.0,
                    "predicted": 90.0,
                    "baseline": 80.0,
                    "r_k": 0.9,
                    "r0": 0.4,
                    "threshold": 0.48,
                    "breach": 1,
                    "consecutive_breaches": 3,
                    "alert": 1,
                    "complete": 1,
                    "dq_alert": 0,
                    "dq_reason": "",
                    "model_uri": "models:/demand/Production",
                    "run_id": "run-2",
                    "created_at": "2026-08-03 01:00:00",
                },
            ],
        )
        connection.execute(
            text(
                "INSERT INTO forecast_watermark VALUES (:origin, :data_through, "
                ":issued_at, :status, :lag_minutes, :run_id, :lease_owner, :lease_until)"
            ),
            [
                {
                    "origin": "2026-09-01 06:00:00",
                    "data_through": "2026-09-01 03:00:00",
                    "issued_at": "2026-09-01 06:45:00",
                    "status": "issued",
                    "lag_minutes": 45,
                    "run_id": "run-2",
                    "lease_owner": None,
                    "lease_until": None,
                },
                {
                    "origin": "2026-09-01 02:00:00",
                    "data_through": "2026-08-31 23:00:00",
                    "issued_at": "2026-08-31 23:45:00",
                    "status": "issued",
                    "lag_minutes": 10,
                    "run_id": "run-1",
                    "lease_owner": None,
                    "lease_until": None,
                },
            ],
        )
    return engine


def test_load_actuals_aligns_windows_and_sums_channels(tmp_path: Path) -> None:
    """Actuals aggregate demand per target window and channel mapping.

    Args:
        tmp_path: Temporary directory fixture.
    """
    engine: Engine = _analytics_engine(tmp_path)
    frame: pd.DataFrame = dashboard.load_actuals(engine, origin=ORIGIN, schema="")
    assert list(frame.columns) == list(dashboard.ACTUAL_COLUMNS)
    values: dict[tuple[str, int], float] = {
        (str(row.series), int(row.h)): float(row.y) for row in frame.itertuples()
    }
    assert values[("yellow", 0)] == 15.0
    assert values[("green", 0)] == 3.0
    assert values[("total", 0)] == 23.0
    assert values[("yellow", 1)] == 7.0
    assert values[("total", 1)] == 11.0
    yellow: pd.DataFrame = dashboard.load_actuals(
        engine, origin=ORIGIN, series="yellow", level="hour", schema=""
    )
    assert len(yellow) == 2
    empty: pd.DataFrame = dashboard.load_actuals(
        engine, origin="2026-08-01 00:00:00", level="day", schema=""
    )
    assert empty.empty
    assert list(empty.columns) == list(dashboard.ACTUAL_COLUMNS)


def test_load_predictions_converts_sql_local_times_from_utc(tmp_path: Path) -> None:
    """SQL local columns stored as UTC instants are converted to New York time.

    Args:
        tmp_path: Temporary directory fixture.
    """
    engine: Engine = _analytics_engine(tmp_path)
    frame: pd.DataFrame = dashboard.load_predictions(engine, origin=ORIGIN, schema="")
    yellow: pd.DataFrame = (
        frame.loc[(frame["series"] == "yellow") & (frame["level"] == "hour")]
        .sort_values("h")
        .reset_index(drop=True)
    )
    assert list(yellow["target_start_local"]) == [
        pd.Timestamp("2026-08-01 00:00:00"),
        pd.Timestamp("2026-08-01 01:00:00"),
    ]
    assert list(yellow["target_end_local"]) == [
        pd.Timestamp("2026-08-01 01:00:00"),
        pd.Timestamp("2026-08-01 02:00:00"),
    ]
    assert yellow["origin_local"].iloc[0] == pd.Timestamp("2026-07-31 20:00:00")


def test_load_actuals_rejects_missing_utc_bounds(tmp_path: Path) -> None:
    """A reconciled row without UTC target bounds fails loudly.

    Args:
        tmp_path: Temporary directory fixture.
    """
    engine: Engine = _analytics_engine(tmp_path)
    with engine.begin() as connection:
        connection.execute(
            text(
                "UPDATE gold_predictions SET target_start_utc = NULL "
                "WHERE series = 'yellow' AND level = 'hour' AND h = 0"
            )
        )
    with pytest.raises(ValueError):
        dashboard.load_actuals(engine, origin=ORIGIN, series="yellow", schema="")


def test_attach_actuals_keeps_rows_without_overlap(tmp_path: Path) -> None:
    """Unobserved prediction rows remain with a NaN actual value.

    Args:
        tmp_path: Temporary directory fixture.
    """
    engine: Engine = _analytics_engine(tmp_path)
    predictions: pd.DataFrame = dashboard.load_predictions(engine, origin=ORIGIN, schema="")
    predictions = predictions.loc[
        (predictions["series"] == "yellow") & (predictions["level"] == "hour")
    ]
    actuals: pd.DataFrame = dashboard.load_actuals(engine, origin=ORIGIN, schema="")
    joined: pd.DataFrame = dashboard.attach_actuals(predictions, actuals)
    assert len(joined) == 2
    assert float(joined.loc[joined["h"] == 0, "y"].iloc[0]) == 15.0
    assert float(joined.loc[joined["h"] == 1, "y"].iloc[0]) == 7.0
    left_only: pd.DataFrame = dashboard.attach_actuals(
        predictions, actuals.assign(y=float("nan")).iloc[0:0]
    )
    assert left_only["y"].isna().all()


def test_accuracy_metrics_match_interval_definition() -> None:
    """Dashboard metrics match fabric_forecast.intervals and add MAE/WAPE."""
    frame: pd.DataFrame = pd.DataFrame(
        {
            "y": [10.0, 20.0, 12.0],
            "y_hat": [9.0, 18.0, 13.0],
            "lo_85": [7.0, 16.0, 10.0],
            "hi_85": [11.0, 20.0, 15.0],
            "lo_90": [6.0, 15.0, 9.0],
            "hi_90": [12.0, 21.0, 16.0],
        }
    )
    metrics: dict[str, float] = dashboard.accuracy_metrics(frame)
    baseline: dict[str, float] = interval_metrics(frame)
    for key in ("coverage_85", "width_85", "pinball_85", "coverage_90", "width_90", "pinball_90"):
        assert metrics[key] == pytest.approx(baseline[key])
    assert metrics["n"] == 3.0
    assert metrics["mae"] == pytest.approx((1.0 + 2.0 + 1.0) / 3.0)
    assert metrics["wape"] == pytest.approx(4.0 / 42.0)
    with pytest.raises(ValueError):
        dashboard.accuracy_metrics(frame.assign(y=[None, None, None]))


def test_accuracy_by_groups_series() -> None:
    """Accuracy groups return one row per series with all metrics."""
    frame: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow", "yellow", "green"],
            "y": [10.0, 20.0, 5.0],
            "y_hat": [9.0, 21.0, 4.0],
            "lo_85": [8.0, 19.0, 3.0],
            "hi_85": [11.0, 22.0, 6.0],
            "lo_90": [7.0, 18.0, 2.0],
            "hi_90": [12.0, 23.0, 7.0],
        }
    )
    grouped: pd.DataFrame = dashboard.accuracy_by(frame, ("series",))
    assert set(grouped["series"]) == {"yellow", "green"}
    yellow_rows: pd.DataFrame = grouped.loc[grouped["series"] == "yellow"]
    assert int(yellow_rows["n"].iloc[0]) == 2
    with pytest.raises(ValueError):
        dashboard.accuracy_by(frame, ())


def test_forecast_kpis_are_contextual_to_the_level() -> None:
    """KPI windows follow the selected level and compute band width."""
    count: int = 30
    hour_rows: pd.DataFrame = pd.DataFrame(
        {
            "h": list(range(count)),
            "y_hat": [10.0 + index for index in range(count)],
            "lo_85": [9.0 + index for index in range(count)],
            "hi_85": [11.0 + index for index in range(count)],
        }
    )
    hour_kpis: dict[str, float] = dashboard.forecast_kpis(hour_rows, "hour")
    assert hour_kpis["window"] == 24.0
    assert hour_kpis["total"] == pytest.approx(sum(10.0 + index for index in range(24)))
    assert hour_kpis["peak"] == 33.0
    assert hour_kpis["trough"] == 10.0
    assert hour_kpis["band_width_85"] == pytest.approx(
        sum(2.0 / (10.0 + index) for index in range(24)) / 24.0
    )
    assert dashboard.forecast_kpis(hour_rows, "day")["window"] == 7.0
    assert dashboard.forecast_kpis(hour_rows, "week")["window"] == 30.0
    with pytest.raises(ValueError):
        dashboard.forecast_kpis(hour_rows, "month")
    with pytest.raises(ValueError):
        dashboard.forecast_kpis(hour_rows.iloc[0:0], "hour")


def test_compare_origins_adds_delta() -> None:
    """Origin comparison outer-joins point forecasts and computes delta."""
    primary: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow", "yellow"],
            "level": ["hour", "hour"],
            "h": [0, 1],
            "y_hat": [10.0, 20.0],
        }
    )
    secondary: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow", "yellow"],
            "level": ["hour", "hour"],
            "h": [0, 2],
            "y_hat": [12.0, 30.0],
        }
    )
    compared: pd.DataFrame = dashboard.compare_origins(primary, secondary)
    assert len(compared) == 3
    row_zero: pd.Series = compared.loc[compared["h"] == 0].iloc[0]
    assert float(row_zero["delta"]) == 2.0
    assert pd.isna(compared.loc[compared["h"] == 1, "delta"].iloc[0])
    with pytest.raises(ValueError):
        dashboard.compare_origins(primary, secondary, keys=())


def test_parse_query_state_and_serialize_roundtrip() -> None:
    """Query state validates values, falls back safely and serializes."""
    origins: list[str] = ["2026-09-01 06:00:00", "2026-08-01 00:00:00"]
    params: dict[str, Any] = {
        "origin": ["2026-08-01 00:00:00"],
        "level": "DAY",
        "series": "yellow",
        "view": "accuracy",
        "origin2": "2026-09-01 06:00:00",
    }
    state: dict[str, Any] = dashboard.parse_query_state(params, origins=origins)
    assert state == {
        "origin": "2026-08-01 00:00:00",
        "level": "day",
        "series": "yellow",
        "view": "Accuracy",
        "origin2": "2026-09-01 06:00:00",
    }
    serialized: dict[str, str] = dashboard.query_params_for_state(state)
    assert serialized["origin"] == "2026-08-01 00:00:00"
    assert serialized["origin2"] == "2026-09-01 06:00:00"
    fallback: dict[str, Any] = dashboard.parse_query_state(
        {"origin": "missing", "level": "month", "series": "unknown", "view": "Nope"},
        origins=origins,
    )
    assert fallback["origin"] == origins[0]
    assert fallback["level"] == "hour"
    assert fallback["series"] == "total"
    assert fallback["view"] == "Forecast"
    assert fallback["origin2"] is None
    same_origin: dict[str, Any] = dashboard.parse_query_state(
        {"origin": origins[0], "origin2": origins[0]}, origins=origins
    )
    assert same_origin["origin2"] is None
    assert "origin2" not in dashboard.query_params_for_state({"origin": origins[0]})


def test_monitoring_and_watermark_loaders(tmp_path: Path) -> None:
    """Monitoring and watermark loaders return stable columns and summaries.

    Args:
        tmp_path: Temporary directory fixture.
    """
    engine: Engine = _analytics_engine(tmp_path)
    monitoring: pd.DataFrame = dashboard.load_monitoring(engine, schema="")
    assert list(monitoring.columns) == list(dashboard.MONITORING_COLUMNS)
    summary: dict[str, Any] = dashboard.summarize_monitoring(monitoring)
    assert summary["windows"] == 2
    assert summary["alerts"] == 1
    assert summary["dq_alerts"] == 0
    assert summary["retrain_requested"] is True
    assert str(summary["latest_window"]).startswith("2026-08-03")
    watermark: pd.DataFrame = dashboard.load_watermark(engine, schema="")
    assert list(watermark.columns) == list(dashboard.WATERMARK_COLUMNS)
    assert watermark["origin"].iloc[0] == "2026-09-01 06:00:00"
    assert int(watermark["lag_minutes"].iloc[0]) == 45


def test_series_options_use_canonical_order() -> None:
    """Series options follow the product order and include unknown extras."""
    frame: pd.DataFrame = pd.DataFrame({"series": ["fhvhv", "yellow", "total", "extra"]})
    assert dashboard.series_options(frame) == ["total", "yellow", "fhvhv", "extra"]
    assert dashboard.series_options(pd.DataFrame(columns=["series"])) == list(
        dashboard.SERIES_ORDER
    )


def test_load_actuals_rejects_an_interior_hour_gap(tmp_path: Path) -> None:
    """A window with a missing interior hour is not treated as fully covered.

    Args:
        tmp_path: Temporary directory fixture.
    """
    engine: Engine = create_engine(f"sqlite:///{tmp_path / 'interior_gap.db'}")
    with engine.begin() as connection:
        connection.execute(text(PREDICTIONS_DDL))
        connection.execute(text(DEMAND_DDL))
        _insert_prediction(
            connection,
            series="yellow",
            level="hour",
            h=0,
            start="2026-08-01 00:00:00",
            end="2026-08-01 03:00:00",
            start_utc="2026-08-01 04:00:00",
            end_utc="2026-08-01 07:00:00",
        )
        connection.execute(
            text("INSERT INTO gold_demand_hourly VALUES (:service, :pickup_hour, :trips)"),
            [
                {"service": "yellow", "pickup_hour": "2026-08-01 00:00:00", "trips": 1},
                {"service": "yellow", "pickup_hour": "2026-08-01 02:00:00", "trips": 3},
            ],
        )
    gap: pd.DataFrame = dashboard.load_actuals(engine, origin=ORIGIN, schema="")
    assert gap.empty
    with engine.begin() as connection:
        connection.execute(
            text("INSERT INTO gold_demand_hourly VALUES (:service, :pickup_hour, :trips)"),
            [{"service": "yellow", "pickup_hour": "2026-08-01 01:00:00", "trips": 2}],
        )
    complete: pd.DataFrame = dashboard.load_actuals(engine, origin=ORIGIN, schema="")
    assert len(complete) == 1
    assert float(complete["y"].iloc[0]) == 6.0


def test_load_actuals_excludes_hours_missing_an_expected_channel(tmp_path: Path) -> None:
    """A total hour missing one expected channel is excluded from total actuals.

    Args:
        tmp_path: Temporary directory fixture.
    """
    engine: Engine = create_engine(f"sqlite:///{tmp_path / 'missing_channel.db'}")
    with engine.begin() as connection:
        connection.execute(text(PREDICTIONS_DDL))
        connection.execute(text(DEMAND_DDL))
        for series in ("total", "yellow"):
            _insert_prediction(
                connection,
                series=series,
                level="hour",
                h=0,
                start="2026-08-01 00:00:00",
                end="2026-08-01 01:00:00",
                start_utc="2026-08-01 04:00:00",
                end_utc="2026-08-01 05:00:00",
            )
            _insert_prediction(
                connection,
                series=series,
                level="hour",
                h=1,
                start="2026-08-01 01:00:00",
                end="2026-08-01 02:00:00",
                start_utc="2026-08-01 05:00:00",
                end_utc="2026-08-01 06:00:00",
            )
        connection.execute(
            text("INSERT INTO gold_demand_hourly VALUES (:service, :pickup_hour, :trips)"),
            [
                {"service": "yellow", "pickup_hour": "2026-08-01 00:00:00", "trips": 10},
                {"service": "green", "pickup_hour": "2026-08-01 00:00:00", "trips": 5},
                {"service": "fhv", "pickup_hour": "2026-08-01 00:00:00", "trips": 3},
                {"service": "fhvhv", "pickup_hour": "2026-08-01 00:00:00", "trips": 2},
                {"service": "yellow", "pickup_hour": "2026-08-01 01:00:00", "trips": 7},
                {"service": "green", "pickup_hour": "2026-08-01 01:00:00", "trips": 4},
                {"service": "fhv", "pickup_hour": "2026-08-01 01:00:00", "trips": 3},
            ],
        )
    actuals: pd.DataFrame = dashboard.load_actuals(engine, origin=ORIGIN, schema="")
    values: dict[tuple[str, int], float] = {
        (str(row.series), int(row.h)): float(row.y) for row in actuals.itertuples()
    }
    assert values[("total", 0)] == 20.0
    assert ("total", 1) not in values
    assert values[("yellow", 0)] == 10.0
    assert values[("yellow", 1)] == 7.0


def test_load_watermark_tolerates_legacy_columns(tmp_path: Path) -> None:
    """Legacy watermark tables without wall-clock columns load with nulls.

    Args:
        tmp_path: Temporary directory fixture.
    """
    engine: Engine = _analytics_engine(tmp_path)
    watermark: pd.DataFrame = dashboard.load_watermark(engine, schema="")
    assert list(watermark.columns) == list(dashboard.WATERMARK_COLUMNS)
    assert watermark["clock_source"].isna().all()
    assert watermark["issued_wall_at"].isna().all()


def test_watermark_freshness_handles_fresh_stale_replay_and_legacy() -> None:
    """Freshness uses wall-clock issuance and labels the clock source."""
    now: pd.Timestamp = pd.Timestamp("2026-12-17 12:00:00", tz="UTC")
    fresh: Any = dashboard.watermark_freshness(
        {
            "clock_source": "wall",
            "issued_at": "2026-12-17 11:55:00",
            "issued_wall_at": "2026-12-17 11:55:00",
        },
        now=now,
    )
    assert fresh["available"] is True
    assert fresh["state"] == "fresh"
    assert fresh["stale"] is False
    assert fresh["age_minutes"] == pytest.approx(5.0)
    assert fresh["clock_source"] == "wall"
    stale: Any = dashboard.watermark_freshness(
        {
            "clock_source": "replay",
            "issued_at": "2026-08-01 03:00:00",
            "issued_wall_at": "2026-12-17 08:00:00",
        },
        now=now,
    )
    assert stale["available"] is True
    assert stale["state"] == "stale"
    assert stale["stale"] is True
    assert stale["age_minutes"] == pytest.approx(240.0)
    assert stale["clock_source"] == "replay"
    legacy: Any = dashboard.watermark_freshness({"issued_at": "2026-12-17 11:50:00"}, now=now)
    assert legacy["available"] is True
    assert legacy["state"] == "fresh"
    assert legacy["legacy"] is True
    assert legacy["stale"] is False


def test_watermark_freshness_marks_missing_watermark_unavailable_not_stale() -> None:
    """A missing or empty watermark is unavailable rather than stale."""
    now: pd.Timestamp = pd.Timestamp("2026-12-17 12:00:00", tz="UTC")
    missing: Any = dashboard.watermark_freshness(None, now=now)
    assert missing["available"] is False
    assert missing["state"] == "unavailable"
    assert missing["clock_source"] == "unknown"
    assert missing["stale"] is False
    empty: Any = dashboard.watermark_freshness({}, now=now)
    assert empty["available"] is False
    assert empty["state"] == "unavailable"
    assert empty["stale"] is False


def test_dashboard_local_conversion_handles_dst_boundaries() -> None:
    """UTC instants convert to naive New York wall time across DST changes."""
    converted: pd.Series = dashboard._to_new_york_naive(
        pd.Series(
            [
                "2026-03-08 06:30:00",
                "2026-03-08 07:30:00",
                "2026-11-01 05:30:00",
                "2026-11-01 06:30:00",
            ]
        )
    )
    assert [str(value) for value in converted] == [
        "2026-03-08 01:30:00",
        "2026-03-08 03:30:00",
        "2026-11-01 01:30:00",
        "2026-11-01 01:30:00",
    ]


def test_summarize_monitoring_uses_latest_state_not_history() -> None:
    """An old breach does not keep retrain_requested true when the latest window is clean."""
    frame: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow", "yellow", "green"],
            "window_start": ["2026-08-01", "2026-08-02", "2026-08-02"],
            "window_end": ["2026-08-02", "2026-08-03", "2026-08-03"],
            "alert": [True, False, False],
            "dq_alert": [False, False, True],
        }
    )
    summary: dict[str, Any] = dashboard.summarize_monitoring(frame)
    assert summary["alerts"] == 0
    assert summary["retrain_requested"] is False
    assert summary["dq_alerts"] == 1


def test_load_monitoring_scopes_to_the_lookback_window(tmp_path: Path) -> None:
    """An old alert outside the 35-day lookback is excluded.

    Args:
        tmp_path: Temporary directory fixture.
    """
    engine: Engine = _analytics_engine(tmp_path)
    with engine.begin() as connection:
        connection.execute(
            text(
                "INSERT INTO gold_monitoring VALUES ("
                ":series, :level, :window_start, :window_end, :hours, :actual, :predicted, "
                ":baseline, :r_k, :r0, :threshold, :breach, :consecutive_breaches, :alert, "
                ":complete, :dq_alert, :dq_reason, :model_uri, :run_id, :created_at)"
            ),
            [
                {
                    "series": "green",
                    "level": "hour",
                    "window_start": "2026-01-01 00:00:00",
                    "window_end": "2026-01-02 00:00:00",
                    "hours": 24,
                    "actual": 100.0,
                    "predicted": 90.0,
                    "baseline": 80.0,
                    "r_k": 0.5,
                    "r0": 0.4,
                    "threshold": 0.48,
                    "breach": 1,
                    "consecutive_breaches": 3,
                    "alert": 1,
                    "complete": 1,
                    "dq_alert": 0,
                    "dq_reason": "",
                    "model_uri": "models:/demand/Production",
                    "run_id": "run-old",
                    "created_at": "2026-01-02 01:00:00",
                }
            ],
        )
    monitoring: pd.DataFrame = dashboard.load_monitoring(engine, schema="")
    assert monitoring["window_start"].min().startswith("2026-08-01")
    latest: pd.DataFrame = dashboard.latest_monitoring(monitoring)
    assert set(latest["series"]) == {"yellow"}
    assert bool(latest["alert"].iloc[0]) is True


def test_load_watermark_fetches_only_the_latest_row_in_sql(tmp_path: Path) -> None:
    """The watermark loader returns one bounded row instead of all history.

    Args:
        tmp_path: Temporary directory fixture.
    """
    engine: Engine = _analytics_engine(tmp_path)
    statements: list[str] = _capture_sql(engine)
    watermark: pd.DataFrame = dashboard.load_watermark(engine, schema="")
    assert len(watermark) == 1
    assert watermark["origin"].iloc[0] == "2026-09-01 06:00:00"
    assert "LIMIT" in statements[-1].upper()


def test_load_actuals_pushes_series_level_and_service_filters_into_sql(tmp_path: Path) -> None:
    """Actuals windows and rows are filtered in SQL before collection.

    Args:
        tmp_path: Temporary directory fixture.
    """
    engine: Engine = _analytics_engine(tmp_path)
    statements: list[str] = _capture_sql(engine)
    frame: pd.DataFrame = dashboard.load_actuals(
        engine, origin=ORIGIN, series="yellow", level="hour", schema=""
    )
    assert len(frame) == 2
    assert set(frame["series"]) == {"yellow"}
    windows_sql: str = statements[-2]
    actuals_sql: str = statements[-1]
    assert re.search(r"\bseries\s*=", windows_sql, re.IGNORECASE)
    assert re.search(r"\blevel\s*=", windows_sql, re.IGNORECASE)
    assert re.search(r"\bservice\s*=", actuals_sql, re.IGNORECASE)


def test_load_monitoring_recent_pushes_the_row_limit_into_sql(tmp_path: Path) -> None:
    """The monitoring table display query is capped in SQL, newest first.

    Args:
        tmp_path: Temporary directory fixture.
    """
    engine: Engine = _analytics_engine(tmp_path)
    statements: list[str] = _capture_sql(engine)
    recent: pd.DataFrame = dashboard.load_monitoring_recent(engine, limit=1, schema="")
    assert len(recent) == 1
    assert str(recent["window_end"].iloc[0]).startswith("2026-08-03")
    assert "LIMIT" in statements[-1].upper()
