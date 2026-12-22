"""Behavioral tests for the analytics notebook runners and shared adapters."""

from __future__ import annotations

import json
import re
import subprocess
import sys
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pandas as pd
import pytest

from fabric_forecast.analytics_checks import (
    build_smoke,
    check,
    per_service_counts,
    run_analytics_smoke,
    run_validate_analytics,
    write_result,
)
from fabric_forecast.monitoring import PromotionDecision
from fabric_forecast.orchestration import (
    BaselineResult,
    ChampionFit,
    HoldoutResult,
    IntervalArtifactsResult,
    IntervalCalibration,
    PromotionOutcome,
    RegistrationResult,
    SelectionResult,
    run_monitor_forecast,
    run_train_forecast,
)
from fabric_forecast.serving_store import (
    claim_watermark,
    ensure_watermark_columns,
    read_replay_clock,
    read_watermark,
    run_serve_forecast,
    write_predictions,
    write_watermark,
)
from fabric_forecast.watermark import Watermark

ROOT: Path = Path(__file__).resolve().parents[1]
ANALYTICS_SMOKE: Path = (
    ROOT / "fabric" / "analytics" / "ml" / "Analytics_Smoke.Notebook" / "notebook-content.py"
)
VALIDATE_ANALYTICS: Path = (
    ROOT / "fabric" / "analytics" / "ops" / "Validate_Analytics.Notebook" / "notebook-content.py"
)
DEFINITION_PATTERN: re.Pattern[str] = re.compile(r"(?m)^\s*(?:async\s+)?(?:def|class)\s+\w+")


@dataclass(frozen=True)
class FakeExpr:
    """Recorded SQL function expression for offline Spark adapter tests."""

    kind: str
    args: tuple[Any, ...] = ()

    def cast(self, kind: str) -> FakeExpr:
        """Record a cast on this expression.

        Args:
            kind: Target Spark type name.

        Returns:
            A cast expression wrapping this expression.
        """
        return FakeExpr("cast", (self, kind))

    def alias(self, name: str) -> FakeExpr:
        """Record an output alias on this expression.

        Args:
            name: Output column name.

        Returns:
            An aliased expression.
        """
        return FakeExpr("alias", (self, name))


class FakeFunctions:
    """Fake ``pyspark.sql.functions`` builder used by offline tests."""

    def count(self, expression: Any) -> FakeExpr:
        """Build a count expression.

        Args:
            expression: Expression or column to count.

        Returns:
            The recorded expression.
        """
        return FakeExpr("count", (expression,))

    def lit(self, value: Any) -> FakeExpr:
        """Build a literal expression.

        Args:
            value: Literal value.

        Returns:
            The recorded expression.
        """
        return FakeExpr("lit", (value,))

    def min(self, column: str) -> FakeExpr:
        """Build a minimum aggregate expression.

        Args:
            column: Column name.

        Returns:
            The recorded expression.
        """
        return FakeExpr("min", (column,))

    def max(self, column: str) -> FakeExpr:
        """Build a maximum aggregate expression.

        Args:
            column: Column name.

        Returns:
            The recorded expression.
        """
        return FakeExpr("max", (column,))


def _eval_expr(expression: FakeExpr, group: pd.DataFrame) -> tuple[str, Any]:
    """Evaluate the small SQL expression subset used by the analytics checks.

    Args:
        expression: Recorded SQL expression.
        group: Rows belonging to one group.

    Returns:
        The output column name and computed value.
    """
    inner: Any = expression.args[0] if expression.args else None
    if expression.kind == "alias":
        nested: tuple[str, Any] = _eval_expr(inner, group)
        return str(expression.args[1]), nested[1]
    if expression.kind == "cast":
        return _eval_expr(inner, group)
    if expression.kind == "count":
        if isinstance(inner, FakeExpr) and inner.kind == "lit":
            return "count", len(group)
        count_column: str = str(inner)
        return "count", int(group[count_column].count())
    if expression.kind == "min":
        min_column: str = str(inner)
        return "min", group[min_column].min()
    if expression.kind == "max":
        max_column: str = str(inner)
        return "max", group[max_column].max()
    raise AssertionError(f"unsupported SQL expression: {expression.kind}")


class FakeGrouped:
    """Pandas-backed fake of Spark ``DataFrame.groupBy``."""

    def __init__(self, frame: FakeFrame, column: str) -> None:
        """Store the grouped frame and key column.

        Args:
            frame: Source fake frame.
            column: Grouping column.
        """
        self._frame = frame
        self._column = column

    def agg(self, *expressions: FakeExpr) -> FakeFrame:
        """Aggregate one group per key with the recorded expressions.

        Args:
            *expressions: Recorded SQL aggregate expressions.

        Returns:
            A fake frame with one row per group key.
        """
        records: list[dict[str, Any]] = []
        for key, group in self._frame._data.groupby(self._column, sort=True):
            row: dict[str, Any] = {self._column: key}
            for expression in expressions:
                name: str
                value: Any
                name, value = _eval_expr(expression, group)
                row[name] = value
            records.append(row)
        result: pd.DataFrame = pd.DataFrame(records)
        return FakeFrame(result, self._frame._spark)


class FakeWriter:
    """Fake Spark DataFrame writer recording its configuration."""

    def __init__(self, frame: pd.DataFrame, spark: FakeSpark, record: dict[str, Any]) -> None:
        """Initialize the writer.

        Args:
            frame: Rows being written.
            spark: Owning fake Spark session.
            record: Mutable write record shared along the writer chain.
        """
        self._frame = frame
        self._spark = spark
        self._record = record

    def format(self, value: str) -> FakeWriter:
        """Record the target format.

        Args:
            value: Format name.

        Returns:
            This writer.
        """
        self._record["format"] = value
        return self

    def mode(self, value: str) -> FakeWriter:
        """Record the write mode.

        Args:
            value: Write mode.

        Returns:
            This writer.
        """
        self._record["mode"] = value
        return self

    def option(self, key: str, value: str) -> FakeWriter:
        """Record one write option.

        Args:
            key: Option name.
            value: Option value.

        Returns:
            This writer.
        """
        options: dict[str, str] = self._record["options"]
        options[key] = value
        return self

    def partitionBy(self, *columns: str) -> FakeWriter:
        """Record the partition columns.

        Args:
            *columns: Partition column names.

        Returns:
            This writer.
        """
        self._record["partition_by"] = tuple(columns)
        return self

    def saveAsTable(self, name: str) -> None:
        """Record the target table and mark it present with the written rows.

        Args:
            name: Target table name.
        """
        self._record["table"] = name
        self._spark.writes.append(self._record)
        self._spark.tables[name] = self._frame.copy()
        self._spark.existing.add(name)


class FakeWriteFrame:
    """Fake DataFrame built by ``createDataFrame`` with writer and temp views."""

    def __init__(self, frame: pd.DataFrame, spark: FakeSpark, schema: Any = None) -> None:
        """Initialize the created frame.

        Args:
            frame: Backing rows.
            spark: Owning fake Spark session.
            schema: Optional schema recorded with writes.
        """
        self._frame = frame
        self._spark = spark
        self.write: FakeWriter = FakeWriter(
            frame,
            spark,
            {
                "rows": frame.copy(),
                "schema": schema,
                "format": None,
                "mode": None,
                "options": {},
                "partition_by": (),
                "table": None,
            },
        )

    def createOrReplaceTempView(self, name: str) -> None:
        """Record a temporary view for the frame.

        Args:
            name: View name.
        """
        self._spark.temp_views.append((name, self._frame))


class FakeRow:
    """Row supporting both Spark's ``asDict`` and subscript access."""

    def __init__(self, values: Mapping[str, Any]) -> None:
        """Store the row values.

        Args:
            values: Row values by column name.
        """
        self._values = dict(values)

    def asDict(self) -> dict[str, Any]:
        """Return the row as a dictionary.

        Returns:
            A copy of the row mapping.
        """
        return dict(self._values)

    def __getitem__(self, key: str) -> Any:
        """Return one column value.

        Args:
            key: Column name.

        Returns:
            The column value.
        """
        return self._values[key]


class FakeSQLResult:
    """Fake Spark SQL result returning preconfigured rows."""

    def __init__(self, rows: Sequence[Mapping[str, Any]]) -> None:
        """Store the preconfigured rows.

        Args:
            rows: Row mappings returned by ``collect``.
        """
        self._rows = [FakeRow(row) for row in rows]

    def collect(self) -> list[FakeRow]:
        """Return the configured rows.

        Returns:
            The configured fake rows.
        """
        return list(self._rows)


class FakeFrame:
    """Pandas-backed fake Spark DataFrame for offline adapter tests."""

    def __init__(self, data: pd.DataFrame, spark: FakeSpark) -> None:
        """Store the backing rows and owning session.

        Args:
            data: Backing rows.
            spark: Owning fake Spark session.
        """
        self._data = data.copy()
        self._spark = spark

    @property
    def columns(self) -> list[str]:
        """Return the column names.

        Returns:
            Column names in order.
        """
        return [str(column) for column in self._data.columns]

    def select(self, *columns: str) -> FakeFrame:
        """Project the requested columns.

        Args:
            *columns: Column names to keep.

        Returns:
            A fake frame with the selected columns.
        """
        return FakeFrame(self._data.loc[:, list(columns)].copy(), self._spark)

    def limit(self, count: int) -> FakeFrame:
        """Return the first ``count`` rows.

        Args:
            count: Row limit.

        Returns:
            A fake frame with the limited rows.
        """
        return FakeFrame(self._data.head(count).copy(), self._spark)

    def toPandas(self) -> pd.DataFrame:
        """Return a copy of the backing rows.

        Returns:
            The collected rows.
        """
        return self._data.copy()

    def count(self) -> int:
        """Return the row count.

        Returns:
            Number of rows.
        """
        return len(self._data)

    def groupBy(self, column: str) -> FakeGrouped:
        """Group rows by one column.

        Args:
            column: Grouping column.

        Returns:
            A grouped fake frame.
        """
        return FakeGrouped(self, column)

    def join(self, other: FakeFrame, on: Sequence[str] | str, how: str = "inner") -> FakeFrame:
        """Join two fake frames.

        Args:
            other: Right-hand fake frame.
            on: Join key or keys.
            how: Join type.

        Returns:
            A fake frame with the joined rows.
        """
        merged: pd.DataFrame = self._data.merge(other._data, on=on, how=how)
        return FakeFrame(merged, self._spark)

    def orderBy(self, column: str) -> FakeFrame:
        """Sort rows by one column.

        Args:
            column: Sort column.

        Returns:
            A sorted fake frame.
        """
        ordered: pd.DataFrame = self._data.sort_values(column, kind="mergesort")
        return FakeFrame(ordered.reset_index(drop=True), self._spark)

    def collect(self) -> list[FakeRow]:
        """Collect rows as fake Spark rows.

        Returns:
            One fake row per data row.
        """
        records: list[dict[str, Any]] = self._data.to_dict(orient="records")
        return [FakeRow(record) for record in records]

    @property
    def write(self) -> FakeWriter:
        """Return a writer for this frame.

        Returns:
            A fake writer recording the write chain.
        """
        record: dict[str, Any] = {
            "rows": self._data.copy(),
            "schema": None,
            "format": None,
            "mode": None,
            "options": {},
            "partition_by": (),
            "table": None,
        }
        return FakeWriter(self._data.copy(), self._spark, record)


class FakeConf:
    """Fake Spark configuration registry."""

    def __init__(self) -> None:
        """Initialize an empty configuration mapping."""
        self.values: dict[str, str] = {}

    def set(self, key: str, value: str) -> None:
        """Record one configuration assignment.

        Args:
            key: Configuration key.
            value: Configuration value.
        """
        self.values[key] = value


class FakeCatalog:
    """Fake Spark catalog reporting registered tables."""

    def __init__(self, spark: FakeSpark) -> None:
        """Bind the catalog to its fake session.

        Args:
            spark: Owning fake Spark session.
        """
        self._spark = spark

    def tableExists(self, table: str) -> bool:
        """Return whether a table exists.

        Args:
            table: Table name.

        Returns:
            ``True`` when the table is registered as existing.
        """
        return table in self._spark.existing


class FakeReader:
    """Fake Spark table reader backed by a table mapping."""

    def __init__(self, spark: FakeSpark) -> None:
        """Bind the reader to its fake session.

        Args:
            spark: Owning fake Spark session.
        """
        self._spark = spark
        self.calls: list[tuple[str, Any]] = []

    def table(self, name: str) -> FakeFrame:
        """Return a fake DataFrame for one registered table.

        Args:
            name: Table name.

        Returns:
            The fake frame.

        Raises:
            KeyError: If the table is not registered.
        """
        self.calls.append(("table", name))
        if name not in self._spark.tables:
            raise KeyError(name)
        return FakeFrame(self._spark.tables[name], self._spark)


class FakeSpark:
    """Fake Spark session exposing reads, writes, SQL and catalog state."""

    def __init__(
        self,
        tables: Mapping[str, pd.DataFrame] | None = None,
        existing: Sequence[str] | None = None,
        sql_responses: Sequence[Sequence[Mapping[str, Any]]] = (),
    ) -> None:
        """Initialize the fake session.

        Args:
            tables: Table name to rows mapping.
            existing: Explicit existing-table names; defaults to ``tables``.
            sql_responses: Sequential row mappings returned by SQL calls.
        """
        self.tables: dict[str, pd.DataFrame] = {
            str(name): frame.copy() for name, frame in (tables or {}).items()
        }
        self.existing: set[str] = (
            set(self.tables) if existing is None else {str(name) for name in existing}
        )
        self.read: FakeReader = FakeReader(self)
        self.catalog: FakeCatalog = FakeCatalog(self)
        self.conf: FakeConf = FakeConf()
        self.queries: list[str] = []
        self.writes: list[dict[str, Any]] = []
        self.temp_views: list[tuple[str, pd.DataFrame]] = []
        self.created: list[FakeWriteFrame] = []
        self.sql_responses: list[list[Mapping[str, Any]]] = [list(rows) for rows in sql_responses]

    def sql(self, query: str) -> FakeSQLResult:
        """Record SQL and return the next configured response.

        Args:
            query: SQL text.

        Returns:
            A fake SQL result.
        """
        self.queries.append(query)
        rows: list[Mapping[str, Any]] = self.sql_responses.pop(0) if self.sql_responses else []
        return FakeSQLResult(rows)

    def createDataFrame(self, data: Any, schema: Any = None) -> FakeWriteFrame:
        """Build a fake writable DataFrame.

        Args:
            data: A pandas frame or row sequence.
            schema: Optional schema.

        Returns:
            The fake writable frame.
        """
        frame: pd.DataFrame = (
            data.copy() if isinstance(data, pd.DataFrame) else pd.DataFrame(list(data))
        )
        created: FakeWriteFrame = FakeWriteFrame(frame, self, schema)
        self.created.append(created)
        return created

    def table(self, name: str) -> FakeFrame:
        """Return a fake DataFrame for a registered table.

        Args:
            name: Table name.

        Returns:
            The fake frame.

        Raises:
            KeyError: If the table is not registered.
        """
        if name not in self.tables:
            raise KeyError(name)
        return FakeFrame(self.tables[name], self)


class RecordingModel:
    """Fake loaded serving model recording series updates."""

    def __init__(self, last_dates: Sequence[Any]) -> None:
        """Store the model timestamp metadata.

        Args:
            last_dates: Last trained timestamps exposed by ``model.ts``.
        """
        self.ts = SimpleNamespace(last_dates=list(last_dates))
        self.updates: list[tuple[int, bool]] = []

    def update(self, frame: pd.DataFrame, *, validate_new_data: bool = False) -> None:
        """Record one update call.

        Args:
            frame: New observation rows.
            validate_new_data: Whether validation was requested.
        """
        self.updates.append((len(frame), validate_new_data))


class RecordingFlavor:
    """Fake MLforecast flavor loading a configured model or failing."""

    def __init__(self, model: Any, error: Exception | None = None) -> None:
        """Store the loaded model and optional failure.

        Args:
            model: Model returned by ``load_model``.
            error: Optional exception raised by ``load_model``.
        """
        self.model = model
        self.error = error
        self.loaded_uris: list[str] = []

    def load_model(self, *, model_uri: str) -> Any:
        """Record the URI and return the model or raise the configured error.

        Args:
            model_uri: Model URI requested by serving.

        Returns:
            The configured model.

        Raises:
            Exception: The configured load failure.
        """
        self.loaded_uris.append(model_uri)
        if self.error is not None:
            raise self.error
        return self.model


def gold_hourly_frame(
    periods: int = 24,
    start: str = "2026-07-01",
    services: Sequence[str] = ("yellow",),
) -> pd.DataFrame:
    """Build naive New York local hourly gold demand rows.

    Args:
        periods: Number of hourly rows per service.
        start: Local start timestamp.
        services: Service identifiers.

    Returns:
        Frame with ``service``, ``pickup_hour`` and ``trips``.
    """
    times: pd.DatetimeIndex = pd.date_range(start, periods=periods, freq="h")
    rows: list[dict[str, Any]] = []
    for index, service in enumerate(services):
        for step, timestamp in enumerate(times):
            rows.append(
                {
                    "service": service,
                    "pickup_hour": timestamp,
                    "trips": float(10 + index + step),
                }
            )
    return pd.DataFrame(rows)


def serve_kwargs(spark: FakeSpark, result_dir: Path, flavor: Any) -> dict[str, Any]:
    """Build shared serving-run arguments for offline tests.

    Args:
        spark: Fake Spark session.
        result_dir: Result directory for the summary file.
        flavor: Fake model flavor adapter.

    Returns:
        Keyword arguments for ``run_serve_forecast``.
    """
    return {
        "spark": spark,
        "flavor": flavor,
        "force_reissue": False,
        "config_path": str(ROOT / "conf" / "forecast.json"),
        "result_dir": str(result_dir),
        "hourly_table": "ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly",
        "train_summary_path": str(result_dir / "train_summary.json"),
        "replay_clock_table": "ws_dataplatform_dev.lh_gold.dbo.gold_replay_clock",
        "watermark_table": "forecast_watermark",
        "calibration_table": "forecast_calibration",
        "interval_residuals_table": "forecast_interval_residuals",
        "predictions_table": "gold_predictions",
        "default_model_uri": "models:/demand/Production",
        "default_reconciliation": "bottom_up",
        "num_samples": 10,
        "lease_minutes": 120,
        "lag_alert_minutes": 90,
        "wall_now": datetime(2026, 7, 2, 2, 5, tzinfo=UTC),
        "run_id": "fixed-run",
    }


def monitor_kwargs(spark: FakeSpark, result_dir: Path) -> dict[str, Any]:
    """Build shared monitoring-run arguments for offline tests.

    Args:
        spark: Fake Spark session.
        result_dir: Result directory for the summary file.

    Returns:
        Keyword arguments for ``run_monitor_forecast``.
    """
    stamp: datetime = datetime(2026, 9, 1, 12, tzinfo=UTC)
    return {
        "spark": spark,
        "monitoring_schema": object(),
        "lookback_days": 35,
        "delta": 0.2,
        "consecutive": 3,
        "hourly_table": "ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly",
        "predictions_table": "gold_predictions",
        "monitoring_table": "gold_monitoring",
        "baseline_table": "forecast_monitoring_baseline",
        "train_summary_path": str(result_dir / "train_summary.json"),
        "result_dir": str(result_dir),
        "now": stamp,
        "run_id": "run-1",
        "finished_at": stamp,
    }


def smoke_kwargs(spark: FakeSpark, result_dir: Path, functions: Any) -> dict[str, Any]:
    """Build analytics smoke-run arguments for offline tests.

    Args:
        spark: Fake Spark session.
        result_dir: Result directory for the summary file.
        functions: Fake SQL functions builder.

    Returns:
        Keyword arguments for ``run_analytics_smoke``.
    """
    return {
        "spark": spark,
        "source_workspace": "ws_dataplatform_dev",
        "gold_lakehouse": "lh_gold",
        "features_table": "ws.lh_gold.dbo.gold_features",
        "hourly_table": "ws.lh_gold.dbo.gold_demand_hourly",
        "smoke_table": "analytics_smoke",
        "result_dir": str(result_dir),
        "required_columns": ("origin", "service", "h", "target_hour", "lag7_baseline"),
        "functions": functions,
        "now": datetime(2026, 9, 1, 12, tzinfo=UTC),
    }


def validate_kwargs(spark: FakeSpark, result_dir: Path, functions: Any) -> dict[str, Any]:
    """Build analytics validation-run arguments for offline tests.

    Args:
        spark: Fake Spark session.
        result_dir: Result directory for the validation file.
        functions: Fake SQL functions builder.

    Returns:
        Keyword arguments for ``run_validate_analytics``.
    """
    return {
        "spark": spark,
        "features_table": "ws.lh_gold.dbo.gold_features",
        "hourly_table": "ws.lh_gold.dbo.gold_demand_hourly",
        "smoke_table": "analytics_smoke",
        "result_dir": str(result_dir),
        "functions": functions,
        "now": datetime(2026, 9, 1, 12, tzinfo=UTC),
    }


def test_ensure_watermark_columns_adds_missing_columns_idempotently() -> None:
    """Missing wall-clock columns are added once; complete tables are untouched."""
    spark: FakeSpark = FakeSpark(
        {"forecast_watermark": pd.DataFrame({"origin": ["o"], "clock_source": ["wall"]})}
    )
    ensure_watermark_columns(spark, table="forecast_watermark")
    assert spark.queries == [
        "ALTER TABLE forecast_watermark ADD COLUMNS (issued_wall_at TIMESTAMP)"
    ]
    complete: FakeSpark = FakeSpark(
        {
            "forecast_watermark": pd.DataFrame(
                {"origin": ["o"], "clock_source": ["wall"], "issued_wall_at": [None]}
            )
        }
    )
    ensure_watermark_columns(complete, table="forecast_watermark")
    assert complete.queries == []
    absent: FakeSpark = FakeSpark({}, existing=[])
    ensure_watermark_columns(absent, table="forecast_watermark")
    assert absent.queries == []


def test_claim_watermark_creates_missing_table() -> None:
    """A missing watermark table is created with the running claim row."""
    spark: FakeSpark = FakeSpark({}, existing=[])
    origin: datetime = datetime(2026, 8, 1, 12, tzinfo=UTC)
    issued_at: datetime = datetime(2026, 8, 1, 12, 5, tzinfo=UTC)
    watermark: Watermark = Watermark(
        origin=origin,
        data_through=datetime(2026, 8, 1, 9, tzinfo=UTC),
        issued_at=issued_at,
        status="running",
        lag_minutes=0,
        run_id="run-1",
        lease_owner="run-1",
        lease_until=datetime(2026, 8, 1, 14, 5, tzinfo=UTC),
        clock_source="wall",
        issued_wall_at=issued_at,
    )
    assert claim_watermark(spark, watermark, table="forecast_watermark") is True
    assert "forecast_watermark" in spark.existing
    assert list(spark.tables["forecast_watermark"]["run_id"]) == ["run-1"]
    assert spark.writes[0]["table"] == "forecast_watermark"
    assert spark.writes[0]["format"] == "delta"


def test_claim_watermark_merges_existing_row_and_verifies_owner() -> None:
    """An existing table uses the guarded MERGE and verifies the winning run."""
    frame: pd.DataFrame = pd.DataFrame(
        {"origin": ["o"], "clock_source": ["wall"], "issued_wall_at": [None]}
    )
    issued_at: datetime = datetime(2026, 8, 1, 12, 5, tzinfo=UTC)
    watermark: Watermark = Watermark(
        origin=datetime(2026, 8, 1, 12, tzinfo=UTC),
        data_through=datetime(2026, 8, 1, 9, tzinfo=UTC),
        issued_at=issued_at,
        status="running",
        lag_minutes=0,
        run_id="run-1",
        lease_owner="run-1",
        lease_until=datetime(2026, 8, 1, 14, 5, tzinfo=UTC),
        clock_source="wall",
        issued_wall_at=issued_at,
    )
    spark: FakeSpark = FakeSpark(
        {"forecast_watermark": frame},
        sql_responses=[[], [{"status": "running", "run_id": "run-1"}]],
    )
    assert claim_watermark(spark, watermark, table="forecast_watermark") is True
    query: str = spark.queries[0]
    assert query.startswith(
        "MERGE INTO forecast_watermark AS target USING _forecast_watermark_claim_"
    )
    assert "target.status <> 'issued'" in query
    assert "target.lease_owner = source.run_id" in query
    assert "target.lease_until <= TIMESTAMP '2026-08-01 12:05:00'" in query
    lost: FakeSpark = FakeSpark(
        {"forecast_watermark": frame},
        sql_responses=[[], [{"status": "running", "run_id": "other"}]],
    )
    assert claim_watermark(lost, watermark, table="forecast_watermark") is False
    forced: FakeSpark = FakeSpark(
        {"forecast_watermark": frame},
        sql_responses=[[], [{"status": "running", "run_id": "run-1"}]],
    )
    assert claim_watermark(forced, watermark, table="forecast_watermark", force=True) is True
    assert "WHEN MATCHED AND (true) THEN UPDATE SET *" in forced.queries[0]


def test_write_watermark_requires_owner_when_finalizing() -> None:
    """Finalizing checks ownership and raises when a newer run took the row."""
    frame: pd.DataFrame = pd.DataFrame(
        {"origin": ["o"], "clock_source": ["wall"], "issued_wall_at": [None]}
    )
    issued_at: datetime = datetime(2026, 8, 1, 12, 5, tzinfo=UTC)
    issued: Watermark = Watermark(
        origin=datetime(2026, 8, 1, 12, tzinfo=UTC),
        data_through=datetime(2026, 8, 1, 9, tzinfo=UTC),
        issued_at=issued_at,
        status="issued",
        lag_minutes=0,
        run_id="run-1",
        lease_owner="run-1",
        lease_until=datetime(2026, 8, 1, 14, 5, tzinfo=UTC),
        clock_source="wall",
        issued_wall_at=issued_at,
    )
    spark: FakeSpark = FakeSpark(
        {"forecast_watermark": frame},
        sql_responses=[[], [{"status": "running", "run_id": "other"}]],
    )
    with pytest.raises(RuntimeError, match="watermark ownership lost for run run-1"):
        write_watermark(spark, issued, table="forecast_watermark", require_owner=True)
    assert "target.run_id = source.run_id AND target.status = 'running'" in spark.queries[0]
    fresh: FakeSpark = FakeSpark({}, existing=[])
    write_watermark(fresh, issued, table="forecast_watermark")
    assert fresh.writes[0]["table"] == "forecast_watermark"
    assert fresh.queries == []


def test_write_predictions_deletes_existing_origin_and_appends() -> None:
    """Existing prediction tables delete the reconciled origin before appending."""
    existing: FakeSpark = FakeSpark({"gold_predictions": pd.DataFrame({"origin": ["old"]})})
    predictions: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow"],
            "origin": [pd.Timestamp("2026-08-01 12:00", tz="UTC")],
            "origin_date_local": ["2026-08-01"],
            "origin_hour_local": [8],
        }
    )
    origin: datetime = datetime(2026, 8, 1, 12, tzinfo=UTC)
    write_predictions(existing, predictions, origin, "mint_ols", table="gold_predictions")
    expected_delete: str = (
        "DELETE FROM gold_predictions WHERE origin = TIMESTAMP '2026-08-01 12:00:00' "
        "AND variant = 'reconciled'"
    )
    assert existing.queries == [expected_delete]
    record: dict[str, Any] = existing.writes[0]
    assert record["table"] == "gold_predictions"
    assert record["mode"] == "append"
    assert record["format"] == "delta"
    assert record["partition_by"] == ("origin_date_local", "origin_hour_local")
    fresh: FakeSpark = FakeSpark({}, existing=[])
    write_predictions(fresh, predictions, origin, "bottom_up", table="gold_predictions")
    assert fresh.queries == []
    fresh_record: dict[str, Any] = fresh.writes[0]
    assert fresh_record["mode"] is None
    assert fresh_record["table"] == "gold_predictions"
    assert fresh_record["partition_by"] == ("origin_date_local", "origin_hour_local")


def test_write_predictions_reissue_replaces_previous_reconciliation_method() -> None:
    """Reissuing an origin with a new method removes every reconciled method for it."""
    existing: FakeSpark = FakeSpark({"gold_predictions": pd.DataFrame({"origin": ["old"]})})
    predictions: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow"],
            "origin": [pd.Timestamp("2026-08-01 12:00", tz="UTC")],
            "origin_date_local": ["2026-08-01"],
            "origin_hour_local": [8],
            "variant": ["reconciled"],
            "reconciliation": ["mint_ols"],
        }
    )
    origin: datetime = datetime(2026, 8, 1, 12, tzinfo=UTC)
    write_predictions(existing, predictions, origin, "mint_ols", table="gold_predictions")
    assert existing.queries == [
        "DELETE FROM gold_predictions WHERE origin = TIMESTAMP '2026-08-01 12:00:00' "
        "AND variant = 'reconciled'"
    ]
    assert "reconciliation" not in existing.queries[0]
    record: dict[str, Any] = existing.writes[0]
    assert record["mode"] == "append"
    assert record["rows"]["reconciliation"].tolist() == ["mint_ols"]


def test_read_replay_clock_reads_mode_and_handles_missing_table() -> None:
    """The replay clock returns the first row or nulls when absent."""
    absent: FakeSpark = FakeSpark({}, existing=[])
    assert read_replay_clock(absent, table="gold_replay_clock") == (None, None)
    assert absent.read.calls == []
    stamp: datetime = datetime(2026, 8, 1, 12, tzinfo=UTC)
    present: FakeSpark = FakeSpark(
        {"gold_replay_clock": pd.DataFrame({"mode": ["replay"], "simulated_now": [stamp]})}
    )
    mode: str | None
    simulated: datetime | None
    mode, simulated = read_replay_clock(present, table="gold_replay_clock")
    assert mode == "replay"
    assert simulated is not None
    assert pd.Timestamp(simulated) == pd.Timestamp(stamp)


def test_run_serve_forecast_skips_an_issued_origin(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """An issued watermark skips the job and records the existing state.

    Args:
        tmp_path: Temporary directory for the summary file.
        capsys: Pytest standard-output capture.
    """
    issued_at: datetime = datetime(2026, 7, 2, 2, 0, tzinfo=UTC)
    row: dict[str, Any] = {
        "origin": datetime(2026, 7, 2, 2, tzinfo=UTC),
        "data_through": datetime(2026, 7, 1, 23, tzinfo=UTC),
        "issued_at": issued_at,
        "status": "issued",
        "lag_minutes": 5,
        "run_id": "old-run",
        "lease_owner": None,
        "lease_until": None,
        "clock_source": "wall",
        "issued_wall_at": issued_at,
    }
    watermark_columns: dict[str, Any] = {key: pd.Series([value]) for key, value in row.items()}
    spark: FakeSpark = FakeSpark(
        {
            "ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly": gold_hourly_frame(),
            "forecast_watermark": pd.DataFrame(watermark_columns),
        },
        sql_responses=[[row]],
    )
    flavor: RecordingFlavor = RecordingFlavor(SimpleNamespace())
    summary: dict[str, Any] = run_serve_forecast(**serve_kwargs(spark, tmp_path, flavor))
    assert summary["status"] == "skipped"
    assert summary["existing_status"] == "issued"
    assert summary["run_id"] == "fixed-run"
    assert flavor.loaded_uris == []
    persisted: dict[str, Any] = json.loads((tmp_path / "summary.json").read_text(encoding="utf-8"))
    assert persisted["status"] == "skipped"
    assert persisted["existing_status"] == "issued"
    assert persisted["run_id"] == "fixed-run"
    assert '"status": "skipped"' in capsys.readouterr().out


def test_run_serve_forecast_issues_predictions_and_writes_summary(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A successful serving run writes predictions, watermark and summary.

    Args:
        tmp_path: Temporary directory for the summary file.
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest standard-output capture.
    """
    gold: pd.DataFrame = gold_hourly_frame()
    local_last: pd.Timestamp = pd.Timestamp(gold["pickup_hour"].max())
    model_last: pd.Timestamp = local_last.tz_localize("America/New_York").tz_convert("UTC")
    calibration: pd.DataFrame = pd.DataFrame(
        {
            "unique_id": ["yellow"],
            "ds": [pd.Timestamp("2026-06-01", tz="UTC")],
            "y": [1.0],
            "y_hat": [0.9],
        }
    )
    spark: FakeSpark = FakeSpark(
        {
            "ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly": gold,
            "forecast_calibration": calibration,
        },
        sql_responses=[[], [{"status": "issued", "run_id": "fixed-run"}]],
    )
    model: RecordingModel = RecordingModel([model_last])

    def fake_run_hourly_job(*args: Any, **kwargs: Any) -> Any:
        """Return a tiny validated prediction frame.

        Args:
            *args: Positional pipeline inputs.
            **kwargs: Pipeline keywords.

        Returns:
            Object with the prediction rows.
        """
        del args, kwargs
        return SimpleNamespace(
            predictions=pd.DataFrame({"series": ["yellow", "yellow"], "level": ["hour", "day"]})
        )

    monkeypatch.setattr("fabric_forecast.serving_store.run_hourly_job", fake_run_hourly_job)
    flavor: RecordingFlavor = RecordingFlavor(model)
    summary: dict[str, Any] = run_serve_forecast(**serve_kwargs(spark, tmp_path, flavor))
    assert summary["status"] == "issued"
    assert summary["rows"] == 2
    assert summary["series"] == 1
    assert summary["level_counts"] == {"day": 1, "hour": 1}
    assert summary["model_uri"] == "models:/demand/Production"
    assert summary["reconciliation"] == "bottom_up"
    assert summary["interval_method"] == "legacy"
    assert summary["calibration_run_id"] is None
    assert summary["run_id"] == "fixed-run"
    assert summary["origin"] == "2026-07-02 06:00:00"
    assert flavor.loaded_uris == ["models:/demand/Production"]
    assert model.updates == []
    assert len(spark.queries) == 2
    assert spark.queries[0].startswith("MERGE INTO forecast_watermark AS target")
    assert "target.run_id = source.run_id AND target.status = 'running'" in spark.queries[0]
    assert spark.queries[1].startswith("SELECT status, run_id, lease_owner, lease_until")
    prediction_writes: list[dict[str, Any]] = [
        record for record in spark.writes if record["table"] == "gold_predictions"
    ]
    assert len(prediction_writes) == 1
    assert prediction_writes[0]["mode"] is None
    assert prediction_writes[0]["format"] == "delta"
    assert prediction_writes[0]["partition_by"] == (
        "origin_date_local",
        "origin_hour_local",
    )
    persisted: dict[str, Any] = json.loads((tmp_path / "summary.json").read_text(encoding="utf-8"))
    assert persisted == summary
    assert '"status": "issued"' in capsys.readouterr().out


def test_run_serve_forecast_persists_failure_summary(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A model load failure marks the watermark failed and writes the failure.

    Args:
        tmp_path: Temporary directory for the summary file.
        capsys: Pytest standard-output capture.
    """
    spark: FakeSpark = FakeSpark(
        {"ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly": gold_hourly_frame()}
    )
    flavor: RecordingFlavor = RecordingFlavor(SimpleNamespace(), error=RuntimeError("boom"))
    with pytest.raises(RuntimeError, match="boom"):
        run_serve_forecast(**serve_kwargs(spark, tmp_path, flavor))
    persisted: dict[str, Any] = json.loads((tmp_path / "summary.json").read_text(encoding="utf-8"))
    assert set(persisted) == {"status", "error", "finished_at"}
    assert persisted["status"] == "failed"
    assert persisted["error"] == "boom"
    assert any("MERGE INTO forecast_watermark" in query for query in spark.queries)
    assert '"status": "failed"' in capsys.readouterr().out


def test_run_train_forecast_writes_summary_and_invokes_display(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The training runner wires the phases, writes the summary and prints it.

    Args:
        tmp_path: Temporary directory for the summary file.
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest standard-output capture.
    """
    result_dir: Path = tmp_path / "train"
    result_dir.mkdir()
    spark: FakeSpark = FakeSpark(
        {"ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly": gold_hourly_frame()}
    )
    report: pd.DataFrame = pd.DataFrame(
        [
            {
                "scheme": "A_full",
                "family": "good",
                "selection_score": 2.0,
                "mase_mean": 1.0,
            }
        ]
    )
    selection: SelectionResult = SelectionResult(
        report=report,
        best=report.iloc[0].to_dict(),
        best_scheme_name="A_full",
        best_family="good",
        best_reconciliation="bottom_up",
        best_selected={"mlf_init_params": {"lags": [24]}},
        val_predictions={
            ("A_full", "good"): pd.DataFrame(
                {
                    "unique_id": ["yellow"],
                    "ds": [pd.Timestamp("2026-07-01", tz="UTC")],
                    "y": [1.0],
                }
            )
        },
        selected_configs={("A_full", "good"): {"mlf_init_params": {"lags": [24]}}},
    )
    calibration: pd.DataFrame = pd.DataFrame(
        {
            "unique_id": ["yellow"],
            "ds": [pd.Timestamp("2026-07-01", tz="UTC")],
            "y": [1.0],
            "y_hat": [0.9],
        }
    )
    displayed: list[pd.DataFrame] = []
    baseline_calls: list[tuple[int, str]] = []

    def fake_run_selection(*args: Any, **kwargs: Any) -> SelectionResult:
        """Return the prepared selection result.

        Args:
            *args: Positional selection inputs.
            **kwargs: Selection keywords.

        Returns:
            The prepared selection result.
        """
        del args, kwargs
        return selection

    def fake_fit_champion(*args: Any, **kwargs: Any) -> ChampionFit:
        """Return a prepared champion fit.

        Args:
            *args: Positional refit inputs.
            **kwargs: Refit keywords.

        Returns:
            The prepared champion fit.
        """
        del args, kwargs
        empty: pd.DataFrame = pd.DataFrame()
        return ChampionFit(
            champion=object(),
            champion_name="good_model",
            weekly=True,
            candidate_used=False,
            train_and_val=empty,
            train=empty,
            val=empty,
            train_fit=empty,
            val_fit=empty,
        )

    def fake_register_champion(*args: Any, **kwargs: Any) -> RegistrationResult:
        """Return a prepared registration outcome.

        Args:
            *args: Positional registration inputs.
            **kwargs: Registration keywords.

        Returns:
            The prepared registration outcome.
        """
        del args, kwargs
        return RegistrationResult(
            version=5,
            candidate_uri="models:/demand/5",
            calibration=calibration,
            load_check_rows=7,
            run_id="run-1",
        )

    def fake_build_baseline_rows(*args: Any, **kwargs: Any) -> BaselineResult:
        """Return prepared validation baseline rows.

        Args:
            *args: Positional baseline inputs.
            **kwargs: Baseline keywords.

        Returns:
            The prepared baseline result.
        """
        del args, kwargs
        return BaselineResult(
            candidate_r=0.5,
            baseline_rows=pd.DataFrame({"series": ["yellow"], "r0": [0.5]}),
        )

    def fake_write_baseline_table(spark_arg: Any, rows: pd.DataFrame, *, table: str) -> None:
        """Record the baseline write call.

        Args:
            spark_arg: Spark session adapter.
            rows: Baseline rows.
            table: Target baseline table.
        """
        del spark_arg
        baseline_calls.append((len(rows), table))

    def fake_evaluate_august_holdout(*args: Any, **kwargs: Any) -> HoldoutResult:
        """Return a pending August holdout outcome.

        Args:
            *args: Positional holdout inputs.
            **kwargs: Holdout keywords.

        Returns:
            The pending holdout result.
        """
        del args, kwargs
        return HoldoutResult(
            holdout_available=False,
            august_metrics={"status": "pending"},
            challenger_r=None,
            champion_r=None,
            dm_pvalue=None,
        )

    def fake_build_interval_calibration(*args: Any, **kwargs: Any) -> IntervalCalibration:
        """Return legacy interval calibration artifacts.

        Args:
            *args: Positional interval inputs.
            **kwargs: Interval keywords.

        Returns:
            Legacy interval calibration state.
        """
        del args, kwargs
        return IntervalCalibration(method="legacy", residuals=None, report=None, gates=None)

    def fake_apply_promotion_guard(*args: Any, **kwargs: Any) -> PromotionOutcome:
        """Return a retain promotion outcome.

        Args:
            *args: Positional guard inputs.
            **kwargs: Guard keywords.

        Returns:
            The prepared retention outcome.
        """
        del args, kwargs
        return PromotionOutcome(
            decision=PromotionDecision(action="retain", reason="baseline"),
            promotion={"action": "retain", "reason": "baseline"},
            champion_block={
                "model_uri": "models:/demand/5",
                "registered_version": 5,
            },
            champion_prev=None,
            serving_uri="models:/demand/5",
            alias_supported=False,
        )

    def fake_persist_interval_artifacts(*args: Any, **kwargs: Any) -> IntervalArtifactsResult:
        """Return legacy interval artifact persistence flags.

        Args:
            *args: Positional artifact inputs.
            **kwargs: Artifact keywords.

        Returns:
            The prepared persistence flags.
        """
        del args, kwargs
        return IntervalArtifactsResult(
            calibration_written=False,
            interval_residuals_written=False,
            interval_residual_rows=0,
            interval_report_rows=0,
            interval_calibration_version=None,
            interval_gates_passed=True,
        )

    def fake_display(frame: pd.DataFrame) -> None:
        """Record one displayed report frame.

        Args:
            frame: Report frame passed to ``display``.
        """
        displayed.append(frame)

    monkeypatch.setattr("fabric_forecast.orchestration.run_selection", fake_run_selection)
    monkeypatch.setattr("fabric_forecast.orchestration.fit_champion", fake_fit_champion)
    monkeypatch.setattr("fabric_forecast.orchestration.register_champion", fake_register_champion)
    monkeypatch.setattr(
        "fabric_forecast.orchestration.build_baseline_rows", fake_build_baseline_rows
    )
    monkeypatch.setattr(
        "fabric_forecast.orchestration.write_baseline_table", fake_write_baseline_table
    )
    monkeypatch.setattr(
        "fabric_forecast.orchestration.evaluate_august_holdout", fake_evaluate_august_holdout
    )
    monkeypatch.setattr(
        "fabric_forecast.orchestration.build_interval_calibration",
        fake_build_interval_calibration,
    )
    monkeypatch.setattr(
        "fabric_forecast.orchestration.apply_promotion_guard", fake_apply_promotion_guard
    )
    monkeypatch.setattr(
        "fabric_forecast.orchestration.persist_interval_artifacts",
        fake_persist_interval_artifacts,
    )
    logger: Any = SimpleNamespace()
    client: Any = SimpleNamespace()
    flavor: Any = SimpleNamespace()
    stamp: datetime = datetime(2026, 9, 1, 12, tzinfo=UTC)
    summary: dict[str, Any] = run_train_forecast(
        spark=spark,
        config_path=str(ROOT / "conf" / "forecast.json"),
        result_dir=str(result_dir),
        hourly_table="ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly",
        experiment="demand",
        registered_model="demand",
        champion_alias="champion",
        baseline_table="forecast_monitoring_baseline",
        calibration_table="forecast_calibration",
        interval_residuals_table="forecast_interval_residuals",
        smoke=True,
        logger=logger,
        client=client,
        flavor=flavor,
        display_fn=fake_display,
        now=stamp,
        finished_at=stamp,
    )
    assert summary["status"] == "ok"
    assert summary["finished_at"] == stamp.isoformat()
    assert summary["selected_configuration"] == {"mlf_init_params": {"lags": [24]}}
    assert summary["candidate"]["final_refit_source"] == "selected_configuration"
    assert summary["candidate"]["registered_version"] == 5
    assert summary["promotion"] == {"action": "retain", "reason": "baseline"}
    assert baseline_calls == [(1, "forecast_monitoring_baseline")]
    assert displayed == [report]
    persisted: dict[str, Any] = json.loads(
        (result_dir / "summary.json").read_text(encoding="utf-8")
    )
    assert persisted == summary
    assert '"status": "ok"' in capsys.readouterr().out


def test_run_train_forecast_writes_failure_summary(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A missing configuration fails loudly and persists the failure summary.

    Args:
        tmp_path: Temporary directory for the summary file.
        capsys: Pytest standard-output capture.
    """
    result_dir: Path = tmp_path / "train"
    result_dir.mkdir()
    spark: FakeSpark = FakeSpark()
    missing_config: Path = tmp_path / "missing.json"
    logger: Any = SimpleNamespace()
    client: Any = SimpleNamespace()
    flavor: Any = SimpleNamespace()
    with pytest.raises(FileNotFoundError):
        run_train_forecast(
            spark=spark,
            config_path=str(missing_config),
            result_dir=str(result_dir),
            hourly_table="ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly",
            experiment="demand",
            registered_model="demand",
            champion_alias="champion",
            baseline_table="forecast_monitoring_baseline",
            calibration_table="forecast_calibration",
            interval_residuals_table="forecast_interval_residuals",
            smoke=True,
            logger=logger,
            client=client,
            flavor=flavor,
        )
    failure: dict[str, Any] = json.loads((result_dir / "summary.json").read_text(encoding="utf-8"))
    assert failure["status"] == "failed"
    assert missing_config.name in failure["error"]
    assert "finished_at" in failure
    assert '"status": "failed"' in capsys.readouterr().out


def test_run_monitor_forecast_records_no_predictions(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A run without predictions records the no-predictions summary.

    Args:
        tmp_path: Temporary directory for the summary file.
        capsys: Pytest standard-output capture.
    """
    result_dir: Path = tmp_path / "monitor"
    result_dir.mkdir()
    hourly: str = "ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly"
    spark: FakeSpark = FakeSpark({hourly: gold_hourly_frame(periods=2)}, existing=[hourly])
    summary: dict[str, Any] = run_monitor_forecast(**monitor_kwargs(spark, result_dir))
    expected_at: str = "2026-09-01T12:00:00+00:00"
    assert summary == {
        "status": "no-predictions",
        "serving_version": "",
        "model_uri": "",
        "run_id": "run-1",
        "finished_at": expected_at,
    }
    persisted: dict[str, Any] = json.loads(
        (result_dir / "summary.json").read_text(encoding="utf-8")
    )
    assert persisted == summary
    assert '"no-predictions"' in capsys.readouterr().out


def test_run_monitor_forecast_writes_evaluation_summary(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The monitoring runner persists the table and writes the evaluation summary.

    Args:
        tmp_path: Temporary directory for the summary file.
        monkeypatch: Pytest monkeypatch fixture.
        capsys: Pytest standard-output capture.
    """
    result_dir: Path = tmp_path / "monitor"
    result_dir.mkdir()
    stamp: datetime = datetime(2026, 9, 1, 12, tzinfo=UTC)
    spark: FakeSpark = FakeSpark()
    predictions: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow"],
            "ds": [pd.Timestamp("2026-08-01", tz="UTC")],
            "y_hat": [1.0],
        }
    )
    actuals: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow"],
            "ds": [pd.Timestamp("2026-08-01", tz="UTC")],
            "y": [1.0],
        }
    )
    baseline: pd.DataFrame = pd.DataFrame({"series": ["yellow"], "r0": [0.5]})
    window_start: pd.Timestamp = pd.Timestamp("2026-08-01", tz="UTC")
    table: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow"],
            "level": ["hour"],
            "window_start": [window_start],
            "hours": [24],
            "actual": [1.0],
            "predicted": [1.0],
            "baseline": [1.0],
            "r_k": [1.0],
            "r0": [0.5],
            "threshold": [0.2],
            "breach": [False],
            "consecutive_breaches": [0],
            "alert": [True],
            "complete": [True],
            "dq_alert": [False],
            "dq_reason": [None],
            "model_uri": ["models:/demand/5"],
            "run_id": ["run-1"],
            "created_at": [stamp],
        }
    )
    evaluated: pd.DataFrame = pd.DataFrame(
        {"window_start": [window_start], "alert": [True], "dq_alert": [False]}
    )
    evaluation: Any = SimpleNamespace(
        predictions=predictions,
        table=table,
        evaluated=evaluated,
        decision={"requested": True},
        latest_evaluated=evaluated,
    )

    def fake_load_monitoring_predictions(*args: Any, **kwargs: Any) -> Any:
        """Return prepared predictions and cutoff.

        Args:
            *args: Positional loader inputs.
            **kwargs: Loader keywords.

        Returns:
            Object with predictions and cutoff.
        """
        del args, kwargs
        return SimpleNamespace(
            predictions=predictions,
            cutoff=pd.Timestamp("2026-07-01", tz="UTC"),
        )

    def fake_load_monitoring_actuals(*args: Any, **kwargs: Any) -> pd.DataFrame:
        """Return prepared actual rows.

        Args:
            *args: Positional loader inputs.
            **kwargs: Loader keywords.

        Returns:
            The prepared actual rows.
        """
        del args, kwargs
        return actuals

    def fake_load_monitoring_baseline(*args: Any, **kwargs: Any) -> pd.DataFrame:
        """Return prepared baseline values.

        Args:
            *args: Positional loader inputs.
            **kwargs: Loader keywords.

        Returns:
            The prepared baseline rows.
        """
        del args, kwargs
        return baseline

    def fake_evaluate_monitoring_run(*args: Any, **kwargs: Any) -> Any:
        """Return the prepared monitoring evaluation.

        Args:
            *args: Positional evaluation inputs.
            **kwargs: Evaluation keywords.

        Returns:
            The prepared evaluation object.
        """
        del args, kwargs
        return evaluation

    monkeypatch.setattr(
        "fabric_forecast.orchestration.load_monitoring_predictions",
        fake_load_monitoring_predictions,
    )
    monkeypatch.setattr(
        "fabric_forecast.orchestration.load_monitoring_actuals",
        fake_load_monitoring_actuals,
    )
    monkeypatch.setattr(
        "fabric_forecast.orchestration.load_monitoring_baseline",
        fake_load_monitoring_baseline,
    )
    monkeypatch.setattr(
        "fabric_forecast.orchestration.evaluate_monitoring_run",
        fake_evaluate_monitoring_run,
    )
    summary: dict[str, Any] = run_monitor_forecast(**monitor_kwargs(spark, result_dir))
    assert summary == {
        "status": "ok",
        "serving_version": "",
        "model_uri": "",
        "run_id": "run-1",
        "windows": 1,
        "windows_written": 1,
        "monitoring_table": True,
        "alerts": 1,
        "dq_alerts": 0,
        "retrain_requested": True,
        "retrain_context": {"requested": True},
        "latest_window": window_start.isoformat(),
        "finished_at": stamp.isoformat(),
    }
    assert len(spark.writes) == 1
    assert spark.writes[0]["table"] == "gold_monitoring"
    assert spark.writes[0]["format"] == "delta"
    assert len(spark.writes[0]["rows"]) == 1
    persisted: dict[str, Any] = json.loads(
        (result_dir / "summary.json").read_text(encoding="utf-8")
    )
    assert persisted == summary
    assert '"status": "ok"' in capsys.readouterr().out


def test_run_monitor_forecast_writes_failure_summary(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """An empty gold frame fails loudly and persists the failure summary.

    Args:
        tmp_path: Temporary directory for the summary file.
        capsys: Pytest standard-output capture.
    """
    result_dir: Path = tmp_path / "monitor"
    result_dir.mkdir()
    hourly: str = "ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly"
    spark: FakeSpark = FakeSpark(
        {hourly: pd.DataFrame(columns=["service", "pickup_hour", "trips"])},
        existing=[hourly],
    )
    with pytest.raises(ValueError, match="the demand frame is empty"):
        run_monitor_forecast(**monitor_kwargs(spark, result_dir))
    failure: dict[str, Any] = json.loads((result_dir / "summary.json").read_text(encoding="utf-8"))
    assert failure["status"] == "failed"
    assert "the demand frame is empty" in failure["error"]
    assert failure["finished_at"] == "2026-09-01T12:00:00+00:00"
    assert '"status": "failed"' in capsys.readouterr().out


def test_build_smoke_aggregates_counts_and_origin_range() -> None:
    """Smoke aggregation counts rows and keeps the origin range per service."""
    spark: FakeSpark = FakeSpark()
    features: pd.DataFrame = pd.DataFrame(
        {
            "service": ["yellow", "yellow", "green"],
            "origin": [
                pd.Timestamp("2026-08-01", tz="UTC"),
                pd.Timestamp("2026-08-02", tz="UTC"),
                pd.Timestamp("2026-08-01", tz="UTC"),
            ],
        }
    )
    hourly: pd.DataFrame = pd.DataFrame({"service": ["yellow", "green", "fhv"]})
    result: FakeFrame = build_smoke(
        FakeFrame(features, spark),
        FakeFrame(hourly, spark),
        functions=FakeFunctions(),
    )
    output: pd.DataFrame = result.toPandas().sort_values("service").reset_index(drop=True)
    assert list(output.columns) == [
        "service",
        "gold_features_rows",
        "min_origin",
        "max_origin",
        "gold_demand_hourly_rows",
    ]
    assert output["service"].tolist() == ["green", "yellow"]
    assert output["gold_features_rows"].tolist() == [1, 2]
    assert output["gold_demand_hourly_rows"].tolist() == [1, 1]
    yellow: pd.DataFrame = output.loc[output["service"] == "yellow"]
    assert yellow["min_origin"].iloc[0] == pd.Timestamp("2026-08-01", tz="UTC")
    assert yellow["max_origin"].iloc[0] == pd.Timestamp("2026-08-02", tz="UTC")


def test_per_service_counts_counts_rows_per_service() -> None:
    """Per-service counts map each service to its row count."""
    spark: FakeSpark = FakeSpark()
    frame: FakeFrame = FakeFrame(pd.DataFrame({"service": ["green", "yellow", "yellow"]}), spark)
    assert per_service_counts(frame, "rows", functions=FakeFunctions()) == {
        "green": 1,
        "yellow": 2,
    }


def test_check_compares_smoke_with_gold_and_reports_mismatch() -> None:
    """The validation check compares per-service and total counts."""
    spark: FakeSpark = FakeSpark()
    smoke: FakeFrame = FakeFrame(
        pd.DataFrame(
            {
                "service": ["green", "yellow"],
                "gold_features_rows": [1, 2],
                "gold_demand_hourly_rows": [1, 2],
            }
        ),
        spark,
    )
    features: FakeFrame = FakeFrame(pd.DataFrame({"service": ["green", "yellow", "yellow"]}), spark)
    hourly: FakeFrame = FakeFrame(pd.DataFrame({"service": ["green", "yellow", "yellow"]}), spark)
    result: dict[str, Any] = check(smoke, features, hourly, functions=FakeFunctions())
    assert result == {
        "ok": True,
        "services_match": True,
        "features_match": True,
        "hourly_match": True,
        "total_match": True,
        "smoke_total": 3,
        "actual_total": 3,
        "services": ["green", "yellow"],
    }
    mismatch: dict[str, Any] = check(
        smoke,
        FakeFrame(pd.DataFrame({"service": ["green", "yellow"]}), spark),
        hourly,
        functions=FakeFunctions(),
    )
    assert mismatch["ok"] is False
    assert mismatch["features_match"] is False
    assert mismatch["total_match"] is False
    assert mismatch["smoke_total"] == 3
    assert mismatch["actual_total"] == 2


def test_write_result_writes_formatted_json(tmp_path: Path) -> None:
    """The validation result is written with the shared JSON formatting.

    Args:
        tmp_path: Temporary directory for the validation file.
    """
    payload: dict[str, Any] = {
        "status": "passed",
        "checked_at": "2026-09-01T12:00:00+00:00",
    }
    write_result(payload, result_dir=str(tmp_path))
    written: str = (tmp_path / "analytics_validation.json").read_text(encoding="utf-8")
    assert written == json.dumps(payload, indent=2, default=str)


def test_run_analytics_smoke_writes_summary_and_table(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The smoke runner validates columns, writes the table and records counts.

    Args:
        tmp_path: Temporary directory for the summary file.
        capsys: Pytest standard-output capture.
    """
    features_rows: pd.DataFrame = pd.DataFrame(
        {
            "origin": [
                pd.Timestamp("2026-08-01", tz="UTC"),
                pd.Timestamp("2026-08-02", tz="UTC"),
                pd.Timestamp("2026-08-01", tz="UTC"),
            ],
            "service": ["yellow", "yellow", "green"],
            "h": [1, 2, 1],
            "target_hour": [
                pd.Timestamp("2026-08-01 01:00", tz="UTC"),
                pd.Timestamp("2026-08-02 02:00", tz="UTC"),
                pd.Timestamp("2026-08-01 01:00", tz="UTC"),
            ],
            "lag7_baseline": [1.0, 2.0, 3.0],
        }
    )
    hourly_rows: pd.DataFrame = pd.DataFrame(
        {
            "service": ["yellow", "green", "fhv"],
            "pickup_hour": [
                pd.Timestamp("2026-08-01"),
                pd.Timestamp("2026-08-01"),
                pd.Timestamp("2026-08-01"),
            ],
            "trips": [1.0, 2.0, 3.0],
        }
    )
    spark: FakeSpark = FakeSpark(
        {
            "ws.lh_gold.dbo.gold_features": features_rows,
            "ws.lh_gold.dbo.gold_demand_hourly": hourly_rows,
        }
    )
    summary: dict[str, Any] = run_analytics_smoke(**smoke_kwargs(spark, tmp_path, FakeFunctions()))
    expected_at: str = "2026-09-01T12:00:00+00:00"
    assert summary["status"] == "ok"
    assert summary["source"] == {
        "workspace": "ws_dataplatform_dev",
        "lakehouse": "lh_gold",
        "features_table": "ws.lh_gold.dbo.gold_features",
        "hourly_table": "ws.lh_gold.dbo.gold_demand_hourly",
    }
    assert summary["rows"] == {"gold_features": 3, "gold_demand_hourly": 3}
    assert summary["finished_at"] == expected_at
    services: list[dict[str, Any]] = summary["services"]
    assert [row["service"] for row in services] == ["green", "yellow"]
    assert [row["gold_features_rows"] for row in services] == [1, 2]
    assert [row["gold_demand_hourly_rows"] for row in services] == [1, 1]
    assert len(spark.writes) == 1
    assert spark.writes[0]["table"] == "analytics_smoke"
    assert spark.writes[0]["mode"] == "overwrite"
    assert spark.writes[0]["format"] == "delta"
    persisted: dict[str, Any] = json.loads((tmp_path / "summary.json").read_text(encoding="utf-8"))
    assert persisted["status"] == "ok"
    assert persisted["rows"] == {"gold_features": 3, "gold_demand_hourly": 3}
    assert [row["service"] for row in persisted["services"]] == ["green", "yellow"]
    assert '"status": "ok"' in capsys.readouterr().out


def test_run_analytics_smoke_writes_failure_summary(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Missing required gold columns fail and write the failure summary.

    Args:
        tmp_path: Temporary directory for the summary file.
        capsys: Pytest standard-output capture.
    """
    features_rows: pd.DataFrame = pd.DataFrame(
        {
            "origin": [pd.Timestamp("2026-08-01", tz="UTC")],
            "service": ["yellow"],
            "h": [1],
            "target_hour": [pd.Timestamp("2026-08-01 01:00", tz="UTC")],
        }
    )
    hourly_rows: pd.DataFrame = pd.DataFrame({"service": ["yellow"]})
    spark: FakeSpark = FakeSpark(
        {
            "ws.lh_gold.dbo.gold_features": features_rows,
            "ws.lh_gold.dbo.gold_demand_hourly": hourly_rows,
        }
    )
    with pytest.raises(ValueError) as error:
        run_analytics_smoke(**smoke_kwargs(spark, tmp_path, FakeFunctions()))
    assert str(error.value) == "gold_features is missing columns: lag7_baseline"
    failure: dict[str, Any] = json.loads((tmp_path / "summary.json").read_text(encoding="utf-8"))
    assert failure == {
        "status": "failed",
        "source": {"workspace": "ws_dataplatform_dev", "lakehouse": "lh_gold"},
        "error": "gold_features is missing columns: lag7_baseline",
        "finished_at": "2026-09-01T12:00:00+00:00",
    }
    assert spark.writes == []
    assert '"status": "failed"' in capsys.readouterr().out


def test_run_validate_analytics_passes_and_writes_result(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A matching smoke table produces a passed validation result.

    Args:
        tmp_path: Temporary directory for the validation file.
        capsys: Pytest standard-output capture.
    """
    smoke_rows: pd.DataFrame = pd.DataFrame(
        {
            "service": ["green", "yellow"],
            "gold_features_rows": [1, 2],
            "gold_demand_hourly_rows": [1, 2],
        }
    )
    features_rows: pd.DataFrame = pd.DataFrame({"service": ["green", "yellow", "yellow"]})
    hourly_rows: pd.DataFrame = pd.DataFrame({"service": ["green", "yellow", "yellow"]})
    spark: FakeSpark = FakeSpark(
        {
            "analytics_smoke": smoke_rows,
            "ws.lh_gold.dbo.gold_features": features_rows,
            "ws.lh_gold.dbo.gold_demand_hourly": hourly_rows,
        }
    )
    payload: dict[str, Any] = run_validate_analytics(
        **validate_kwargs(spark, tmp_path, FakeFunctions())
    )
    assert payload["status"] == "passed"
    assert payload["checked_at"] == "2026-09-01T12:00:00+00:00"
    assert payload["checks"] == {
        "ok": True,
        "services_match": True,
        "features_match": True,
        "hourly_match": True,
        "total_match": True,
        "smoke_total": 3,
        "actual_total": 3,
        "services": ["green", "yellow"],
    }
    persisted: dict[str, Any] = json.loads(
        (tmp_path / "analytics_validation.json").read_text(encoding="utf-8")
    )
    assert persisted == payload
    assert '"status": "passed"' in capsys.readouterr().out


def test_run_validate_analytics_reports_missing_smoke_table(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """A missing smoke table raises and persists the failure payload.

    Args:
        tmp_path: Temporary directory for the validation file.
        capsys: Pytest standard-output capture.
    """
    spark: FakeSpark = FakeSpark({}, existing=[])
    with pytest.raises(RuntimeError, match="missing analytics_smoke; run Analytics_Smoke first"):
        run_validate_analytics(**validate_kwargs(spark, tmp_path, FakeFunctions()))
    failure: dict[str, Any] = json.loads(
        (tmp_path / "analytics_validation.json").read_text(encoding="utf-8")
    )
    assert failure == {
        "status": "failed",
        "checked_at": "2026-09-01T12:00:00+00:00",
        "error": "missing analytics_smoke; run Analytics_Smoke first",
    }
    assert '"status": "failed"' in capsys.readouterr().out


def test_run_validate_analytics_fails_on_mismatch(tmp_path: Path) -> None:
    """A count mismatch raises and overwrites the result with the failure.

    Args:
        tmp_path: Temporary directory for the validation file.
    """
    smoke_rows: pd.DataFrame = pd.DataFrame(
        {
            "service": ["green", "yellow"],
            "gold_features_rows": [1, 1],
            "gold_demand_hourly_rows": [1, 2],
        }
    )
    features_rows: pd.DataFrame = pd.DataFrame({"service": ["green", "yellow", "yellow"]})
    hourly_rows: pd.DataFrame = pd.DataFrame({"service": ["green", "yellow", "yellow"]})
    spark: FakeSpark = FakeSpark(
        {
            "analytics_smoke": smoke_rows,
            "ws.lh_gold.dbo.gold_features": features_rows,
            "ws.lh_gold.dbo.gold_demand_hourly": hourly_rows,
        }
    )
    with pytest.raises(RuntimeError, match="analytics validation failed"):
        run_validate_analytics(**validate_kwargs(spark, tmp_path, FakeFunctions()))
    failure: dict[str, Any] = json.loads(
        (tmp_path / "analytics_validation.json").read_text(encoding="utf-8")
    )
    assert failure["status"] == "failed"
    assert failure["checked_at"] == "2026-09-01T12:00:00+00:00"
    assert failure["error"].startswith("analytics validation failed: ")


def test_analytics_smoke_notebook_delegates_and_declares_environment() -> None:
    """Analytics_Smoke is minimal, delegates to the library and attaches the environment."""
    text: str = ANALYTICS_SMOKE.read_text(encoding="utf-8")
    assert DEFINITION_PATTERN.search(text) is None
    assert '"environmentId": "00000000-0000-0000-0000-000000000000"' in text
    assert '"workspaceId": "00000000-0000-0000-0000-000000000000"' in text
    assert "from fabric_forecast.analytics_checks import run_analytics_smoke" in text
    assert "run_analytics_smoke(" in text
    assert 'SOURCE_WORKSPACE: str = "ws_dataplatform_dev"' in text
    assert 'SMOKE_TABLE: str = "analytics_smoke"' in text
    assert "REQUIRED_COLUMNS: tuple[str, ...] = (" in text
    assert "result_dir=RESULT_DIR" in text


def test_validate_analytics_notebook_delegates_and_declares_environment() -> None:
    """Validate_Analytics is minimal, delegates to the library and attaches the environment."""
    text: str = VALIDATE_ANALYTICS.read_text(encoding="utf-8")
    assert DEFINITION_PATTERN.search(text) is None
    assert '"environmentId": "00000000-0000-0000-0000-000000000000"' in text
    assert '"workspaceId": "00000000-0000-0000-0000-000000000000"' in text
    assert "from fabric_forecast.analytics_checks import run_validate_analytics" in text
    assert "run_validate_analytics(" in text
    assert 'SOURCE_WORKSPACE: str = "ws_dataplatform_dev"' in text
    assert 'SMOKE_TABLE: str = "analytics_smoke"' in text
    assert "result_dir=RESULT_DIR" in text


def test_shared_analytics_modules_import_without_pyspark() -> None:
    """The shared analytics modules import without importing PySpark."""
    script: str = (
        "import sys; "
        f"sys.path.insert(0, {str(ROOT / 'src')!r}); "
        "import fabric_forecast.analytics_checks, "
        "fabric_forecast.orchestration, fabric_forecast.serving_store; "
        "assert 'pyspark' not in sys.modules"
    )
    result: subprocess.CompletedProcess[str] = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_serving_store_validates_tables_and_reconciliation_before_sql() -> None:
    """Serving adapters reject crafted table names and reconciliation methods."""
    origin: datetime = datetime(2026, 8, 1, 12, tzinfo=UTC)
    issued_at: datetime = datetime(2026, 8, 1, 12, 5, tzinfo=UTC)
    watermark: Watermark = Watermark(
        origin=origin,
        data_through=datetime(2026, 8, 1, 9, tzinfo=UTC),
        issued_at=issued_at,
        status="running",
        lag_minutes=0,
        run_id="run-1",
        lease_owner="run-1",
        lease_until=datetime(2026, 8, 1, 14, 5, tzinfo=UTC),
        clock_source="wall",
        issued_wall_at=issued_at,
    )
    predictions: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow"],
            "origin": [pd.Timestamp("2026-08-01 12:00", tz="UTC")],
            "origin_date_local": ["2026-08-01"],
            "origin_hour_local": [8],
        }
    )
    spark: FakeSpark = FakeSpark({}, existing=[])
    with pytest.raises(ValueError, match="invalid table name"):
        ensure_watermark_columns(spark, table="forecast_watermark; DROP TABLE x")
    with pytest.raises(ValueError, match="invalid table name"):
        read_watermark(spark, "2026-08-01 12:00:00", table="forecast_watermark; DROP TABLE x")
    with pytest.raises(ValueError, match="invalid table name"):
        claim_watermark(spark, watermark, table="forecast_watermark; DROP TABLE x")
    with pytest.raises(ValueError, match="invalid table name"):
        write_watermark(spark, watermark, table="forecast_watermark; DROP TABLE x")
    with pytest.raises(ValueError, match="invalid table name"):
        read_replay_clock(spark, table="gold_replay_clock; DROP TABLE x")
    with pytest.raises(ValueError, match="invalid table name"):
        write_predictions(
            spark,
            predictions,
            origin,
            "mint_ols",
            table="gold_predictions; DROP TABLE x",
        )
    with pytest.raises(ValueError, match="invalid reconciliation"):
        write_predictions(
            spark,
            predictions,
            origin,
            "mint_ols'; DROP TABLE gold_predictions;--",
            table="gold_predictions",
        )
    assert spark.queries == []
    assert spark.writes == []
    assert spark.read.calls == []


def test_write_predictions_accepts_qualified_table_and_configured_method() -> None:
    """Valid qualified prediction tables and configured methods keep serving unchanged."""
    existing: FakeSpark = FakeSpark(
        {"ws.lh.dbo.gold_predictions": pd.DataFrame({"origin": ["old"]})}
    )
    predictions: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow"],
            "origin": [pd.Timestamp("2026-08-01 12:00", tz="UTC")],
            "origin_date_local": ["2026-08-01"],
            "origin_hour_local": [8],
        }
    )
    origin: datetime = datetime(2026, 8, 1, 12, tzinfo=UTC)
    write_predictions(
        existing,
        predictions,
        origin,
        "bottom_up",
        table="ws.lh.dbo.gold_predictions",
    )
    assert existing.queries == [
        "DELETE FROM ws.lh.dbo.gold_predictions "
        "WHERE origin = TIMESTAMP '2026-08-01 12:00:00' "
        "AND variant = 'reconciled'"
    ]
    assert existing.writes[0]["table"] == "ws.lh.dbo.gold_predictions"


def test_run_serve_forecast_rejects_crafted_summary_before_sql_or_model_load(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Serving rejects crafted summary fields before any SQL, read or model load.

    Args:
        tmp_path: Temporary directory for the summary files.
        capsys: Pytest standard-output capture.
    """
    hourly: str = "ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly"
    cases: list[tuple[str, dict[str, Any], str]] = [
        (
            "reconciliation",
            {
                "champion": {
                    "model_uri": "models:/demand/5",
                    "reconciliation": "bottom_up' OR '1'='1",
                }
            },
            "invalid reconciliation",
        ),
        (
            "interval_method",
            {
                "interval_method": "legacy'; DROP TABLE gold_predictions;--",
                "champion": {"model_uri": "models:/demand/5"},
            },
            "invalid interval method",
        ),
        (
            "model_uri",
            {"champion": {"model_uri": "file:///tmp/model"}},
            "invalid model uri",
        ),
    ]
    for index, (label, payload, match) in enumerate(cases):
        run_dir: Path = tmp_path / f"serve-{label}-{index}"
        run_dir.mkdir()
        summary_path: Path = run_dir / "train_summary.json"
        summary_path.write_text(json.dumps(payload), encoding="utf-8")
        spark: FakeSpark = FakeSpark({hourly: gold_hourly_frame()})
        flavor: RecordingFlavor = RecordingFlavor(SimpleNamespace())
        kwargs: dict[str, Any] = serve_kwargs(spark, run_dir, flavor)
        with pytest.raises(ValueError, match=match):
            run_serve_forecast(**kwargs)
        assert spark.queries == []
        assert spark.read.calls == []
        assert flavor.loaded_uris == []
        persisted: dict[str, Any] = json.loads(
            (run_dir / "summary.json").read_text(encoding="utf-8")
        )
        assert persisted["status"] == "failed"
    capsys.readouterr()


def test_run_serve_forecast_rejects_crafted_table_before_sql_or_model_load(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Serving rejects crafted table arguments before any SQL, read or model load.

    Args:
        tmp_path: Temporary directory for the summary file.
        capsys: Pytest standard-output capture.
    """
    run_dir: Path = tmp_path / "serve"
    run_dir.mkdir()
    hourly: str = "ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly"
    spark: FakeSpark = FakeSpark({hourly: gold_hourly_frame()})
    flavor: RecordingFlavor = RecordingFlavor(SimpleNamespace())
    kwargs: dict[str, Any] = serve_kwargs(spark, run_dir, flavor)
    kwargs["predictions_table"] = "gold_predictions; DROP TABLE x"
    with pytest.raises(ValueError, match="invalid table name"):
        run_serve_forecast(**kwargs)
    assert spark.queries == []
    assert spark.read.calls == []
    assert flavor.loaded_uris == []
    persisted: dict[str, Any] = json.loads((run_dir / "summary.json").read_text(encoding="utf-8"))
    assert persisted["status"] == "failed"
    capsys.readouterr()


def test_run_monitor_forecast_rejects_crafted_summary_and_tables_before_sql(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Monitoring rejects crafted summary values and table names before any SQL.

    Args:
        tmp_path: Temporary directory for the summary files.
        capsys: Pytest standard-output capture.
    """
    hourly: str = "ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly"
    summary_cases: list[tuple[str, dict[str, Any], str]] = [
        (
            "reconciliation",
            {
                "champion": {
                    "registered_version": "5",
                    "model_uri": "models:/demand/5",
                    "reconciliation": "bottom_up' OR '1'='1",
                }
            },
            "invalid reconciliation",
        ),
        (
            "model_uri",
            {"champion": {"registered_version": "5", "model_uri": "runs:/abc/model"}},
            "invalid model uri",
        ),
    ]
    for index, (label, payload, match) in enumerate(summary_cases):
        run_dir: Path = tmp_path / f"monitor-{label}-{index}"
        run_dir.mkdir()
        (run_dir / "train_summary.json").write_text(json.dumps(payload), encoding="utf-8")
        spark: FakeSpark = FakeSpark(
            {hourly: gold_hourly_frame(periods=2)},
            existing=[hourly],
        )
        kwargs: dict[str, Any] = monitor_kwargs(spark, run_dir)
        with pytest.raises(ValueError, match=match):
            run_monitor_forecast(**kwargs)
        assert spark.read.calls == []
        assert spark.queries == []
        persisted: dict[str, Any] = json.loads(
            (run_dir / "summary.json").read_text(encoding="utf-8")
        )
        assert persisted["status"] == "failed"
    table_dir: Path = tmp_path / "monitor-table"
    table_dir.mkdir()
    table_spark: FakeSpark = FakeSpark(
        {hourly: gold_hourly_frame(periods=2)},
        existing=[hourly],
    )
    table_kwargs: dict[str, Any] = monitor_kwargs(table_spark, table_dir)
    table_kwargs["baseline_table"] = "forecast_monitoring_baseline; DROP TABLE x"
    with pytest.raises(ValueError, match="invalid table name"):
        run_monitor_forecast(**table_kwargs)
    assert table_spark.read.calls == []
    assert table_spark.queries == []
    capsys.readouterr()


def test_run_train_forecast_rejects_invalid_table_before_config_or_sql(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Training rejects crafted table arguments before config load, SQL or model load.

    Args:
        tmp_path: Temporary directory for the summary file.
        capsys: Pytest standard-output capture.
    """
    result_dir: Path = tmp_path / "train"
    result_dir.mkdir()
    spark: FakeSpark = FakeSpark()
    stub: Any = SimpleNamespace()
    with pytest.raises(ValueError, match="invalid table name"):
        run_train_forecast(
            spark,
            config_path=str(tmp_path / "missing.json"),
            result_dir=str(result_dir),
            hourly_table="gold_demand_hourly; DROP TABLE x",
            experiment="demand",
            registered_model="demand",
            champion_alias="champion",
            baseline_table="forecast_monitoring_baseline",
            calibration_table="forecast_calibration",
            interval_residuals_table="forecast_interval_residuals",
            smoke=False,
            logger=stub,
            client=stub,
            flavor=stub,
        )
    assert spark.read.calls == []
    assert spark.queries == []
    persisted: dict[str, Any] = json.loads(
        (result_dir / "summary.json").read_text(encoding="utf-8")
    )
    assert persisted["status"] == "failed"
    capsys.readouterr()
