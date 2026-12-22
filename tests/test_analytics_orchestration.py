"""Behavioral tests for the analytics serving and orchestration helpers."""

from __future__ import annotations

import contextlib
import json
import re
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pandas as pd
import pytest

from fabric_forecast.config import ForecastConfig, SplitScheme, load_forecast_config
from fabric_forecast.horizon import ForecastOrigin
from fabric_forecast.job import run_hourly_job
from fabric_forecast.monitoring import AlertPolicy, attach_lag7_baseline
from fabric_forecast.orchestration import (
    INTERVAL_RESIDUAL_SERVING_COLUMNS,
    BaselineResult,
    ChampionFit,
    HoldoutResult,
    IntervalArtifactsResult,
    IntervalCalibration,
    RegistrationResult,
    SelectionResult,
    apply_promotion_guard,
    build_baseline_rows,
    build_failure_summary,
    build_interval_calibration,
    build_monitoring_no_predictions_summary,
    build_monitoring_no_windows_summary,
    build_monitoring_summary,
    build_serving_issued_summary,
    build_serving_skip_summary,
    build_training_summary,
    evaluate_august_holdout,
    evaluate_monitoring_run,
    fit_champion,
    load_interval_residuals,
    load_monitoring_actuals,
    load_monitoring_baseline,
    load_monitoring_data_through,
    load_monitoring_predictions,
    load_serving_calibration,
    load_serving_identity,
    load_summary_json,
    monitoring_windows,
    persist_interval_artifacts,
    register_champion,
    run_monitor_forecast,
    run_selection,
    run_train_forecast,
    select_serving_configuration,
    serving_identity,
    write_baseline_table,
    write_monitoring_table,
    write_summary_json,
)
from fabric_forecast.reconcile import SERVICES, cross_sectional_frame
from fabric_forecast.select import evaluate_reconciliation_levels
from fabric_forecast.series import filter_for_metrics
from fabric_forecast.train import reconcile_validation_predictions, window_frame
from fabric_forecast.watermark import Watermark

ROOT: Path = Path(__file__).resolve().parents[1]
BASE_CONFIG: ForecastConfig = load_forecast_config(ROOT / "conf" / "forecast.json")


def small_config() -> ForecastConfig:
    """Build a compact configuration with one split scheme and one level.

    Returns:
        A configuration with 168-hour horizon and one selection plan.
    """
    split: SplitScheme = SplitScheme(
        name="A",
        train_start="2026-01",
        train_end="2026-01",
        val_start="2026-02",
        val_end="2026-02",
        test_start="2026-03",
        test_end="2026-03",
    )
    return replace(
        BASE_CONFIG,
        product_horizon=168,
        raw_steps=171,
        splits={"A": split},
        selection=replace(
            BASE_CONFIG.selection,
            schemes=("A",),
            levels=("hour",),
            reconciliation=("bottom_up",),
        ),
    )


def hourly_channel_frame(
    start: str = "2026-01-01",
    end: str = "2026-04-01",
    *,
    services: Sequence[str] = SERVICES,
) -> pd.DataFrame:
    """Build a deterministic four-channel hourly frame.

    Args:
        start: Inclusive UTC start date.
        end: Exclusive UTC end date.
        services: Series identifiers.

    Returns:
        Rows with ``unique_id``, UTC ``ds`` and ``y``.
    """
    times: pd.DatetimeIndex = pd.date_range(start, end, freq="h", tz="UTC", inclusive="left")
    rows: list[dict[str, Any]] = []
    for index, service in enumerate(services):
        for step, timestamp in enumerate(times):
            rows.append(
                {
                    "unique_id": service,
                    "ds": timestamp,
                    "y": float(100.0 + index * 10.0 + (step % 24) + step * 0.01),
                    "is_dst_missing": False,
                    "is_dst_fold": False,
                }
            )
    return pd.DataFrame(rows)


def split_conditions(condition: str) -> list[str]:
    """Split an emitted predicate into its AND clauses.

    Args:
        condition: SQL predicate emitted by the orchestration helpers.

    Returns:
        Clause strings without the AND separators.
    """
    return [part.strip() for part in re.split(r"\s+AND\s+", condition) if part.strip()]


def apply_condition(frame: pd.DataFrame, condition: str) -> pd.DataFrame:
    """Evaluate the small SQL predicate subset emitted by the helpers.

    Args:
        frame: Input rows.
        condition: Predicate with equality, IN and ``>= TIMESTAMP`` clauses.

    Returns:
        The filtered rows.

    Raises:
        AssertionError: If a clause is not supported by the fake evaluator.
    """
    result: pd.DataFrame = frame.copy()
    for clause in split_conditions(condition):
        in_match: re.Match[str] | None = re.match(r"^(\w+)\s+IN\s*\((.+)\)$", clause)
        if in_match is not None:
            column: str = in_match.group(1)
            values: list[str] = re.findall(r"'((?:[^'\\]|\\.)*)'", in_match.group(2))
            result = result.loc[result[column].astype(str).isin(values)].copy()
            continue
        time_match: re.Match[str] | None = re.match(r"^(\w+)\s*>=\s*TIMESTAMP\s+'([^']+)'$", clause)
        if time_match is not None:
            column_name: str = time_match.group(1)
            parsed: pd.Series = pd.to_datetime(result[column_name])
            threshold: pd.Timestamp = pd.Timestamp(time_match.group(2))
            if parsed.dt.tz is not None and threshold.tzinfo is None:
                threshold = threshold.tz_localize("UTC")
            elif parsed.dt.tz is None and threshold.tzinfo is not None:
                threshold = threshold.tz_convert("UTC").tz_localize(None)
            result = result.loc[parsed >= threshold].copy()
            continue
        eq_match: re.Match[str] | None = re.match(r"^(\w+)\s*=\s*'((?:[^'\\]|\\.)*)'$", clause)
        if eq_match is not None:
            column_name = eq_match.group(1)
            expected: str = eq_match.group(2).replace("\\'", "'")
            result = result.loc[result[column_name].astype(str) == expected].copy()
            continue
        raise AssertionError(f"unsupported fake predicate: {clause}")
    return result


class FakeAggregation:
    """Fake aggregated Spark frame exposing ``collect``."""

    def __init__(self, frame: pd.DataFrame, calls: list[tuple[str, Any]]) -> None:
        """Store the aggregated rows and the shared call log.

        Args:
            frame: Aggregated rows.
            calls: Shared operation log.
        """
        self._frame = frame
        self._calls = calls

    def collect(self) -> list[tuple[Any, ...]]:
        """Record collection and return the aggregated rows as tuples.

        Returns:
            One tuple per aggregated row.
        """
        self._calls.append(("collect", None))
        return [tuple(row) for row in self._frame.itertuples(index=False, name=None)]


class FakeFrame:
    """Fake Spark DataFrame recording operations and evaluating simple filters."""

    def __init__(
        self,
        frame: pd.DataFrame,
        calls: list[tuple[str, Any]],
        spark: FakeSpark | None = None,
    ) -> None:
        """Store the backing rows and the shared call log.

        Args:
            frame: Backing rows.
            calls: Shared operation log.
            spark: Owning fake session, when available.
        """
        self._frame = frame.copy()
        self._calls = calls
        self._spark = spark

    def filter(self, condition: str) -> FakeFrame:
        """Record and apply one filter predicate.

        Args:
            condition: Predicate string.

        Returns:
            A new fake frame with the filtered rows.
        """
        self._calls.append(("filter", condition))
        return FakeFrame(apply_condition(self._frame, condition), self._calls, self._spark)

    def where(self, condition: str) -> FakeFrame:
        """Alias for :meth:`filter`.

        Args:
            condition: Predicate string.

        Returns:
            A new fake frame with the filtered rows.
        """
        return self.filter(condition)

    def select(self, *columns: str) -> FakeFrame:
        """Record a column projection and return the selected frame.

        Args:
            columns: Column names to keep.

        Returns:
            A new fake frame with only the selected columns.
        """
        self._calls.append(("select", tuple(columns)))
        return FakeFrame(self._frame.loc[:, list(columns)], self._calls, self._spark)

    def agg(self, spec: Mapping[str, str]) -> FakeAggregation:
        """Compute a simple aggregation frame without a Spark session.

        Args:
            spec: Mapping from column name to aggregate function.

        Returns:
            A fake aggregated frame.

        Raises:
            AssertionError: If the aggregate function is unsupported.
        """
        self._calls.append(("agg", dict(spec)))
        output: dict[str, list[Any]] = {}
        for column, function in spec.items():
            if function != "max":
                raise AssertionError(f"unsupported fake aggregate: {function}")
            output[f"max({column})"] = [self._frame[column].max()]
        return FakeAggregation(pd.DataFrame(output), self._calls)

    def toPandas(self) -> pd.DataFrame:
        """Record collection and return a copy of the backing rows.

        Returns:
            The collected rows.
        """
        self._calls.append(("toPandas", None))
        return self._frame.copy()


class FakeReader:
    """Fake Spark table reader backed by a table mapping."""

    def __init__(self, spark: FakeSpark) -> None:
        """Bind the reader to its fake session.

        Args:
            spark: Owning fake session.
        """
        self._spark = spark
        self.calls: list[tuple[str, Any]] = []

    def table(self, name: str) -> FakeFrame:
        """Return a fake DataFrame for one registered table.

        Args:
            name: Table name.

        Returns:
            The fake DataFrame.

        Raises:
            KeyError: If the table is not registered.
        """
        if name not in self._spark.tables:
            raise KeyError(name)
        return FakeFrame(self._spark.tables[name], self.calls, self._spark)


class FakeCatalog:
    """Fake Spark catalog reporting registered tables."""

    def __init__(self, spark: FakeSpark) -> None:
        """Bind the catalog to its fake session.

        Args:
            spark: Owning fake session.
        """
        self._spark = spark

    def tableExists(self, table: str) -> bool:
        """Return whether the fake session knows the table.

        Args:
            table: Table name.

        Returns:
            ``True`` when the table exists.
        """
        return table in self._spark.existing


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


class FakeWriteOperation:
    """Fake Spark writer recording one ``saveAsTable`` call."""

    def __init__(self, frame: pd.DataFrame, spark: FakeSpark, schema: Any = None) -> None:
        """Initialize the write record.

        Args:
            frame: Rows being written.
            spark: Owning fake session.
            schema: Optional schema passed to ``createDataFrame``.
        """
        self._spark = spark
        self.record: dict[str, Any] = {
            "rows": frame.copy(),
            "schema": schema,
            "format": None,
            "mode": None,
            "options": {},
            "partition_by": (),
            "table": None,
        }

    def format(self, value: str) -> FakeWriteOperation:
        """Record the target format.

        Args:
            value: Format name.

        Returns:
            This writer.
        """
        self.record["format"] = value
        return self

    def mode(self, value: str) -> FakeWriteOperation:
        """Record the write mode.

        Args:
            value: Write mode.

        Returns:
            This writer.
        """
        self.record["mode"] = value
        return self

    def option(self, key: str, value: str) -> FakeWriteOperation:
        """Record one write option.

        Args:
            key: Option name.
            value: Option value.

        Returns:
            This writer.
        """
        options: dict[str, str] = self.record["options"]
        options[key] = value
        return self

    def partitionBy(self, *columns: str) -> FakeWriteOperation:
        """Record the partition columns.

        Args:
            columns: Partition columns.

        Returns:
            This writer.
        """
        self.record["partition_by"] = tuple(columns)
        return self

    def saveAsTable(self, name: str) -> None:
        """Record the table name and mark the table present.

        Args:
            name: Target table.
        """
        self.record["table"] = name
        self._spark.writes.append(self.record)
        self._spark.existing.add(name)


class FakeWriteFrame:
    """Fake DataFrame returned by ``createDataFrame``."""

    def __init__(self, frame: pd.DataFrame, spark: FakeSpark, schema: Any = None) -> None:
        """Initialize the created frame.

        Args:
            frame: Rows.
            spark: Owning fake session.
            schema: Optional schema.
        """
        self._frame = frame
        self._spark = spark
        self.write = FakeWriteOperation(frame, spark, schema)

    def createOrReplaceTempView(self, name: str) -> None:
        """Record a temporary view.

        Args:
            name: View name.
        """
        self._spark.temp_views.append((name, self._frame))


class FakeSqlResult:
    """Fake SQL result exposing ``collect``."""

    def collect(self) -> list[Any]:
        """Return no rows.

        Returns:
            An empty list.
        """
        return []


class FakeSpark:
    """Fake Spark session exposing the narrow read/write/sql surface."""

    def __init__(
        self,
        tables: Mapping[str, pd.DataFrame] | None = None,
        existing: Sequence[str] | None = None,
    ) -> None:
        """Initialize the fake session.

        Args:
            tables: Table name to rows mapping.
            existing: Explicit existing-table names; defaults to ``tables``.
        """
        self.tables: dict[str, pd.DataFrame] = {
            str(name): frame.copy() for name, frame in (tables or {}).items()
        }
        self.existing: set[str] = (
            set(self.tables) if existing is None else {str(name) for name in existing}
        )
        self.read = FakeReader(self)
        self.catalog = FakeCatalog(self)
        self.conf = FakeConf()
        self.queries: list[str] = []
        self.writes: list[dict[str, Any]] = []
        self.temp_views: list[tuple[str, pd.DataFrame]] = []
        self.created: list[FakeWriteFrame] = []

    def sql(self, query: str) -> FakeSqlResult:
        """Record SQL and return an empty result.

        Args:
            query: SQL text.

        Returns:
            A fake empty result.
        """
        self.queries.append(query)
        return FakeSqlResult()

    def createDataFrame(self, data: Any, schema: Any = None) -> FakeWriteFrame:
        """Build a fake writable DataFrame.

        Args:
            data: Rows as a DataFrame or row sequence.
            schema: Optional schema.

        Returns:
            The fake writable frame.
        """
        frame: pd.DataFrame = data.copy() if isinstance(data, pd.DataFrame) else pd.DataFrame(data)
        created: FakeWriteFrame = FakeWriteFrame(frame, self, schema)
        self.created.append(created)
        return created


class FakeLogger:
    """Fake MLflow logger recording runs, params, metrics and tags."""

    def __init__(self) -> None:
        """Initialize the recorded state."""
        self.experiments: list[str] = []
        self.runs: list[dict[str, Any]] = []
        self._active: list[dict[str, Any]] = []

    def set_experiment(self, experiment: str) -> None:
        """Record the selected experiment.

        Args:
            experiment: Experiment name.
        """
        self.experiments.append(experiment)

    @contextlib.contextmanager
    def start_run(self, *, run_name: str | None = None) -> Iterator[Any]:
        """Start a fake run context.

        Args:
            run_name: Optional run name.

        Returns:
            An iterator yielding an object with ``info.run_id``.
        """
        run_id: str = f"run-{len(self.runs) + 1}"
        record: dict[str, Any] = {
            "run_id": run_id,
            "run_name": run_name,
            "params": {},
            "metrics": {},
            "tags": {},
        }
        self.runs.append(record)
        self._active.append(record)
        try:
            yield SimpleNamespace(info=SimpleNamespace(run_id=run_id))
        finally:
            self._active.pop()

    def log_params(self, params: Mapping[str, Any]) -> None:
        """Record run parameters.

        Args:
            params: Parameter mapping.
        """
        self._active[-1]["params"].update(dict(params))

    def log_metric(self, key: str, value: float) -> None:
        """Record one run metric.

        Args:
            key: Metric name.
            value: Metric value.
        """
        self._active[-1]["metrics"][key] = value

    def log_metrics(self, metrics: Mapping[str, float]) -> None:
        """Record several run metrics.

        Args:
            metrics: Metric mapping.
        """
        self._active[-1]["metrics"].update(dict(metrics))

    def set_tag(self, key: str, value: Any) -> None:
        """Record one run tag.

        Args:
            key: Tag name.
            value: Tag value.
        """
        self._active[-1]["tags"][key] = value


class FakeClient:
    """Fake MLflow registry client recording stages, tags and aliases."""

    def __init__(
        self,
        *,
        production_exists: bool = False,
        alias_error: Exception | None = None,
        stage_error: Exception | None = None,
        versions: Sequence[Any] = (),
    ) -> None:
        """Initialize the fake registry state.

        Args:
            production_exists: Whether ``get_latest_versions`` reports Production.
            alias_error: Exception raised by alias assignment.
            stage_error: Exception raised by stage transitions.
            versions: Model versions returned by ``search_model_versions``.
        """
        self.production_exists = production_exists
        self.alias_error = alias_error
        self.stage_error = stage_error
        self.versions = list(versions)
        self.aliases: list[tuple[str, str, int | str]] = []
        self.stages: list[tuple[int | str, str, bool]] = []
        self.tags: list[tuple[int | str, str, str]] = []

    def transition_model_version_stage(
        self,
        name: str,
        version: int | str,
        stage: str,
        archive_existing_versions: bool = False,
    ) -> Any:
        """Record a stage transition.

        Args:
            name: Registered model name.
            version: Model version.
            stage: Target stage.
            archive_existing_versions: Whether existing versions are archived.

        Returns:
            A simple version object.

        Raises:
            Exception: Configured stage failure.
        """
        if self.stage_error is not None:
            raise self.stage_error
        del name
        self.stages.append((version, stage, archive_existing_versions))
        return SimpleNamespace(current_stage=stage)

    def set_model_version_tag(self, name: str, version: int | str, key: str, value: str) -> None:
        """Record a version tag.

        Args:
            name: Registered model name.
            version: Model version.
            key: Tag name.
            value: Tag value.
        """
        del name
        self.tags.append((version, key, value))

    def get_latest_versions(self, name: str, stages: list[str] | None = None) -> list[Any]:
        """Return fake latest versions.

        Args:
            name: Registered model name.
            stages: Requested stages.

        Returns:
            A synthetic Production version when configured.
        """
        del name, stages
        return [SimpleNamespace(version=1)] if self.production_exists else []

    def search_model_versions(self, filter_string: str) -> list[Any]:
        """Return configured model versions.

        Args:
            filter_string: MLflow filter string.

        Returns:
            The configured versions.
        """
        del filter_string
        return list(self.versions)

    def set_registered_model_alias(self, name: str, alias: str, version: int | str) -> None:
        """Record an alias assignment.

        Args:
            name: Registered model name.
            alias: Alias name.
            version: Model version.

        Raises:
            Exception: Configured alias failure.
        """
        if self.alias_error is not None:
            raise self.alias_error
        self.aliases.append((name, alias, version))


class FakeLoadedModel:
    """Fake loaded champion recording the prediction horizon."""

    def __init__(self) -> None:
        """Initialize the recorded horizons and model mapping."""
        self.horizons: list[int] = []
        self.models_: dict[str, object] = {"model": object()}

    def predict(self, h: int, level: list[int] | None = None) -> pd.DataFrame:
        """Record ``h`` and return ``h`` placeholder rows.

        Args:
            h: Requested horizon.
            level: Ignored interval levels.

        Returns:
            A frame with ``h`` rows.
        """
        del level
        self.horizons.append(h)
        return pd.DataFrame({"value": [1.0] * h})


class FakeFlavor:
    """Fake mlforecast flavor recording log and load calls."""

    def __init__(
        self,
        *,
        registered_version: int | None = 7,
        loaded_models: Mapping[str, Any] | None = None,
        default_model: Any | None = None,
    ) -> None:
        """Initialize the fake flavor.

        Args:
            registered_version: Version returned by ``log_model``.
            loaded_models: Model URI to loaded model mapping.
            default_model: Fallback loaded model.
        """
        self.registered_version = registered_version
        self.loaded_models: dict[str, Any] = dict(loaded_models or {})
        self.default_model = default_model
        self.logged: list[dict[str, Any]] = []
        self.loaded_uris: list[str] = []

    def log_model(self, *, model: Any, artifact_path: str, registered_model_name: str) -> Any:
        """Record a model registration and return its version.

        Args:
            model: Fitted model.
            artifact_path: Artifact path.
            registered_model_name: Registered model name.

        Returns:
            An object with ``registered_model_version``.
        """
        self.logged.append(
            {
                "model": model,
                "artifact_path": artifact_path,
                "registered_model_name": registered_model_name,
            }
        )
        return SimpleNamespace(registered_model_version=self.registered_version)

    def load_model(self, *, model_uri: str) -> Any:
        """Record a load and return the configured model.

        Args:
            model_uri: Model URI.

        Returns:
            The configured loaded model.
        """
        self.loaded_uris.append(model_uri)
        if model_uri in self.loaded_models:
            return self.loaded_models[model_uri]
        if self.default_model is not None:
            return self.default_model
        return SimpleNamespace(models_={"model": object()})


class FakeFittedForecast:
    """Fake fitted forecast predicting validation rows with a controlled error."""

    def __init__(self, frame: pd.DataFrame, model_name: str, offset: float) -> None:
        """Store the validation frame and error offset.

        Args:
            frame: Validation rows with ``unique_id``, ``ds`` and ``y``.
            model_name: Prediction column name.
            offset: Error added to the actual value.
        """
        self.frame = frame
        self.model_name = model_name
        self.offset = offset
        self.models_: dict[str, object] = {model_name: object()}

    def predict(self, h: int, level: list[int] | None = None) -> pd.DataFrame:
        """Return ``h`` validation rows per series shifted by the offset.

        Args:
            h: Requested horizon; must match the validation row count per series.
            level: Ignored interval levels.

        Returns:
            Rows with ``unique_id``, ``ds`` and the model column.
        """
        del level
        counts: pd.Series = self.frame.groupby("unique_id")["ds"].count()
        assert bool((counts == h).all())
        result: pd.DataFrame = self.frame.loc[:, ["unique_id", "ds", "y"]].copy()
        result[self.model_name] = result["y"] + self.offset
        return result


class FakeAutoForecast:
    """Fake AutoMLForecast carrying fitted families and selected configs."""

    def __init__(
        self,
        families: Mapping[str, FakeFittedForecast],
        selected: Mapping[str, dict[str, Any]],
    ) -> None:
        """Store the fitted family forecasts and selected configurations.

        Args:
            families: Family name to fitted forecast.
            selected: Family name to selected configuration.
        """
        self.models_: dict[str, Any] = dict(families)
        self.results_: dict[str, Any] = {
            name: SimpleNamespace(best_trial=SimpleNamespace(user_attrs={"config": dict(config)}))
            for name, config in selected.items()
        }


def make_selection_fit(raw_series: pd.DataFrame, config: ForecastConfig) -> Any:
    """Build a selection fit function over the known validation window.

    Args:
        raw_series: Full hourly channel frame.
        config: Forecast configuration selecting the split scheme.

    Returns:
        A callable matching ``fit_selection``.
    """

    def fit(train: pd.DataFrame, fit_config: ForecastConfig, budget: Any) -> FakeAutoForecast:
        """Return fake families with different validation errors.

        Args:
            train: Training rows (ignored).
            fit_config: Forecast configuration.
            budget: Tuning budget (ignored).

        Returns:
            A fake AutoMLForecast.
        """
        del train, fit_config, budget
        scheme_name: str = config.selection.schemes[0]
        scheme: SplitScheme = config.splits[scheme_name]
        months: pd.Series = raw_series["ds"].dt.strftime("%Y-%m")
        val_frame: pd.DataFrame = raw_series.loc[
            (months >= scheme.val_start) & (months <= scheme.val_end)
        ].copy()
        families: dict[str, FakeFittedForecast] = {
            "good": FakeFittedForecast(val_frame, "good_model", 1.0),
            "bad": FakeFittedForecast(val_frame, "bad_model", 50.0),
        }
        selected: dict[str, dict[str, Any]] = {
            "good": {"mlf_init_params": {"lags": [24]}},
            "bad": {"mlf_init_params": {"lags": [24, 168]}},
        }
        return FakeAutoForecast(families, selected)

    return fit


def make_champion(family: str) -> Any:
    """Build a tiny fake champion exposing ``models_``.

    Args:
        family: Fitted model family key.

    Returns:
        A fake forecast object.
    """
    return SimpleNamespace(models_={f"{family}_model": object()})


def configured_metric_config() -> ForecastConfig:
    """Build a compact config with a non-default selection objective.

    Returns:
        A configuration whose selection scores WAPE across the day level with
        MINT OLS reconciliation.
    """
    base: ForecastConfig = small_config()
    return replace(
        base,
        selection=replace(
            base.selection,
            primary_metric="wape",
            levels=("day",),
            reconciliation=("mint_ols",),
        ),
    )


def test_load_interval_residuals_filters_and_prunes_before_collection() -> None:
    """Serving residuals are filtered by version/method and pruned before ``toPandas``."""
    frame: pd.DataFrame = pd.DataFrame(
        {
            "model_version": ["5", "5", "5", "4"],
            "interval_method": [
                "origin_bootstrap_v1",
                "origin_bootstrap_v1",
                "legacy",
                "origin_bootstrap_v1",
            ],
            "origin": pd.to_datetime(
                ["2026-01-01", "2026-01-08", "2026-01-15", "2026-01-01"], utc=True
            ),
            "series": ["yellow", "yellow", "yellow", "yellow"],
            "h": [1, 1, 1, 1],
            "residual": [1.0, 2.0, 3.0, 4.0],
            "run_id": ["run-a", "run-b", "run-c", "run-d"],
            "extra": ["x", "y", "z", "w"],
        }
    )
    spark: FakeSpark = FakeSpark({"forecast_interval_residuals": frame})
    loaded: Any = load_interval_residuals(
        spark,
        table="forecast_interval_residuals",
        model_version="5",
        interval_method="origin_bootstrap_v1",
    )
    assert loaded.calibration_run_id == "run-a"
    assert loaded.residuals is not None
    assert tuple(loaded.residuals.columns) == ("origin", "series", "h", "residual")
    assert loaded.residuals["residual"].tolist() == [1.0, 2.0]
    assert spark.read.calls[0][0] == "filter"
    assert "model_version = '5'" in spark.read.calls[0][1]
    assert "interval_method = 'origin_bootstrap_v1'" in spark.read.calls[0][1]
    assert spark.read.calls[1] == ("select", INTERVAL_RESIDUAL_SERVING_COLUMNS)
    assert spark.read.calls[-1][0] == "toPandas"


def test_load_interval_residuals_returns_empty_when_table_absent() -> None:
    """Serving gracefully handles a missing residual table."""
    spark: FakeSpark = FakeSpark({}, existing=[])
    loaded: Any = load_interval_residuals(
        spark,
        table="forecast_interval_residuals",
        model_version="5",
        interval_method="origin_bootstrap_v1",
    )
    assert loaded.residuals is None
    assert loaded.calibration_run_id is None
    assert spark.read.calls == []


def test_load_serving_calibration_wires_the_bootstrap_path() -> None:
    """Origin-bootstrap serving uses filtered residuals and an empty calibration frame."""
    residuals: pd.DataFrame = pd.DataFrame(
        {
            "model_version": ["5"],
            "interval_method": ["origin_bootstrap_v1"],
            "origin": pd.to_datetime(["2026-01-01"], utc=True),
            "series": ["yellow"],
            "h": [1],
            "residual": [1.5],
            "run_id": ["run-a"],
        }
    )
    spark: FakeSpark = FakeSpark(
        {
            "forecast_interval_residuals": residuals,
            "forecast_calibration": pd.DataFrame({"unique_id": ["unused"]}),
        }
    )
    state: Any = load_serving_calibration(
        spark,
        interval_method="origin_bootstrap_v1",
        serving_version="5",
        residuals_table="forecast_interval_residuals",
        calibration_table="forecast_calibration",
    )
    assert list(state.calibration.columns) == ["unique_id", "ds", "y", "y_hat"]
    assert state.calibration.empty
    assert state.calibration_run_id == "run-a"
    assert state.interval_residuals is not None
    assert state.interval_residuals["residual"].tolist() == [1.5]
    assert [call[0] for call in spark.read.calls] == ["filter", "select", "toPandas"]


def test_load_serving_calibration_reads_legacy_calibration() -> None:
    """Legacy serving reads ``forecast_calibration`` and parses UTC timestamps."""
    calibration: pd.DataFrame = pd.DataFrame(
        {
            "unique_id": ["yellow", "yellow"],
            "ds": ["2026-01-01 00:00:00", "2026-01-01 01:00:00"],
            "y": [1.0, 2.0],
            "y_hat": [0.9, 2.1],
        }
    )
    spark: FakeSpark = FakeSpark({"forecast_calibration": calibration})
    state: Any = load_serving_calibration(
        spark,
        interval_method="legacy",
        serving_version="5",
        residuals_table="forecast_interval_residuals",
        calibration_table="forecast_calibration",
    )
    assert state.interval_residuals is None
    assert state.calibration_run_id is None
    assert str(state.calibration["ds"].dt.tz) == "UTC"
    assert spark.read.calls == [("toPandas", None)]


def test_select_serving_configuration_fallbacks() -> None:
    """Serving resolves model URI, reconciliation, version and interval method."""
    summary: dict[str, Any] = {
        "reconciliation": "mint_ols",
        "interval_method": "origin_bootstrap_v1",
        "champion": {
            "model_uri": "models:/demand/5",
            "registered_version": 5,
        },
    }
    selected: Any = select_serving_configuration(
        summary,
        default_model_uri="models:/demand/Production",
        default_reconciliation="bottom_up",
    )
    assert selected.model_uri == "models:/demand/5"
    assert selected.reconciliation == "mint_ols"
    assert selected.serving_version == "5"
    assert selected.interval_method == "origin_bootstrap_v1"
    empty: Any = select_serving_configuration(
        {},
        default_model_uri="models:/demand/Production",
        default_reconciliation="bottom_up",
    )
    assert empty.model_uri == "models:/demand/Production"
    assert empty.reconciliation == "bottom_up"
    assert empty.serving_version == ""
    assert empty.interval_method == "legacy"


def test_serving_summaries_preserve_issued_and_skip_fields() -> None:
    """Serving summaries keep the documented fields and lag alert."""
    origin: datetime = datetime(2026, 8, 1, 12, tzinfo=UTC)
    issued_at: datetime = datetime(2026, 8, 1, 12, 5, tzinfo=UTC)
    issued: Watermark = Watermark(
        origin=origin,
        data_through=datetime(2026, 8, 1, 9, tzinfo=UTC),
        issued_at=issued_at,
        status="issued",
        lag_minutes=95,
        run_id="run-1",
        lease_owner=None,
        lease_until=None,
        clock_source="wall",
        issued_wall_at=issued_at,
    )
    predictions: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow", "yellow", "green", "total"],
            "level": ["hour", "day", "hour", "hour"],
        }
    )
    summary: dict[str, Any] = build_serving_issued_summary(
        origin_sql="2026-08-01 12:00:00",
        last_finalized=pd.Timestamp("2026-08-01 09:00", tz="UTC"),
        issued_at=issued_at,
        issued_wall_at=issued_at,
        clock_source="wall",
        issued=issued,
        lag_alert_minutes=90,
        run_id="run-1",
        model_uri="models:/demand@champion",
        reconciliation="bottom_up",
        interval_method="origin_bootstrap_v1",
        calibration_run_id="cal-1",
        predictions=predictions,
        missing_counts={"yellow": 0},
        finished_at=issued.issued_at,
    )
    assert summary["status"] == "issued"
    assert summary["lag_alert"] is True
    assert summary["rows"] == 4
    assert summary["level_counts"] == {"day": 1, "hour": 3}
    assert summary["series"] == 3
    assert summary["calibration_run_id"] == "cal-1"
    assert summary["finished_at"] == issued.issued_at.isoformat()
    skip: dict[str, Any] = build_serving_skip_summary(
        reason="origin already issued or a live lease is held",
        origin_sql="2026-08-01 12:00:00",
        last_finalized=pd.Timestamp("2026-08-01 09:00", tz="UTC"),
        clock_source="wall",
        issued_wall_at=issued_at,
        run_id="run-2",
        now=issued_at,
        existing=issued,
        include_existing=True,
    )
    assert skip["status"] == "skipped"
    assert skip["existing_status"] == "issued"
    assert skip["lease_owner"] is None
    lost: dict[str, Any] = build_serving_skip_summary(
        reason="another run claimed this origin lease",
        origin_sql="2026-08-01 12:00:00",
        last_finalized=pd.Timestamp("2026-08-01 09:00", tz="UTC"),
        clock_source="wall",
        issued_wall_at=issued_at,
        run_id="run-2",
        now=issued_at,
        existing=None,
        include_existing=False,
    )
    assert "existing_status" not in lost
    assert lost["run_id"] == "run-2"
    failure: dict[str, Any] = build_failure_summary(
        ValueError("boom"),
        origin_sql="2026-08-01 12:00:00",
        data_through="2026-08-01T09:00:00+00:00",
        run_id="run-1",
        finished_at=issued_at,
    )
    assert failure == {
        "status": "failed",
        "origin": "2026-08-01 12:00:00",
        "data_through": "2026-08-01T09:00:00+00:00",
        "error": "boom",
        "run_id": "run-1",
        "finished_at": issued_at.isoformat(),
    }


def test_summary_json_roundtrip(tmp_path: Path) -> None:
    """Summary helpers write and read JSON and tolerate a missing file.

    Args:
        tmp_path: Temporary directory for the summary file.
    """
    path: str = str(tmp_path / "summary.json")
    assert load_summary_json(path) == {}
    write_summary_json(path, {"status": "ok", "value": 3})
    assert load_summary_json(path) == {"status": "ok", "value": 3}


def test_run_selection_ranks_the_lower_error_family() -> None:
    """Selection evaluates both families, logs runs and picks the winner."""
    config: ForecastConfig = small_config()
    raw_series: pd.DataFrame = hourly_channel_frame()
    fit_fn: Any = make_selection_fit(raw_series, config)
    logger: FakeLogger = FakeLogger()
    result: Any = run_selection(
        config,
        raw_series,
        config.tuning["smoke"],
        logger=logger,
        experiment="demand",
        smoke=True,
        fit_fn=fit_fn,
    )
    assert result.best_family == "good"
    assert result.best_scheme_name == "A"
    assert result.best_reconciliation == "bottom_up"
    assert result.best["family"] == "good"
    assert set(result.val_predictions) == {("A", "good"), ("A", "bad")}
    assert result.selected_configs[("A", "bad")]["mlf_init_params"]["lags"] == [24, 168]
    assert logger.experiments == ["demand"]
    assert len(logger.runs) == 2
    assert all(run["tags"]["stage"] == "selection" for run in logger.runs)
    assert all("selection_score" in result.report.columns for _ in [0])
    assert list(result.report["family"]) == ["good", "bad"]


def test_fit_champion_uses_the_weekly_lag_candidate_when_better(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The candidate wins on the configured selection score even when base MASE loses.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    config: ForecastConfig = configured_metric_config()
    raw_series: pd.DataFrame = hourly_channel_frame()
    val_frame: pd.DataFrame = (
        filter_for_metrics(window_frame(config.splits["A"], raw_series, "val"))
        .loc[:, ["unique_id", "ds", "y"]]
        .reset_index(drop=True)
    )
    calls: list[str] = []
    recorded: dict[str, Any] = {}
    real_evaluate: Any = evaluate_reconciliation_levels
    real_reconcile: Any = reconcile_validation_predictions

    def recording_evaluate(*args: Any, **kwargs: Any) -> dict[str, float]:
        """Record the configured selection objective and delegate.

        Args:
            *args: Positional arguments of the scoring call.
            **kwargs: Keyword arguments of the scoring call.

        Returns:
            The real selection metrics.
        """
        recorded["evaluate_kwargs"] = dict(kwargs)
        return real_evaluate(*args, **kwargs)

    def recording_reconcile(*args: Any, **kwargs: Any) -> pd.DataFrame:
        """Record the reconciliation method and delegate.

        Args:
            *args: Positional arguments of the reconciliation call.
            **kwargs: Keyword arguments of the reconciliation call.

        Returns:
            The real reconciled predictions.
        """
        recorded["reconcile_method"] = kwargs.get("method")
        return real_reconcile(*args, **kwargs)

    monkeypatch.setattr(
        "fabric_forecast.orchestration.evaluate_reconciliation_levels", recording_evaluate
    )
    monkeypatch.setattr(
        "fabric_forecast.orchestration.reconcile_validation_predictions", recording_reconcile
    )

    def fit_final_fn(
        train_and_val: pd.DataFrame, config_arg: ForecastConfig, budget: Any, **kwargs: Any
    ) -> Any:
        """Return the initial champion without the weekly lag.

        Args:
            train_and_val: Refit rows.
            config_arg: Forecast configuration.
            budget: Tuning budget.
            kwargs: Selection keywords.

        Returns:
            A fake champion.
        """
        del train_and_val, config_arg, budget, kwargs
        calls.append("final")
        return make_champion("model")

    def fit_candidate_fn(
        train: pd.DataFrame,
        config_arg: ForecastConfig,
        estimator: Any,
        *,
        budget: Any | None = None,
    ) -> Any:
        """Return a calibrated weekly-lag candidate and record the fit frame size.

        Args:
            train: Candidate training rows.
            config_arg: Forecast configuration.
            estimator: Estimator cloned from the champion.
            budget: Tuning budget.

        Returns:
            A fake weekly-lag forecast over the validation window.
        """
        del config_arg, estimator, budget
        calls.append(f"candidate:{len(train)}")
        return FakeFittedForecast(val_frame, "weekly_lag", 1.0)

    result: Any = fit_champion(
        raw_series,
        config,
        config.tuning["smoke"],
        best={
            "scheme": "A",
            "family": "good",
            "reconciliation": "mint_ols",
            "mase_mean": 0.0,
            "selection_score": 1.0,
        },
        best_selected={"mlf_init_params": {"lags": [24]}},
        fit_final_fn=fit_final_fn,
        fit_candidate_fn=fit_candidate_fn,
    )
    assert result.candidate_used is True
    assert result.weekly is True
    assert result.champion_name == "weekly_lag"
    assert calls[0] == "final"
    assert len([call for call in calls if call.startswith("candidate:")]) == 2
    assert recorded["evaluate_kwargs"]["primary_metric"] == "wape"
    assert recorded["evaluate_kwargs"]["levels"] == ("day",)
    assert recorded["reconcile_method"] == "mint_ols"


def test_fit_champion_keeps_the_selected_champion_when_candidate_is_worse() -> None:
    """The candidate loses on the configured selection score even when base MASE wins."""
    config: ForecastConfig = configured_metric_config()
    raw_series: pd.DataFrame = hourly_channel_frame()
    val_frame: pd.DataFrame = (
        filter_for_metrics(window_frame(config.splits["A"], raw_series, "val"))
        .loc[:, ["unique_id", "ds", "y"]]
        .reset_index(drop=True)
    )
    calls: list[str] = []

    def fit_final_fn(
        train_and_val: pd.DataFrame, config_arg: ForecastConfig, budget: Any, **kwargs: Any
    ) -> Any:
        """Return the initial champion.

        Args:
            train_and_val: Refit rows.
            config_arg: Forecast configuration.
            budget: Tuning budget.
            kwargs: Selection keywords.

        Returns:
            A fake champion.
        """
        del train_and_val, config_arg, budget, kwargs
        calls.append("final")
        return make_champion("model")

    def fit_candidate_fn(
        train: pd.DataFrame,
        config_arg: ForecastConfig,
        estimator: Any,
        *,
        budget: Any | None = None,
    ) -> Any:
        """Return a weekly-lag candidate over the validation window.

        Args:
            train: Candidate training rows.
            config_arg: Forecast configuration.
            estimator: Estimator cloned from the champion.
            budget: Tuning budget.

        Returns:
            A fake weekly-lag forecast over the validation window.
        """
        del config_arg, estimator, budget
        calls.append(f"candidate:{len(train)}")
        return FakeFittedForecast(val_frame, "weekly_lag", 5.0)

    result: Any = fit_champion(
        raw_series,
        config,
        config.tuning["smoke"],
        best={
            "scheme": "A",
            "family": "good",
            "reconciliation": "mint_ols",
            "mase_mean": 1e9,
            "selection_score": 0.0,
        },
        best_selected={"mlf_init_params": {"lags": [24]}},
        fit_final_fn=fit_final_fn,
        fit_candidate_fn=fit_candidate_fn,
    )
    assert result.candidate_used is False
    assert result.weekly is False
    assert result.champion_name == "model_model"
    assert calls[0] == "final"
    assert len([call for call in calls if call.startswith("candidate:")]) == 1


def test_register_champion_logs_and_resolves_the_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Registration logs the final run, tags the version and runs the load check.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    config: ForecastConfig = replace(small_config(), raw_steps=200)
    logged: list[dict[str, Any]] = []

    def fake_calibration(
        champion: Any,
        frame: pd.DataFrame,
        *,
        model_name: str,
        weeks: int,
    ) -> pd.DataFrame:
        """Return a tiny calibration frame and record its inputs.

        Args:
            champion: Fitted champion.
            frame: Train+val rows.
            model_name: Model column name.
            weeks: Calibration weeks.

        Returns:
            A calibration frame.
        """
        del champion, frame, model_name, weeks
        logged.append({"called": True})
        return pd.DataFrame(
            {
                "unique_id": ["yellow"],
                "ds": [pd.Timestamp("2026-02-01", tz="UTC")],
                "y": [1.0],
                "y_hat": [1.1],
            }
        )

    monkeypatch.setattr("fabric_forecast.orchestration.build_calibration_frame", fake_calibration)
    logger: FakeLogger = FakeLogger()
    loaded_model: FakeLoadedModel = FakeLoadedModel()
    flavor: FakeFlavor = FakeFlavor(registered_version=9, default_model=loaded_model)
    client: FakeClient = FakeClient()
    train_and_val: pd.DataFrame = hourly_channel_frame()
    result: Any = register_champion(
        make_champion("model"),
        train_and_val,
        config,
        champion_name="model_model",
        best={"scheme": "A", "family": "good", "mase_mean": 1.0, "selection_score": 2.0},
        best_scheme_name="A",
        best_family="good",
        best_reconciliation="bottom_up",
        best_selected={"mlf_init_params": {"lags": [24, 168]}},
        weekly=True,
        candidate_used=False,
        smoke=True,
        logger=logger,
        flavor=flavor,
        client=client,
        registered_model="demand",
    )
    assert result.version == 9
    assert result.candidate_uri == "models:/demand/9"
    assert result.run_id == "run-1"
    assert result.load_check_rows == 200
    assert loaded_model.horizons == [200]
    assert len(result.calibration) == 1
    assert logged == [{"called": True}]
    assert len(logger.runs) == 1
    params: dict[str, Any] = logger.runs[0]["params"]
    assert params["scheme"] == "A"
    assert params["model"] == "model_model"
    assert params["weekly_lag"] == "True"
    assert logger.runs[0]["metrics"]["load_check_rows"] == 200.0
    assert logger.runs[0]["metrics"]["calibration_rows"] == 1.0
    assert ("reconciliation", "bottom_up") in [(key, value) for _, key, value in client.tags]
    assert flavor.logged[0]["registered_model_name"] == "demand"


def test_build_baseline_rows_persists_versioned_monitoring_baseline() -> None:
    """The validation baseline carries the version, URI, run and hour level."""
    config: ForecastConfig = small_config()
    raw_series: pd.DataFrame = hourly_channel_frame()
    history: pd.DataFrame = filter_for_metrics(raw_series)
    history = cross_sectional_frame(
        history.loc[:, ["unique_id", "ds", "y"]], value_cols=("y",)
    ).rename(columns={"unique_id": "series"})
    baseline_source: pd.DataFrame = attach_lag7_baseline(history)
    months: pd.Series = raw_series["ds"].dt.strftime("%Y-%m")
    val_frame: pd.DataFrame = raw_series.loc[months == "2026-02"].copy()
    val_predictions: pd.DataFrame = val_frame.assign(y_hat=val_frame["y"] * 0.9)
    stamp: pd.Timestamp = pd.Timestamp("2026-04-01 00:00", tz="UTC")
    result: Any = build_baseline_rows(
        raw_series,
        baseline_source,
        config,
        scheme_name="A",
        val_predictions=val_predictions,
        reconciliation="bottom_up",
        version=5,
        candidate_uri="models:/demand/5",
        run_id="run-1",
        created_at=stamp,
    )
    rows: pd.DataFrame = result.baseline_rows
    assert not rows.empty
    assert set(rows["series"]) == {"total", *SERVICES}
    assert (rows["level"] == "hour").all()
    assert (rows["registered_version"] == "5").all()
    assert (rows["model_uri"] == "models:/demand/5").all()
    assert (rows["run_id"] == "run-1").all()
    assert (rows["created_at"] == stamp).all()
    assert result.candidate_r == pytest.approx(float(rows["r0"].mean()))


def test_write_baseline_table_merges_into_an_existing_table() -> None:
    """Existing baseline tables receive a keyed MERGE."""
    spark: FakeSpark = FakeSpark({"forecast_monitoring_baseline": pd.DataFrame()})
    rows: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow"],
            "r0": [0.5],
            "level": ["hour"],
            "registered_version": ["5"],
        }
    )
    write_baseline_table(spark, rows, table="forecast_monitoring_baseline")
    assert spark.queries
    assert "MERGE INTO forecast_monitoring_baseline AS target" in spark.queries[0]
    assert "target.registered_version = source.registered_version" in spark.queries[0]
    assert spark.temp_views


def test_evaluate_august_holdout_records_pending_status() -> None:
    """A short test window logs the pending August run without a walk-forward."""
    config: ForecastConfig = small_config()
    raw_series: pd.DataFrame = hourly_channel_frame(end="2026-03-01")
    train_and_val: pd.DataFrame = raw_series.loc[
        raw_series["ds"].dt.strftime("%Y-%m") <= "2026-02"
    ].copy()
    baseline_source: pd.DataFrame = pd.DataFrame({"series": [], "ds": [], "y_lag7": []})
    logger: FakeLogger = FakeLogger()
    client: FakeClient = FakeClient()
    flavor: FakeFlavor = FakeFlavor()
    holdout: Any = evaluate_august_holdout(
        raw_series,
        train_and_val,
        baseline_source,
        config,
        make_champion("model"),
        champion_name="model_model",
        scheme_name="A",
        best_scheme_name="A",
        best_family="good",
        candidate_uri="models:/demand/5",
        serving_block={},
        version=5,
        logger=logger,
        client=client,
        flavor=flavor,
        registered_model="demand",
    )
    assert holdout.holdout_available is False
    assert holdout.august_metrics["status"] == "pending"
    assert holdout.challenger_r is None
    assert holdout.champion_r is None
    assert logger.runs[-1]["tags"]["stage"] == "august-pending"
    assert logger.runs[-1]["tags"]["model_uri"] == "models:/demand/5"


def test_evaluate_august_holdout_runs_the_walk_forward() -> None:
    """A full August window scores the challenger and logs its metrics."""
    config: ForecastConfig = small_config()
    raw_series: pd.DataFrame = hourly_channel_frame()
    train_and_val: pd.DataFrame = raw_series.loc[
        raw_series["ds"].dt.strftime("%Y-%m") <= "2026-02"
    ].copy()
    baseline_source: pd.DataFrame = pd.DataFrame({"series": [], "ds": [], "y_lag7": []})
    logger: FakeLogger = FakeLogger()
    client: FakeClient = FakeClient()
    flavor: FakeFlavor = FakeFlavor()
    captured: dict[str, Any] = {}

    def walk_forward_fn(
        model: Any,
        frame: pd.DataFrame,
        august: pd.DataFrame,
        config_arg: ForecastConfig,
        *,
        model_name: str,
    ) -> Any:
        """Record the walk-forward inputs and return fixed metrics.

        Args:
            model: Champion model.
            frame: Train+val rows.
            august: Realized August rows.
            config_arg: Forecast configuration.
            model_name: Model column name.

        Returns:
            A walk-forward result object.
        """
        captured["model"] = model
        captured["model_name"] = model_name
        captured["august_rows"] = len(august)
        return SimpleNamespace(
            predictions=pd.DataFrame(
                {
                    "unique_id": ["yellow"],
                    "ds": [pd.Timestamp("2026-03-02", tz="UTC")],
                    "y": [1.0],
                    "y_hat": [1.1],
                }
            ),
            metrics={"august_mase_mean": 0.5},
        )

    def monitoring_windows_fn(
        predictions: pd.DataFrame,
        actuals: pd.DataFrame,
        baseline_source_frame: pd.DataFrame,
    ) -> pd.DataFrame:
        """Return one synthetic complete window.

        Args:
            predictions: Walk-forward predictions.
            actuals: Realized rows.
            baseline_source_frame: Lag-7 baseline history.

        Returns:
            A window frame accepted by ``aggregate_r_k``.
        """
        del predictions, actuals, baseline_source_frame
        return pd.DataFrame(
            {
                "series": ["yellow"],
                "level": ["hour"],
                "window_start": [pd.Timestamp("2026-03-02", tz="UTC")],
                "hours": [24],
                "actual": [100.0],
                "predicted": [90.0],
                "baseline": [110.0],
                "r_k": [0.8],
                "complete": [True],
            }
        )

    holdout: Any = evaluate_august_holdout(
        raw_series,
        train_and_val,
        baseline_source,
        config,
        make_champion("model"),
        champion_name="model_model",
        scheme_name="A",
        best_scheme_name="A",
        best_family="good",
        candidate_uri="models:/demand/5",
        serving_block={},
        version=5,
        logger=logger,
        client=client,
        flavor=flavor,
        registered_model="demand",
        walk_forward_fn=walk_forward_fn,
        monitoring_windows_fn=monitoring_windows_fn,
    )
    assert holdout.holdout_available is True
    assert holdout.challenger_r == pytest.approx(0.8)
    assert holdout.august_metrics == {"status": "ok", "august_mase_mean": 0.5}
    assert captured["model_name"] == "model_model"
    assert logger.runs[-1]["tags"]["stage"] == "august-walk-forward"
    assert logger.runs[-1]["metrics"]["august_mase_mean"] == 0.5


def test_fit_champion_carries_dst_flags_while_model_inputs_stay_imputed() -> None:
    """The refit keeps imputed inputs and carries DST flags for later filtering."""
    config: ForecastConfig = small_config()
    raw_series: pd.DataFrame = hourly_channel_frame()
    flagged_ds: pd.Timestamp = pd.Timestamp("2026-01-15 12:00", tz="UTC")
    mask: pd.Series = (raw_series["unique_id"] == "yellow") & (raw_series["ds"] == flagged_ds)
    assert int(mask.sum()) == 1
    raw_series.loc[mask, "y"] = 0.0
    raw_series.loc[mask, "is_dst_missing"] = True
    raw_series.loc[mask, "is_dst_fold"] = True
    captured: dict[str, pd.DataFrame] = {}

    def fit_final_fn(
        train_and_val: pd.DataFrame, config_arg: ForecastConfig, budget: Any, **kwargs: Any
    ) -> Any:
        """Capture the model input frame and return a fake champion.

        Args:
            train_and_val: Refit rows.
            config_arg: Forecast configuration.
            budget: Tuning budget.
            kwargs: Selection keywords.

        Returns:
            A fake champion.
        """
        del config_arg, budget, kwargs
        captured["fit"] = train_and_val.copy()
        return make_champion("model")

    result: Any = fit_champion(
        raw_series,
        config,
        config.tuning["smoke"],
        best={"scheme": "A", "family": "good", "mase_mean": 2.0},
        best_selected={"mlf_init_params": {"lags": [24, 168]}},
        fit_final_fn=fit_final_fn,
    )
    fit_input: pd.DataFrame = captured["fit"]
    assert list(fit_input.columns) == ["unique_id", "ds", "y"]
    fit_row: pd.DataFrame = fit_input.loc[
        (fit_input["unique_id"] == "yellow") & (fit_input["ds"] == flagged_ds)
    ]
    assert float(fit_row["y"].iloc[0]) > 0.0
    assert {"is_dst_missing", "is_dst_fold"} <= set(result.train_and_val.columns)
    carried: pd.DataFrame = result.train_and_val.loc[
        (result.train_and_val["unique_id"] == "yellow") & (result.train_and_val["ds"] == flagged_ds)
    ]
    assert bool(carried["is_dst_missing"].iloc[0]) is True
    assert bool(carried["is_dst_fold"].iloc[0]) is True
    assert float(carried["y"].iloc[0]) == float(fit_row["y"].iloc[0])


def test_evaluate_august_holdout_carries_dst_flags_to_the_walk_forward() -> None:
    """The August frame carries flags and imputed values while actuals stay observed."""
    config: ForecastConfig = small_config()
    raw_series: pd.DataFrame = hourly_channel_frame()
    train_and_val: pd.DataFrame = raw_series.loc[
        raw_series["ds"].dt.strftime("%Y-%m") <= "2026-02"
    ].copy()
    flagged_ds: pd.Timestamp = pd.Timestamp("2026-03-10 12:00", tz="UTC")
    mask: pd.Series = (raw_series["unique_id"] == "yellow") & (raw_series["ds"] == flagged_ds)
    assert int(mask.sum()) == 1
    raw_series.loc[mask, "y"] = 0.0
    raw_series.loc[mask, "is_dst_missing"] = True
    baseline_source: pd.DataFrame = pd.DataFrame({"series": [], "ds": [], "y_lag7": []})
    logger: FakeLogger = FakeLogger()
    client: FakeClient = FakeClient()
    flavor: FakeFlavor = FakeFlavor()
    captured: dict[str, pd.DataFrame] = {}

    def walk_forward_fn(
        model: Any,
        frame: pd.DataFrame,
        august: pd.DataFrame,
        config_arg: ForecastConfig,
        *,
        model_name: str,
    ) -> Any:
        """Capture the August frame and return fixed metrics.

        Args:
            model: Champion model.
            frame: Train+val rows.
            august: Realized August rows.
            config_arg: Forecast configuration.
            model_name: Model column name.

        Returns:
            A walk-forward result object.
        """
        del model, frame, config_arg, model_name
        captured["august"] = august.copy()
        return SimpleNamespace(
            predictions=pd.DataFrame(
                {
                    "unique_id": ["yellow"],
                    "ds": [pd.Timestamp("2026-03-02", tz="UTC")],
                    "y": [1.0],
                    "y_hat": [1.1],
                }
            ),
            metrics={"august_mase_mean": 0.5},
        )

    def monitoring_windows_fn(
        predictions: pd.DataFrame,
        actuals: pd.DataFrame,
        baseline_source_frame: pd.DataFrame,
    ) -> pd.DataFrame:
        """Capture the actuals and return one synthetic complete window.

        Args:
            predictions: Walk-forward predictions.
            actuals: Realized rows.
            baseline_source_frame: Lag-7 baseline history.

        Returns:
            A window frame accepted by ``aggregate_r_k``.
        """
        del predictions, baseline_source_frame
        captured["actuals"] = actuals.copy()
        return pd.DataFrame(
            {
                "series": ["yellow"],
                "level": ["hour"],
                "window_start": [pd.Timestamp("2026-03-02", tz="UTC")],
                "hours": [24],
                "actual": [100.0],
                "predicted": [90.0],
                "baseline": [110.0],
                "r_k": [0.8],
                "complete": [True],
            }
        )

    holdout: Any = evaluate_august_holdout(
        raw_series,
        train_and_val,
        baseline_source,
        config,
        make_champion("model"),
        champion_name="model_model",
        scheme_name="A",
        best_scheme_name="A",
        best_family="good",
        candidate_uri="models:/demand/5",
        serving_block={},
        version=5,
        logger=logger,
        client=client,
        flavor=flavor,
        registered_model="demand",
        walk_forward_fn=walk_forward_fn,
        monitoring_windows_fn=monitoring_windows_fn,
    )
    assert holdout.holdout_available is True
    august: pd.DataFrame = captured["august"]
    assert {"is_dst_missing", "is_dst_fold"} <= set(august.columns)
    august_row: pd.DataFrame = august.loc[
        (august["unique_id"] == "yellow") & (august["ds"] == flagged_ds)
    ]
    assert bool(august_row["is_dst_missing"].iloc[0]) is True
    assert float(august_row["y"].iloc[0]) > 0.0
    actuals: pd.DataFrame = captured["actuals"]
    assert list(actuals.columns) == ["unique_id", "ds", "y"]
    assert not bool(((actuals["unique_id"] == "yellow") & (actuals["ds"] == flagged_ds)).any())


def august_baseline_source(raw_series: pd.DataFrame) -> pd.DataFrame:
    """Build the lag-7 baseline source used by the August monitoring windows.

    Args:
        raw_series: Full hourly channel frame with ``unique_id``, ``ds`` and ``y``.

    Returns:
        Cross-sectional history with ``series``, ``ds`` and ``y_lag7``.
    """
    history: pd.DataFrame = filter_for_metrics(raw_series)
    history = cross_sectional_frame(
        history.loc[:, ["unique_id", "ds", "y"]], value_cols=("y",)
    ).rename(columns={"unique_id": "series"})
    return attach_lag7_baseline(history)


def test_evaluate_august_holdout_promotes_with_numeric_dm_pvalue() -> None:
    """A challenger beating the champion by margin gets a numeric DM p-value and promotes."""
    config: ForecastConfig = small_config()
    raw_series: pd.DataFrame = hourly_channel_frame()
    train_and_val: pd.DataFrame = raw_series.loc[
        raw_series["ds"].dt.strftime("%Y-%m") <= "2026-02"
    ].copy()
    baseline_source: pd.DataFrame = august_baseline_source(raw_series)
    logger: FakeLogger = FakeLogger()
    client: FakeClient = FakeClient()
    serving_uri: str = "models:/demand/4"
    serving_model: Any = SimpleNamespace(models_={"serving_model": object()})
    flavor: FakeFlavor = FakeFlavor(loaded_models={serving_uri: serving_model})
    offsets: dict[str, float] = {"model_model": 1.0, "serving_model": 10.0}

    def walk_forward_fn(
        model: Any,
        frame: pd.DataFrame,
        august: pd.DataFrame,
        config_arg: ForecastConfig,
        *,
        model_name: str,
    ) -> Any:
        """Return offset predictions on the realized August frame.

        Args:
            model: Fitted model.
            frame: Train+val rows.
            august: Realized August rows.
            config_arg: Forecast configuration.
            model_name: Model column name.

        Returns:
            A walk-forward result with predictions and metrics.
        """
        del model, frame, config_arg
        predictions: pd.DataFrame = august.loc[:, ["unique_id", "ds", "y"]].copy()
        predictions["y_hat"] = predictions["y"] + offsets[model_name]
        return SimpleNamespace(predictions=predictions, metrics={"august_mase_mean": 0.5})

    holdout: Any = evaluate_august_holdout(
        raw_series,
        train_and_val,
        baseline_source,
        config,
        make_champion("model"),
        champion_name="model_model",
        scheme_name="A",
        best_scheme_name="A",
        best_family="good",
        candidate_uri="models:/demand/5",
        serving_block={"model_uri": serving_uri, "registered_version": 4},
        version=5,
        logger=logger,
        client=client,
        flavor=flavor,
        registered_model="demand",
        walk_forward_fn=walk_forward_fn,
    )
    assert holdout.holdout_available is True
    assert holdout.challenger_r is not None
    assert holdout.champion_r is not None
    assert holdout.challenger_r < 0.8 * holdout.champion_r
    assert holdout.dm_pvalue is not None
    assert isinstance(holdout.dm_pvalue, float)
    assert holdout.dm_pvalue < 0.05
    assert flavor.loaded_uris == [serving_uri]
    assert not any(key == "champion_guard_error" for _, key, _ in client.tags)
    now: datetime = datetime(2026, 4, 1, 12, tzinfo=UTC)
    outcome: Any = apply_promotion_guard(
        previous_summary={
            "champion": {"model_uri": serving_uri, "registered_version": 4},
            "promotion": {"promoted_at": "2026-01-01T00:00:00+00:00"},
        },
        candidate_block={
            "scheme": "A",
            "family": "good",
            "reconciliation": "bottom_up",
            "selected_configuration": {},
            "final_refit_source": "selected_configuration",
            "model": "model_model",
            "weekly_lag": True,
            "candidate_used": False,
            "model_uri": "models:/demand/5",
            "registered_version": 5,
            "run_id": "run-1",
            "val_r": 0.8,
        },
        candidate_uri="models:/demand/5",
        challenger_r=holdout.challenger_r,
        champion_r=holdout.champion_r,
        dm_pvalue=holdout.dm_pvalue,
        interval_gates={"passed": True},
        version=5,
        smoke=False,
        holdout_available=True,
        now=now,
        client=client,
        registered_model="demand",
    )
    assert outcome.decision.action == "promote"
    assert outcome.decision.reason == "promoted"
    assert outcome.promotion["dm_pvalue"] is not None
    assert float(outcome.promotion["dm_pvalue"]) == holdout.dm_pvalue
    assert client.aliases == [("demand", "champion", 5)]


def test_evaluate_august_holdout_surfaces_guard_errors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A guard computation error is tagged and propagated instead of retaining silently.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    config: ForecastConfig = small_config()
    raw_series: pd.DataFrame = hourly_channel_frame()
    train_and_val: pd.DataFrame = raw_series.loc[
        raw_series["ds"].dt.strftime("%Y-%m") <= "2026-02"
    ].copy()
    baseline_source: pd.DataFrame = august_baseline_source(raw_series)
    logger: FakeLogger = FakeLogger()
    client: FakeClient = FakeClient()
    serving_uri: str = "models:/demand/4"
    serving_model: Any = SimpleNamespace(models_={"serving_model": object()})
    flavor: FakeFlavor = FakeFlavor(loaded_models={serving_uri: serving_model})

    def walk_forward_fn(
        model: Any,
        frame: pd.DataFrame,
        august: pd.DataFrame,
        config_arg: ForecastConfig,
        *,
        model_name: str,
    ) -> Any:
        """Return predictions on the realized August frame.

        Args:
            model: Fitted model.
            frame: Train+val rows.
            august: Realized August rows.
            config_arg: Forecast configuration.
            model_name: Model column name.

        Returns:
            A walk-forward result with predictions and metrics.
        """
        del model, frame, config_arg, model_name
        predictions: pd.DataFrame = august.loc[:, ["unique_id", "ds", "y"]].copy()
        predictions["y_hat"] = predictions["y"] + 1.0
        return SimpleNamespace(predictions=predictions, metrics={"august_mase_mean": 0.5})

    def failing_losses(*args: Any, **kwargs: Any) -> pd.DataFrame:
        """Raise a synthetic guard computation failure.

        Args:
            *args: Positional loss arguments.
            **kwargs: Keyword loss arguments.

        Returns:
            Never returns; the function always raises.

        Raises:
            RuntimeError: Always, to prove guard failures propagate.
        """
        del args, kwargs
        raise RuntimeError("loss computation failed")

    monkeypatch.setattr("fabric_forecast.orchestration.window_mean_absolute_error", failing_losses)
    with pytest.raises(RuntimeError, match="loss computation failed"):
        evaluate_august_holdout(
            raw_series,
            train_and_val,
            baseline_source,
            config,
            make_champion("model"),
            champion_name="model_model",
            scheme_name="A",
            best_scheme_name="A",
            best_family="good",
            candidate_uri="models:/demand/5",
            serving_block={"model_uri": serving_uri, "registered_version": 4},
            version=5,
            logger=logger,
            client=client,
            flavor=flavor,
            registered_model="demand",
            walk_forward_fn=walk_forward_fn,
        )
    assert (5, "champion_guard_error", "loss computation failed") in client.tags


def test_monitoring_windows_keeps_complete_relative_error_windows() -> None:
    """The shared monitoring window builder still emits complete R_k windows."""
    raw_series: pd.DataFrame = hourly_channel_frame()
    august_actuals: pd.DataFrame = raw_series.loc[
        raw_series["ds"].dt.strftime("%Y-%m") == "2026-03", ["unique_id", "ds", "y"]
    ].copy()
    predictions: pd.DataFrame = august_actuals.loc[:, ["unique_id", "ds"]].assign(
        y_hat=august_actuals["y"] + 1.0
    )
    baseline_source: pd.DataFrame = august_baseline_source(raw_series)
    windows: pd.DataFrame = monitoring_windows(predictions, august_actuals, baseline_source)
    assert list(windows.columns) == [
        "series",
        "level",
        "window_start",
        "hours",
        "actual",
        "predicted",
        "baseline",
        "r_k",
        "complete",
    ]
    complete: pd.DataFrame = windows.loc[windows["complete"].astype(bool)]
    assert not complete.empty
    assert set(complete["series"]) == {"total", *SERVICES}
    assert bool((complete["hours"] == 24).all())
    assert bool((complete["r_k"] > 0.0).all())


def test_apply_promotion_guard_promotes_and_archives_the_previous_champion() -> None:
    """A winning challenger becomes the champion alias and archives the old version."""
    now: datetime = datetime(2026, 9, 1, 12, tzinfo=UTC)
    client: FakeClient = FakeClient()
    previous_summary: dict[str, Any] = {
        "champion": {
            "model_uri": "models:/demand/4",
            "registered_version": 4,
            "reconciliation": "bottom_up",
        },
        "promotion": {"promoted_at": "2026-08-01T12:00:00+00:00"},
    }
    candidate_block: dict[str, Any] = {
        "scheme": "A",
        "family": "good",
        "reconciliation": "bottom_up",
        "selected_configuration": {"lags": [24, 168]},
        "final_refit_source": "selected_configuration",
        "model": "model_model",
        "weekly_lag": True,
        "candidate_used": False,
        "model_uri": "models:/demand/5",
        "registered_version": 5,
        "run_id": "run-1",
        "val_r": 0.8,
    }
    outcome: Any = apply_promotion_guard(
        previous_summary=previous_summary,
        candidate_block=candidate_block,
        candidate_uri="models:/demand/5",
        challenger_r=0.5,
        champion_r=0.9,
        dm_pvalue=0.01,
        interval_gates={"passed": True},
        version=5,
        smoke=False,
        holdout_available=True,
        now=now,
        client=client,
        registered_model="demand",
    )
    assert outcome.decision.action == "promote"
    assert outcome.decision.reason == "promoted"
    assert outcome.promotion["promoted_at"] == now.isoformat()
    assert outcome.alias_supported is True
    assert client.aliases == [("demand", "champion", 5)]
    assert outcome.champion_block["model_uri"] == "models:/demand@champion"
    assert outcome.champion_block["registered_version"] == 5
    assert outcome.champion_prev is not None
    assert outcome.champion_prev["registered_version"] == 4
    assert outcome.champion_prev["stage"] == "Archived"
    assert outcome.champion_prev["model_uri"] == "models:/demand/4"
    assert (4, "Archived", False) in client.stages


def test_apply_promotion_guard_retains_on_interval_gate_failure() -> None:
    """Failing interval gates retain the champion and stage the candidate."""
    now: datetime = datetime(2026, 9, 1, 12, tzinfo=UTC)
    client: FakeClient = FakeClient()
    previous_summary: dict[str, Any] = {
        "champion": {"model_uri": "models:/demand/4", "registered_version": 4},
    }
    outcome: Any = apply_promotion_guard(
        previous_summary=previous_summary,
        candidate_block={
            "scheme": "A",
            "family": "good",
            "reconciliation": "bottom_up",
            "selected_configuration": {},
            "final_refit_source": "selected_configuration",
            "model": "model_model",
            "weekly_lag": True,
            "candidate_used": False,
            "model_uri": "models:/demand/5",
            "registered_version": 5,
            "run_id": "run-1",
            "val_r": 0.8,
        },
        candidate_uri="models:/demand/5",
        challenger_r=0.5,
        champion_r=0.9,
        dm_pvalue=0.01,
        interval_gates={"passed": False},
        version=5,
        smoke=False,
        holdout_available=True,
        now=now,
        client=client,
        registered_model="demand",
    )
    assert outcome.decision.action == "retain"
    assert outcome.decision.reason == "interval-gates"
    assert outcome.champion_block["registered_version"] == 4
    assert outcome.promotion["promoted_at"] is None
    assert client.aliases == []
    assert (5, "Staging", False) in client.stages


def test_apply_promotion_guard_falls_back_to_stage_when_alias_fails() -> None:
    """Alias failures fall back to the Production stage."""
    now: datetime = datetime(2026, 12, 1, 12, tzinfo=UTC)
    client: FakeClient = FakeClient(alias_error=RuntimeError("no aliases"))
    outcome: Any = apply_promotion_guard(
        previous_summary={"champion": {"model_uri": "models:/demand/4", "registered_version": 4}},
        candidate_block={
            "scheme": "A",
            "family": "good",
            "reconciliation": "bottom_up",
            "selected_configuration": {},
            "final_refit_source": "selected_configuration",
            "model": "model_model",
            "weekly_lag": True,
            "candidate_used": False,
            "model_uri": "models:/demand/5",
            "registered_version": 5,
            "run_id": "run-1",
            "val_r": 0.8,
        },
        candidate_uri="models:/demand/5",
        challenger_r=0.5,
        champion_r=0.9,
        dm_pvalue=0.01,
        interval_gates=None,
        version=5,
        smoke=False,
        holdout_available=True,
        now=now,
        client=client,
        registered_model="demand",
    )
    assert outcome.decision.action == "promote"
    assert outcome.alias_supported is False
    assert outcome.champion_block["model_uri"] == "models:/demand/Production"
    assert any(key == "alias_error" for _, key, _ in client.tags)
    assert (5, "Production", True) in client.stages


def test_apply_promotion_guard_bootstrap_retains_without_summary() -> None:
    """A lost summary never overrides an existing Production model."""
    now: datetime = datetime(2026, 12, 1, 12, tzinfo=UTC)
    client: FakeClient = FakeClient(production_exists=True)
    outcome: Any = apply_promotion_guard(
        previous_summary={},
        candidate_block={
            "scheme": "A",
            "family": "good",
            "reconciliation": "bottom_up",
            "selected_configuration": {},
            "final_refit_source": "selected_configuration",
            "model": "model_model",
            "weekly_lag": True,
            "candidate_used": False,
            "model_uri": "models:/demand/5",
            "registered_version": 5,
            "run_id": "run-1",
            "val_r": 0.8,
        },
        candidate_uri="models:/demand/5",
        challenger_r=0.5,
        champion_r=0.9,
        dm_pvalue=0.01,
        interval_gates=None,
        version=5,
        smoke=False,
        holdout_available=True,
        now=now,
        client=client,
        registered_model="demand",
    )
    assert outcome.decision.action == "retain"
    assert outcome.decision.reason == "production-without-summary"
    assert outcome.champion_block == {}
    selected: Any = select_serving_configuration(
        {"champion": outcome.champion_block},
        default_model_uri="models:/demand/Production",
        default_reconciliation="bottom_up",
    )
    assert selected.model_uri == "models:/demand/Production"
    assert selected.reconciliation == "bottom_up"
    assert selected.serving_version == ""
    assert selected.interval_method == "legacy"


def test_apply_promotion_guard_bootstrap_promotes_and_records_candidate() -> None:
    """Bootstrap promotion records candidate metadata as the serving champion."""
    now: datetime = datetime(2026, 12, 1, 12, tzinfo=UTC)
    client: FakeClient = FakeClient(production_exists=False)
    candidate_block: dict[str, Any] = {
        "scheme": "A",
        "family": "good",
        "reconciliation": "bottom_up",
        "selected_configuration": {"lags": [24, 168]},
        "final_refit_source": "selected_configuration",
        "model": "model_model",
        "weekly_lag": True,
        "candidate_used": False,
        "model_uri": "models:/demand/5",
        "registered_version": 5,
        "run_id": "run-1",
        "val_r": 0.8,
    }
    outcome: Any = apply_promotion_guard(
        previous_summary={},
        candidate_block=candidate_block,
        candidate_uri="models:/demand/5",
        challenger_r=0.5,
        champion_r=0.9,
        dm_pvalue=0.01,
        interval_gates=None,
        version=5,
        smoke=False,
        holdout_available=True,
        now=now,
        client=client,
        registered_model="demand",
    )
    assert outcome.decision.action == "promote"
    assert outcome.decision.reason == "bootstrap"
    assert outcome.alias_supported is True
    assert client.aliases == [("demand", "champion", 5)]
    assert outcome.champion_block == {
        **candidate_block,
        "model_uri": "models:/demand@champion",
        "alias_supported": True,
    }


def test_build_interval_calibration_wires_smoke_origins(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Interval calibration forwards the smoke origin cap and returns gates.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    calls: dict[str, Any] = {}
    residuals: pd.DataFrame = pd.DataFrame(
        {"origin": ["x"], "series": ["yellow"], "h": [1], "residual": [1.0]}
    )
    report: pd.DataFrame = pd.DataFrame({"series": ["yellow"], "level": ["hour"]})

    def fake_residuals(
        champion: Any,
        frame: pd.DataFrame,
        config_arg: ForecastConfig,
        **kwargs: Any,
    ) -> pd.DataFrame:
        """Record residual backtest inputs.

        Args:
            champion: Champion model.
            frame: Calibration history.
            config_arg: Forecast configuration.
            kwargs: Keyword arguments.

        Returns:
            Synthetic residuals.
        """
        del champion, frame, config_arg
        calls["residual_kwargs"] = dict(kwargs)
        return residuals

    def fake_report(residual_frame: pd.DataFrame, config_arg: ForecastConfig) -> pd.DataFrame:
        """Return a synthetic report.

        Args:
            residual_frame: Residual rows.
            config_arg: Forecast configuration.

        Returns:
            Synthetic report rows.
        """
        del residual_frame, config_arg
        return report

    def fake_gates(report_frame: pd.DataFrame) -> dict[str, Any]:
        """Return a synthetic gate result.

        Args:
            report_frame: Report rows.

        Returns:
            Gate result.
        """
        del report_frame
        return {"passed": True, "gates": {}}

    monkeypatch.setattr("fabric_forecast.orchestration.build_interval_residuals", fake_residuals)
    monkeypatch.setattr("fabric_forecast.orchestration.build_interval_report", fake_report)
    monkeypatch.setattr("fabric_forecast.orchestration.evaluate_interval_gates", fake_gates)
    config: ForecastConfig = small_config()
    interval: IntervalCalibration = build_interval_calibration(
        make_champion("model"),
        pd.DataFrame(),
        config,
        model_name="model_model",
        model_version="5",
        run_id="run-1",
        smoke=True,
    )
    assert interval.method == "origin_bootstrap_v1"
    assert interval.residuals is residuals
    assert interval.report is report
    assert interval.gates == {"passed": True, "gates": {}}
    kwargs: dict[str, Any] = calls["residual_kwargs"]
    assert kwargs["origins"] == 8
    assert kwargs["model_version"] == "5"
    assert kwargs["interval_method"] == "origin_bootstrap_v1"
    assert kwargs["run_id"] == "run-1"
    legacy_config: ForecastConfig = replace(
        config, interval_calibration=replace(config.interval_calibration, method="legacy")
    )
    legacy: IntervalCalibration = build_interval_calibration(
        make_champion("model"),
        pd.DataFrame(),
        legacy_config,
        model_name="model_model",
        model_version="5",
        run_id="run-1",
        smoke=False,
    )
    assert legacy.method == "legacy"
    assert legacy.residuals is None
    assert legacy.report is None
    assert legacy.gates is None


def test_persist_interval_artifacts_writes_calibration_residuals_and_report(
    tmp_path: Path,
) -> None:
    """Promoted non-legacy runs write calibration, partitioned residuals and report.

    Args:
        tmp_path: Temporary directory for the interval report.
    """
    spark: FakeSpark = FakeSpark()
    calibration: pd.DataFrame = pd.DataFrame(
        {"unique_id": ["yellow"], "ds": ["x"], "y": [1.0], "y_hat": [1.1]}
    )
    residuals: pd.DataFrame = pd.DataFrame(
        {
            "origin": ["o"],
            "series": ["yellow"],
            "h": [1],
            "residual": [0.1],
            "model_version": ["5"],
            "interval_method": ["origin_bootstrap_v1"],
        }
    )
    report: pd.DataFrame = pd.DataFrame({"series": ["yellow"], "n": [1]})
    interval: IntervalCalibration = IntervalCalibration(
        method="origin_bootstrap_v1",
        residuals=residuals,
        report=report,
        gates={"passed": True},
    )
    result: IntervalArtifactsResult = persist_interval_artifacts(
        spark,
        calibration=calibration,
        calibration_table="forecast_calibration",
        promoted=True,
        interval=interval,
        model_version="5",
        result_dir=str(tmp_path),
        residuals_table="forecast_interval_residuals",
    )
    assert result.calibration_written is True
    assert result.interval_residuals_written is True
    assert result.interval_residual_rows == 1
    assert result.interval_report_rows == 1
    assert result.interval_calibration_version == "5"
    assert result.interval_gates_passed is True
    assert spark.conf.values["spark.sql.sources.partitionOverwriteMode"] == "dynamic"
    writes: list[dict[str, Any]] = spark.writes
    assert len(writes) == 2
    calibration_write: dict[str, Any] = next(
        record for record in writes if record["table"] == "forecast_calibration"
    )
    assert calibration_write["mode"] == "overwrite"
    assert calibration_write["options"] == {"overwriteSchema": "true"}
    assert calibration_write["format"] == "delta"
    residual_write: dict[str, Any] = next(
        record for record in writes if record["table"] == "forecast_interval_residuals"
    )
    assert residual_write["mode"] == "overwrite"
    assert residual_write["partition_by"] == ("model_version", "interval_method")
    assert residual_write["format"] == "delta"
    payload: dict[str, Any] = json.loads(
        (tmp_path / "interval_report.json").read_text(encoding="utf-8")
    )
    assert payload == {"gates": {"passed": True}, "rows": [{"series": "yellow", "n": 1}]}


def test_persist_interval_artifacts_legacy_skips_residuals(tmp_path: Path) -> None:
    """Legacy runs do not write residuals or a report and report gates passed.

    Args:
        tmp_path: Temporary directory for the result path.
    """
    spark: FakeSpark = FakeSpark()
    result: IntervalArtifactsResult = persist_interval_artifacts(
        spark,
        calibration=pd.DataFrame({"unique_id": ["yellow"]}),
        calibration_table="forecast_calibration",
        promoted=False,
        interval=IntervalCalibration(method="legacy", residuals=None, report=None, gates=None),
        model_version="5",
        result_dir=str(tmp_path),
        residuals_table="forecast_interval_residuals",
    )
    assert result == IntervalArtifactsResult(
        calibration_written=False,
        interval_residuals_written=False,
        interval_residual_rows=0,
        interval_report_rows=0,
        interval_calibration_version=None,
        interval_gates_passed=True,
    )
    assert spark.writes == []
    assert not (tmp_path / "interval_report.json").exists()


def test_build_training_summary_keeps_the_documented_keys() -> None:
    """The training summary records selection, champion, promotion and interval state."""
    config: ForecastConfig = small_config()
    interval: IntervalCalibration = IntervalCalibration(
        method="origin_bootstrap_v1",
        residuals=pd.DataFrame({"x": [1]}),
        report=pd.DataFrame({"x": [1]}),
        gates={"passed": False},
    )
    artifacts: IntervalArtifactsResult = IntervalArtifactsResult(
        calibration_written=True,
        interval_residuals_written=True,
        interval_residual_rows=2,
        interval_report_rows=3,
        interval_calibration_version="5",
        interval_gates_passed=False,
    )
    finished: datetime = datetime(2026, 9, 1, 12, tzinfo=UTC)
    summary: dict[str, Any] = build_training_summary(
        config=config,
        smoke=True,
        best={"selection_score": 1.25, "family": "good"},
        selected_configuration={"mlf_init_params": {"lags": [24, 168]}},
        best_reconciliation="bottom_up",
        report=pd.DataFrame({"scheme": ["A"], "selection_score": [1.25]}),
        champion_block={"model_uri": "models:/demand@champion", "registered_version": 5},
        candidate_block={"model_uri": "models:/demand/5", "registered_version": 5},
        champion_prev={"registered_version": 4},
        promotion={"action": "promote", "reason": "promoted"},
        august_metrics={"status": "pending"},
        load_check_rows=10,
        missing_counts={"yellow": 0},
        calibration_rows=4,
        calibration_written=True,
        baseline_rows=5,
        interval=interval,
        artifacts=artifacts,
        finished_at=finished,
    )
    assert summary["status"] == "ok"
    assert summary["config"]["schemes"] == ["A"]
    assert summary["config"]["smoke"] is True
    assert summary["selection_score"] == 1.25
    assert summary["selected_configuration"] == {"mlf_init_params": {"lags": [24, 168]}}
    assert summary["reconciliation"] == "bottom_up"
    assert summary["report"] == [{"scheme": "A", "selection_score": 1.25}]
    assert summary["champion"]["model_uri"] == "models:/demand@champion"
    assert summary["candidate"]["model_uri"] == "models:/demand/5"
    assert summary["champion_prev"] == {"registered_version": 4}
    assert summary["promotion"] == {"action": "promote", "reason": "promoted"}
    assert summary["august"] == {"status": "pending"}
    assert summary["load_check_rows"] == 10
    assert summary["calibration_rows"] == 4
    assert summary["calibration_written"] is True
    assert summary["baseline_rows"] == 5
    assert summary["interval_method"] == "origin_bootstrap_v1"
    assert summary["interval_gates"] == {"passed": False}
    assert summary["interval_gates_passed"] is False
    assert summary["interval_residuals_written"] is True
    assert summary["interval_residual_rows"] == 2
    assert summary["interval_report_rows"] == 3
    assert summary["interval_calibration_version"] == "5"
    assert summary["finished_at"] == finished.isoformat()


SERVING_ORIGIN: ForecastOrigin = ForecastOrigin(issuance_hour=datetime(2026, 8, 1, 12, tzinfo=UTC))


class RetainedChampion:
    """Minimal fitted model used by the retained-candidate serving tests."""

    def __init__(self) -> None:
        """Declare one fitted model column."""
        self.models_: dict[str, object] = {"champion": object()}

    def predict(self, h: int, level: list[int] | None = None) -> pd.DataFrame:
        """Predict ``h`` hourly rows per channel from ``SERVING_ORIGIN``.

        Args:
            h: Number of raw steps to predict.
            level: Interval levels, ignored by the fake.

        Returns:
            Rows with ``unique_id``, ``ds`` and ``champion``.
        """
        del level
        start: pd.Timestamp = pd.Timestamp(SERVING_ORIGIN.last_finalized) + pd.Timedelta(hours=1)
        rows: list[dict[str, Any]] = []
        for index, service in enumerate(SERVICES):
            for step in range(h):
                rows.append(
                    {
                        "unique_id": service,
                        "ds": start + pd.Timedelta(hours=step),
                        "champion": float((index + 1) * (step + 10)),
                    }
                )
        return pd.DataFrame(rows)


def serving_calibration_frame(hours: int = 48) -> pd.DataFrame:
    """Build a synthetic legacy calibration frame for the serving tests.

    Args:
        hours: Number of hourly rows per channel.

    Returns:
        Rows with ``unique_id``, UTC ``ds``, ``y`` and ``y_hat``.
    """
    end: pd.Timestamp = pd.Timestamp(SERVING_ORIGIN.last_finalized)
    times: pd.DatetimeIndex = pd.date_range(end=end, periods=hours, freq="h", tz="UTC")
    rows: list[dict[str, Any]] = []
    for index, service in enumerate(SERVICES):
        for step, timestamp in enumerate(times):
            actual: float = float((index + 1) * (step + 5))
            rows.append(
                {
                    "unique_id": service,
                    "ds": timestamp,
                    "y": actual,
                    "y_hat": actual * 0.9 + 1.0,
                }
            )
    return pd.DataFrame(rows)


def bootstrap_residual_table(
    model_version: str,
    interval_method: str = "origin_bootstrap_v1",
    *,
    run_id: str = "run-champion",
    hours: int = 168,
) -> pd.DataFrame:
    """Build a partition-shaped interval residual table for serving tests.

    Args:
        model_version: Registered model version to store in the partition.
        interval_method: Interval method label.
        run_id: Training run identifier stored with each row.
        hours: Number of residual horizons per channel.

    Returns:
        Long residual rows with the partition columns and bootstrap inputs.
    """
    base: pd.Timestamp = pd.Timestamp("2026-01-01", tz="UTC")
    rows: list[dict[str, Any]] = []
    for service_index, service in enumerate(SERVICES):
        for h in range(1, hours + 1):
            rows.append(
                {
                    "model_version": model_version,
                    "interval_method": interval_method,
                    "origin": base,
                    "series": service,
                    "h": h,
                    "residual": float((service_index + 1) * (1.0 if h % 2 == 0 else -1.0)),
                    "run_id": run_id,
                }
            )
    return pd.DataFrame(rows)


def test_select_serving_configuration_prefers_champion_interval_method() -> None:
    """The champion block's interval method wins over the top-level summary."""
    summary: dict[str, Any] = {
        "interval_method": "legacy",
        "champion": {
            "model_uri": "models:/demand/4",
            "registered_version": 4,
            "interval_method": "origin_bootstrap_v1",
        },
    }
    selected: Any = select_serving_configuration(
        summary,
        default_model_uri="models:/demand/Production",
        default_reconciliation="bottom_up",
    )
    assert selected.serving_version == "4"
    assert selected.interval_method == "origin_bootstrap_v1"
    lost: Any = select_serving_configuration(
        {"interval_method": "origin_bootstrap_v1", "champion": {}},
        default_model_uri="models:/demand/Production",
        default_reconciliation="bottom_up",
    )
    assert lost.interval_method == "legacy"


def test_apply_promotion_guard_retains_previous_champion_interval_method() -> None:
    """A retained candidate cannot override or replace the champion's method."""
    now: datetime = datetime(2026, 12, 1, 12, tzinfo=UTC)
    client: FakeClient = FakeClient()
    candidate_block: dict[str, Any] = {
        "scheme": "A",
        "family": "good",
        "reconciliation": "bottom_up",
        "selected_configuration": {},
        "final_refit_source": "selected_configuration",
        "model": "model_model",
        "weekly_lag": True,
        "candidate_used": False,
        "model_uri": "models:/demand/5",
        "registered_version": 5,
        "run_id": "run-1",
        "val_r": 0.8,
        "interval_method": "legacy",
    }
    backfilled: Any = apply_promotion_guard(
        previous_summary={
            "interval_method": "origin_bootstrap_v1",
            "champion": {"model_uri": "models:/demand/4", "registered_version": 4},
        },
        candidate_block=candidate_block,
        candidate_uri="models:/demand/5",
        challenger_r=0.7,
        champion_r=0.5,
        dm_pvalue=0.2,
        interval_gates={"passed": False},
        version=5,
        smoke=False,
        holdout_available=True,
        now=now,
        client=client,
        registered_model="demand",
    )
    assert backfilled.decision.action == "retain"
    assert backfilled.champion_block["registered_version"] == 4
    assert backfilled.champion_block["interval_method"] == "origin_bootstrap_v1"
    preserved: Any = apply_promotion_guard(
        previous_summary={
            "interval_method": "legacy",
            "champion": {
                "model_uri": "models:/demand/4",
                "registered_version": 4,
                "interval_method": "origin_bootstrap_v1",
            },
        },
        candidate_block=candidate_block,
        candidate_uri="models:/demand/5",
        challenger_r=0.7,
        champion_r=0.5,
        dm_pvalue=0.2,
        interval_gates={"passed": False},
        version=5,
        smoke=False,
        holdout_available=True,
        now=now,
        client=client,
        registered_model="demand",
    )
    assert preserved.decision.action == "retain"
    assert preserved.champion_block["interval_method"] == "origin_bootstrap_v1"


def test_apply_promotion_guard_promote_stores_champion_interval_method() -> None:
    """Promotion records the candidate's interval method in the champion block."""
    now: datetime = datetime(2026, 12, 1, 12, tzinfo=UTC)
    client: FakeClient = FakeClient()
    outcome: Any = apply_promotion_guard(
        previous_summary={
            "interval_method": "legacy",
            "champion": {"model_uri": "models:/demand/4", "registered_version": 4},
        },
        candidate_block={
            "scheme": "A",
            "family": "good",
            "reconciliation": "bottom_up",
            "selected_configuration": {},
            "final_refit_source": "selected_configuration",
            "model": "model_model",
            "weekly_lag": True,
            "candidate_used": False,
            "model_uri": "models:/demand/5",
            "registered_version": 5,
            "run_id": "run-1",
            "val_r": 0.8,
        },
        candidate_uri="models:/demand/5",
        challenger_r=0.5,
        champion_r=0.9,
        dm_pvalue=0.01,
        interval_gates={"passed": True},
        interval_method="origin_bootstrap_v1",
        version=5,
        smoke=False,
        holdout_available=True,
        now=now,
        client=client,
        registered_model="demand",
    )
    assert outcome.decision.action == "promote"
    assert outcome.champion_block["interval_method"] == "origin_bootstrap_v1"


def test_retained_bootstrap_candidate_keeps_the_champion_interval_method() -> None:
    """A retained bootstrap candidate keeps serving on the existing legacy champion."""
    now: datetime = datetime(2026, 12, 1, 12, tzinfo=UTC)
    client: FakeClient = FakeClient()
    previous_summary: dict[str, Any] = {
        "interval_method": "legacy",
        "champion": {
            "model_uri": "models:/demand/4",
            "registered_version": 4,
            "reconciliation": "bottom_up",
        },
    }
    candidate_block: dict[str, Any] = {
        "scheme": "A",
        "family": "good",
        "reconciliation": "bottom_up",
        "selected_configuration": {},
        "final_refit_source": "selected_configuration",
        "model": "model_model",
        "weekly_lag": True,
        "candidate_used": False,
        "model_uri": "models:/demand/5",
        "registered_version": 5,
        "run_id": "run-1",
        "val_r": 0.8,
        "interval_method": "origin_bootstrap_v1",
    }
    outcome: Any = apply_promotion_guard(
        previous_summary=previous_summary,
        candidate_block=candidate_block,
        candidate_uri="models:/demand/5",
        challenger_r=0.7,
        champion_r=0.5,
        dm_pvalue=0.2,
        interval_gates={"passed": False},
        version=5,
        smoke=False,
        holdout_available=True,
        now=now,
        client=client,
        registered_model="demand",
    )
    assert outcome.decision.action == "retain"
    interval: IntervalCalibration = IntervalCalibration(
        method="origin_bootstrap_v1",
        residuals=pd.DataFrame({"series": ["yellow"], "h": [1], "residual": [1.0]}),
        report=pd.DataFrame({"series": ["yellow"], "n": [1]}),
        gates={"passed": False},
    )
    artifacts: IntervalArtifactsResult = IntervalArtifactsResult(
        calibration_written=False,
        interval_residuals_written=True,
        interval_residual_rows=1,
        interval_report_rows=1,
        interval_calibration_version="5",
        interval_gates_passed=False,
    )
    summary: dict[str, Any] = build_training_summary(
        config=small_config(),
        smoke=False,
        best={"selection_score": 1.0, "family": "good"},
        selected_configuration={},
        best_reconciliation="bottom_up",
        report=pd.DataFrame({"scheme": ["A"], "selection_score": [1.0]}),
        champion_block=outcome.champion_block,
        candidate_block=candidate_block,
        champion_prev=outcome.champion_prev,
        promotion=outcome.promotion,
        august_metrics={"status": "pending"},
        load_check_rows=1,
        missing_counts={"yellow": 0},
        calibration_rows=1,
        calibration_written=False,
        baseline_rows=1,
        interval=interval,
        artifacts=artifacts,
        finished_at=now,
    )
    assert summary["interval_method"] == "origin_bootstrap_v1"
    selection: Any = select_serving_configuration(
        summary,
        default_model_uri="models:/demand/Production",
        default_reconciliation="bottom_up",
    )
    assert selection.serving_version == "4"
    assert selection.interval_method == "legacy"
    spark: FakeSpark = FakeSpark(
        {
            "forecast_interval_residuals": bootstrap_residual_table("5"),
            "forecast_calibration": serving_calibration_frame(),
        }
    )
    state: Any = load_serving_calibration(
        spark,
        interval_method=selection.interval_method,
        serving_version=selection.serving_version,
        residuals_table="forecast_interval_residuals",
        calibration_table="forecast_calibration",
    )
    result: Any = run_hourly_job(
        RetainedChampion(),
        serving_calibration_frame(),
        state.calibration,
        SERVING_ORIGIN,
        small_config(),
        model_name="champion",
        reconciliation=selection.reconciliation,
        num_samples=50,
        interval_method=selection.interval_method,
        interval_residuals=state.interval_residuals,
        issued_at=now,
    )
    assert len(result.predictions) == 5 * (168 + 7 + 1)


def test_retained_bootstrap_candidate_loads_champion_residuals() -> None:
    """A retained bootstrap candidate keeps loading the champion's bootstrap residuals."""
    now: datetime = datetime(2026, 12, 1, 12, tzinfo=UTC)
    client: FakeClient = FakeClient()
    previous_summary: dict[str, Any] = {
        "interval_method": "origin_bootstrap_v1",
        "champion": {
            "model_uri": "models:/demand/4",
            "registered_version": 4,
            "reconciliation": "bottom_up",
            "interval_method": "origin_bootstrap_v1",
        },
    }
    candidate_block: dict[str, Any] = {
        "scheme": "A",
        "family": "good",
        "reconciliation": "bottom_up",
        "selected_configuration": {},
        "final_refit_source": "selected_configuration",
        "model": "model_model",
        "weekly_lag": True,
        "candidate_used": False,
        "model_uri": "models:/demand/5",
        "registered_version": 5,
        "run_id": "run-1",
        "val_r": 0.8,
        "interval_method": "origin_bootstrap_v1",
    }
    outcome: Any = apply_promotion_guard(
        previous_summary=previous_summary,
        candidate_block=candidate_block,
        candidate_uri="models:/demand/5",
        challenger_r=0.7,
        champion_r=0.5,
        dm_pvalue=0.2,
        interval_gates={"passed": False},
        interval_method="origin_bootstrap_v1",
        version=5,
        smoke=False,
        holdout_available=True,
        now=now,
        client=client,
        registered_model="demand",
    )
    assert outcome.decision.action == "retain"
    assert outcome.champion_block["interval_method"] == "origin_bootstrap_v1"
    interval: IntervalCalibration = IntervalCalibration(
        method="origin_bootstrap_v1",
        residuals=pd.DataFrame({"series": ["yellow"], "h": [1], "residual": [1.0]}),
        report=pd.DataFrame({"series": ["yellow"], "n": [1]}),
        gates={"passed": False},
    )
    artifacts: IntervalArtifactsResult = IntervalArtifactsResult(
        calibration_written=False,
        interval_residuals_written=True,
        interval_residual_rows=1,
        interval_report_rows=1,
        interval_calibration_version="5",
        interval_gates_passed=False,
    )
    summary: dict[str, Any] = build_training_summary(
        config=small_config(),
        smoke=False,
        best={"selection_score": 1.0, "family": "good"},
        selected_configuration={},
        best_reconciliation="bottom_up",
        report=pd.DataFrame({"scheme": ["A"], "selection_score": [1.0]}),
        champion_block=outcome.champion_block,
        candidate_block=candidate_block,
        champion_prev=outcome.champion_prev,
        promotion=outcome.promotion,
        august_metrics={"status": "pending"},
        load_check_rows=1,
        missing_counts={"yellow": 0},
        calibration_rows=1,
        calibration_written=False,
        baseline_rows=1,
        interval=interval,
        artifacts=artifacts,
        finished_at=now,
    )
    selection: Any = select_serving_configuration(
        summary,
        default_model_uri="models:/demand/Production",
        default_reconciliation="bottom_up",
    )
    assert selection.serving_version == "4"
    assert selection.interval_method == "origin_bootstrap_v1"
    champion_residuals: pd.DataFrame = bootstrap_residual_table("4", run_id="run-champion")
    candidate_residuals: pd.DataFrame = bootstrap_residual_table("5", run_id="run-candidate")
    spark: FakeSpark = FakeSpark(
        {
            "forecast_interval_residuals": pd.concat(
                [candidate_residuals, champion_residuals], ignore_index=True
            )
        }
    )
    state: Any = load_serving_calibration(
        spark,
        interval_method=selection.interval_method,
        serving_version=selection.serving_version,
        residuals_table="forecast_interval_residuals",
        calibration_table="forecast_calibration",
    )
    assert state.calibration_run_id == "run-champion"
    assert state.interval_residuals is not None
    result: Any = run_hourly_job(
        RetainedChampion(),
        serving_calibration_frame(),
        state.calibration,
        SERVING_ORIGIN,
        small_config(),
        model_name="champion",
        reconciliation=selection.reconciliation,
        num_samples=50,
        interval_method=selection.interval_method,
        interval_residuals=state.interval_residuals,
        interval_samples=50,
        min_origins=1,
        issued_at=now,
    )
    assert len(result.predictions) == 5 * (168 + 7 + 1)


def test_persist_interval_artifacts_keys_residuals_by_effective_version(
    tmp_path: Path,
) -> None:
    """Persistence writes serving residuals under the effective version and method.

    Args:
        tmp_path: Temporary directory for the interval report.
    """
    spark: FakeSpark = FakeSpark()
    candidate_interval: IntervalCalibration = IntervalCalibration(
        method="origin_bootstrap_v1",
        residuals=pd.DataFrame(
            {
                "origin": ["o"],
                "series": ["yellow"],
                "h": [1],
                "residual": [0.1],
                "model_version": ["5"],
                "interval_method": ["origin_bootstrap_v1"],
            }
        ),
        report=pd.DataFrame({"series": ["yellow"], "n": [1]}),
        gates={"passed": False},
    )
    serving_interval: IntervalCalibration = IntervalCalibration(
        method="origin_bootstrap_v1",
        residuals=pd.DataFrame(
            {
                "origin": ["o"],
                "series": ["yellow"],
                "h": [1],
                "residual": [0.2],
                "model_version": ["5"],
                "interval_method": ["origin_bootstrap_v1"],
            }
        ),
        report=pd.DataFrame({"series": ["yellow"], "n": [1]}),
        gates={"passed": True},
    )
    result: IntervalArtifactsResult = persist_interval_artifacts(
        spark,
        calibration=pd.DataFrame({"unique_id": ["yellow"]}),
        calibration_table="forecast_calibration",
        promoted=False,
        interval=candidate_interval,
        serving_interval=serving_interval,
        model_version="4",
        result_dir=str(tmp_path),
        residuals_table="forecast_interval_residuals",
    )
    assert result.calibration_written is False
    assert result.interval_residuals_written is True
    assert result.interval_residual_rows == 1
    assert result.interval_report_rows == 1
    assert result.interval_calibration_version == "4"
    assert result.interval_gates_passed is False
    residual_write: dict[str, Any] = spark.writes[0]
    assert residual_write["table"] == "forecast_interval_residuals"
    assert residual_write["rows"]["model_version"].tolist() == ["4"]
    assert residual_write["rows"]["interval_method"].tolist() == ["origin_bootstrap_v1"]
    assert residual_write["rows"]["residual"].tolist() == [0.2]
    payload: dict[str, Any] = json.loads(
        (tmp_path / "interval_report.json").read_text(encoding="utf-8")
    )
    assert payload == {"gates": {"passed": False}, "rows": [{"series": "yellow", "n": 1}]}


def test_run_train_forecast_persists_residuals_for_retained_champion(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A retained run writes residuals under the serving champion's version and method.

    Args:
        tmp_path: Temporary directory for the training summary.
        monkeypatch: Pytest monkeypatch fixture.
    """
    now: datetime = datetime(2026, 12, 1, 12, tzinfo=UTC)
    result_dir: Path = tmp_path / "train"
    result_dir.mkdir()
    write_summary_json(
        str(result_dir / "summary.json"),
        {
            "interval_method": "origin_bootstrap_v1",
            "champion": {
                "model_uri": "models:/demand/4",
                "registered_version": 4,
                "reconciliation": "bottom_up",
                "interval_method": "origin_bootstrap_v1",
            },
            "promotion": {"promoted_at": "2026-11-01T12:00:00+00:00"},
        },
    )
    times: pd.DatetimeIndex = pd.date_range("2026-07-01", periods=24, freq="h")
    gold_rows: list[dict[str, Any]] = [
        {
            "service": service,
            "pickup_hour": timestamp,
            "trips": float(index + step + 1),
        }
        for index, service in enumerate(SERVICES)
        for step, timestamp in enumerate(times)
    ]
    spark: FakeSpark = FakeSpark({"gold_hourly": pd.DataFrame(gold_rows)})
    report: pd.DataFrame = pd.DataFrame(
        [
            {
                "scheme": "A",
                "family": "good",
                "reconciliation": "bottom_up",
                "selection_score": 2.0,
                "mase_mean": 1.0,
            }
        ]
    )
    selection: SelectionResult = SelectionResult(
        report=report,
        best=report.iloc[0].to_dict(),
        best_scheme_name="A",
        best_family="good",
        best_reconciliation="bottom_up",
        best_selected={"mlf_init_params": {"lags": [24]}},
        val_predictions={("A", "good"): pd.DataFrame()},
        selected_configs={("A", "good"): {"mlf_init_params": {"lags": [24]}}},
    )
    calibrations: list[dict[str, Any]] = []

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
            champion=make_champion("model"),
            champion_name="model_model",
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
            calibration=pd.DataFrame({"unique_id": ["yellow"]}),
            load_check_rows=1,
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
        """Ignore the baseline table write.

        Args:
            spark_arg: Spark session adapter.
            rows: Baseline rows.
            table: Target baseline table.
        """
        del spark_arg, rows, table

    def fake_evaluate_august_holdout(*args: Any, **kwargs: Any) -> HoldoutResult:
        """Return a losing holdout outcome.

        Args:
            *args: Positional holdout inputs.
            **kwargs: Holdout keywords.

        Returns:
            The losing holdout result.
        """
        del args, kwargs
        return HoldoutResult(
            holdout_available=True,
            august_metrics={"status": "ok"},
            challenger_r=0.1,
            champion_r=0.9,
            dm_pvalue=0.9,
        )

    def fake_build_interval_calibration(
        champion_arg: Any,
        frame: pd.DataFrame,
        config_arg: ForecastConfig,
        **kwargs: Any,
    ) -> IntervalCalibration:
        """Record calibration inputs and return versioned residuals.

        Args:
            champion_arg: Model passed to the backtest.
            frame: Calibration history.
            config_arg: Forecast configuration.
            kwargs: Calibration keywords.

        Returns:
            Synthetic interval calibration artifacts.
        """
        del champion_arg, frame, config_arg
        calibrations.append(dict(kwargs))
        residual_value: float = 0.2 if kwargs.get("model_version") == "4" else 0.1
        residuals: pd.DataFrame = pd.DataFrame(
            {
                "origin": ["o"],
                "series": ["yellow"],
                "h": [1],
                "residual": [residual_value],
                "model_version": ["5"],
                "interval_method": ["origin_bootstrap_v1"],
            }
        )
        return IntervalCalibration(
            method="origin_bootstrap_v1",
            residuals=residuals,
            report=pd.DataFrame({"series": ["yellow"], "n": [1]}),
            gates={"passed": False},
        )

    serving_model: Any = SimpleNamespace(models_={"champion": object()})
    flavor: FakeFlavor = FakeFlavor(default_model=serving_model)
    monkeypatch.setattr(
        "fabric_forecast.orchestration.load_forecast_config",
        lambda _path: small_config(),
    )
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
    summary: dict[str, Any] = run_train_forecast(
        spark=spark,
        config_path="unused.json",
        result_dir=str(result_dir),
        hourly_table="gold_hourly",
        experiment="demand",
        registered_model="demand",
        champion_alias="champion",
        baseline_table="forecast_monitoring_baseline",
        calibration_table="forecast_calibration",
        interval_residuals_table="forecast_interval_residuals",
        smoke=True,
        logger=FakeLogger(),
        client=FakeClient(),
        flavor=flavor,
        now=now,
        finished_at=now,
    )
    assert summary["status"] == "ok"
    assert summary["promotion"]["action"] == "retain"
    assert summary["champion"]["registered_version"] == 4
    assert summary["champion"]["interval_method"] == "origin_bootstrap_v1"
    assert summary["interval_calibration_version"] == "4"
    assert [call.get("model_version") for call in calibrations] == ["5", "4"]
    assert calibrations[1].get("method") == "origin_bootstrap_v1"
    assert flavor.loaded_uris == ["models:/demand/4"]
    residual_writes: list[dict[str, Any]] = [
        record for record in spark.writes if record["table"] == "forecast_interval_residuals"
    ]
    assert len(residual_writes) == 1
    assert residual_writes[0]["rows"]["model_version"].tolist() == ["4"]
    assert residual_writes[0]["rows"]["interval_method"].tolist() == ["origin_bootstrap_v1"]
    assert residual_writes[0]["rows"]["residual"].tolist() == [0.2]
    assert not any(record["table"] == "forecast_calibration" for record in spark.writes)


def test_load_monitoring_predictions_pushes_series_and_cutoff_filters() -> None:
    """Monitoring predictions apply the series/cutoff filters in Spark before collection."""
    max_time: pd.Timestamp = pd.Timestamp("2026-08-01 12:00", tz="UTC")
    old_time: pd.Timestamp = max_time - timedelta(days=36)
    cutoff: pd.Timestamp = max_time - timedelta(days=35)
    frame: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow", "yellow", "yellow", "total", "green", "yellow"],
            "level": ["hour", "hour", "hour", "hour", "hour", "day"],
            "variant": [
                "reconciled",
                "reconciled",
                "reconciled",
                "reconciled",
                "reconciled",
                "reconciled",
            ],
            "reconciliation": ["bottom_up"] * 6,
            "target_start_utc": [
                old_time,
                cutoff + timedelta(hours=1),
                cutoff + timedelta(hours=1),
                cutoff + timedelta(hours=1),
                max_time,
                cutoff + timedelta(hours=3),
            ],
            "origin": [
                pd.Timestamp("2026-07-01 00:00", tz="UTC"),
                pd.Timestamp("2026-07-20 00:00", tz="UTC"),
                pd.Timestamp("2026-07-21 00:00", tz="UTC"),
                pd.Timestamp("2026-07-20 00:00", tz="UTC"),
                pd.Timestamp("2026-07-20 00:00", tz="UTC"),
                pd.Timestamp("2026-07-20 00:00", tz="UTC"),
            ],
            "y_hat": [1.0, 2.0, 3.0, 4.0, 5.0, 6.0],
        }
    )
    spark: FakeSpark = FakeSpark({"gold_predictions": frame})
    loaded: Any = load_monitoring_predictions(
        spark,
        table="gold_predictions",
        lookback_days=35,
        data_through=max_time,
        reconciliation="bottom_up",
    )
    assert loaded.cutoff == cutoff
    predictions: pd.DataFrame = loaded.predictions
    assert tuple(predictions.columns) == ("series", "ds", "y_hat")
    assert len(predictions) == 2
    yellow_rows: pd.DataFrame = predictions.loc[predictions["series"] == "yellow"]
    assert yellow_rows["y_hat"].tolist() == [3.0]
    calls: list[tuple[str, Any]] = spark.read.calls
    assert calls[0][0] == "filter"
    assert "level = 'hour'" in calls[0][1]
    assert "variant = 'reconciled'" in calls[0][1]
    filter_clauses: list[str] = split_conditions(calls[1][1])
    assert any("series IN" in clause for clause in filter_clauses)
    assert "reconciliation = 'bottom_up'" in filter_clauses
    assert any(
        "target_start_utc >= TIMESTAMP '2026-06-27 12:00:00'" in clause for clause in filter_clauses
    )
    assert calls[2] == ("select", ("series", "target_start_utc", "origin", "y_hat"))
    assert calls[3][0] == "toPandas"


def test_load_monitoring_predictions_anchors_cutoff_to_data_through() -> None:
    """The cutoff anchors to the finalized actual hour, not the future forecast horizon."""
    data_through: pd.Timestamp = pd.Timestamp("2026-08-01 12:00", tz="UTC")
    horizon_end: pd.Timestamp = data_through + timedelta(hours=672)
    kept_time: pd.Timestamp = data_through - timedelta(days=20)
    old_time: pd.Timestamp = data_through - timedelta(days=36)
    frame: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow", "yellow", "yellow"],
            "level": ["hour", "hour", "hour"],
            "variant": ["reconciled", "reconciled", "reconciled"],
            "reconciliation": ["bottom_up", "bottom_up", "bottom_up"],
            "target_start_utc": [old_time, kept_time, horizon_end],
            "origin": [data_through, data_through, data_through],
            "y_hat": [1.0, 2.0, 3.0],
        }
    )
    spark: FakeSpark = FakeSpark({"gold_predictions": frame})
    loaded: Any = load_monitoring_predictions(
        spark,
        table="gold_predictions",
        lookback_days=35,
        data_through=data_through,
        reconciliation="bottom_up",
    )
    assert loaded.cutoff == data_through - timedelta(days=35)
    predictions: pd.DataFrame = loaded.predictions
    assert predictions["ds"].tolist() == [kept_time, horizon_end]
    assert predictions["y_hat"].tolist() == [2.0, 3.0]
    filter_clauses: list[str] = split_conditions(spark.read.calls[1][1])
    assert "reconciliation = 'bottom_up'" in filter_clauses
    assert any(
        "target_start_utc >= TIMESTAMP '2026-06-27 12:00:00'" in clause for clause in filter_clauses
    )


def test_load_monitoring_predictions_reads_only_active_reconciliation_method() -> None:
    """Monitoring keeps only rows written with the active reconciliation method."""
    data_through: pd.Timestamp = pd.Timestamp("2026-08-01 12:00", tz="UTC")
    kept_time: pd.Timestamp = data_through - timedelta(days=1)
    frame: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow", "yellow"],
            "level": ["hour", "hour"],
            "variant": ["reconciled", "reconciled"],
            "reconciliation": ["bottom_up", "mint_ols"],
            "target_start_utc": [kept_time, kept_time],
            "origin": [data_through, data_through],
            "y_hat": [2.0, 3.0],
        }
    )
    spark: FakeSpark = FakeSpark({"gold_predictions": frame})
    loaded: Any = load_monitoring_predictions(
        spark,
        table="gold_predictions",
        lookback_days=35,
        data_through=data_through,
        reconciliation="bottom_up",
    )
    predictions: pd.DataFrame = loaded.predictions
    assert predictions["y_hat"].tolist() == [2.0]
    filter_clauses: list[str] = split_conditions(spark.read.calls[1][1])
    assert "reconciliation = 'bottom_up'" in filter_clauses


def test_load_monitoring_data_through_reads_latest_finalized_hour() -> None:
    """The anchor is the maximum finalized local pickup_hour converted to UTC."""
    rows: pd.DataFrame = pd.DataFrame(
        {
            "service": ["yellow", "yellow", "green", "total"],
            "pickup_hour": [
                pd.Timestamp("2026-08-01 10:00"),
                pd.Timestamp("2026-08-01 11:00"),
                pd.Timestamp("2026-08-01 09:00"),
                pd.Timestamp("2026-08-01 12:00"),
            ],
            "trips": [1.0, 2.0, 3.0, 4.0],
        }
    )
    spark: FakeSpark = FakeSpark({"gold_demand_hourly": rows})
    data_through: Any = load_monitoring_data_through(spark, table="gold_demand_hourly")
    assert data_through == pd.Timestamp("2026-08-01 15:00", tz="UTC")
    assert spark.read.calls[0][0] == "filter"
    assert "service IN" in spark.read.calls[0][1]
    assert spark.read.calls[1] == ("agg", {"pickup_hour": "max"})


def test_run_monitor_forecast_anchors_lookback_to_finalized_actuals(tmp_path: Path) -> None:
    """The monitoring run anchors its Spark cutoff to the latest finalized actual hour.

    Args:
        tmp_path: Temporary directory for the summary files.
    """
    local_times: pd.DatetimeIndex = pd.date_range("2026-08-01", periods=42 * 24, freq="h")
    gold: pd.DataFrame = pd.DataFrame(
        {
            "service": "yellow",
            "pickup_hour": local_times,
            "trips": [100.0 + float(step) * 0.01 for step in range(len(local_times))],
        }
    )
    actual_utc: pd.DatetimeIndex = local_times.tz_localize("America/New_York").tz_convert("UTC")
    data_through: pd.Timestamp = pd.Timestamp(actual_utc[-1])
    horizon: pd.DatetimeIndex = pd.date_range(
        data_through + timedelta(hours=1), periods=672, freq="h", tz="UTC"
    )
    prediction_times: pd.DatetimeIndex = actual_utc.append(horizon)
    predictions: pd.DataFrame = pd.DataFrame(
        {
            "series": "yellow",
            "level": "hour",
            "variant": "reconciled",
            "reconciliation": "bottom_up",
            "target_start_utc": prediction_times,
            "origin": data_through,
            "y_hat": [100.0] * len(prediction_times),
        }
    )
    baseline: pd.DataFrame = pd.DataFrame(
        {"registered_version": ["5"], "series": ["yellow"], "r0": [1.0]}
    )
    hourly_table: str = "ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly"
    spark: FakeSpark = FakeSpark(
        {
            hourly_table: gold,
            "gold_predictions": predictions,
            "forecast_monitoring_baseline": baseline,
        }
    )
    result_dir: Path = tmp_path / "monitor"
    result_dir.mkdir()
    summary_path: Path = tmp_path / "train_summary.json"
    write_summary_json(
        str(summary_path),
        {
            "champion": {
                "registered_version": "5",
                "model_uri": "models:/demand/5",
                "reconciliation": "bottom_up",
            }
        },
    )
    summary: dict[str, Any] = run_monitor_forecast(
        spark,
        monitoring_schema=None,
        lookback_days=35,
        delta=0.2,
        consecutive=3,
        hourly_table=hourly_table,
        predictions_table="gold_predictions",
        monitoring_table="gold_monitoring",
        baseline_table="forecast_monitoring_baseline",
        train_summary_path=str(summary_path),
        result_dir=str(result_dir),
        now=datetime(2026, 9, 13, tzinfo=UTC),
        run_id="run-1",
        finished_at=datetime(2026, 9, 13, tzinfo=UTC),
    )
    cutoff: pd.Timestamp = data_through - timedelta(days=35)
    prediction_filters: list[str] = [
        call[1]
        for call in spark.read.calls
        if call[0] == "filter" and "target_start_utc >= TIMESTAMP" in call[1]
    ]
    assert len(prediction_filters) == 1
    assert f"TIMESTAMP '{cutoff.strftime('%Y-%m-%d %H:%M:%S')}'" in prediction_filters[0]
    assert "reconciliation = 'bottom_up'" in split_conditions(prediction_filters[0])
    assert summary["status"] == "ok"
    assert summary["windows"] == 36
    written: pd.DataFrame = spark.writes[0]["rows"]
    assert int(written["complete"].sum()) == 34


def test_load_monitoring_actuals_pushes_cutoff_and_service_filters() -> None:
    """Monitoring actuals filter the 35-day cutoff plus the 7-day baseline lag in Spark."""
    cutoff: pd.Timestamp = pd.Timestamp("2026-08-01 12:00", tz="UTC")
    local_threshold: pd.Timestamp = pd.Timestamp("2026-07-25 08:00")
    rows: list[dict[str, Any]] = []
    for service_index, service in enumerate(SERVICES):
        base: float = 10.0 + service_index
        rows.append(
            {
                "service": service,
                "pickup_hour": local_threshold - timedelta(hours=1),
                "trips": base,
                "extra": "old",
            }
        )
        rows.append(
            {
                "service": service,
                "pickup_hour": local_threshold,
                "trips": base + 1.0,
                "extra": "keep",
            }
        )
        rows.append(
            {
                "service": service,
                "pickup_hour": local_threshold + timedelta(hours=1),
                "trips": base + 2.0,
                "extra": "keep",
            }
        )
    spark: FakeSpark = FakeSpark({"ws.lh_gold.dbo.gold_demand_hourly": pd.DataFrame(rows)})
    actuals: pd.DataFrame = load_monitoring_actuals(
        spark,
        table="ws.lh_gold.dbo.gold_demand_hourly",
        cutoff=cutoff,
    )
    assert tuple(actuals.columns) == ("series", "ds", "y")
    assert len(actuals) == 2 * len(SERVICES)
    assert set(actuals["series"]) == set(SERVICES)
    assert actuals["ds"].min() == pd.Timestamp(
        "2026-07-25 08:00", tz="America/New_York"
    ).tz_convert("UTC")
    calls: list[tuple[str, Any]] = spark.read.calls
    filter_index: int = next(index for index, call in enumerate(calls) if call[0] == "filter")
    clauses: list[str] = split_conditions(calls[filter_index][1])
    assert any("service IN" in clause for clause in clauses)
    assert any("pickup_hour >= TIMESTAMP '2026-07-25 08:00:00'" in clause for clause in clauses)
    assert ("select", ("service", "pickup_hour", "trips")) in calls
    assert calls[-1][0] == "toPandas"


def test_load_monitoring_baseline_filters_version_in_spark() -> None:
    """The baseline read filters by registered version and selects ``series``/``r0``."""
    frame: pd.DataFrame = pd.DataFrame(
        {
            "registered_version": ["5", "5", "4"],
            "series": ["yellow", "green", "yellow"],
            "r0": [0.4, 0.5, 0.9],
            "level": ["hour", "hour", "hour"],
        }
    )
    spark: FakeSpark = FakeSpark({"forecast_monitoring_baseline": frame})
    baseline: pd.DataFrame = load_monitoring_baseline(
        spark, table="forecast_monitoring_baseline", version="5"
    )
    assert baseline["series"].tolist() == ["yellow", "green"]
    assert baseline["r0"].tolist() == [0.4, 0.5]
    assert [call[0] for call in spark.read.calls] == ["filter", "select", "toPandas"]
    assert "registered_version = '5'" in spark.read.calls[0][1]
    assert spark.read.calls[1] == ("select", ("series", "r0"))


def test_evaluate_monitoring_run_scores_latest_windows_and_retrain() -> None:
    """Monitoring evaluates windows, flags the latest alert and builds the table."""
    times: pd.DatetimeIndex = pd.date_range("2026-08-01", periods=216, freq="h", tz="UTC")
    actual: pd.DataFrame = pd.DataFrame(
        {
            "series": "yellow",
            "ds": times,
            "y": [100.0 + step * 0.1 for step in range(len(times))],
        }
    )
    baseline_source: pd.DataFrame = attach_lag7_baseline(actual)
    predictions: pd.DataFrame = actual.loc[actual["ds"] >= times[168]].assign(
        y_hat=lambda frame: frame["y"] + 50.0
    )[["series", "ds", "y_hat"]]
    baseline: pd.DataFrame = pd.DataFrame({"series": ["yellow"], "r0": [1.0]})
    now: datetime = datetime(2026, 8, 10, tzinfo=UTC)
    evaluation: Any = evaluate_monitoring_run(
        predictions,
        actual,
        baseline_source,
        baseline,
        lookback_days=35,
        policy=AlertPolicy(delta=0.2, consecutive=1),
        model_uri="models:/demand@champion",
        run_id="run-1",
        created_at=now,
    )
    assert len(evaluation.evaluated) == 2
    assert evaluation.decision["requested"] is True
    assert len(evaluation.latest_evaluated) == 1
    assert bool(evaluation.latest_evaluated["alert"].iloc[0]) is True
    assert len(evaluation.table) == 2
    assert (evaluation.table["run_id"] == "run-1").all()
    assert (evaluation.table["model_uri"] == "models:/demand@champion").all()
    assert evaluation.predictions["ds"].min() == times[168]


def test_evaluate_monitoring_run_anchors_lookback_to_finalized_actuals() -> None:
    """Future predictions beyond the finalized hour do not shorten the realized lookback."""
    times: pd.DatetimeIndex = pd.date_range("2026-08-01", periods=42 * 24, freq="h", tz="UTC")
    actual: pd.DataFrame = pd.DataFrame(
        {
            "series": "yellow",
            "ds": times,
            "y": [100.0 + float(step) * 0.01 for step in range(len(times))],
        }
    )
    baseline_source: pd.DataFrame = attach_lag7_baseline(actual)
    horizon: pd.DatetimeIndex = pd.date_range(
        times[-1] + timedelta(hours=1), periods=672, freq="h", tz="UTC"
    )
    prediction_times: pd.DatetimeIndex = times.append(horizon)
    predictions: pd.DataFrame = pd.DataFrame(
        {
            "series": "yellow",
            "ds": prediction_times,
            "y_hat": [100.0] * len(prediction_times),
        }
    )
    evaluation: Any = evaluate_monitoring_run(
        predictions,
        actual,
        baseline_source,
        pd.DataFrame({"series": ["yellow"], "r0": [1.0]}),
        lookback_days=35,
        policy=AlertPolicy(delta=0.2, consecutive=3),
        model_uri="models:/demand/5",
        run_id="run-1",
        created_at=datetime(2026, 9, 13, tzinfo=UTC),
    )
    expected_cutoff: pd.Timestamp = pd.Timestamp(times[-1]) - timedelta(days=35)
    assert evaluation.predictions["ds"].min() == expected_cutoff
    assert evaluation.predictions["ds"].max() == pd.Timestamp(horizon[-1])
    assert int(evaluation.evaluated["complete"].sum()) == 35


def test_evaluate_monitoring_run_keeps_configured_lookback_without_future_horizon() -> None:
    """When predictions end at the finalized hour, the configured lookback still applies."""
    times: pd.DatetimeIndex = pd.date_range("2026-08-01", periods=40 * 24, freq="h", tz="UTC")
    actual: pd.DataFrame = pd.DataFrame(
        {
            "series": "yellow",
            "ds": times,
            "y": [100.0 + float(step) * 0.01 for step in range(len(times))],
        }
    )
    baseline_source: pd.DataFrame = attach_lag7_baseline(actual)
    predictions: pd.DataFrame = actual.loc[:, ["series", "ds", "y"]].assign(
        y_hat=lambda frame: frame["y"] + 1.0
    )
    evaluation: Any = evaluate_monitoring_run(
        predictions.loc[:, ["series", "ds", "y_hat"]],
        actual,
        baseline_source,
        pd.DataFrame({"series": ["yellow"], "r0": [1.0]}),
        lookback_days=35,
        policy=AlertPolicy(delta=0.2, consecutive=3),
        model_uri="models:/demand/5",
        run_id="run-1",
        created_at=datetime(2026, 9, 10, tzinfo=UTC),
    )
    expected_cutoff: pd.Timestamp = pd.Timestamp(times[-1]) - timedelta(days=35)
    assert evaluation.predictions["ds"].min() == expected_cutoff


def test_monitoring_summary_builders_preserve_statuses() -> None:
    """Monitoring summaries cover no-predictions, no-windows and ok paths."""
    now: datetime = datetime(2026, 8, 10, tzinfo=UTC)
    no_predictions: dict[str, Any] = build_monitoring_no_predictions_summary(
        version="5", model_uri="models:/demand/5", run_id="run-1", now=now
    )
    assert no_predictions == {
        "status": "no-predictions",
        "serving_version": "5",
        "model_uri": "models:/demand/5",
        "run_id": "run-1",
        "finished_at": now.isoformat(),
    }
    predictions: pd.DataFrame = pd.DataFrame(
        {"series": ["yellow"], "ds": [pd.Timestamp("2026-08-01", tz="UTC")], "y_hat": [1.0]}
    )
    actuals: pd.DataFrame = pd.DataFrame(
        {"series": ["yellow"], "ds": [pd.Timestamp("2026-08-02", tz="UTC")], "y": [1.0]}
    )
    no_windows: dict[str, Any] = build_monitoring_no_windows_summary(
        version="5",
        model_uri="models:/demand/5",
        run_id="run-1",
        predictions=predictions,
        actuals=actuals,
        monitoring_table=True,
        finished_at=now,
    )
    assert no_windows["status"] == "no-windows"
    assert no_windows["windows_written"] == 0
    assert no_windows["predictions_min"] == "2026-08-01T00:00:00+00:00"
    assert no_windows["actuals_max"] == "2026-08-02T00:00:00+00:00"
    evaluated: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow"],
            "level": ["hour"],
            "window_start": [pd.Timestamp("2026-08-01", tz="UTC")],
            "hours": [24],
            "actual": [100.0],
            "predicted": [90.0],
            "baseline": [110.0],
            "r_k": [0.8],
            "complete": [True],
            "alert": [True],
            "dq_alert": [False],
        }
    )
    table: pd.DataFrame = evaluated.assign(run_id="run-1", model_uri="models:/demand/5")
    evaluation: Any = SimpleNamespace(
        predictions=predictions,
        evaluated=evaluated,
        table=table,
        decision={
            "requested": True,
            "series": ["yellow"],
            "windows": ["2026-08-01T00:00:00+00:00"],
        },
        latest_evaluated=evaluated,
    )
    baseline: pd.DataFrame = pd.DataFrame({"series": ["yellow"], "r0": [0.5]})
    summary: dict[str, Any] = build_monitoring_summary(
        version="5",
        model_uri="models:/demand/5",
        run_id="run-1",
        evaluation=evaluation,
        baseline=baseline,
        monitoring_table=True,
        finished_at=now,
    )
    assert summary["status"] == "ok"
    assert summary["windows"] == 1
    assert summary["windows_written"] == 1
    assert summary["alerts"] == 1
    assert summary["dq_alerts"] == 0
    assert summary["retrain_requested"] is True
    assert summary["latest_window"] == "2026-08-01T00:00:00+00:00"
    assert summary["finished_at"] == now.isoformat()


def monitoring_frames(
    days: Sequence[tuple[int, bool]],
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Build predictions, actuals and lag-7 baseline for consecutive UTC-day windows.

    Args:
        days: Observed hours and breach flag for each UTC day, oldest first.

    Returns:
        Predictions, actuals and the lag-7 baseline source for one series.
    """
    frames: list[pd.DataFrame] = []
    origin: pd.Timestamp = pd.Timestamp("2026-08-01", tz="UTC")
    for day, (hours, breached) in enumerate(days):
        times: pd.DatetimeIndex = pd.date_range(
            origin + timedelta(days=day), periods=hours, freq="h"
        )
        predicted: float = 110.0 if breached else 101.0
        lag: float = 99.0 if breached else 102.0
        frames.append(
            pd.DataFrame(
                {
                    "series": "yellow",
                    "ds": times,
                    "y": 100.0,
                    "y_hat": predicted,
                    "y_lag7": lag,
                }
            )
        )
    frame: pd.DataFrame = pd.concat(frames, ignore_index=True)
    predictions: pd.DataFrame = frame.loc[:, ["series", "ds", "y_hat"]]
    actuals: pd.DataFrame = frame.loc[:, ["series", "ds", "y"]]
    baseline_source: pd.DataFrame = frame.loc[:, ["series", "ds", "y_lag7"]]
    return predictions, actuals, baseline_source


def test_monitoring_summary_preserves_trigger_with_partial_trailing_window() -> None:
    """The summary derives alerts and the trigger from the latest completed window."""
    frames: tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame] = monitoring_frames(
        [(24, True), (24, True), (24, True), (12, False)]
    )
    predictions: pd.DataFrame = frames[0]
    actuals: pd.DataFrame = frames[1]
    baseline_source: pd.DataFrame = frames[2]
    baseline: pd.DataFrame = pd.DataFrame({"series": ["yellow"], "r0": [1.0]})
    now: datetime = datetime(2026, 8, 5, tzinfo=UTC)
    evaluation: Any = evaluate_monitoring_run(
        predictions,
        actuals,
        baseline_source,
        baseline,
        lookback_days=35,
        policy=AlertPolicy(delta=0.2, consecutive=3),
        model_uri="models:/demand/5",
        run_id="run-1",
        created_at=now,
    )
    trailing: pd.Series = evaluation.evaluated.loc[~evaluation.evaluated["complete"]].iloc[0]
    assert bool(trailing["dq_alert"]) is True
    assert trailing["dq_reason"] == "incomplete-window"
    assert int(trailing["consecutive_breaches"]) == 3
    assert bool(trailing["alert"]) is True
    assert evaluation.decision["requested"] is True
    summary: dict[str, Any] = build_monitoring_summary(
        version="5",
        model_uri="models:/demand/5",
        run_id="run-1",
        evaluation=evaluation,
        baseline=baseline,
        monitoring_table=True,
        finished_at=now,
    )
    assert summary["status"] == "ok"
    assert summary["windows"] == 4
    assert summary["alerts"] == 1
    assert summary["dq_alerts"] == 1
    assert summary["retrain_requested"] is True
    assert summary["retrain_context"]["series"] == ["yellow"]
    assert summary["latest_window"] == pd.Timestamp("2026-08-04", tz="UTC").isoformat()


def test_monitoring_summary_clears_trigger_when_latest_completed_window_is_clean() -> None:
    """A clean latest completed window clears alerts even with a partial tail."""
    frames: tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame] = monitoring_frames(
        [(24, True), (24, True), (24, True), (24, False), (12, False)]
    )
    predictions: pd.DataFrame = frames[0]
    actuals: pd.DataFrame = frames[1]
    baseline_source: pd.DataFrame = frames[2]
    baseline: pd.DataFrame = pd.DataFrame({"series": ["yellow"], "r0": [1.0]})
    now: datetime = datetime(2026, 8, 6, tzinfo=UTC)
    evaluation: Any = evaluate_monitoring_run(
        predictions,
        actuals,
        baseline_source,
        baseline,
        lookback_days=35,
        policy=AlertPolicy(delta=0.2, consecutive=3),
        model_uri="models:/demand/5",
        run_id="run-1",
        created_at=now,
    )
    assert evaluation.decision["requested"] is False
    summary: dict[str, Any] = build_monitoring_summary(
        version="5",
        model_uri="models:/demand/5",
        run_id="run-1",
        evaluation=evaluation,
        baseline=baseline,
        monitoring_table=True,
        finished_at=now,
    )
    assert summary["alerts"] == 0
    assert summary["dq_alerts"] == 1
    assert summary["retrain_requested"] is False
    assert summary["retrain_context"] == {"requested": False, "series": [], "windows": []}


def test_write_monitoring_table_merges_without_rewriting_history() -> None:
    """The monitoring write inserts only new windows and creates an absent table."""
    spark: FakeSpark = FakeSpark({"gold_monitoring": pd.DataFrame()}, existing=["gold_monitoring"])
    table: pd.DataFrame = pd.DataFrame(
        {
            "series": ["yellow"],
            "level": ["hour"],
            "window_start": [pd.Timestamp("2026-08-01", tz="UTC")],
        }
    )
    write_monitoring_table(spark, table, schema=None, table_name="gold_monitoring")
    assert spark.queries
    assert "WHEN NOT MATCHED THEN INSERT *" in spark.queries[0]
    assert "WHEN MATCHED THEN UPDATE SET *" not in spark.queries[0]
    assert spark.temp_views
    fresh: FakeSpark = FakeSpark({}, existing=[])
    write_monitoring_table(
        fresh,
        pd.DataFrame(columns=["series"]),
        schema="SCHEMA",
        table_name="gold_monitoring",
    )
    assert len(fresh.writes) == 1
    assert fresh.writes[0]["table"] == "gold_monitoring"
    assert fresh.writes[0]["schema"] == "SCHEMA"


def monitoring_table_for_window(hours: int, *, run_id: str) -> pd.DataFrame:
    """Build a monitoring table row for a partial or complete UTC-day window.

    Args:
        hours: Observed hours in the window; 24 makes the window complete.
        run_id: Monitoring run identifier persisted on the row.

    Returns:
        The monitoring table produced by :func:`evaluate_monitoring_run`.
    """
    times: pd.DatetimeIndex = pd.date_range("2026-08-01", periods=hours, freq="h", tz="UTC")
    values: list[float] = [100.0 + float(step) for step in range(hours)]
    actual: pd.DataFrame = pd.DataFrame({"series": "yellow", "ds": times, "y": values})
    predictions: pd.DataFrame = pd.DataFrame(
        {"series": "yellow", "ds": times, "y_hat": [value + 0.5 for value in values]}
    )
    baseline_source: pd.DataFrame = pd.DataFrame(
        {"series": "yellow", "ds": times, "y_lag7": [value + 1.0 for value in values]}
    )
    evaluation: Any = evaluate_monitoring_run(
        predictions,
        actual,
        baseline_source,
        pd.DataFrame({"series": ["yellow"], "r0": [1.0]}),
        lookback_days=35,
        policy=AlertPolicy(delta=0.2, consecutive=3),
        model_uri="models:/demand/3",
        run_id=run_id,
        created_at=datetime(2026, 8, 2, tzinfo=UTC),
    )
    return evaluation.table


def test_write_monitoring_table_updates_incomplete_window_until_complete() -> None:
    """A first-seen partial window is updated in place once the UTC day completes."""
    partial: pd.DataFrame = monitoring_table_for_window(12, run_id="run-partial")
    complete: pd.DataFrame = monitoring_table_for_window(24, run_id="run-complete")
    assert not bool(partial["complete"].iloc[0])
    assert pd.isna(partial["r_k"].iloc[0])
    assert bool(complete["complete"].iloc[0])
    spark: FakeSpark = FakeSpark({"gold_monitoring": pd.DataFrame()}, existing=["gold_monitoring"])
    write_monitoring_table(spark, partial, schema=None, table_name="gold_monitoring")
    write_monitoring_table(spark, complete, schema=None, table_name="gold_monitoring")
    assert len(spark.queries) == 2
    for query in spark.queries:
        assert "WHEN MATCHED AND target.complete = false THEN UPDATE SET *" in query
        assert "WHEN NOT MATCHED THEN INSERT *" in query
        assert "WHEN MATCHED THEN UPDATE SET *" not in query
    partial_view: pd.DataFrame = spark.temp_views[0][1]
    complete_view: pd.DataFrame = spark.temp_views[1][1]
    assert bool(partial_view["complete"].iloc[0]) is False
    assert pd.isna(partial_view["r_k"].iloc[0])
    assert bool(complete_view["complete"].iloc[0]) is True
    assert int(complete_view["hours"].iloc[0]) == 24
    assert float(complete_view["r_k"].iloc[0]) == pytest.approx(0.5)


def test_write_monitoring_table_freezes_completed_rows_on_rerun() -> None:
    """A rerun of a finalized window cannot rewrite its completed row."""
    complete: pd.DataFrame = monitoring_table_for_window(24, run_id="run-first")
    rerun: pd.DataFrame = monitoring_table_for_window(24, run_id="run-rerun")
    spark: FakeSpark = FakeSpark({"gold_monitoring": pd.DataFrame()}, existing=["gold_monitoring"])
    write_monitoring_table(spark, complete, schema=None, table_name="gold_monitoring")
    write_monitoring_table(spark, rerun, schema=None, table_name="gold_monitoring")
    assert spark.temp_views[1][1]["run_id"].iloc[0] == "run-rerun"
    for query in spark.queries:
        assert "target.series = source.series" in query
        assert "target.level = source.level" in query
        assert "target.window_start = source.window_start" in query
        assert "WHEN MATCHED AND target.complete = false THEN UPDATE SET *" in query
        assert "WHEN NOT MATCHED THEN INSERT *" in query
        assert "WHEN MATCHED THEN UPDATE SET *" not in query


def test_serving_identity_and_missing_summary(tmp_path: Path) -> None:
    """Monitoring identity reads champion fields and tolerates a missing summary.

    Args:
        tmp_path: Temporary directory for the summary file.
    """
    path: Path = tmp_path / "summary.json"
    assert load_serving_identity(str(path)) == serving_identity({})
    write_summary_json(
        str(path),
        {
            "champion": {
                "registered_version": 6,
                "model_uri": "models:/demand/6",
                "reconciliation": "mint_ols",
            }
        },
    )
    identity: Any = load_serving_identity(str(path))
    assert identity.registered_version == "6"
    assert identity.model_uri == "models:/demand/6"
    assert identity.reconciliation == "mint_ols"
    write_summary_json(
        str(path),
        {
            "reconciliation": "bottom_up",
            "champion": {"registered_version": 7, "model_uri": "models:/demand/7"},
        },
    )
    legacy: Any = load_serving_identity(str(path))
    assert legacy.reconciliation == "bottom_up"


def test_select_serving_configuration_rejects_crafted_summary_values() -> None:
    """Serving selection rejects crafted reconciliation, interval and model URI values."""
    valid: Any = select_serving_configuration(
        {
            "champion": {
                "model_uri": "models:/demand@champion",
                "reconciliation": "mint_ols",
                "interval_method": "origin_bootstrap_v1",
            }
        },
        default_model_uri="models:/demand/Production",
        default_reconciliation="bottom_up",
    )
    assert valid.model_uri == "models:/demand@champion"
    assert valid.reconciliation == "mint_ols"
    assert valid.interval_method == "origin_bootstrap_v1"
    with pytest.raises(ValueError, match="invalid reconciliation"):
        select_serving_configuration(
            {"champion": {"reconciliation": "bottom_up' OR '1'='1"}},
            default_model_uri="models:/demand/Production",
            default_reconciliation="bottom_up",
        )
    with pytest.raises(ValueError, match="invalid reconciliation"):
        select_serving_configuration(
            {"reconciliation": "bottom_up'; DROP TABLE gold_predictions;--"},
            default_model_uri="models:/demand/Production",
            default_reconciliation="bottom_up",
        )
    with pytest.raises(ValueError, match="invalid reconciliation"):
        select_serving_configuration(
            {},
            default_model_uri="models:/demand/Production",
            default_reconciliation="not_a_method",
        )
    with pytest.raises(ValueError, match="invalid interval method"):
        select_serving_configuration(
            {
                "champion": {
                    "model_uri": "models:/demand/5",
                    "interval_method": "legacy'; DROP TABLE gold_predictions;--",
                }
            },
            default_model_uri="models:/demand/Production",
            default_reconciliation="bottom_up",
        )
    with pytest.raises(ValueError, match="invalid interval method"):
        select_serving_configuration(
            {
                "interval_method": "not_a_method",
                "champion": {"model_uri": "models:/demand/5"},
            },
            default_model_uri="models:/demand/Production",
            default_reconciliation="bottom_up",
        )
    malformed_uris: tuple[str, ...] = (
        "file:///tmp/model",
        "runs:/abc/model",
        "models:/demand/5; DROP TABLE gold_predictions",
        "models:/other/5",
        "models:/demand",
        "models:/demand/../production",
    )
    for bad_uri in malformed_uris:
        with pytest.raises(ValueError, match="invalid model uri"):
            select_serving_configuration(
                {"champion": {"model_uri": bad_uri}},
                default_model_uri="models:/demand/Production",
                default_reconciliation="bottom_up",
            )
    with pytest.raises(ValueError, match="invalid model uri"):
        select_serving_configuration(
            {},
            default_model_uri="file:///tmp/model",
            default_reconciliation="bottom_up",
        )


def test_serving_calibration_and_residual_loaders_validate_inputs() -> None:
    """Residual and calibration adapters validate methods and table names before reads."""
    spark: FakeSpark = FakeSpark({}, existing=[])
    with pytest.raises(ValueError, match="invalid interval method"):
        load_interval_residuals(
            spark,
            table="forecast_interval_residuals",
            model_version="5",
            interval_method="origin_bootstrap_v1'; DROP TABLE x;--",
        )
    with pytest.raises(ValueError, match="invalid table name"):
        load_interval_residuals(
            spark,
            table="forecast_interval_residuals; DROP TABLE x",
            model_version="5",
            interval_method="origin_bootstrap_v1",
        )
    with pytest.raises(ValueError, match="invalid interval method"):
        load_serving_calibration(
            spark,
            interval_method="not_a_method",
            serving_version="5",
            residuals_table="forecast_interval_residuals",
            calibration_table="forecast_calibration",
        )
    with pytest.raises(ValueError, match="invalid table name"):
        load_serving_calibration(
            spark,
            interval_method="legacy",
            serving_version="5",
            residuals_table="forecast_interval_residuals; DROP TABLE x",
            calibration_table="forecast_calibration",
        )
    with pytest.raises(ValueError, match="invalid table name"):
        load_serving_calibration(
            spark,
            interval_method="legacy",
            serving_version="5",
            residuals_table="forecast_interval_residuals",
            calibration_table="forecast_calibration; DROP TABLE x",
        )
    assert spark.read.calls == []
    qualified: Any = load_interval_residuals(
        spark,
        table="ws.lh.dbo.forecast_interval_residuals",
        model_version="5",
        interval_method="origin_bootstrap_v1",
    )
    assert qualified.residuals is None


def test_monitoring_loaders_validate_reconciliation_and_tables() -> None:
    """Monitoring adapters reject crafted reconciliation methods and table names."""
    data_through: pd.Timestamp = pd.Timestamp("2026-08-01 12:00", tz="UTC")
    spark: FakeSpark = FakeSpark({}, existing=[])
    with pytest.raises(ValueError, match="invalid reconciliation"):
        load_monitoring_predictions(
            spark,
            table="gold_predictions",
            lookback_days=35,
            data_through=data_through,
            reconciliation="bottom_up' OR '1'='1",
        )
    with pytest.raises(ValueError, match="invalid table name"):
        load_monitoring_predictions(
            spark,
            table="gold_predictions; DROP TABLE x",
            lookback_days=35,
            data_through=data_through,
            reconciliation="bottom_up",
        )
    with pytest.raises(ValueError, match="invalid table name"):
        load_monitoring_data_through(spark, table="gold_demand_hourly; DROP TABLE x")
    with pytest.raises(ValueError, match="invalid table name"):
        load_monitoring_actuals(spark, table="gold_demand_hourly; DROP TABLE x", cutoff=None)
    with pytest.raises(ValueError, match="invalid table name"):
        load_monitoring_baseline(
            spark,
            table="forecast_monitoring_baseline; DROP TABLE x",
            version="5",
        )
    assert spark.read.calls == []


def test_monitoring_and_baseline_writers_validate_table_names() -> None:
    """Table-writing adapters validate table names before any write or SQL."""
    spark: FakeSpark = FakeSpark({}, existing=[])
    rows: pd.DataFrame = pd.DataFrame({"series": ["yellow"]})
    with pytest.raises(ValueError, match="invalid table name"):
        write_monitoring_table(
            spark,
            rows,
            schema=None,
            table_name="gold_monitoring; DROP TABLE x",
        )
    with pytest.raises(ValueError, match="invalid table name"):
        write_baseline_table(
            spark,
            rows,
            table="forecast_monitoring_baseline; DROP TABLE x",
        )
    legacy_interval: IntervalCalibration = IntervalCalibration(
        method="legacy",
        residuals=None,
        report=None,
        gates=None,
    )
    with pytest.raises(ValueError, match="invalid table name"):
        persist_interval_artifacts(
            spark,
            calibration=pd.DataFrame(),
            calibration_table="forecast_calibration; DROP TABLE x",
            promoted=False,
            interval=legacy_interval,
            model_version="5",
            result_dir="unused",
            residuals_table="forecast_interval_residuals",
        )
    with pytest.raises(ValueError, match="invalid table name"):
        persist_interval_artifacts(
            spark,
            calibration=pd.DataFrame(),
            calibration_table="forecast_calibration",
            promoted=False,
            interval=legacy_interval,
            model_version="5",
            result_dir="unused",
            residuals_table="forecast_interval_residuals; DROP TABLE x",
        )
    assert spark.writes == []
    assert spark.queries == []


def test_serving_identity_validates_crafted_summary_values(tmp_path: Path) -> None:
    """Monitoring identity rejects crafted summary model URIs and reconciliation methods.

    Args:
        tmp_path: Temporary directory for the training summary file.
    """
    with pytest.raises(ValueError, match="invalid model uri"):
        serving_identity({"champion": {"model_uri": "file:///tmp/model"}})
    with pytest.raises(ValueError, match="invalid reconciliation"):
        serving_identity({"champion": {"reconciliation": "bottom_up' OR '1'='1"}})
    path: Path = tmp_path / "summary.json"
    write_summary_json(
        str(path),
        {"champion": {"model_uri": "runs:/abc/model", "reconciliation": "bottom_up"}},
    )
    with pytest.raises(ValueError, match="invalid model uri"):
        load_serving_identity(str(path))
    write_summary_json(
        str(path),
        {
            "champion": {
                "registered_version": 6,
                "model_uri": "models:/demand/6",
                "reconciliation": "mint_ols",
            }
        },
    )
    valid: Any = load_serving_identity(str(path))
    assert valid.model_uri == "models:/demand/6"
    assert valid.reconciliation == "mint_ols"
