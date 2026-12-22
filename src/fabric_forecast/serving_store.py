"""Watermark and prediction persistence adapters for hourly serving.

The notebook owns the Fabric session and configuration constants; this module
owns the conditional watermark MERGE, ownership checks, replay-clock read and
the partitioned ``gold_predictions`` write, plus the end-to-end serving runner.
Spark is accessed through the narrow protocol from
:mod:`fabric_forecast.orchestration`, so the module is importable locally with
fake adapters.
"""

from __future__ import annotations

import contextlib
import json
import uuid
from datetime import UTC, datetime
from typing import Any

import pandas as pd

from fabric_forecast.config import ForecastConfig, load_forecast_config
from fabric_forecast.horizon import ForecastOrigin
from fabric_forecast.job import run_hourly_job
from fabric_forecast.orchestration import (
    ModelFlavor,
    ServingCalibration,
    ServingSelection,
    SparkLike,
    build_failure_summary,
    build_serving_issued_summary,
    build_serving_skip_summary,
    load_serving_calibration,
    load_summary_json,
    select_serving_configuration,
    sql_literal,
    write_summary_json,
)
from fabric_forecast.series import (
    assert_missing_hours,
    build_model_series,
    common_last_finalized,
    impute_missing_hours,
)
from fabric_forecast.validation import validate_reconciliation, validate_table_name
from fabric_forecast.watermark import (
    Lease,
    Watermark,
    build_watermark,
    new_lease,
    next_origin,
    resolve_clock,
    watermark_decision,
)

__all__: list[str] = [
    "claim_watermark",
    "ensure_watermark_columns",
    "read_replay_clock",
    "read_watermark",
    "run_serve_forecast",
    "watermark_payload",
    "write_predictions",
    "write_watermark",
]


def _utc(value: Any) -> datetime:
    """Normalize a Spark timestamp value to UTC.

    Args:
        value: A datetime from a Spark row.

    Returns:
        The UTC datetime.

    Raises:
        ValueError: If the value is missing.
    """
    if value is None:
        raise ValueError("a watermark timestamp is missing")
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def ensure_watermark_columns(spark: SparkLike, *, table: str) -> None:
    """Add the wall-clock metadata columns to an existing watermark table.

    Older deployments created ``forecast_watermark`` without ``clock_source``
    and ``issued_wall_at``. Delta cannot merge new source columns into an old
    target schema, so the columns are added idempotently before any read/write.

    Args:
        spark: Spark session adapter.
        table: Watermark table name.

    Raises:
        ValueError: If the table name is invalid.
    """
    table_name: str = validate_table_name(table)
    if not spark.catalog.tableExists(table_name):
        return
    existing: set[str] = set(spark.read.table(table_name).columns)
    additions: list[str] = []
    if "clock_source" not in existing:
        additions.append("clock_source STRING")
    if "issued_wall_at" not in existing:
        additions.append("issued_wall_at TIMESTAMP")
    if additions:
        spark.sql(f"ALTER TABLE {table_name} ADD COLUMNS ({', '.join(additions)})")


def read_watermark(spark: SparkLike, origin_sql: str, *, table: str) -> Watermark | None:
    """Read the watermark row for one origin.

    Args:
        spark: Spark session adapter.
        origin_sql: Issuance hour as a Spark timestamp literal.
        table: Watermark table name.

    Returns:
        The watermark row, or ``None`` when the table or row is absent.

    Raises:
        ValueError: If the table name is invalid.
    """
    table_name: str = validate_table_name(table)
    if not spark.catalog.tableExists(table_name):
        return None
    ensure_watermark_columns(spark, table=table_name)
    rows: list[Any] = spark.sql(
        f"SELECT origin, data_through, issued_at, status, lag_minutes, run_id, "
        f"lease_owner, lease_until, clock_source, issued_wall_at FROM {table_name} "
        f"WHERE origin = TIMESTAMP {sql_literal(origin_sql)} LIMIT 1"
    ).collect()
    if not rows:
        return None
    row: Any = rows[0]
    lease_until: datetime | None = None if row["lease_until"] is None else _utc(row["lease_until"])
    issued_wall_at: datetime | None = (
        None if row["issued_wall_at"] is None else _utc(row["issued_wall_at"])
    )
    return Watermark(
        origin=_utc(row["origin"]),
        data_through=_utc(row["data_through"]),
        issued_at=_utc(row["issued_at"]),
        status=str(row["status"]),
        lag_minutes=int(row["lag_minutes"]),
        run_id=str(row["run_id"]),
        lease_owner=None if row["lease_owner"] is None else str(row["lease_owner"]),
        lease_until=lease_until,
        clock_source="wall" if row["clock_source"] is None else str(row["clock_source"]),
        issued_wall_at=issued_wall_at,
    )


def watermark_payload(watermark: Watermark) -> dict[str, Any]:
    """Build the Spark row payload for one watermark.

    Args:
        watermark: Watermark row.

    Returns:
        The column mapping including the wall-clock metadata.
    """
    return {
        "origin": watermark.origin,
        "data_through": watermark.data_through,
        "issued_at": watermark.issued_at,
        "status": watermark.status,
        "lag_minutes": watermark.lag_minutes,
        "run_id": watermark.run_id,
        "lease_owner": watermark.lease_owner,
        "lease_until": watermark.lease_until,
        "clock_source": watermark.clock_source,
        "issued_wall_at": watermark.issued_wall_at,
    }


def _watermark_row(spark: SparkLike, origin_sql: str, *, table: str) -> Any | None:
    """Return the current watermark row for an origin, if any.

    Args:
        spark: Spark session adapter.
        origin_sql: Issuance hour as a Spark timestamp literal.
        table: Watermark table name.

    Returns:
        The Spark row or ``None``.
    """
    table_name: str = validate_table_name(table)
    rows: list[Any] = spark.sql(
        f"SELECT status, run_id, lease_owner, lease_until FROM {table_name} "
        f"WHERE origin = TIMESTAMP {sql_literal(origin_sql)} LIMIT 1"
    ).collect()
    return rows[0] if rows else None


def claim_watermark(
    spark: SparkLike,
    watermark: Watermark,
    *,
    table: str,
    force: bool = False,
) -> bool:
    """Atomically claim an origin watermark row for this run.

    The conditional Delta MERGE only updates a row that is not ``issued`` and
    whose lease is absent, expired, or already owned by this run (or any row
    with ``force``). The follow-up read verifies that this run won the claim.

    Args:
        spark: Spark session adapter.
        watermark: The ``running`` watermark candidate with a fresh lease.
        table: Watermark table name.
        force: Allow replacing an issued or actively leased row.

    Returns:
        ``True`` only when this run owns the running row after the MERGE.

    Raises:
        ValueError: If the table name is invalid.
    """
    table_name: str = validate_table_name(table)
    ensure_watermark_columns(spark, table=table_name)
    frame: Any = spark.createDataFrame([watermark_payload(watermark)])
    if not spark.catalog.tableExists(table_name):
        frame.write.format("delta").saveAsTable(table_name)
        return True
    view: str = f"_forecast_watermark_claim_{uuid.uuid4().hex}"
    frame.createOrReplaceTempView(view)
    origin_sql: str = watermark.origin.strftime("%Y-%m-%d %H:%M:%S")
    now_sql: str = watermark.issued_at.strftime("%Y-%m-%d %H:%M:%S")
    if force:
        matched_condition: str = "true"
    else:
        matched_condition = (
            "target.status <> 'issued' AND ("
            "target.status <> 'running' "
            "OR target.lease_owner = source.run_id "
            "OR target.lease_until IS NULL "
            f"OR target.lease_until <= TIMESTAMP {sql_literal(now_sql)})"
        )
    spark.sql(
        f"MERGE INTO {table_name} AS target USING {view} AS source "
        "ON target.origin = source.origin "
        f"WHEN MATCHED AND ({matched_condition}) THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *"
    )
    row: Any | None = _watermark_row(spark, origin_sql, table=table_name)
    return bool(
        row is not None
        and str(row["status"]) == "running"
        and str(row["run_id"]) == watermark.run_id
    )


def write_watermark(
    spark: SparkLike,
    watermark: Watermark,
    *,
    table: str,
    require_owner: bool = False,
) -> None:
    """Upsert one watermark row by origin.

    When ``require_owner`` is true, only the run that still owns the running
    row can finalize it; losing ownership raises instead of overwriting a newer
    run's state.

    Args:
        spark: Spark session adapter.
        watermark: Watermark row to write.
        table: Watermark table name.
        require_owner: Require the existing row to belong to this run.

    Raises:
        RuntimeError: If ownership was lost while finalizing the row.
        ValueError: If the table name is invalid.
    """
    table_name: str = validate_table_name(table)
    ensure_watermark_columns(spark, table=table_name)
    frame: Any = spark.createDataFrame([watermark_payload(watermark)])
    if not spark.catalog.tableExists(table_name):
        frame.write.format("delta").saveAsTable(table_name)
        return
    view: str = f"_forecast_watermark_{uuid.uuid4().hex}"
    frame.createOrReplaceTempView(view)
    matched: str = (
        "WHEN MATCHED AND target.run_id = source.run_id AND target.status = 'running' "
        "THEN UPDATE SET * "
        if require_owner
        else "WHEN MATCHED THEN UPDATE SET * "
    )
    spark.sql(
        f"MERGE INTO {table_name} AS target USING {view} AS source "
        "ON target.origin = source.origin "
        f"{matched}WHEN NOT MATCHED THEN INSERT *"
    )
    if require_owner:
        origin_sql: str = watermark.origin.strftime("%Y-%m-%d %H:%M:%S")
        row: Any | None = _watermark_row(spark, origin_sql, table=table_name)
        if (
            row is None
            or str(row["run_id"]) != watermark.run_id
            or str(row["status"]) != watermark.status
        ):
            raise RuntimeError(f"watermark ownership lost for run {watermark.run_id}")


def read_replay_clock(spark: SparkLike, *, table: str) -> tuple[str | None, datetime | None]:
    """Read the persisted replay clock.

    Args:
        spark: Spark session adapter.
        table: Replay clock table name.

    Returns:
        ``(mode, simulated_now)``; both ``None`` when the table is absent.

    Raises:
        ValueError: If the table name is invalid.
    """
    table_name: str = validate_table_name(table)
    if not spark.catalog.tableExists(table_name):
        return None, None
    rows: list[Any] = spark.read.table(table_name).limit(1).collect()
    if not rows:
        return None, None
    row: Any = rows[0]
    value: Any = row["simulated_now"]
    return (
        None if row["mode"] is None else str(row["mode"]),
        None if value is None else value,
    )


def write_predictions(
    spark: SparkLike,
    predictions: pd.DataFrame,
    origin: datetime,
    reconciliation: str,
    *,
    table: str,
) -> None:
    """Delete and insert one origin's reconciled rows, partitioned by local date/hour.

    Reissuing an origin replaces every reconciled method for that origin so a
    method switch cannot leave the previous method's rows behind. Base variant
    rows are untouched.

    Args:
        spark: Spark session adapter.
        predictions: Validated ``gold_predictions`` rows.
        origin: Issuance hour.
        reconciliation: Reconciliation method selected at training time; kept for
            caller compatibility because the delete is method-agnostic.
        table: Predictions table name.

    Raises:
        ValueError: If the reconciliation method or table name is invalid.
    """
    table_name: str = validate_table_name(table)
    validate_reconciliation(reconciliation)
    origin_sql: str = origin.strftime("%Y-%m-%d %H:%M:%S")
    partitions: tuple[str, ...] = ("origin_date_local", "origin_hour_local")
    frame: Any = spark.createDataFrame(predictions)
    if not spark.catalog.tableExists(table_name):
        frame.write.format("delta").partitionBy(*partitions).saveAsTable(table_name)
        return
    spark.sql(
        f"DELETE FROM {table_name} WHERE origin = TIMESTAMP {sql_literal(origin_sql)} "
        f"AND variant = {sql_literal('reconciled')}"
    )
    frame.write.mode("append").format("delta").partitionBy(*partitions).saveAsTable(table_name)


def _serve_forecast(
    spark: SparkLike,
    *,
    flavor: ModelFlavor,
    force_reissue: bool,
    config_path: str,
    result_dir: str,
    hourly_table: str,
    train_summary_path: str,
    replay_clock_table: str,
    watermark_table: str,
    calibration_table: str,
    interval_residuals_table: str,
    predictions_table: str,
    default_model_uri: str,
    default_reconciliation: str,
    num_samples: int,
    lease_minutes: int,
    lag_alert_minutes: int,
    wall_now: datetime | None = None,
    run_id: str | None = None,
) -> dict[str, Any]:
    """Execute one hourly serving run and persist its summary.

    Args:
        spark: Spark session adapter.
        flavor: MLforecast flavor adapter.
        force_reissue: Allow replacing an issued or actively leased origin.
        config_path: Path to the forecast configuration JSON.
        result_dir: Directory for ``summary.json``.
        hourly_table: Gold hourly demand table.
        train_summary_path: Training summary path used for serving selection.
        replay_clock_table: Replay clock table.
        watermark_table: Watermark table.
        calibration_table: Legacy calibration table.
        interval_residuals_table: Interval residual table.
        predictions_table: Predictions table.
        default_model_uri: Fallback model URI.
        default_reconciliation: Fallback reconciliation method.
        num_samples: Conformal samples.
        lease_minutes: Lease duration in minutes.
        lag_alert_minutes: Lag alert threshold in minutes.
        wall_now: Optional wall-clock timestamp override for tests.
        run_id: Optional run identifier override for tests.

    Returns:
        The serving summary mapping.

    Raises:
        ValueError: If a table name or summary-derived serving value is invalid.
    """
    hourly_name: str = validate_table_name(hourly_table)
    replay_clock_name: str = validate_table_name(replay_clock_table)
    watermark_name: str = validate_table_name(watermark_table)
    calibration_name: str = validate_table_name(calibration_table)
    residuals_name: str = validate_table_name(interval_residuals_table)
    predictions_name: str = validate_table_name(predictions_table)
    summary_path: str = f"{result_dir}/summary.json"
    config: ForecastConfig = load_forecast_config(config_path)
    train_summary: dict[str, Any] = load_summary_json(train_summary_path)
    selection: ServingSelection = select_serving_configuration(
        train_summary,
        default_model_uri=default_model_uri,
        default_reconciliation=default_reconciliation,
    )
    model_uri: str = selection.model_uri
    reconciliation_method: str = selection.reconciliation
    serving_version: str = selection.serving_version
    interval_method: str = selection.interval_method
    gold: pd.DataFrame = (
        spark.read.table(hourly_name).select("service", "pickup_hour", "trips").toPandas()
    )
    raw_series: pd.DataFrame = build_model_series(gold)
    missing_counts: dict[str, int] = assert_missing_hours(
        raw_series, max_missing_hours=config.max_missing_hours
    )
    series: pd.DataFrame = impute_missing_hours(raw_series)[["unique_id", "ds", "y"]]
    last_finalized: pd.Timestamp = common_last_finalized(raw_series[["unique_id", "ds"]])
    series = series.loc[series["ds"] <= last_finalized].copy()
    origin: ForecastOrigin = next_origin(
        last_finalized.to_pydatetime(), config.d_max_hours, config.product_horizon
    )
    wall_time: datetime = wall_now if wall_now is not None else datetime.now(UTC)
    clock_mode: str | None
    clock_value: datetime | None
    clock_mode, clock_value = read_replay_clock(spark, table=replay_clock_name)
    now: datetime
    clock_source: str
    now, clock_source = resolve_clock(wall_time, clock_mode, clock_value)
    run_identifier: str = run_id if run_id is not None else str(uuid.uuid4())
    origin_sql: str = origin.issuance_hour.strftime("%Y-%m-%d %H:%M:%S")
    ensure_watermark_columns(spark, table=watermark_name)
    existing: Watermark | None = read_watermark(spark, origin_sql, table=watermark_name)
    if not force_reissue and watermark_decision(existing, now) == "skip":
        skipped: dict[str, Any] = build_serving_skip_summary(
            reason="origin already issued or a live lease is held",
            origin_sql=origin_sql,
            last_finalized=last_finalized,
            clock_source=clock_source,
            issued_wall_at=wall_time,
            run_id=run_identifier,
            now=now,
            existing=existing,
            include_existing=True,
        )
        write_summary_json(summary_path, skipped)
        return skipped
    lease: Lease = new_lease(run_identifier, now, minutes=lease_minutes)
    running: Watermark = build_watermark(
        origin,
        issued_at=now,
        now=now,
        status="running",
        run_id=run_identifier,
        lease=lease,
        clock_source=clock_source,
        issued_wall_at=wall_time,
    )
    if not claim_watermark(spark, running, table=watermark_name, force=force_reissue):
        skipped = build_serving_skip_summary(
            reason="another run claimed this origin lease",
            origin_sql=origin_sql,
            last_finalized=last_finalized,
            clock_source=clock_source,
            issued_wall_at=wall_time,
            run_id=run_identifier,
            now=now,
            existing=None,
            include_existing=False,
        )
        write_summary_json(summary_path, skipped)
        return skipped
    try:
        model: Any = flavor.load_model(model_uri=model_uri)
        last_dates: Any = getattr(getattr(model, "ts", None), "last_dates", None)
        if last_dates is None:
            raise ValueError("the loaded champion has no last_dates")
        model_end: pd.Timestamp = pd.Timestamp(max(last_dates))
        if model_end.tzinfo is None:
            model_end = model_end.tz_localize("UTC")
        new_rows: pd.DataFrame = series.loc[
            (series["ds"] > model_end) & (series["ds"] <= last_finalized)
        ]
        if not new_rows.empty:
            model.update(new_rows, validate_new_data=True)
        calibration_state: ServingCalibration = load_serving_calibration(
            spark,
            interval_method=interval_method,
            serving_version=serving_version,
            residuals_table=residuals_name,
            calibration_table=calibration_name,
        )
        calibration: pd.DataFrame = calibration_state.calibration
        interval_residuals: pd.DataFrame | None = calibration_state.interval_residuals
        calibration_run_id: str | None = calibration_state.calibration_run_id
        result: Any = run_hourly_job(
            model,
            series,
            calibration,
            origin,
            config,
            reconciliation=reconciliation_method,
            num_samples=num_samples,
            interval_method=interval_method,
            interval_residuals=interval_residuals,
            interval_samples=config.interval_calibration.samples,
            interval_seed=config.interval_calibration.seed,
            min_origins=config.interval_calibration.min_origins,
            issued_at=now,
            created_at=wall_time,
            model_uri=model_uri,
            run_id=run_identifier,
        )
        write_predictions(
            spark,
            result.predictions,
            origin.issuance_hour,
            reconciliation_method,
            table=predictions_name,
        )
        issued: Watermark = build_watermark(
            origin,
            issued_at=now,
            now=now,
            status="issued",
            run_id=run_identifier,
            lease=lease,
            clock_source=clock_source,
            issued_wall_at=wall_time,
        )
        write_watermark(spark, issued, table=watermark_name, require_owner=True)
        summary: dict[str, Any] = build_serving_issued_summary(
            origin_sql=origin_sql,
            last_finalized=last_finalized,
            issued_at=now,
            issued_wall_at=wall_time,
            clock_source=clock_source,
            issued=issued,
            lag_alert_minutes=lag_alert_minutes,
            run_id=run_identifier,
            model_uri=model_uri,
            reconciliation=reconciliation_method,
            interval_method=interval_method,
            calibration_run_id=calibration_run_id,
            predictions=result.predictions,
            missing_counts=missing_counts,
        )
        write_summary_json(summary_path, summary)
        return summary
    except Exception as exc:
        with contextlib.suppress(RuntimeError):
            write_watermark(
                spark,
                build_watermark(
                    origin,
                    issued_at=now,
                    now=now,
                    status="failed",
                    run_id=run_identifier,
                    lease=lease,
                    clock_source=clock_source,
                    issued_wall_at=wall_time,
                ),
                table=watermark_name,
                require_owner=True,
            )
        failure: dict[str, Any] = build_failure_summary(
            exc,
            origin_sql=origin_sql,
            data_through=last_finalized.isoformat(),
            run_id=run_identifier,
        )
        write_summary_json(summary_path, failure)
        raise


def run_serve_forecast(
    spark: SparkLike,
    *,
    flavor: ModelFlavor,
    force_reissue: bool,
    config_path: str,
    result_dir: str,
    hourly_table: str,
    train_summary_path: str,
    replay_clock_table: str,
    watermark_table: str,
    calibration_table: str,
    interval_residuals_table: str,
    predictions_table: str,
    default_model_uri: str,
    default_reconciliation: str,
    num_samples: int,
    lease_minutes: int,
    lag_alert_minutes: int,
    wall_now: datetime | None = None,
    run_id: str | None = None,
) -> dict[str, Any]:
    """Run one hourly serving notebook pass, persist its summary and print it.

    Args:
        spark: Spark session adapter.
        flavor: MLforecast flavor adapter.
        force_reissue: Allow replacing an issued or actively leased origin.
        config_path: Path to the forecast configuration JSON.
        result_dir: Directory for ``summary.json``.
        hourly_table: Gold hourly demand table.
        train_summary_path: Training summary path used for serving selection.
        replay_clock_table: Replay clock table.
        watermark_table: Watermark table.
        calibration_table: Legacy calibration table.
        interval_residuals_table: Interval residual table.
        predictions_table: Predictions table.
        default_model_uri: Fallback model URI.
        default_reconciliation: Fallback reconciliation method.
        num_samples: Conformal samples.
        lease_minutes: Lease duration in minutes.
        lag_alert_minutes: Lag alert threshold in minutes.
        wall_now: Optional wall-clock timestamp override for tests.
        run_id: Optional run identifier override for tests.

    Returns:
        The serving summary mapping.

    Raises:
        Exception: Re-raises the failure after persisting the failure summary.
    """
    summary_path: str = f"{result_dir}/summary.json"
    try:
        summary: dict[str, Any] = _serve_forecast(
            spark,
            flavor=flavor,
            force_reissue=force_reissue,
            config_path=config_path,
            result_dir=result_dir,
            hourly_table=hourly_table,
            train_summary_path=train_summary_path,
            replay_clock_table=replay_clock_table,
            watermark_table=watermark_table,
            calibration_table=calibration_table,
            interval_residuals_table=interval_residuals_table,
            predictions_table=predictions_table,
            default_model_uri=default_model_uri,
            default_reconciliation=default_reconciliation,
            num_samples=num_samples,
            lease_minutes=lease_minutes,
            lag_alert_minutes=lag_alert_minutes,
            wall_now=wall_now,
            run_id=run_id,
        )
        print(json.dumps(summary, indent=2, default=str))
        return summary
    except Exception as exc:
        failure: dict[str, Any] = build_failure_summary(exc)
        write_summary_json(summary_path, failure)
        print(json.dumps(failure, indent=2, default=str))
        raise
