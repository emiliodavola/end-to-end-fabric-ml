# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "00000000-0000-0000-0000-000000000000",
# META       "default_lakehouse_name": "lh_analytics",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
# META     },
# META     "environment": {
# META       "environmentId": "00000000-0000-0000-0000-000000000000",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

FORCE_REISSUE: bool = False

# CELL ********************

# Hourly forecast serving: watermark/lease, champion load, update, reconcile and write.
import contextlib
import json
import os
import uuid
from datetime import datetime, timezone
from typing import Any

import pandas as pd
from mlforecast import flavor as mlforecast_flavor

from fabric_forecast.config import ForecastConfig, load_forecast_config
from fabric_forecast.horizon import ForecastOrigin
from fabric_forecast.job import run_hourly_job
from fabric_forecast.series import (
    assert_missing_hours,
    build_model_series,
    common_last_finalized,
    impute_missing_hours,
)
from fabric_forecast.watermark import (
    Lease,
    Watermark,
    build_watermark,
    new_lease,
    next_origin,
    resolve_clock,
    watermark_decision,
)

SOURCE_WORKSPACE: str = "ws_dataplatform_dev"
GOLD_LAKEHOUSE: str = "lh_gold"
HOURLY_TABLE: str = f"{SOURCE_WORKSPACE}.{GOLD_LAKEHOUSE}.dbo.gold_demand_hourly"
CONFIG_PATH: str = "/lakehouse/default/Files/_config/forecast.json"
TRAIN_SUMMARY_PATH: str = "/lakehouse/default/Files/_train_log/summary.json"
RESULT_DIR: str = "/lakehouse/default/Files/_serve_log"
WATERMARK_TABLE: str = "forecast_watermark"
REPLAY_CLOCK_TABLE: str = "ws_dataplatform_dev.lh_gold.dbo.gold_replay_clock"
CALIBRATION_TABLE: str = "forecast_calibration"
INTERVAL_RESIDUALS_TABLE: str = "forecast_interval_residuals"
PREDICTIONS_TABLE: str = "gold_predictions"
DEFAULT_MODEL_URI: str = "models:/demand/Production"
DEFAULT_RECONCILIATION: str = "bottom_up"
NUM_SAMPLES: int = 1000
LEASE_MINUTES: int = 120
LAG_ALERT_MINUTES: int = 90

spark.conf.set("spark.sql.session.timeZone", "UTC")
os.makedirs(RESULT_DIR, exist_ok=True)


def write_summary(payload: dict[str, Any]) -> None:
    """Write the serving summary JSON to the analytics lakehouse Files area.

    Args:
        payload: Summary payload.
    """
    with open(f"{RESULT_DIR}/summary.json", "w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, default=str)


def read_train_summary() -> dict[str, Any]:
    """Read the training summary that records the champion model URI.

    Returns:
        The parsed summary, or an empty mapping when it does not exist.
    """
    if not os.path.exists(TRAIN_SUMMARY_PATH):
        return {}
    with open(TRAIN_SUMMARY_PATH, encoding="utf-8") as handle:
        return json.load(handle)


def read_replay_clock() -> tuple[str | None, datetime | None]:
    """Read the persisted replay clock.

    Returns:
        ``(mode, simulated_now)``; both ``None`` when the table is absent.
    """
    if not spark.catalog.tableExists(REPLAY_CLOCK_TABLE):
        return None, None
    rows = spark.read.table(REPLAY_CLOCK_TABLE).limit(1).collect()
    if not rows:
        return None, None
    row = rows[0]
    value = row["simulated_now"]
    return (
        None if row["mode"] is None else str(row["mode"]),
        None if value is None else value,
    )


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
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def ensure_watermark_columns() -> None:
    """Add the wall-clock metadata columns to an existing watermark table.

    Older deployments created ``forecast_watermark`` without ``clock_source``
    and ``issued_wall_at``. Delta cannot merge new source columns into an old
    target schema, so the columns are added idempotently before any read/write.
    """
    if not spark.catalog.tableExists(WATERMARK_TABLE):
        return
    existing: set[str] = set(spark.read.table(WATERMARK_TABLE).columns)
    additions: list[str] = []
    if "clock_source" not in existing:
        additions.append("clock_source STRING")
    if "issued_wall_at" not in existing:
        additions.append("issued_wall_at TIMESTAMP")
    if additions:
        spark.sql(f"ALTER TABLE {WATERMARK_TABLE} ADD COLUMNS ({', '.join(additions)})")


def read_watermark(origin_sql: str) -> Watermark | None:
    """Read the watermark row for one origin.

    Args:
        origin_sql: Issuance hour as a Spark timestamp literal.

    Returns:
        The watermark row, or ``None`` when the table or row is absent.
    """
    if not spark.catalog.tableExists(WATERMARK_TABLE):
        return None
    ensure_watermark_columns()
    rows = spark.sql(
        f"SELECT origin, data_through, issued_at, status, lag_minutes, run_id, "
        f"lease_owner, lease_until, clock_source, issued_wall_at FROM {WATERMARK_TABLE} "
        f"WHERE origin = TIMESTAMP '{origin_sql}' LIMIT 1"
    ).collect()
    if not rows:
        return None
    row = rows[0]
    lease_until: datetime | None = (
        None if row["lease_until"] is None else _utc(row["lease_until"])
    )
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


def _watermark_row(origin_sql: str) -> Any | None:
    """Return the current watermark row for an origin, if any.

    Args:
        origin_sql: Issuance hour as a Spark timestamp literal.

    Returns:
        The Spark row or ``None``.
    """
    rows = spark.sql(
        f"SELECT status, run_id, lease_owner, lease_until FROM {WATERMARK_TABLE} "
        f"WHERE origin = TIMESTAMP '{origin_sql}' LIMIT 1"
    ).collect()
    return rows[0] if rows else None


def claim_watermark(watermark: Watermark, *, force: bool = False) -> bool:
    """Atomically claim an origin watermark row for this run.

    The conditional Delta MERGE only updates a row that is not ``issued`` and
    whose lease is absent, expired, or already owned by this run (or any row
    with ``force``). The follow-up read verifies that this run won the claim.

    Args:
        watermark: The ``running`` watermark candidate with a fresh lease.
        force: Allow replacing an issued or actively leased row.

    Returns:
        ``True`` only when this run owns the running row after the MERGE.
    """
    ensure_watermark_columns()
    frame = spark.createDataFrame([watermark_payload(watermark)])
    if not spark.catalog.tableExists(WATERMARK_TABLE):
        frame.write.format("delta").saveAsTable(WATERMARK_TABLE)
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
            f"OR target.lease_until <= TIMESTAMP '{now_sql}')"
        )
    spark.sql(
        f"MERGE INTO {WATERMARK_TABLE} AS target USING {view} AS source "
        "ON target.origin = source.origin "
        f"WHEN MATCHED AND ({matched_condition}) THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *"
    )
    row = _watermark_row(origin_sql)
    return bool(
        row is not None
        and str(row["status"]) == "running"
        and str(row["run_id"]) == watermark.run_id
    )


def write_watermark(watermark: Watermark, *, require_owner: bool = False) -> None:
    """Upsert one watermark row by origin.

    When ``require_owner`` is true, only the run that still owns the running
    row can finalize it; losing ownership raises instead of overwriting a newer
    run's state.

    Args:
        watermark: Watermark row to write.
        require_owner: Require the existing row to belong to this run.

    Raises:
        RuntimeError: If ownership was lost while finalizing the row.
    """
    ensure_watermark_columns()
    frame = spark.createDataFrame([watermark_payload(watermark)])
    if not spark.catalog.tableExists(WATERMARK_TABLE):
        frame.write.format("delta").saveAsTable(WATERMARK_TABLE)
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
        f"MERGE INTO {WATERMARK_TABLE} AS target USING {view} AS source "
        "ON target.origin = source.origin "
        f"{matched}WHEN NOT MATCHED THEN INSERT *"
    )
    if require_owner:
        origin_sql: str = watermark.origin.strftime("%Y-%m-%d %H:%M:%S")
        row = _watermark_row(origin_sql)
        if (
            row is None
            or str(row["run_id"]) != watermark.run_id
            or str(row["status"]) != watermark.status
        ):
            raise RuntimeError(f"watermark ownership lost for run {watermark.run_id}")


def write_predictions(
    predictions: pd.DataFrame, origin: datetime, reconciliation: str
) -> None:
    """Delete and insert one origin's reconciled rows, partitioned by local date/hour.

    Args:
        predictions: Validated ``gold_predictions`` rows.
        origin: Issuance hour.
        reconciliation: Reconciliation method selected at training time.
    """
    origin_sql: str = origin.strftime("%Y-%m-%d %H:%M:%S")
    partitions: tuple[str, ...] = ("origin_date_local", "origin_hour_local")
    frame = spark.createDataFrame(predictions)
    if not spark.catalog.tableExists(PREDICTIONS_TABLE):
        frame.write.format("delta").partitionBy(*partitions).saveAsTable(PREDICTIONS_TABLE)
        return
    spark.sql(
        f"DELETE FROM {PREDICTIONS_TABLE} WHERE origin = TIMESTAMP '{origin_sql}' "
        f"AND variant = 'reconciled' AND reconciliation = '{reconciliation}'"
    )
    frame.write.mode("append").format("delta").partitionBy(*partitions).saveAsTable(
        PREDICTIONS_TABLE
    )


def main() -> dict[str, Any]:
    """Run one hourly issuance or skip it under the watermark/lease.

    Returns:
        The serving summary.
    """
    config: ForecastConfig = load_forecast_config(CONFIG_PATH)
    train_summary: dict[str, Any] = read_train_summary()
    champion: dict[str, Any] = train_summary.get("champion", {})
    model_uri: str = str(champion.get("model_uri") or DEFAULT_MODEL_URI)
    reconciliation_method: str = str(
        champion.get("reconciliation")
        or train_summary.get("reconciliation")
        or DEFAULT_RECONCILIATION
    )
    gold: pd.DataFrame = (
        spark.read.table(HOURLY_TABLE)
        .select("service", "pickup_hour", "trips")
        .toPandas()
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
    wall_now: datetime = datetime.now(timezone.utc)
    clock_mode, clock_value = read_replay_clock()
    now, clock_source = resolve_clock(wall_now, clock_mode, clock_value)
    run_id: str = str(uuid.uuid4())
    origin_sql: str = origin.issuance_hour.strftime("%Y-%m-%d %H:%M:%S")
    ensure_watermark_columns()
    existing: Watermark | None = read_watermark(origin_sql)
    if not FORCE_REISSUE and watermark_decision(existing, now) == "skip":
        skipped: dict[str, Any] = {
            "status": "skipped",
            "origin": origin_sql,
            "data_through": last_finalized.isoformat(),
            "clock_source": clock_source,
            "issued_wall_at": wall_now.isoformat(),
            "reason": "origin already issued or a live lease is held",
            "existing_status": None if existing is None else existing.status,
            "lease_owner": None if existing is None else existing.lease_owner,
            "lease_until": None if existing is None else existing.lease_until,
            "run_id": run_id,
            "finished_at": now.isoformat(),
        }
        write_summary(skipped)
        return skipped

    lease: Lease = new_lease(run_id, now, minutes=LEASE_MINUTES)
    running: Watermark = build_watermark(
        origin,
        issued_at=now,
        now=now,
        status="running",
        run_id=run_id,
        lease=lease,
        clock_source=clock_source,
        issued_wall_at=wall_now,
    )
    if not claim_watermark(running, force=FORCE_REISSUE):
        skipped = {
            "status": "skipped",
            "origin": origin_sql,
            "data_through": last_finalized.isoformat(),
            "clock_source": clock_source,
            "issued_wall_at": wall_now.isoformat(),
            "reason": "another run claimed this origin lease",
            "run_id": run_id,
            "finished_at": now.isoformat(),
        }
        write_summary(skipped)
        return skipped
    try:
        model = mlforecast_flavor.load_model(model_uri=model_uri)
        last_dates = getattr(getattr(model, "ts", None), "last_dates", None)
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
        serving_version: str = str(champion.get("registered_version") or "")
        summary_method: str = str(train_summary.get("interval_method") or "")
        interval_method: str = summary_method or "legacy"
        interval_residuals: pd.DataFrame | None = None
        calibration_run_id: str | None = None
        calibration: pd.DataFrame
        if interval_method == "origin_bootstrap_v1":
            calibration = pd.DataFrame(columns=["unique_id", "ds", "y", "y_hat"])
            if spark.catalog.tableExists(INTERVAL_RESIDUALS_TABLE):
                residual_table: pd.DataFrame = spark.read.table(
                    INTERVAL_RESIDUALS_TABLE
                ).toPandas()
                selected: pd.DataFrame = residual_table.loc[
                    (residual_table["model_version"].astype(str) == serving_version)
                    & (residual_table["interval_method"].astype(str) == interval_method)
                ].copy()
                if not selected.empty:
                    interval_residuals = selected
                    calibration_run_id = str(selected["run_id"].iloc[0])
        else:
            calibration = spark.read.table(CALIBRATION_TABLE).toPandas()
            calibration["ds"] = pd.to_datetime(calibration["ds"], utc=True)
        result = run_hourly_job(
            model,
            series,
            calibration,
            origin,
            config,
            reconciliation=reconciliation_method,
            num_samples=NUM_SAMPLES,
            interval_method=interval_method,
            interval_residuals=interval_residuals,
            interval_samples=config.interval_calibration.samples,
            interval_seed=config.interval_calibration.seed,
            min_origins=config.interval_calibration.min_origins,
            issued_at=now,
            created_at=wall_now,
            model_uri=model_uri,
            run_id=run_id,
        )
        write_predictions(result.predictions, origin.issuance_hour, reconciliation_method)
        issued: Watermark = build_watermark(
            origin,
            issued_at=now,
            now=now,
            status="issued",
            run_id=run_id,
            lease=lease,
            clock_source=clock_source,
            issued_wall_at=wall_now,
        )
        write_watermark(issued, require_owner=True)
        level_counts: dict[str, int] = {
            str(key): int(value)
            for key, value in result.predictions.groupby("level").size().items()
        }
        summary: dict[str, Any] = {
            "status": "issued",
            "origin": origin_sql,
            "data_through": last_finalized.isoformat(),
            "issued_at": now.isoformat(),
            "issued_wall_at": wall_now.isoformat(),
            "clock_source": clock_source,
            "clock_now": now.isoformat(),
            "lag_minutes": issued.lag_minutes,
            "lag_alert": issued.lag_minutes > LAG_ALERT_MINUTES,
            "run_id": run_id,
            "model_uri": model_uri,
            "reconciliation": reconciliation_method,
            "interval_method": interval_method,
            "calibration_run_id": calibration_run_id,
            "rows": len(result.predictions),
            "missing_hours": missing_counts,
            "level_counts": level_counts,
            "series": int(result.predictions["series"].nunique()),
            "finished_at": datetime.now(timezone.utc).isoformat(),
        }
        write_summary(summary)
        return summary
    except Exception as exc:
        with contextlib.suppress(RuntimeError):
            write_watermark(
                build_watermark(
                    origin,
                    issued_at=now,
                    now=now,
                    status="failed",
                    run_id=run_id,
                    lease=lease,
                    clock_source=clock_source,
                    issued_wall_at=wall_now,
                ),
                require_owner=True,
            )
        failure: dict[str, Any] = {
            "status": "failed",
            "origin": origin_sql,
            "data_through": last_finalized.isoformat(),
            "error": str(exc),
            "run_id": run_id,
            "finished_at": datetime.now(timezone.utc).isoformat(),
        }
        write_summary(failure)
        raise


try:
    result: dict[str, Any] = main()
    print(json.dumps(result, indent=2, default=str))
except Exception as exc:
    failure: dict[str, Any] = {
        "status": "failed",
        "error": str(exc),
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }
    write_summary(failure)
    print(json.dumps(failure, indent=2, default=str))
    raise


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
