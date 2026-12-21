"""Spark adapters and cycle orchestration for the replay-month notebook.

The notebook owns its parameters, table names and top-level calls; this module owns
the ledger-driven cycle, watermark-driven gold writes, daily rollups, persisted
schemas, Delta MERGE statements and summary files. Pure planner and slot-time
helpers come from ``fabric_forecast.replay`` and ``fabric_forecast.replay_split``;
PySpark is imported lazily so the module remains importable without PySpark.
"""

from __future__ import annotations

import os
import uuid
from collections.abc import Callable, Iterable
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from fabric_forecast.atomic_io import atomic_write_json
from fabric_forecast.replay import (
    DEFAULT_LEASE_MINUTES,
    DEFAULT_RETRY_CAP,
    DEFAULT_SLICE_MINUTES,
    LedgerRow,
    ReplayPlan,
    ReplayStatus,
    apply_row,
    as_utc,
    assert_dst_free_window,
    batch_limit,
    initial_ledger,
    ledger_payload,
    mark_done,
    mark_failed,
    mark_running,
    merge_ledger,
    next_actionable,
    quarantine,
    quarantined_keys,
    renew_lease,
    requeue,
    service_list,
    stuck_window,
    summarize,
    window_complete,
)
from fabric_forecast.replay_gold import (
    DEFAULT_D_MAX_HOURS,
    GOLD_COLUMNS,
    hourly_merge_sql,
    hours_from_watermark,
)
from fabric_forecast.replay_silver import (
    CANONICAL_COLUMNS,
    D_MAX_SECONDS,
    silver_delete_sql,
)
from fabric_forecast.replay_split import (
    DEFAULT_TIMEZONE,
    LABEL_FORMAT,
    REPLAY_ROOT,
    finalized_local_hour,
    is_clock_only,
    local_label,
    replay_month_bounds,
    slot_aware,
    slot_from_label,
)
from fabric_forecast.timegrid import is_dst_fold
from fabric_forecast.validation import (
    validate_relative_path,
    validate_service,
    validate_slice_label,
    validate_table_suffix,
)

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame

TIMEZONE: str = DEFAULT_TIMEZONE
RESULT_DIR: str = "/lakehouse/default/Files/_replay_log"
CLOCK_EVERY_ROWS: int = 8
PROGRESS_EVERY_ROWS: int = 25
LEDGER_FIELDS: tuple[tuple[str, str], ...] = (
    ("slice_id", "timestamp"),
    ("service", "string"),
    ("slice_start", "timestamp"),
    ("status", "string"),
    ("attempts", "int"),
    ("started_at", "timestamp"),
    ("ended_at", "timestamp"),
    ("run_id", "string"),
)
WATERMARK_FIELDS: tuple[tuple[str, str], ...] = (
    ("service", "string"),
    ("last_hour", "timestamp"),
    ("updated_at", "timestamp"),
    ("run_id", "string"),
)
CLOCK_FIELDS: tuple[tuple[str, str], ...] = (
    ("mode", "string"),
    ("simulated_now", "timestamp"),
    ("updated_at", "timestamp"),
    ("run_id", "string"),
)

__all__: list[str] = [
    "CANONICAL_COLUMNS",
    "CLOCK_EVERY_ROWS",
    "CLOCK_FIELDS",
    "D_MAX_SECONDS",
    "GOLD_COLUMNS",
    "LABEL_FORMAT",
    "LEDGER_FIELDS",
    "PROGRESS_EVERY_ROWS",
    "REPLAY_ROOT",
    "RESULT_DIR",
    "TIMEZONE",
    "WATERMARK_FIELDS",
    "ReplayConfig",
    "build_plan",
    "build_validation_result",
    "canonical_frame",
    "claim_ledger",
    "clock_merge_sql",
    "clock_schema",
    "column_or_null",
    "daily_merge_sql",
    "incomplete_hours",
    "ledger_claim_sql",
    "ledger_renew_sql",
    "ledger_requeue_sql",
    "ledger_row_from_record",
    "ledger_schema",
    "ledger_write_sql",
    "load_ledger",
    "main",
    "process_row",
    "read_slice",
    "read_watermark",
    "renew_ledger",
    "requeue_quarantined",
    "run_ledger",
    "run_slice",
    "unfinished_horizon",
    "validate_relative_path",
    "validate_replay_window",
    "validate_service",
    "validate_slice_label",
    "validate_table_suffix",
    "watermark_merge_sql",
    "watermark_schema",
    "write_clock",
    "write_daily",
    "write_gold",
    "write_ledger",
    "write_progress",
    "write_silver",
    "write_summary",
    "write_watermark",
]


@dataclass(frozen=True)
class ReplayConfig:
    """Parameters and table names of one replay-month notebook run.

    Attributes:
        replay_start: First configured slot label.
        replay_end: Last configured slot label, inclusive.
        services: Comma-separated service names; empty for all four channels.
        slice_minutes: Slot width in minutes.
        mode: ``slot`` or ``accelerated`` batch mode.
        max_slices: Accelerated cap; ``0`` means no cap.
        retry_cap: Attempts after which a failed row is quarantined.
        lease_minutes: Running lease lifetime in minutes.
        stop_on_error: Whether a failed slice stops the batch.
        run_id: Explicit run identifier; empty generates one.
        replay_root: Lakehouse-relative replay root.
        table_suffix: Validated replay table suffix.
        silver_table: Target silver table name.
        gold_table: Target hourly gold table name.
        daily_table: Target daily gold table name.
        ledger_table: Replay ledger table name.
        watermark_table: Replay watermark table name.
        clock_table: Replay clock table name.
        result_dir: Result directory under the lakehouse Files area.
        service: Manual-run service; empty for the ledger cycle.
        slice_label: Manual-run slot label; empty for the ledger cycle.
        d_max_hours: Maximum accepted trip duration in hours.
        clock_every_rows: Heartbeat clock cadence in processed rows.
        progress_every_rows: Progress file cadence in processed rows.
        requeue_quarantined: Reset quarantined ledger rows to pending before
            the cycle so the retired slices are retried.
    """

    replay_start: str
    replay_end: str
    services: str = ""
    slice_minutes: int = DEFAULT_SLICE_MINUTES
    mode: str = "accelerated"
    max_slices: int = 500
    retry_cap: int = DEFAULT_RETRY_CAP
    lease_minutes: int = DEFAULT_LEASE_MINUTES
    stop_on_error: bool = True
    run_id: str = ""
    replay_root: str = REPLAY_ROOT
    table_suffix: str = ""
    silver_table: str = "ws_dataplatform_dev.lh_silver.dbo.silver_trips"
    gold_table: str = "ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly"
    daily_table: str = "ws_dataplatform_dev.lh_gold.dbo.gold_demand_daily"
    ledger_table: str = "ws_dataplatform_dev.lh_gold.dbo.gold_replay_ledger"
    watermark_table: str = "ws_dataplatform_dev.lh_gold.dbo.gold_replay_watermark"
    clock_table: str = "ws_dataplatform_dev.lh_gold.dbo.gold_replay_clock"
    result_dir: str = RESULT_DIR
    service: str = ""
    slice_label: str = ""
    d_max_hours: int = DEFAULT_D_MAX_HOURS
    clock_every_rows: int = CLOCK_EVERY_ROWS
    progress_every_rows: int = PROGRESS_EVERY_ROWS
    requeue_quarantined: bool = False


def ledger_schema() -> Any:
    """Return the persisted ``gold_replay_ledger`` Delta schema.

    Returns:
        The Spark ``StructType`` for ledger rows.
    """
    from pyspark.sql.types import (
        IntegerType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    return StructType(
        [
            StructField("slice_id", TimestampType()),
            StructField("service", StringType()),
            StructField("slice_start", TimestampType()),
            StructField("status", StringType()),
            StructField("attempts", IntegerType()),
            StructField("started_at", TimestampType()),
            StructField("ended_at", TimestampType()),
            StructField("run_id", StringType()),
        ]
    )


def watermark_schema() -> Any:
    """Return the persisted ``gold_replay_watermark`` Delta schema.

    Returns:
        The Spark ``StructType`` for watermark rows.
    """
    from pyspark.sql.types import StringType, StructField, StructType, TimestampType

    return StructType(
        [
            StructField("service", StringType()),
            StructField("last_hour", TimestampType()),
            StructField("updated_at", TimestampType()),
            StructField("run_id", StringType()),
        ]
    )


def clock_schema() -> Any:
    """Return the persisted ``gold_replay_clock`` Delta schema.

    Returns:
        The Spark ``StructType`` for clock rows.
    """
    from pyspark.sql.types import StringType, StructField, StructType, TimestampType

    return StructType(
        [
            StructField("mode", StringType()),
            StructField("simulated_now", TimestampType()),
            StructField("updated_at", TimestampType()),
            StructField("run_id", StringType()),
        ]
    )


def ledger_write_sql(table: str, view: str) -> str:
    """Return the ownership-guarded ledger upsert MERGE.

    Args:
        table: Target ledger Delta table.
        view: Temporary view holding the updated row.

    Returns:
        The SQL text.
    """
    return (
        f"MERGE INTO {table} AS target USING {view} AS source "
        "ON target.slice_id = source.slice_id "
        "AND target.service = source.service "
        "WHEN MATCHED AND target.run_id = source.run_id THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *"
    )


def ledger_renew_sql(table: str, view: str) -> str:
    """Return the ownership-guarded lease renewal MERGE.

    The renewal only refreshes a row that is still ``running`` and owned by the
    renewing run, so a reclaimed row is never extended by its previous owner.

    Args:
        table: Target ledger Delta table.
        view: Temporary view holding the renewed row.

    Returns:
        The SQL text.
    """
    return (
        f"MERGE INTO {table} AS target USING {view} AS source "
        "ON target.slice_id = source.slice_id "
        "AND target.service = source.service "
        "WHEN MATCHED AND target.status = 'running' "
        "AND target.run_id = source.run_id "
        "THEN UPDATE SET *"
    )


def ledger_requeue_sql(table: str, view: str) -> str:
    """Return the quarantined-row requeue MERGE.

    The guard only resets rows that are still ``quarantined``, so a row that
    another run already claimed, completed or retired is never rewound.

    Args:
        table: Target ledger Delta table.
        view: Temporary view holding the requeued rows.

    Returns:
        The SQL text.
    """
    return (
        f"MERGE INTO {table} AS target USING {view} AS source "
        "ON target.slice_id = source.slice_id "
        "AND target.service = source.service "
        "WHEN MATCHED AND target.status = 'quarantined' THEN UPDATE SET *"
    )


def ledger_claim_sql(table: str, view: str, lease_minutes: int) -> str:
    """Return the atomic ledger claim MERGE with the lease guard.

    Args:
        table: Target ledger Delta table.
        view: Temporary view holding the claimed row.
        lease_minutes: Lease lifetime for a running row.

    Returns:
        The SQL text.
    """
    return (
        f"MERGE INTO {table} AS target USING {view} AS source "
        "ON target.slice_id = source.slice_id "
        "AND target.service = source.service "
        "WHEN MATCHED AND (target.status <> 'done' "
        "AND (target.status <> 'running' OR target.started_at IS NULL "
        f"OR target.started_at < source.started_at - INTERVAL {lease_minutes} MINUTES)) "
        "THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *"
    )


def watermark_merge_sql(table: str, view: str) -> str:
    """Return the ownership and monotonicity guarded watermark MERGE.

    Args:
        table: Target watermark Delta table.
        view: Temporary view holding the candidate watermark.

    Returns:
        The SQL text.
    """
    return (
        f"MERGE INTO {table} AS target USING {view} AS source "
        "ON target.service = source.service "
        "WHEN MATCHED AND source.last_hour >= target.last_hour AND ("
        "(target.run_id = source.run_id) OR (source.updated_at > target.updated_at)) "
        "THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *"
    )


def clock_merge_sql(table: str, view: str) -> str:
    """Return the ownership and monotonicity guarded clock MERGE.

    Args:
        table: Target clock Delta table.
        view: Temporary view holding the candidate clock row.

    Returns:
        The SQL text.
    """
    return (
        f"MERGE INTO {table} AS target USING {view} AS source "
        "ON target.mode = source.mode "
        "WHEN MATCHED AND source.simulated_now >= target.simulated_now AND ("
        "(target.run_id = source.run_id) OR (source.updated_at > target.updated_at)) "
        "THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *"
    )


def daily_merge_sql(table: str, view: str) -> str:
    """Return the daily gold MERGE keyed by service and date.

    Args:
        table: Target daily gold Delta table.
        view: Temporary view holding recomputed daily rows.

    Returns:
        The SQL text.
    """
    return (
        f"MERGE INTO {table} AS target USING {view} AS source "
        "ON target.service = source.service AND target.date = source.date "
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )


def build_plan(config: ReplayConfig) -> ReplayPlan:
    """Build the replay plan from a notebook configuration.

    Args:
        config: Replay configuration.

    Returns:
        The replay window.

    Raises:
        ValueError: If the window crosses a DST transition or parameters are unsafe.
    """
    start: datetime = slot_aware(config.replay_start)
    end: datetime = slot_aware(config.replay_end)
    assert_dst_free_window(start, end)
    services: tuple[str, ...] = tuple(service_list(config.services))
    return ReplayPlan(
        replay_start=start,
        replay_end=end,
        services=services,
        slice_minutes=config.slice_minutes,
    )


def write_progress(
    run_id: str,
    batch_mode: str,
    batch_limit: int,
    processed: list[dict[str, Any]],
    ledger: list[LedgerRow],
    failures: list[dict[str, Any]],
    *,
    result_dir: str = RESULT_DIR,
) -> None:
    """Persist a best-effort progress heartbeat for the running batch.

    Args:
        run_id: Cycle run identifier.
        batch_mode: ``slot`` or ``accelerated``.
        batch_limit: Rows the run may process.
        processed: Slice results finished so far.
        ledger: Current ledger rows.
        failures: Failures so far.
        result_dir: Result directory under the lakehouse Files area.
    """
    silver_rows: int = sum(int(item.get("silver_rows", 0)) for item in processed)
    gold_rows: int = sum(int(item.get("gold_rows", 0)) for item in processed)
    last_slice: str | None = max((str(item.get("slice_id")) for item in processed), default=None)
    stuck: dict[str, Any] = stuck_window(ledger)
    payload: dict[str, Any] = {
        "run_id": run_id,
        "batch_mode": batch_mode,
        "batch_limit": batch_limit,
        "processed": len(processed),
        "last_slice": last_slice,
        "silver_rows": silver_rows,
        "gold_rows": gold_rows,
        "failed": len(failures),
        "ledger": summarize(ledger),
        "stuck": stuck["stuck"],
        "quarantined_keys": stuck["quarantined_keys"],
        "updated_at": datetime.now(UTC).isoformat(),
    }
    atomic_write_json(f"{result_dir}/progress.json", payload, indent=2)


def write_summary(
    summary: dict[str, Any],
    *,
    result_dir: str = RESULT_DIR,
    filename: str = "summary.json",
) -> None:
    """Persist the run summary and the per-slice file in manual mode.

    Args:
        summary: Run summary.
        result_dir: Result directory under the lakehouse Files area.
        filename: Summary file name; a blocked fire writes ``blocked.json`` so it
            does not overwrite the active batch.
    """
    atomic_write_json(f"{result_dir}/{filename}", summary, indent=2)
    if summary.get("mode") == "manual":
        name: str = f"{summary['service']}_{summary['slice_label']}"
        atomic_write_json(f"{result_dir}/slice_{name}.json", summary, indent=2)


def column_or_null(df: DataFrame, names: list[str], data_type: str) -> Column:
    """Return the first existing column cast to a type, or a typed null.

    Args:
        df: Source DataFrame.
        names: Candidate column names, in priority order.
        data_type: Spark SQL type to cast to.

    Returns:
        A column expression with the requested type.
    """
    from pyspark.sql import functions as F

    for name in names:
        if name in df.columns:
            return F.col(name).cast(data_type)
    return F.lit(None).cast(data_type)


def canonical_frame(df: DataFrame, service: str) -> DataFrame:
    """Map one replay chunk to the canonical silver schema.

    This mirrors ``Build_Silver.canonical_frame``; the equivalence test (T4)
    proves the two produce the same rows.

    Args:
        df: Raw chunk rows for one service.
        service: Channel name.

    Returns:
        The canonical silver frame.

    Raises:
        ValueError: If the service is unknown.
    """
    from pyspark.sql import functions as F

    pickup: Column
    dropoff: Column
    request: Column
    on_scene: Column
    pu_zone: Column
    do_zone: Column
    trip_miles: Column
    fare: Column
    tip: Column
    total: Column
    payment: Column
    airport: Column
    cbd: Column
    vendor: Column
    ratecode: Column
    trip_type: Column
    license_num: Column
    sr_flag: Column
    if service == "yellow":
        pickup = F.col("tpep_pickup_datetime")
        dropoff = F.col("tpep_dropoff_datetime")
        request = F.lit(None).cast("timestamp")
        on_scene = F.lit(None).cast("timestamp")
        pu_zone = column_or_null(df, ["PULocationID"], "int")
        do_zone = column_or_null(df, ["DOLocationID"], "int")
        trip_miles = column_or_null(df, ["trip_distance"], "double")
        fare = column_or_null(df, ["fare_amount"], "double")
        tip = column_or_null(df, ["tip_amount"], "double")
        total = column_or_null(df, ["total_amount"], "double")
        payment = column_or_null(df, ["payment_type"], "int")
        airport = column_or_null(df, ["Airport_fee", "airport_fee"], "double")
        cbd = column_or_null(df, ["cbd_congestion_fee"], "double")
        vendor = column_or_null(df, ["VendorID"], "int")
        ratecode = column_or_null(df, ["RatecodeID"], "int")
        trip_type = F.lit(None).cast("int")
        license_num = F.lit(None).cast("string")
        sr_flag = F.lit(None).cast("int")
    elif service == "green":
        pickup = F.col("lpep_pickup_datetime")
        dropoff = F.col("lpep_dropoff_datetime")
        request = F.lit(None).cast("timestamp")
        on_scene = F.lit(None).cast("timestamp")
        pu_zone = column_or_null(df, ["PULocationID"], "int")
        do_zone = column_or_null(df, ["DOLocationID"], "int")
        trip_miles = column_or_null(df, ["trip_distance"], "double")
        fare = column_or_null(df, ["fare_amount"], "double")
        tip = column_or_null(df, ["tip_amount"], "double")
        total = column_or_null(df, ["total_amount"], "double")
        payment = column_or_null(df, ["payment_type"], "int")
        airport = F.lit(None).cast("double")
        cbd = column_or_null(df, ["cbd_congestion_fee"], "double")
        vendor = column_or_null(df, ["VendorID"], "int")
        ratecode = column_or_null(df, ["RatecodeID"], "int")
        trip_type = column_or_null(df, ["trip_type"], "int")
        license_num = F.lit(None).cast("string")
        sr_flag = F.lit(None).cast("int")
    elif service == "fhv":
        pickup = F.col("pickup_datetime")
        dropoff = F.col("dropOff_datetime")
        request = F.lit(None).cast("timestamp")
        on_scene = F.lit(None).cast("timestamp")
        pu_zone = column_or_null(df, ["PUlocationID"], "int")
        do_zone = column_or_null(df, ["DOlocationID"], "int")
        trip_miles = F.lit(None).cast("double")
        fare = F.lit(None).cast("double")
        tip = F.lit(None).cast("double")
        total = F.lit(None).cast("double")
        payment = F.lit(None).cast("int")
        airport = F.lit(None).cast("double")
        cbd = F.lit(None).cast("double")
        vendor = F.lit(None).cast("int")
        ratecode = F.lit(None).cast("int")
        trip_type = F.lit(None).cast("int")
        license_num = F.lit(None).cast("string")
        sr_flag = column_or_null(df, ["SR_Flag"], "int")
    elif service == "fhvhv":
        pickup = F.col("pickup_datetime")
        dropoff = F.col("dropoff_datetime")
        request = column_or_null(df, ["request_datetime"], "timestamp")
        on_scene = column_or_null(df, ["on_scene_datetime"], "timestamp")
        pu_zone = column_or_null(df, ["PULocationID"], "int")
        do_zone = column_or_null(df, ["DOLocationID"], "int")
        trip_miles = column_or_null(df, ["trip_miles"], "double")
        fare = column_or_null(df, ["base_passenger_fare"], "double")
        tip = column_or_null(df, ["tips"], "double")
        total = (
            F.coalesce(column_or_null(df, ["base_passenger_fare"], "double"), F.lit(0.0))
            + F.coalesce(column_or_null(df, ["tolls"], "double"), F.lit(0.0))
            + F.coalesce(column_or_null(df, ["bcf"], "double"), F.lit(0.0))
            + F.coalesce(column_or_null(df, ["sales_tax"], "double"), F.lit(0.0))
            + F.coalesce(column_or_null(df, ["congestion_surcharge"], "double"), F.lit(0.0))
            + F.coalesce(column_or_null(df, ["airport_fee"], "double"), F.lit(0.0))
            + F.coalesce(column_or_null(df, ["tips"], "double"), F.lit(0.0))
            + F.coalesce(column_or_null(df, ["cbd_congestion_fee"], "double"), F.lit(0.0))
        )
        payment = F.lit(None).cast("int")
        airport = column_or_null(df, ["airport_fee"], "double")
        cbd = column_or_null(df, ["cbd_congestion_fee"], "double")
        vendor = F.lit(None).cast("int")
        ratecode = F.lit(None).cast("int")
        trip_type = F.lit(None).cast("int")
        license_num = column_or_null(df, ["hvfhs_license_num"], "string")
        sr_flag = F.lit(None).cast("int")
    else:
        raise ValueError(f"unknown service: {service}")

    duration: Column = F.unix_timestamp(dropoff) - F.unix_timestamp(pickup)
    reasons: Column = F.array(
        F.when(pickup.isNull() | dropoff.isNull(), F.lit("missing_timestamp")),
        F.when(duration.isNotNull() & (duration <= 0), F.lit("duration<=0")),
        F.when(duration > D_MAX_SECONDS, F.lit("duration>D_max")),
    )
    valid: Column = F.coalesce((duration > 0) & (duration <= D_MAX_SECONDS), F.lit(False))
    mapped: DataFrame = df.select(
        F.lit(service).alias("service"),
        F.col("year_month"),
        pickup.alias("pickup_ts"),
        dropoff.alias("dropoff_ts"),
        request.alias("request_ts"),
        on_scene.alias("on_scene_ts"),
        pu_zone.alias("pu_zone"),
        do_zone.alias("do_zone"),
        trip_miles.alias("trip_miles"),
        duration.alias("duration_seconds"),
        fare.alias("fare_amount"),
        tip.alias("tip_amount"),
        total.alias("total_amount"),
        payment.alias("payment_type"),
        airport.alias("airport_fee"),
        cbd.alias("cbd_fee"),
        vendor.alias("vendor_id"),
        ratecode.alias("ratecode_id"),
        trip_type.alias("trip_type"),
        license_num.alias("hvfhs_license_num"),
        sr_flag.alias("sr_flag"),
        valid.alias("valid_for_count"),
        F.filter(reasons, lambda reason: reason.isNotNull()).alias("rejection_reasons"),
        F.col("_source_url"),
        F.col("_etag"),
        F.col("_ingested_at"),
        F.col("_batch_id"),
    )
    return mapped.select(*CANONICAL_COLUMNS)


def read_slice(
    spark: Any,
    service: str,
    label: str,
    *,
    replay_root: str,
) -> DataFrame | None:
    """Read one service's pre-split slot chunk.

    Args:
        spark: Active Spark session.
        service: Channel name.
        label: Slot label.
        replay_root: Lakehouse-relative replay root.

    Returns:
        The raw chunk rows, or ``None`` when the slot has no trips (an empty
        pre-split slot has no partition folder).
    """
    from pyspark.sql import functions as F

    service_name: str = validate_service(service)
    label_text: str = validate_slice_label(label)
    root: str = f"{replay_root}/{service_name}"
    mount: str = f"/lakehouse/default/{root}"
    if not os.path.exists(mount):
        return None
    frame: DataFrame = spark.read.parquet(root)
    # Old slot-partitioned layouts still read through the slice_label column;
    # new day-batched writes also prune by slice_day.
    if "slice_day" in frame.columns:
        frame = frame.where(F.col("slice_day") == label_text[:10])
    frame = frame.where(F.col("slice_label") == label_text)
    if frame.limit(1).count() == 0:
        return None
    return frame


def write_silver(
    spark: Any,
    service: str,
    label: str,
    frame: DataFrame,
    *,
    silver_table: str,
    slice_minutes: int = DEFAULT_SLICE_MINUTES,
    assert_owned: Callable[[], None] | None = None,
) -> int:
    """Delete and reinsert one slot's canonical silver rows.

    When ``assert_owned`` is provided it runs immediately before each mutation
    (the first write, the delete and the append). The replay ledger passes a
    lease heartbeat there, so a slice reclaimed by another run aborts its stale
    writer before appending duplicate rows.

    Args:
        spark: Active Spark session.
        service: Channel name.
        label: Slot label.
        frame: Raw chunk rows.
        silver_table: Target silver table name.
        slice_minutes: Slot width in minutes.
        assert_owned: Optional ownership guard executed before mutations.

    Returns:
        The number of canonical rows written.
    """
    service_name: str = validate_service(service)
    label_text: str = validate_slice_label(label)
    canonical: DataFrame = canonical_frame(frame, service_name).coalesce(1)
    count: int = canonical.count()
    if assert_owned is not None:
        assert_owned()
    if not spark.catalog.tableExists(silver_table):
        canonical.write.partitionBy("service", "year_month").format("delta").saveAsTable(
            silver_table
        )
        return count
    year_months: list[str] = sorted(
        str(row["year_month"]) for row in canonical.select("year_month").distinct().collect()
    )
    if assert_owned is not None:
        assert_owned()
    if year_months:
        spark.sql(
            silver_delete_sql(
                silver_table,
                service_name,
                label_text,
                year_months,
                slice_minutes=slice_minutes,
            )
        )
    if assert_owned is not None:
        assert_owned()
    canonical.write.mode("append").format("delta").saveAsTable(silver_table)
    return count


def write_gold(
    spark: Any,
    service: str,
    hours: list[datetime],
    *,
    silver_table: str,
    gold_table: str,
) -> int:
    """MERGE the finalized hours of one service into ``gold_demand_hourly``.

    Args:
        spark: Active Spark session.
        service: Channel name.
        hours: Finalized local hours.
        silver_table: Source silver table name.
        gold_table: Target hourly gold table name.

    Returns:
        The number of hour rows merged.
    """
    from pyspark.sql import functions as F

    service_name: str = validate_service(service)
    if not hours:
        return 0
    hours_frame: DataFrame = spark.createDataFrame(
        [(hour,) for hour in hours], "pickup_hour timestamp"
    )
    window_start: datetime = hours[0]
    window_end: datetime = hours[-1] + timedelta(hours=1)
    silver: DataFrame = (
        spark.read.table(silver_table)
        .where(F.col("service") == service_name)
        .where(F.col("valid_for_count"))
        .where(F.col("pickup_ts") >= F.lit(window_start))
        .where(F.col("pickup_ts") < F.lit(window_end))
    )
    counts: DataFrame = (
        silver.withColumn("pickup_hour", F.date_trunc("hour", F.col("pickup_ts")))
        .groupBy("pickup_hour")
        .agg(F.count(F.lit(1)).cast("long").alias("trips"))
    )
    grid: DataFrame = hours_frame.join(counts, "pickup_hour", "left").fillna(0, subset=["trips"])
    weekday: Column = ((F.dayofweek("pickup_hour") + 5) % 7) + 1
    fold_hours: list[datetime] = [hour for hour in hours if is_dst_fold(hour)]
    fold_column: Column = F.col("pickup_hour").isin(fold_hours) if fold_hours else F.lit(False)
    gold: DataFrame = (
        grid.withColumn("service", F.lit(service_name))
        .withColumn("year_month", F.date_format("pickup_hour", "yyyy-MM"))
        .withColumn("hour_of_day", F.hour("pickup_hour").cast("int"))
        .withColumn("weekday_iso", weekday.cast("int"))
        .withColumn(
            "iso_year",
            F.year(F.date_add("pickup_hour", F.lit(4) - weekday)).cast("int"),
        )
        .withColumn("iso_week", F.weekofyear("pickup_hour").cast("int"))
        .withColumn("is_dst_fold", fold_column)
        .select(*GOLD_COLUMNS)
        .coalesce(1)
    )
    if not spark.catalog.tableExists(gold_table):
        gold.write.format("delta").saveAsTable(gold_table)
        return len(hours)
    gold.createOrReplaceTempView("_replay_hourly")
    spark.sql(hourly_merge_sql(gold_table, "_replay_hourly"))
    return len(hours)


def ledger_row_from_record(record: Any) -> LedgerRow:
    """Build a ledger row from a persisted Spark record or mapping.

    Args:
        record: Mapping or Spark ``Row`` with the ledger columns.

    Returns:
        The parsed ledger row with UTC-normalized timestamps.
    """
    started: Any = record["started_at"]
    ended: Any = record["ended_at"]
    return LedgerRow(
        slice_id=as_utc(record["slice_id"]),
        service=str(record["service"]),
        slice_start=as_utc(record["slice_start"]),
        status=ReplayStatus(str(record["status"])),
        attempts=int(record["attempts"] or 0),
        started_at=None if started is None else as_utc(started),
        ended_at=None if ended is None else as_utc(ended),
        run_id=None if record["run_id"] is None else str(record["run_id"]),
    )


def load_ledger(
    spark: Any,
    plan: ReplayPlan,
    *,
    ledger_table: str,
    retry_cap: int,
) -> list[LedgerRow]:
    """Load the persisted ledger and overlay it on the plan.

    Args:
        spark: Active Spark session.
        plan: Replay window.
        ledger_table: Replay ledger table name.
        retry_cap: Attempts after which a failed row is quarantined.

    Returns:
        One row per plan key.
    """
    if not spark.catalog.tableExists(ledger_table):
        return initial_ledger(plan)
    existing: list[LedgerRow] = []
    for record in spark.read.table(ledger_table).collect():
        row: LedgerRow = ledger_row_from_record(record)
        if row.status is ReplayStatus.FAILED and row.attempts >= retry_cap:
            row = quarantine(row)
        existing.append(row)
    return merge_ledger(plan, existing)


def requeue_quarantined(
    spark: Any,
    *,
    ledger_table: str,
    service: str = "",
) -> list[dict[str, str]]:
    """Reset quarantined ledger rows to pending so the next cycle retries them.

    This is the operator recovery path for a stuck window: only rows persisted
    with status ``quarantined`` are staged as pending (zero attempts, cleared
    timestamps and run id), and the MERGE guard keeps a concurrently updated
    row untouched. Requeuing never writes gold and never advances the watermark.

    Args:
        spark: Active Spark session.
        ledger_table: Replay ledger table name.
        service: Optional validated channel filter; empty requeues every service.

    Returns:
        The requeued keys, each ``{"slice_id": ISO-8601 UTC, "service": name}``.
    """
    if not spark.catalog.tableExists(ledger_table):
        return []
    service_name: str = service.strip().lower()
    if service_name:
        service_name = validate_service(service_name)
    staged_rows: list[LedgerRow] = []
    for record in spark.read.table(ledger_table).collect():
        row: LedgerRow = ledger_row_from_record(record)
        if row.status is not ReplayStatus.QUARANTINED:
            continue
        if service_name and row.service != service_name:
            continue
        staged_rows.append(requeue(row))
    if not staged_rows:
        return []
    payload: list[dict[str, Any]] = [ledger_payload(row) for row in staged_rows]
    frame: DataFrame = spark.createDataFrame(payload, schema=ledger_schema())
    view: str = f"_replay_requeue_{uuid.uuid4().hex}"
    frame.createOrReplaceTempView(view)
    spark.sql(ledger_requeue_sql(ledger_table, view))
    return [
        {"slice_id": as_utc(row.slice_id).isoformat(), "service": row.service}
        for row in staged_rows
    ]


def write_ledger(spark: Any, row: LedgerRow, *, ledger_table: str) -> None:
    """Upsert one ledger row, updating only when the caller still owns it.

    Args:
        spark: Active Spark session.
        row: Ledger row.
        ledger_table: Replay ledger table name.
    """
    frame: DataFrame = spark.createDataFrame([ledger_payload(row)], schema=ledger_schema())
    if not spark.catalog.tableExists(ledger_table):
        frame.write.format("delta").saveAsTable(ledger_table)
        return
    view: str = f"_replay_ledger_{uuid.uuid4().hex}"
    frame.createOrReplaceTempView(view)
    spark.sql(ledger_write_sql(ledger_table, view))


def _ledger_owned_by(spark: Any, row: LedgerRow, *, ledger_table: str) -> bool:
    """Return whether the persisted row is running and owned by this run.

    Args:
        spark: Active Spark session.
        row: Running ledger row carrying the candidate ``run_id``.
        ledger_table: Replay ledger table name.

    Returns:
        ``True`` only when the stored row is ``running`` for ``row.run_id``.
    """
    from pyspark.sql import functions as F

    records: list[Any] = (
        spark.read.table(ledger_table)
        .where(F.col("service") == row.service)
        .where(F.col("slice_id") == F.lit(as_utc(row.slice_id)))
        .collect()
    )
    if not records:
        return False
    record: Any = records[0]
    return str(record["status"]) == ReplayStatus.RUNNING.value and str(record["run_id"]) == str(
        row.run_id
    )


def claim_ledger(
    spark: Any,
    row: LedgerRow,
    *,
    ledger_table: str,
    lease_minutes: int,
) -> bool:
    """Claim a ledger row atomically; a live lease held by another run wins.

    The MERGE only writes when the target is not done and either not running or
    its lease expired, so two overlapping cycles cannot both claim the same row.
    Ownership is confirmed by reading the row back.

    Args:
        spark: Active Spark session.
        row: Row to claim, already marked running.
        ledger_table: Replay ledger table name.
        lease_minutes: Lease lifetime for the running row.

    Returns:
        ``True`` when this run owns the row.
    """
    frame: DataFrame = spark.createDataFrame([ledger_payload(row)], schema=ledger_schema())
    if not spark.catalog.tableExists(ledger_table):
        frame.write.format("delta").saveAsTable(ledger_table)
        return True
    view: str = f"_replay_claim_{uuid.uuid4().hex}"
    frame.createOrReplaceTempView(view)
    spark.sql(ledger_claim_sql(ledger_table, view, lease_minutes))
    return _ledger_owned_by(spark, row, ledger_table=ledger_table)


def renew_ledger(spark: Any, row: LedgerRow, *, ledger_table: str) -> bool:
    """Renew a running row's lease atomically when this run still owns it.

    The conditional MERGE refreshes ``started_at`` only for a ``running`` row
    whose ``run_id`` matches, then the row is read back to confirm ownership. A
    row reclaimed by another run is neither extended nor reported as owned.

    Args:
        spark: Active Spark session.
        row: Running ledger row carrying the renewed timestamp.
        ledger_table: Replay ledger table name.

    Returns:
        ``True`` only when this run still owns the running row.
    """
    if not spark.catalog.tableExists(ledger_table):
        return False
    frame: DataFrame = spark.createDataFrame([ledger_payload(row)], schema=ledger_schema())
    view: str = f"_replay_renew_{uuid.uuid4().hex}"
    frame.createOrReplaceTempView(view)
    spark.sql(ledger_renew_sql(ledger_table, view))
    return _ledger_owned_by(spark, row, ledger_table=ledger_table)


def read_watermark(spark: Any, service: str, *, watermark_table: str) -> datetime | None:
    """Read the last finalized hour written for one service.

    Args:
        spark: Active Spark session.
        service: Channel name.
        watermark_table: Replay watermark table name.

    Returns:
        The naive local hour, or ``None`` when the service has no watermark.
    """
    from pyspark.sql import functions as F

    if not spark.catalog.tableExists(watermark_table):
        return None
    rows: list[Any] = spark.read.table(watermark_table).where(F.col("service") == service).collect()
    if not rows:
        return None
    value: Any = rows[0]["last_hour"]
    return None if value is None else value.replace(tzinfo=None)


def write_watermark(
    spark: Any,
    service: str,
    last_hour: datetime,
    run_id: str,
    *,
    watermark_table: str,
) -> None:
    """Upsert the gold watermark with ownership and monotonic guards.

    A stale run cannot overwrite a newer owner's watermark or move the hour
    backwards: the MERGE only updates same-run forward progress or a strictly
    newer timestamp with a non-decreasing hour.

    Args:
        spark: Active Spark session.
        service: Channel name.
        last_hour: Last finalized hour written.
        run_id: Run that wrote it.
        watermark_table: Replay watermark table name.
    """
    service_name: str = validate_service(service)
    payload: dict[str, Any] = {
        "service": service_name,
        "last_hour": last_hour,
        "updated_at": datetime.now(UTC),
        "run_id": run_id,
    }
    frame: DataFrame = spark.createDataFrame([payload], schema=watermark_schema())
    if not spark.catalog.tableExists(watermark_table):
        frame.write.format("delta").saveAsTable(watermark_table)
        return
    view: str = f"_replay_watermark_{uuid.uuid4().hex}"
    frame.createOrReplaceTempView(view)
    spark.sql(watermark_merge_sql(watermark_table, view))


def write_clock(
    spark: Any,
    simulated_now: datetime,
    run_id: str,
    *,
    clock_table: str,
) -> None:
    """Persist the simulated replay clock with ownership and monotonic guards.

    Args:
        spark: Active Spark session.
        simulated_now: Slot that the replay just processed.
        run_id: Cycle run identifier.
        clock_table: Replay clock table name.
    """
    payload: dict[str, Any] = {
        "mode": "replay",
        "simulated_now": as_utc(simulated_now),
        "updated_at": datetime.now(UTC),
        "run_id": run_id,
    }
    frame: DataFrame = spark.createDataFrame([payload], schema=clock_schema())
    if not spark.catalog.tableExists(clock_table):
        frame.write.format("delta").saveAsTable(clock_table)
        return
    view: str = f"_replay_clock_{uuid.uuid4().hex}"
    frame.createOrReplaceTempView(view)
    spark.sql(clock_merge_sql(clock_table, view))


def write_daily(
    spark: Any,
    service: str,
    hours: list[datetime],
    *,
    daily_table: str,
    gold_table: str,
) -> int:
    """Recompute and MERGE the affected daily gold rows from hourly gold.

    Args:
        spark: Active Spark session.
        service: Channel name.
        hours: Finalized local hours written to hourly gold.
        daily_table: Target daily gold table name.
        gold_table: Source hourly gold table name.

    Returns:
        The number of daily rows merged.
    """
    from pyspark.sql import functions as F

    service_name: str = validate_service(service)
    if not hours:
        return 0
    dates: list[Any] = sorted({hour.date() for hour in hours})
    if not spark.catalog.tableExists(daily_table):
        return 0
    hourly: DataFrame = spark.table(gold_table).where(F.col("service") == service_name)
    daily: DataFrame = (
        hourly.withColumn("date", F.to_date("pickup_hour"))
        .where(F.col("date").isin(dates))
        .groupBy("service", "date")
        .agg(
            F.sum("trips").cast("long").alias("trips"),
            F.count(F.lit(1)).cast("int").alias("hour_slots"),
            F.max(F.col("is_dst_fold").cast("int")).cast("boolean").alias("has_dst_fold"),
        )
        .withColumn("year_month", F.date_format("date", "yyyy-MM"))
        .withColumn("weekday_iso", ((F.dayofweek("date") + 5) % 7 + 1).cast("int"))
        .withColumn(
            "iso_year",
            F.year(F.date_add("date", F.lit(4) - ((F.dayofweek("date") + 5) % 7 + 1))).cast("int"),
        )
        .withColumn("iso_week", F.weekofyear("date").cast("int"))
    )
    if spark.catalog.tableExists(daily_table):
        view: str = f"_replay_daily_{uuid.uuid4().hex}"
        daily.createOrReplaceTempView(view)
        spark.sql(daily_merge_sql(daily_table, view))
    return len(dates)


def unfinished_horizon(
    spark: Any,
    service: str,
    current_label: str,
    *,
    ledger_table: str,
) -> datetime | None:
    """Return the first hour owned by a non-done slice, if any.

    Args:
        spark: Active Spark session.
        service: Channel name.
        current_label: Current slot label.
        ledger_table: Replay ledger table name.

    Returns:
        The floor hour of the earliest non-done slice up to the current slot,
        or ``None`` when no earlier slice is unfinished.
    """
    from pyspark.sql import functions as F

    if not spark.catalog.tableExists(ledger_table):
        return None
    current_slot: datetime = slot_from_label(current_label)
    rows: list[Any] = (
        spark.read.table(ledger_table)
        .where(F.col("service") == service)
        .where(F.col("status") != ReplayStatus.DONE.value)
        .collect()
    )
    blocked: list[datetime] = []
    for row in rows:
        slice_local: datetime = slot_from_label(local_label(as_utc(row["slice_id"])))
        if slice_local <= current_slot:
            blocked.append(slice_local.replace(minute=0, second=0, microsecond=0))
    return min(blocked) if blocked else None


def run_slice(
    spark: Any,
    service: str,
    label: str,
    run_id: str,
    *,
    config: ReplayConfig,
    heartbeat: Callable[[], None] | None = None,
) -> dict[str, Any]:
    """Run the data path for one service and slot.

    Args:
        spark: Active Spark session.
        service: Channel name.
        label: Slot label.
        run_id: Cycle run identifier.
        config: Replay configuration with table names and month bounds.
        heartbeat: Optional lease renewal and ownership check called while the
            slice is processed and immediately before silver and gold writes.

    Returns:
        The slice result.
    """
    service_name: str = validate_service(service)
    label_text: str = validate_slice_label(label)
    clock_only: bool = is_clock_only(label_text, start_label=config.replay_start)
    silver_rows: int = 0
    if heartbeat is not None:
        heartbeat()
    if not clock_only:
        frame: DataFrame | None = read_slice(
            spark, service_name, label_text, replay_root=config.replay_root
        )
        if frame is not None:
            silver_rows = write_silver(
                spark,
                service_name,
                label_text,
                frame,
                silver_table=config.silver_table,
                slice_minutes=config.slice_minutes,
                assert_owned=heartbeat,
            )
    if heartbeat is not None:
        heartbeat()
    finalized: datetime = finalized_local_hour(
        label_text, timezone=TIMEZONE, d_max_hours=config.d_max_hours
    )
    not_before: datetime
    not_after: datetime
    not_before, not_after = replay_month_bounds(config.replay_start)
    watermark: datetime | None = read_watermark(
        spark, service_name, watermark_table=config.watermark_table
    )
    candidate_hours: list[datetime] = hours_from_watermark(
        watermark, finalized, not_before=not_before, not_after=not_after
    )
    horizon: datetime | None = unfinished_horizon(
        spark, service_name, label_text, ledger_table=config.ledger_table
    )
    hours: list[datetime] = (
        [hour for hour in candidate_hours if hour < horizon]
        if horizon is not None
        else candidate_hours
    )
    if heartbeat is not None:
        heartbeat()
    gold_rows: int = (
        write_gold(
            spark,
            service_name,
            hours,
            silver_table=config.silver_table,
            gold_table=config.gold_table,
        )
        if hours
        else 0
    )
    if heartbeat is not None:
        heartbeat()
    daily_rows: int = (
        write_daily(
            spark,
            service_name,
            hours,
            daily_table=config.daily_table,
            gold_table=config.gold_table,
        )
        if hours
        else 0
    )
    if hours:
        if heartbeat is not None:
            heartbeat()
        write_watermark(
            spark,
            service_name,
            hours[-1],
            run_id,
            watermark_table=config.watermark_table,
        )
    return {
        "service": service_name,
        "slice_label": label_text,
        "clock_only": clock_only,
        "silver_rows": silver_rows,
        "gold_hours": [hour.isoformat() for hour in hours],
        "gold_rows": gold_rows,
        "daily_rows": daily_rows,
        "watermark": hours[-1].isoformat() if hours else None,
        "clock": slot_aware(label_text).isoformat(),
    }


def process_row(
    spark: Any,
    row: LedgerRow,
    run_id: str,
    *,
    config: ReplayConfig,
) -> dict[str, Any]:
    """Process one claimed ledger row, renewing its lease while active.

    The heartbeat refreshes ``started_at`` for this run before every mutation
    and aborts when the ledger row is no longer owned by ``run_id``, so a
    reclaimed slice cannot be appended by its previous owner.

    Args:
        spark: Active Spark session.
        row: Running ledger row owned by ``run_id``.
        run_id: Cycle run identifier.
        config: Replay configuration.

    Returns:
        The slice result with its ledger key.

    Raises:
        RuntimeError: If the lease ownership is lost during processing.
    """
    owner: LedgerRow = row

    def heartbeat() -> None:
        """Renew this run's lease and fail if ownership was lost.

        Raises:
            RuntimeError: If the ledger row no longer belongs to this run.
        """
        renewed: LedgerRow = renew_lease(owner, run_id=run_id, now=datetime.now(UTC))
        if not renew_ledger(spark, renewed, ledger_table=config.ledger_table):
            raise RuntimeError(
                "replay lease ownership lost for "
                f"{owner.service} at {as_utc(owner.slice_id).isoformat()}"
            )

    result: dict[str, Any] = run_slice(
        spark,
        row.service,
        local_label(row.slice_id),
        run_id,
        config=config,
        heartbeat=heartbeat,
    )
    result["slice_id"] = as_utc(row.slice_id).isoformat()
    return result


def run_ledger(spark: Any, config: ReplayConfig) -> dict[str, Any]:
    """Process up to the batch limit in ledger order.

    Args:
        spark: Active Spark session.
        config: Replay configuration.

    Returns:
        The cycle summary with the per-status ledger counts.
    """
    plan: ReplayPlan = build_plan(config)
    requeued: list[dict[str, str]] = (
        requeue_quarantined(spark, ledger_table=config.ledger_table)
        if config.requeue_quarantined
        else []
    )
    ledger: list[LedgerRow] = load_ledger(
        spark, plan, ledger_table=config.ledger_table, retry_cap=config.retry_cap
    )
    run_id: str = config.run_id.strip() or str(uuid.uuid4())
    processed: list[dict[str, Any]] = []
    failures: list[dict[str, Any]] = []
    blocked: bool = False
    limit: int = batch_limit(config.mode, len(plan.services), config.max_slices)
    for _ in range(limit):
        now: datetime = datetime.now(UTC)
        row: LedgerRow | None = next_actionable(
            ledger,
            now=now,
            lease_minutes=config.lease_minutes,
            retry_cap=config.retry_cap,
        )
        if row is None:
            break
        running: LedgerRow = mark_running(row, run_id=run_id, now=now)
        if not claim_ledger(
            spark,
            running,
            ledger_table=config.ledger_table,
            lease_minutes=config.lease_minutes,
        ):
            ledger = load_ledger(
                spark,
                plan,
                ledger_table=config.ledger_table,
                retry_cap=config.retry_cap,
            )
            blocked = True
            break
        ledger = apply_row(ledger, running)
        try:
            processed.append(process_row(spark, running, run_id, config=config))
        except Exception as exc:
            failed: LedgerRow = mark_failed(running, now=datetime.now(UTC))
            if failed.attempts >= config.retry_cap:
                failed = quarantine(failed)
            ledger = apply_row(ledger, failed)
            write_ledger(spark, failed, ledger_table=config.ledger_table)
            failures.append(
                {
                    "slice_id": as_utc(running.slice_id).isoformat(),
                    "service": running.service,
                    "error": str(exc),
                }
            )
            if config.stop_on_error:
                break
            continue
        done: LedgerRow = mark_done(running, now=datetime.now(UTC))
        ledger = apply_row(ledger, done)
        write_ledger(spark, done, ledger_table=config.ledger_table)
        count: int = len(processed)
        if count % config.clock_every_rows == 0:
            with suppress(Exception):
                write_clock(
                    spark,
                    as_utc(running.slice_id),
                    run_id,
                    clock_table=config.clock_table,
                )
        if count % config.progress_every_rows == 0:
            with suppress(Exception):
                write_progress(
                    run_id,
                    config.mode,
                    limit,
                    processed,
                    ledger,
                    failures,
                    result_dir=config.result_dir,
                )
    if not processed and not window_complete(ledger):
        blocked = True
    if processed:
        last_clock: datetime = max(
            datetime.fromisoformat(str(item["slice_id"])) for item in processed
        )
        write_clock(spark, last_clock, run_id, clock_table=config.clock_table)
        with suppress(Exception):
            write_progress(
                run_id,
                config.mode,
                limit,
                processed,
                ledger,
                failures,
                result_dir=config.result_dir,
            )
    ledger_counts: dict[str, int] = summarize(ledger)
    quarantined: int = int(ledger_counts.get(ReplayStatus.QUARANTINED.value, 0))
    stuck: dict[str, Any] = stuck_window(ledger)
    post_run: dict[str, Any] = (
        validate_replay_window(spark, plan, config=config, ledger=ledger)
        if processed or quarantined > 0
        else {}
    )
    status: str = (
        "ok" if not failures and quarantined == 0 and bool(post_run.get("ok", True)) else "partial"
    )
    return {
        "status": status,
        "stage": "ledger-cycle",
        "mode": "ledger",
        "run_id": run_id,
        "batch_mode": config.mode,
        "batch_limit": limit,
        "blocked": blocked,
        "plan": {
            "start": config.replay_start,
            "end": config.replay_end,
            "services": list(plan.services),
            "slice_minutes": config.slice_minutes,
            "replay_root": config.replay_root,
            "table_suffix": config.table_suffix,
        },
        "processed": processed,
        "failures": failures,
        "requeued": requeued,
        "quarantined": quarantined,
        "stuck": stuck["stuck"],
        "quarantined_keys": stuck["quarantined_keys"],
        "post_run_validation": post_run,
        "ledger": ledger_counts,
        "complete": window_complete(ledger),
    }


def incomplete_hours(
    rows: Iterable[LedgerRow],
    *,
    replay_end: str,
    d_max_hours: int = DEFAULT_D_MAX_HOURS,
    timezone: str = TIMEZONE,
) -> list[dict[str, Any]]:
    """Return the hour ranges blocked by quarantined ledger rows.

    A quarantined slice blocks gold from its local slot hour through the last
    finalized hour of the window, so post-run validation can name the hours
    that remain incomplete instead of skipping the check.

    Args:
        rows: Ledger rows.
        replay_end: Last configured replay slot label for the window.
        d_max_hours: Maximum accepted trip duration in hours.
        timezone: IANA timezone of the replay slots.

    Returns:
        One entry per affected service with ``service``, ``from_hour``,
        ``through_hour`` and ``hour_count``, in first blocked order.
    """
    through_hour: datetime = finalized_local_hour(
        replay_end, timezone=timezone, d_max_hours=d_max_hours
    )
    ordered_services: list[str] = []
    starts: dict[str, datetime] = {}
    for row in rows:
        if row.status is not ReplayStatus.QUARANTINED:
            continue
        label: str = local_label(as_utc(row.slice_id), timezone=timezone)
        blocked_hour: datetime = slot_from_label(label).replace(minute=0, second=0, microsecond=0)
        if row.service not in starts:
            ordered_services.append(row.service)
            starts[row.service] = blocked_hour
        elif blocked_hour < starts[row.service]:
            starts[row.service] = blocked_hour
    ranges: list[dict[str, Any]] = []
    for service in ordered_services:
        from_hour: datetime = starts[service]
        if from_hour > through_hour:
            continue
        hour_count: int = int((through_hour - from_hour).total_seconds() // 3600) + 1
        ranges.append(
            {
                "service": service,
                "from_hour": from_hour.isoformat(),
                "through_hour": through_hour.isoformat(),
                "hour_count": hour_count,
            }
        )
    return ranges


def build_validation_result(
    missing: list[dict[str, Any]],
    ledger: Iterable[LedgerRow],
    *,
    replay_end: str,
    d_max_hours: int = DEFAULT_D_MAX_HOURS,
) -> dict[str, Any]:
    """Build the post-run validation payload, including stuck-window state.

    Args:
        missing: Source/gold mismatches found by the validation scan.
        ledger: Ledger rows for the replay window.
        replay_end: Last configured replay slot label for the window.
        d_max_hours: Maximum accepted trip duration in hours.

    Returns:
        Payload with ``ok``, ``missing``, ``quarantined_keys`` and
        ``incomplete_hours``.
    """
    rows: list[LedgerRow] = list(ledger)
    keys: list[dict[str, str]] = quarantined_keys(rows)
    incomplete: list[dict[str, Any]] = incomplete_hours(
        rows, replay_end=replay_end, d_max_hours=d_max_hours
    )
    return {
        "ok": not missing and not keys,
        "missing": missing,
        "quarantined_keys": keys,
        "incomplete_hours": incomplete,
    }


def validate_replay_window(
    spark: Any,
    plan: ReplayPlan,
    *,
    config: ReplayConfig,
    ledger: Iterable[LedgerRow] | None = None,
) -> dict[str, Any]:
    """Compare replay source slices with gold for the replay month.

    Args:
        spark: Active Spark session.
        plan: Replay plan in scope.
        config: Replay configuration.
        ledger: Optional ledger rows; quarantined rows are reported as
            incomplete hours and fail the check.

    Returns:
        Check payload with ``ok``, missing source-hour keys, quarantined keys
        and incomplete hour ranges.
    """
    from pyspark.sql import functions as F

    rows: list[LedgerRow] = list(ledger) if ledger is not None else []
    not_before: datetime
    not_after: datetime
    not_before, not_after = replay_month_bounds(config.replay_start)
    missing: list[dict[str, Any]] = []
    if not spark.catalog.tableExists(config.gold_table):
        return build_validation_result(
            [{"reason": "gold table missing"}],
            rows,
            replay_end=config.replay_end,
            d_max_hours=config.d_max_hours,
        )
    for service in plan.services:
        source_path: str = f"{config.replay_root}/{service}"
        if not os.path.exists(f"/lakehouse/default/{source_path}"):
            continue
        raw: DataFrame = spark.read.parquet(source_path)
        canonical: DataFrame = canonical_frame(raw, service)
        source_counts: DataFrame = (
            canonical.where(F.col("valid_for_count"))
            .where(F.col("pickup_ts") >= F.lit(not_before))
            .where(F.col("pickup_ts") < F.lit(not_after + timedelta(hours=1)))
            .withColumn("pickup_hour", F.date_trunc("hour", F.col("pickup_ts")))
            .groupBy("pickup_hour")
            .agg(F.count(F.lit(1)).cast("long").alias("source_trips"))
        )
        gold_rows_frame: DataFrame = (
            spark.table(config.gold_table)
            .where(F.col("service") == service)
            .where(F.col("pickup_hour") >= F.lit(not_before))
            .where(F.col("pickup_hour") <= F.lit(not_after))
            .select("pickup_hour", F.col("trips").cast("long").alias("gold_trips"))
        )
        mismatched: list[Any] = (
            source_counts.join(gold_rows_frame, ["pickup_hour"], "full_outer")
            .fillna(0, subset=["source_trips", "gold_trips"])
            .where(F.col("source_trips") != F.col("gold_trips"))
            .limit(20)
            .collect()
        )
        for row in mismatched:
            missing.append(
                {
                    "service": service,
                    "pickup_hour": str(row["pickup_hour"]),
                    "source_trips": int(row["source_trips"]),
                    "gold_trips": int(row["gold_trips"]),
                }
            )
    return build_validation_result(
        missing,
        rows,
        replay_end=config.replay_end,
        d_max_hours=config.d_max_hours,
    )


def main(spark: Any, config: ReplayConfig) -> dict[str, Any]:
    """Run a manual single slice or the ledger-driven cycle.

    Args:
        spark: Active Spark session.
        config: Replay configuration.

    Returns:
        The run summary.

    Raises:
        ValueError: If only one of ``service``/``slice_label`` is set.
    """
    service: str = config.service.strip().lower()
    label: str = config.slice_label.strip()
    if bool(service) != bool(label):
        raise ValueError("set both SERVICE and SLICE_LABEL, or neither")
    if service:
        service = validate_service(service)
        label = validate_slice_label(label)
    summary: dict[str, Any]
    if service and label:
        run_id: str = config.run_id.strip() or str(uuid.uuid4())
        result: dict[str, Any] = run_slice(spark, service, label, run_id, config=config)
        write_clock(spark, slot_aware(label), run_id, clock_table=config.clock_table)
        summary = {
            "status": "ok",
            "stage": "slice-data-path",
            "mode": "manual",
            "run_id": run_id,
            "slice_minutes": config.slice_minutes,
            "replay_root": config.replay_root,
            "table_suffix": config.table_suffix,
            **result,
            "finished_at": datetime.now(UTC).isoformat(),
        }
    else:
        summary = run_ledger(spark, config)
        summary["finished_at"] = datetime.now(UTC).isoformat()
        if summary.get("blocked") and not summary.get("processed"):
            write_summary(summary, result_dir=config.result_dir, filename="blocked.json")
            if not summary.get("stuck"):
                return summary
    write_summary(summary, result_dir=config.result_dir)
    return summary
