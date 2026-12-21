"""Spark adapters for the silver builder and silver validator notebooks.

PySpark is imported lazily inside the adapter functions; the module itself
stays importable offline. The pure column mapping, configuration, ledger and
validation-check contracts live in :mod:`fabric_forecast.silver`.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from functools import reduce
from typing import Any

from fabric_forecast.atomic_io import atomic_write_json
from fabric_forecast.cdf import cdf_property_enabled
from fabric_forecast.cdf_spark import ensure_cdf
from fabric_forecast.quality import (
    assert_silver_month_quality,
    duplicate_rate,
)
from fabric_forecast.silver import (
    CANONICAL_COLUMN_SET,
    CANONICAL_COLUMNS,
    D_MAX_SECONDS,
    FH_HV_TOTAL_COMPONENTS,
    FH_HV_TOTAL_TOLERANCE,
    LEDGER_COLUMNS,
    LEDGER_SCHEMA,
    FieldSpec,
    LedgerEntry,
    ServiceMapping,
    SilverBuildSettings,
    SilverValidationSettings,
    build_silver_progress_payload,
    build_silver_summary,
    build_validation_checks,
    build_validation_result,
    can_skip_month,
    ledger_entry_from_mapping,
    ledger_rows,
    service_mapping,
    source_fingerprint,
)

REPLAY_ROOT: str = "Files/_replay"
DEFAULT_REPLAY_LEDGER_TABLE: str = "ws_dataplatform_dev.lh_gold.dbo.gold_replay_ledger"
BATCH_METADATA_COLUMNS: frozenset[str] = frozenset(
    {"_source_url", "_etag", "_ingested_at", "_batch_id"}
)
DUPLICATE_DATA_COLUMNS: tuple[str, ...] = tuple(
    column for column in CANONICAL_COLUMNS if column not in BATCH_METADATA_COLUMNS
)


def duplicate_counts(sample: Any) -> tuple[int, int]:
    """Count sample rows and distinct canonical data rows.

    Distinctness ignores the per-batch ingestion metadata columns
    (``_batch_id``, ``_ingested_at``, ``_source_url``, ``_etag``), so the same
    canonical row written by two batches is still detected as a duplicate.

    Args:
        sample: Silver DataFrame filtered to one service and month.

    Returns:
        ``(rows, distinct_rows)`` for the duplicate-rate gate.
    """
    rows: int = sample.count()
    distinct_rows: int = sample.select(*DUPLICATE_DATA_COLUMNS).distinct().count()
    return rows, distinct_rows


def replay_chunk_root(bronze_prefix: str, replay_root: str | None = None) -> str:
    """Return the Spark path holding the replay source chunks.

    ``Validate_Silver`` is attached to ``lh_silver`` while replay chunks live
    in the ``lh_bronze`` lakehouse. When ``replay_root`` is omitted, the
    absolute OneLake ABFS path is derived from the qualified bronze prefix.

    Args:
        bronze_prefix: Qualified ``workspace.lakehouse.schema`` bronze prefix.
        replay_root: Optional explicit chunk root overriding the derived path.

    Returns:
        The Spark-readable replay chunk root.

    Raises:
        ValueError: If ``bronze_prefix`` is not a qualified three-part name.
    """
    if replay_root:
        return replay_root.rstrip("/")
    parts: list[str] = bronze_prefix.split(".")
    if len(parts) != 3 or not all(parts):
        raise ValueError(f"bronze_prefix must be workspace.lakehouse.schema, got {bronze_prefix!r}")
    workspace: str = parts[0]
    lakehouse: str = parts[1]
    return (
        f"abfss://{workspace}@onelake.dfs.fabric.microsoft.com/{lakehouse}.Lakehouse/{REPLAY_ROOT}"
    )


def replay_ledger_status_ok(status_counts: Mapping[str, int]) -> bool:
    """Return whether every replay ledger row reached ``done``.

    Args:
        status_counts: Replay ledger row counts keyed by status value.

    Returns:
        ``True`` when no non-``done`` status has a positive count.
    """
    return all(status == "done" or int(count) <= 0 for status, count in status_counts.items())


def replay_count_mismatches(
    chunk_counts: Mapping[tuple[str, str], int],
    silver_counts: Mapping[tuple[str, str], int],
) -> list[dict[str, object]]:
    """Compare replay chunk and silver row counts per service and pickup month.

    Args:
        chunk_counts: Chunk row counts keyed by ``(service, pickup_month)``.
        silver_counts: Silver row counts keyed by ``(service, pickup_month)``.

    Returns:
        One mismatch mapping per key whose counts differ, sorted by key.
    """
    mismatches: list[dict[str, object]] = []
    for service, pickup_month in sorted(set(chunk_counts) | set(silver_counts)):
        chunk_rows: int = int(chunk_counts.get((service, pickup_month), 0))
        silver_rows: int = int(silver_counts.get((service, pickup_month), 0))
        if chunk_rows != silver_rows:
            mismatches.append(
                {
                    "service": service,
                    "pickup_month": pickup_month,
                    "chunk_rows": chunk_rows,
                    "silver_rows": silver_rows,
                }
            )
    return mismatches


def validation_checks_with_replay(
    checks: Mapping[str, bool],
    replay: Mapping[str, Any],
) -> dict[str, bool]:
    """Add the replay reconciliation gate to the silver validation checks.

    Args:
        checks: Existing named validation check results.
        replay: Replay reconciliation payload with an ``ok`` flag.

    Returns:
        A new ordered check mapping including ``replay_reconciliation_ok``.
    """
    merged: dict[str, bool] = dict(checks)
    merged["replay_reconciliation_ok"] = bool(replay.get("ok", False))
    return merged


def replay_reconciliation(
    spark: Any,
    silver: Any,
    *,
    services: Sequence[str],
    bronze_prefix: str,
    replay_root: str | None = None,
    ledger_table: str = DEFAULT_REPLAY_LEDGER_TABLE,
) -> dict[str, Any]:
    """Reconcile replay silver rows with replay chunks and the replay ledger.

    The check is skipped (``present=False`` and ``ok=True``) when the replay
    ledger has no rows in scope, preserving bulk-only validation. When replay
    rows exist, every ledger row in scope must be ``done`` and the canonical
    chunk counts per service and pickup month must match the silver counts.
    Grouping by pickup month reconciles previous-month-file strays whose pickup
    falls in the replay month.

    Args:
        spark: Active Spark session.
        silver: Silver target DataFrame.
        services: Services in validation scope.
        bronze_prefix: Qualified ``workspace.lakehouse.schema`` bronze prefix.
        replay_root: Optional explicit chunk root path.
        ledger_table: Qualified replay ledger table name.

    Returns:
        Reconciliation payload with ``ok``, ``present``, ledger status counts,
        chunk counts and mismatch rows.
    """
    chunk_root: str = replay_chunk_root(bronze_prefix, replay_root)
    scope: set[str] = set(services)
    ledger_present: bool = spark.catalog.tableExists(ledger_table)
    status_counts: dict[str, int] = {}
    ledger_services: set[str] = set()
    if ledger_present:
        for row in spark.table(ledger_table).groupBy("service", "status").count().collect():
            service: str = str(row["service"])
            if service not in scope:
                continue
            status: str = str(row["status"])
            status_count: int = int(row["count"] or 0)
            status_counts[status] = status_counts.get(status, 0) + status_count
            if status_count > 0:
                ledger_services.add(service)
    ledger_rows: int = sum(status_counts.values())
    chunk_services: list[str] = sorted(ledger_services)
    chunk_counts: dict[tuple[str, str], int] = {}
    chunk_rows: int = 0
    if ledger_rows > 0:
        for service in chunk_services:
            chunk_frame: Any = spark.read.parquet(f"{chunk_root}/{service}")
            for row in chunk_frame.groupBy("slice_label").count().collect():
                label: str = str(row["slice_label"])
                pickup_month: str = label[:7]
                slot_rows: int = int(row["count"] or 0)
                chunk_counts[(service, pickup_month)] = (
                    chunk_counts.get((service, pickup_month), 0) + slot_rows
                )
                chunk_rows += slot_rows
    silver_counts: dict[tuple[str, str], int] = {}
    if chunk_counts:
        from pyspark.sql import functions as F

        chunk_months: list[str] = sorted({month for _, month in chunk_counts})
        silver_rows: Any = (
            silver.where(F.col("service").isin(chunk_services))
            .where(F.col("pickup_ts").isNotNull())
            .withColumn("pickup_month", F.date_format(F.col("pickup_ts"), "yyyy-MM"))
            .where(F.col("pickup_month").isin(chunk_months))
            .groupBy("service", "pickup_month")
            .count()
            .collect()
        )
        for row in silver_rows:
            silver_counts[(str(row["service"]), str(row["pickup_month"]))] = int(row["count"] or 0)
    mismatches: list[dict[str, object]] = replay_count_mismatches(chunk_counts, silver_counts)
    present: bool = ledger_rows > 0
    ledger_ok: bool = replay_ledger_status_ok(status_counts)
    ok: bool = (not present) or (ledger_ok and bool(chunk_services) and not mismatches)
    return {
        "ok": ok,
        "present": present,
        "ledger_table": ledger_table,
        "ledger_status_counts": dict(sorted(status_counts.items())),
        "chunk_root": chunk_root,
        "chunk_services": chunk_services,
        "chunk_rows": chunk_rows,
        "mismatches": mismatches,
    }


def _column_or_null(df: Any, spec: FieldSpec, F: Any) -> Any:
    """Return the first existing candidate column cast to the spec type.

    Args:
        df: Source DataFrame.
        spec: Candidate source columns and target Spark SQL type.
        F: ``pyspark.sql.functions`` module.

    Returns:
        A column expression with the requested type, or a typed null.
    """
    for name in spec.candidates:
        if name in df.columns:
            return F.col(name).cast(spec.data_type)
    return F.lit(None).cast(spec.data_type)


def _field_expr(df: Any, mapping: ServiceMapping, field_name: str, F: Any) -> Any:
    """Resolve one canonical output field from the service mapping.

    Args:
        df: Source DataFrame.
        mapping: Service source mapping.
        field_name: Canonical output field name.
        F: ``pyspark.sql.functions`` module.

    Returns:
        The resolved column expression.
    """
    return _column_or_null(df, mapping.fields[field_name], F)


def canonical_frame(
    df: Any,
    service: str,
    *,
    d_max_seconds: int = D_MAX_SECONDS,
) -> Any:
    """Map one bronze service table to the canonical silver schema.

    This is the single canonicalizer shared by the bulk silver build and the
    replay silver writer; the source columns, null defaults and fhvhv total
    formula come from :func:`fabric_forecast.silver.service_mapping`.

    Args:
        df: Bronze rows for one service and month.
        service: Service name (yellow, green, fhv, fhvhv).
        d_max_seconds: Maximum valid trip duration ``D_max`` in seconds.

    Returns:
        The canonical silver frame for that service.

    Raises:
        ValueError: If the service is unknown.
    """
    mapping: ServiceMapping = service_mapping(service)
    from pyspark.sql import functions as F

    pickup: Any = F.col(mapping.pickup)
    dropoff: Any = F.col(mapping.dropoff)
    request: Any = _field_expr(df, mapping, "request_ts", F)
    on_scene: Any = _field_expr(df, mapping, "on_scene_ts", F)
    pu_zone: Any = _field_expr(df, mapping, "pu_zone", F)
    do_zone: Any = _field_expr(df, mapping, "do_zone", F)
    trip_miles: Any = _field_expr(df, mapping, "trip_miles", F)
    fare: Any = _field_expr(df, mapping, "fare_amount", F)
    tip: Any = _field_expr(df, mapping, "tip_amount", F)
    payment: Any = _field_expr(df, mapping, "payment_type", F)
    airport: Any = _field_expr(df, mapping, "airport_fee", F)
    cbd: Any = _field_expr(df, mapping, "cbd_fee", F)
    vendor: Any = _field_expr(df, mapping, "vendor_id", F)
    ratecode: Any = _field_expr(df, mapping, "ratecode_id", F)
    trip_type: Any = _field_expr(df, mapping, "trip_type", F)
    license_num: Any = _field_expr(df, mapping, "hvfhs_license_num", F)
    sr_flag: Any = _field_expr(df, mapping, "sr_flag", F)
    total_terms: list[Any] = [
        F.coalesce(_column_or_null(df, FieldSpec((component,), "double"), F), F.lit(0.0))
        for component in mapping.total_components
    ]
    total: Any = _field_expr(df, mapping, "total_amount", F)
    if total_terms:
        total = total_terms[0]
        for term in total_terms[1:]:
            total = total + term
    duration: Any = F.unix_timestamp(dropoff) - F.unix_timestamp(pickup)
    reasons: Any = F.array(
        F.when(pickup.isNull() | dropoff.isNull(), F.lit("missing_timestamp")),
        F.when(duration.isNotNull() & (duration <= 0), F.lit("duration<=0")),
        F.when(duration > d_max_seconds, F.lit("duration>D_max")),
    )
    valid: Any = F.coalesce((duration > 0) & (duration <= d_max_seconds), F.lit(False))
    mapped: Any = df.select(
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


def fhvhv_total_expression() -> Any:
    """Return the documented fhvhv passenger-total expression.

    Returns:
        The sum of the passenger-charge components, with nulls coalesced to zero.
    """
    from pyspark.sql import functions as F

    expression: Any = F.coalesce(F.col(FH_HV_TOTAL_COMPONENTS[0]), F.lit(0.0))
    for component in FH_HV_TOTAL_COMPONENTS[1:]:
        expression = expression + F.coalesce(F.col(component), F.lit(0.0))
    return expression


def _write_json(path: str, payload: object, *, indent: int | None = None) -> None:
    """Write a JSON payload atomically to a lakehouse Files path.

    Args:
        path: Destination file path.
        payload: JSON-serializable payload.
        indent: Optional indentation width.
    """
    atomic_write_json(path, payload, indent=indent)


def _write_errors(result_dir: str, failed: list[dict[str, str]]) -> None:
    """Write the accumulated failure list for the CLI.

    Args:
        result_dir: Directory for ``errors.json``.
        failed: Failure records.
    """
    _write_json(f"{result_dir}/errors.json", failed, indent=2)


def _write_progress(result_dir: str, payload: dict[str, object]) -> None:
    """Write a progress snapshot JSON file.

    Args:
        result_dir: Directory for ``progress.json``.
        payload: Progress payload.
    """
    _write_json(f"{result_dir}/progress.json", payload)


def _persist_ledger(
    spark: Any,
    ledger_table: str,
    ledger_entries: Mapping[tuple[str, str], LedgerEntry],
    F: Any,
) -> None:
    """Persist the accumulated ledger entries with one merge-style write.

    Args:
        spark: Active Spark session.
        ledger_table: Target ledger table.
        ledger_entries: Ledger entries keyed by ``(service, year_month)``.
        F: ``pyspark.sql.functions`` module.
    """
    rows: list[tuple[object, ...]] = ledger_rows(ledger_entries)
    new_ledger: Any = spark.createDataFrame(rows, schema=LEDGER_SCHEMA)
    merged_ledger: Any
    if spark.catalog.tableExists(ledger_table):
        existing_ledger: Any = spark.table(ledger_table)
        for column_name in LEDGER_COLUMNS:
            if column_name not in existing_ledger.columns:
                existing_ledger = existing_ledger.withColumn(column_name, F.lit(""))
        keys: Any = new_ledger.select("service", "year_month")
        merged_ledger = (
            existing_ledger.select(*LEDGER_COLUMNS)
            .join(keys, ["service", "year_month"], "left_anti")
            .unionByName(new_ledger.select(*LEDGER_COLUMNS))
        )
    else:
        merged_ledger = new_ledger
    merged_ledger.write.mode("overwrite").format("delta").saveAsTable(ledger_table)


def run_silver_build(
    spark: Any,
    settings: SilverBuildSettings,
    *,
    bronze_prefix: str,
    result_dir: str,
    config: Mapping[str, Any],
    d_max_seconds: int = D_MAX_SECONDS,
) -> dict[str, object]:
    """Run the canonical silver build for every month in the window.

    Args:
        spark: Active Spark session.
        settings: Validated build settings.
        bronze_prefix: Qualified prefix for bronze service tables.
        result_dir: Directory for progress, error and summary JSON files.
        config: Raw silver configuration mapping for the summary.
        d_max_seconds: Maximum valid trip duration ``D_max`` in seconds.

    Returns:
        The run summary written to ``summary.json``.

    Raises:
        RuntimeError: If bronze tables are missing or any month fails.
        ValueError: If a month has missing bronze rows or fails the quality gate.
    """
    from pyspark.sql import functions as F

    missing_tables: list[str] = []
    for service in settings.services:
        table_name: str = f"{bronze_prefix}.bronze_{service}"
        try:
            spark.sql(f"DESCRIBE TABLE {table_name}")
        except Exception:
            missing_tables.append(table_name)
    if missing_tables:
        raise RuntimeError("missing or unreadable bronze tables: " + ", ".join(missing_tables))

    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

    ledger_entries: dict[tuple[str, str], LedgerEntry] = {}
    if spark.catalog.tableExists(settings.ledger_table):
        for ledger_row in spark.table(settings.ledger_table).collect():
            entry_data: dict[str, Any] = ledger_row.asDict()
            entry: LedgerEntry = ledger_entry_from_mapping(entry_data)
            ledger_entries[(entry.service, entry.year_month)] = entry
    ledger_dirty: bool = False

    months: list[str] = settings.months
    processed: int = 0
    skipped: int = 0
    failed: list[dict[str, str]] = []

    for month in months:
        _write_progress(
            result_dir,
            build_silver_progress_payload(
                processed=processed,
                skipped=skipped,
                failed=failed,
                current=month,
                total_months=len(months),
                updated_at=datetime.now(UTC).isoformat(),
            ),
        )
        month_fingerprints: dict[str, str] = {}
        try:
            bronze_month_counts: dict[str, int] = {}
            for service in settings.services:
                stats_row: Any = (
                    spark.read.table(f"{bronze_prefix}.bronze_{service}")
                    .where(F.col("year_month") == month)
                    .agg(F.count("*").alias("row_count"), F.max(F.col("_etag")).alias("etag"))
                    .first()
                )
                source_count: int = int(stats_row["row_count"] or 0)
                bronze_month_counts[service] = source_count
                month_fingerprints[service] = source_fingerprint(
                    source_count, str(stats_row["etag"] or "")
                )
            missing_bronze_services: list[str] = [
                service for service, count in bronze_month_counts.items() if count <= 0
            ]
            if missing_bronze_services:
                raise ValueError(
                    f"missing bronze rows for {month}: services={missing_bronze_services}"
                )
            silver_month_counts: dict[str, int] = {}
            if spark.catalog.tableExists(settings.target_table):
                for count_row in (
                    spark.table(settings.target_table)
                    .where(F.col("year_month") == month)
                    .groupBy("service")
                    .count()
                    .collect()
                ):
                    silver_month_counts[str(count_row["service"])] = int(count_row["count"] or 0)
            if settings.skip_unchanged and can_skip_month(
                settings.services,
                month,
                month_fingerprints,
                silver_month_counts,
                ledger_entries,
                settings.reset_months,
            ):
                skipped += 1
                print(f"SKIP {month} (ledger fingerprint unchanged)")
                continue
            frames: list[Any] = []
            missing_service_months: list[str] = []
            for service in settings.services:
                table_name = f"{bronze_prefix}.bronze_{service}"
                frame: Any = spark.read.table(table_name).where(F.col("year_month") == month)
                if frame.limit(1).count() == 0:
                    missing_service_months.append(service)
                frames.append(canonical_frame(frame, service, d_max_seconds=d_max_seconds))
            if missing_service_months:
                raise ValueError(
                    f"missing bronze rows for {month}: services={missing_service_months}"
                )
            union_df: Any = reduce(lambda left, right: left.unionByName(right), frames)
            quality_rows: list[dict[str, Any]] = [
                row.asDict()
                for row in union_df.groupBy("service")
                .agg(
                    F.count("*").alias("rows"),
                    F.coalesce(F.sum(F.col("valid_for_count").cast("long")), F.lit(0)).alias(
                        "valid_rows"
                    ),
                    F.avg(
                        F.when(
                            F.col("pu_zone").isNull() | F.col("pu_zone").isin(264, 265), 1.0
                        ).otherwise(0.0)
                    ).alias("pu_zone_unknown_rate"),
                    F.avg(
                        F.when(
                            F.col("do_zone").isNull() | F.col("do_zone").isin(264, 265), 1.0
                        ).otherwise(0.0)
                    ).alias("do_zone_unknown_rate"),
                )
                .collect()
            ]
            assert_silver_month_quality(
                month,
                quality_rows,
                min_valid_rate=settings.thresholds.min_valid_rate,
                max_unknown_zone_rate=settings.thresholds.max_unknown_zone_rate,
            )
            (
                union_df.write.mode("overwrite")
                .partitionBy("service", "year_month")
                .format("delta")
                .saveAsTable(settings.target_table)
            )
            ensure_cdf(spark, settings.target_table)
            ledger_updated_at: str = datetime.now(UTC).isoformat()
            silver_by_service: dict[str, int] = {
                str(row["service"]): int(row["rows"] or 0) for row in quality_rows
            }
            for service in settings.services:
                ledger_entries[(service, month)] = LedgerEntry(
                    service=service,
                    year_month=month,
                    source_fingerprint=month_fingerprints.get(service, ""),
                    row_count=silver_by_service.get(service, 0),
                    status="done",
                    updated_at=ledger_updated_at,
                )
            ledger_dirty = True
            processed += 1
            print(f"OK {month} services={settings.services}")
        except Exception as exc:
            failed.append({"month": month, "error": str(exc)})
            failed_updated_at: str = datetime.now(UTC).isoformat()
            for service in settings.services:
                ledger_entries[(service, month)] = LedgerEntry(
                    service=service,
                    year_month=month,
                    source_fingerprint=month_fingerprints.get(service, ""),
                    row_count=0,
                    status="failed",
                    updated_at=failed_updated_at,
                )
            ledger_dirty = True
            _write_errors(result_dir, failed)
            print(f"FAIL {month}: {exc}")

    if ledger_dirty:
        _persist_ledger(spark, settings.ledger_table, ledger_entries, F)

    summary: dict[str, object] = build_silver_summary(
        months=months,
        processed=processed,
        skipped=skipped,
        failed=failed,
        target_table=settings.target_table,
        config=config,
        finished_at=datetime.now(UTC).isoformat(),
    )
    _write_json(f"{result_dir}/summary.json", summary, indent=2)
    _write_errors(result_dir, failed)
    _write_progress(
        result_dir,
        build_silver_progress_payload(
            processed=processed,
            skipped=skipped,
            failed=failed,
            current="done",
            total_months=len(months),
            updated_at=datetime.now(UTC).isoformat(),
        ),
    )
    print(json.dumps(summary, indent=2))
    if failed:
        raise RuntimeError(f"{len(failed)} months failed; see {result_dir}/errors.json")
    return summary


def run_silver_validation(
    spark: Any,
    settings: SilverValidationSettings,
    *,
    bronze_prefix: str,
    result_dir: str,
    tolerance: float = FH_HV_TOTAL_TOLERANCE,
    replay_root: str | None = None,
    replay_ledger_table: str = DEFAULT_REPLAY_LEDGER_TABLE,
) -> dict[str, Any]:
    """Run reconciliation, quality and schema validation for the silver table.

    Args:
        spark: Active Spark session.
        settings: Validated silver validation settings.
        bronze_prefix: Qualified prefix for bronze service tables.
        result_dir: Directory for ``silver_validation.json``.
        tolerance: Allowed fhvhv passenger-total difference.
        replay_root: Optional replay chunk root; defaults to the OneLake path
            derived from ``bronze_prefix``.
        replay_ledger_table: Qualified replay ledger table name.

    Returns:
        The validation result mapping written to ``silver_validation.json``.

    Raises:
        RuntimeError: If the target table is missing or any check fails.
    """
    from pyspark.sql import functions as F

    spark.conf.set("spark.sql.session.timeZone", "UTC")
    target_table: str = settings.target_table
    if not spark.catalog.tableExists(target_table):
        missing_result: dict[str, Any] = {
            "status": "failed",
            "error": f"{target_table} does not exist",
            "checked_at": datetime.now(UTC).isoformat(),
        }
        _write_json(
            f"{result_dir}/silver_validation.json",
            missing_result,
            indent=2,
        )
        print(json.dumps(missing_result, indent=2))
        raise RuntimeError(f"{target_table} does not exist; run Build_Silver first")

    silver: Any = spark.table(target_table)
    actual_columns: set[str] = set(silver.columns)
    schema_missing: list[str] = sorted(CANONICAL_COLUMN_SET - actual_columns)
    schema_extra: list[str] = sorted(actual_columns - CANONICAL_COLUMN_SET)
    schema_ok: bool = not schema_missing and not schema_extra

    bronze_counts: Any = None
    for service in settings.services:
        table_name: str = f"{bronze_prefix}.bronze_{service}"
        counts: Any = (
            spark.read.table(table_name)
            .groupBy("year_month")
            .count()
            .withColumn("service", F.lit(service))
            .withColumnRenamed("count", "bronze_count")
            .select("service", "year_month", "bronze_count")
        )
        bronze_counts = counts if bronze_counts is None else bronze_counts.unionByName(counts)

    silver_counts_all: Any = (
        silver.groupBy("service", "year_month").count().withColumnRenamed("count", "silver_count")
    )
    bronze_months: Any = bronze_counts.select("service", "year_month").distinct()
    silver_counts: Any = silver_counts_all.join(
        bronze_months, ["service", "year_month"], "left_semi"
    )
    joined: Any = bronze_counts.join(silver_counts, ["service", "year_month"], "full_outer").fillna(
        0
    )
    mismatches: Any = joined.where(F.col("bronze_count") != F.col("silver_count"))
    mismatch_count: int = mismatches.count()
    mismatch_rows: list[dict[str, Any]] = [row.asDict() for row in mismatches.limit(100).collect()]

    expected_pairs_df: Any = spark.createDataFrame(
        [(service, month) for service in settings.services for month in settings.expected_months],
        "service string, year_month string",
    )
    expected_pairs_df = expected_pairs_df.select("service", "year_month").distinct()
    missing_bronze: int = expected_pairs_df.join(
        bronze_months, ["service", "year_month"], "left_anti"
    ).count()
    missing_silver: int = expected_pairs_df.join(
        silver_counts_all.select("service", "year_month").distinct(),
        ["service", "year_month"],
        "left_anti",
    ).count()

    validity: Any = silver.groupBy("service").agg(
        F.count("*").alias("rows"),
        F.sum(F.col("valid_for_count").cast("int")).alias("valid_for_count"),
    )
    validity_rows: list[dict[str, Any]] = [row.asDict() for row in validity.collect()]

    reason_distribution: Any = (
        silver.select("service", F.explode_outer("rejection_reasons").alias("reason"))
        .where(F.col("reason").isNotNull())
        .groupBy("service", "reason")
        .count()
        .orderBy("service", "reason")
    )
    reason_rows: list[dict[str, Any]] = [row.asDict() for row in reason_distribution.collect()]

    zone_quality: Any = silver.groupBy("service").agg(
        F.avg(
            F.when(F.col("pu_zone").isNull() | F.col("pu_zone").isin(264, 265), 1.0).otherwise(0.0)
        ).alias("pu_zone_unknown_rate"),
        F.avg(
            F.when(F.col("do_zone").isNull() | F.col("do_zone").isin(264, 265), 1.0).otherwise(0.0)
        ).alias("do_zone_unknown_rate"),
    )
    zone_rows: list[dict[str, Any]] = [row.asDict() for row in zone_quality.collect()]

    duplicate_sample: Any = silver.where(
        (F.col("service") == settings.duplicate_service)
        & (F.col("year_month") == settings.sample_month)
    )
    duplicate_rows: int
    distinct_rows: int
    duplicate_rows, distinct_rows = duplicate_counts(duplicate_sample)
    duplicate_sample_rate: float = duplicate_rate(duplicate_rows, distinct_rows)

    replay: dict[str, Any] = replay_reconciliation(
        spark,
        silver,
        services=settings.services,
        bronze_prefix=bronze_prefix,
        replay_root=replay_root,
        ledger_table=replay_ledger_table,
    )

    bronze_fhvhv: Any = spark.read.table(f"{bronze_prefix}.bronze_fhvhv").where(
        F.col("year_month") == settings.sample_month
    )
    expected_total: float = float(
        bronze_fhvhv.agg(F.sum(fhvhv_total_expression()).alias("expected_total")).first()[
            "expected_total"
        ]
        or 0.0
    )
    actual_total: float = float(
        silver.where((F.col("service") == "fhvhv") & (F.col("year_month") == settings.sample_month))
        .agg(F.sum("total_amount").alias("actual_total"))
        .first()["actual_total"]
        or 0.0
    )
    total_difference: float = abs(expected_total - actual_total)

    properties: list[Any] = spark.sql(f"SHOW TBLPROPERTIES {target_table}").collect()
    cdf_enabled: bool = cdf_property_enabled(properties)

    base_checks: dict[str, bool] = build_validation_checks(
        schema_ok=schema_ok,
        mismatch_count=mismatch_count,
        missing_bronze=missing_bronze,
        missing_silver=missing_silver,
        validity_rows=validity_rows,
        zone_rows=zone_rows,
        duplicate_rate=duplicate_sample_rate,
        cdf_enabled=cdf_enabled,
        total_difference=total_difference,
        tolerance=tolerance,
        min_valid_rate=settings.thresholds.min_valid_rate,
        max_unknown_zone_rate=settings.thresholds.max_unknown_zone_rate,
        max_duplicate_rate=settings.thresholds.max_duplicate_rate,
    )
    checks: dict[str, bool] = validation_checks_with_replay(base_checks, replay)
    result: dict[str, Any] = build_validation_result(
        target_table=target_table,
        checked_at=datetime.now(UTC).isoformat(),
        checks=checks,
        schema_missing=schema_missing,
        schema_extra=schema_extra,
        mismatch_count=mismatch_count,
        missing_bronze=missing_bronze,
        missing_silver=missing_silver,
        mismatch_rows=mismatch_rows,
        validity_rows=validity_rows,
        reason_rows=reason_rows,
        zone_rows=zone_rows,
        min_valid_rate=settings.thresholds.min_valid_rate,
        max_unknown_zone_rate=settings.thresholds.max_unknown_zone_rate,
        max_duplicate_rate=settings.thresholds.max_duplicate_rate,
        duplicate_service=settings.duplicate_service,
        sample_month=settings.sample_month,
        duplicate_rows=duplicate_rows,
        distinct_rows=distinct_rows,
        duplicate_rate=duplicate_sample_rate,
        expected_total=expected_total,
        actual_total=actual_total,
        total_difference=total_difference,
        tolerance=tolerance,
    )
    result["replay"] = replay
    _write_json(f"{result_dir}/silver_validation.json", result, indent=2)
    print(json.dumps(result, indent=2, default=str))
    if result["status"] != "passed":
        raise RuntimeError(f"silver validation failed: {checks}")
    return result
