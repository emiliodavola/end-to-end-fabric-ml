"""Spark and lakehouse adapter for the bronze ingestion loop.

The Ingest_Bronze notebook keeps parameters, config reading and destructive
reset wiring; this adapter owns the resumable per-service-month download,
schema alignment, Delta writes, CDF enablement, incremental audit-log
persistence and progress files. PySpark is imported lazily inside the adapter
so the module works offline.
"""

from __future__ import annotations

import json
import os
import time
import uuid
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any
from urllib.request import Request, urlopen

from fabric_forecast.atomic_io import atomic_write_json
from fabric_forecast.cdf_spark import ensure_cdf_once
from fabric_forecast.ingest import (
    LOG_COLUMNS,
    LOG_SCHEMA,
    build_ingest_summary,
    build_progress_payload,
    failure_log_row,
    success_log_row,
    validate_manifest_entry,
)
from fabric_forecast.quality import cast_null_drift_counts, cast_null_drift_rate
from fabric_forecast.validation import (
    validate_service,
    validate_table_name,
    validate_year_month,
)


def _write_progress(result_dir: str, payload: dict[str, object]) -> None:
    """Write a progress snapshot JSON file.

    Args:
        result_dir: Directory for ``progress.json``.
        payload: Progress payload.
    """
    atomic_write_json(f"{result_dir}/progress.json", payload, indent=None)


def _write_log_rows(
    spark: Any,
    log_table: str,
    log_rows: list[tuple[object, ...]],
    F: Any,
) -> None:
    """Persist audit rows as append-only events while keeping attempt history.

    Rows are keyed by the ``(service, year_month, batch_id, status)`` attempt
    identity: earlier attempts for the same service-month are never deleted,
    and re-persisting the same event is idempotent. Missing columns in an older
    table are added as empty strings before the merge.

    Args:
        spark: Active Spark session.
        log_table: Target audit log table.
        log_rows: Audit rows in :data:`LOG_COLUMNS` order.
        F: ``pyspark.sql.functions`` module.
    """
    if not log_rows:
        return
    columns: list[str] = list(LOG_COLUMNS)
    new_log: Any = spark.createDataFrame(log_rows, schema=LOG_SCHEMA)
    merged: Any
    if spark.catalog.tableExists(log_table):
        existing: Any = spark.table(log_table)
        for column_name in columns:
            if column_name not in existing.columns:
                existing = existing.withColumn(column_name, F.lit(""))
        keys: Any = new_log.select("service", "year_month", "batch_id", "status")
        merged = (
            existing.select(*columns)
            .join(
                keys,
                ["service", "year_month", "batch_id", "status"],
                "left_anti",
            )
            .unionByName(new_log.select(*columns))
        )
    else:
        merged = new_log
    (
        merged.write.mode("overwrite")
        .partitionBy("service", "year_month")
        .format("delta")
        .saveAsTable(log_table)
    )


def _persist_log_row(
    spark: Any,
    log_table: str,
    row: tuple[object, ...],
    F: Any,
) -> None:
    """Persist one audit row immediately as its own append-only event.

    Args:
        spark: Active Spark session.
        log_table: Target audit log table.
        row: Audit row in :data:`LOG_COLUMNS` order.
        F: ``pyspark.sql.functions`` module.
    """
    _write_log_rows(spark, log_table, [row], F)


def _already_ingested(
    spark: Any,
    ingested: Mapping[tuple[str, str], str],
    service: str,
    year_month: str,
    etag: str,
    table: str,
    F: Any,
) -> bool:
    """Return True when the log etag matches and the target partition exists.

    Args:
        spark: Active Spark session.
        ingested: Successful log ETags keyed by service and month.
        service: Service name (yellow, green, fhv, fhvhv).
        year_month: Month key, ``YYYY-MM``.
        etag: The manifest ETag for the file.
        table: Target bronze table for the service.
        F: ``pyspark.sql.functions`` module used for column expressions.

    Returns:
        True when the file can be skipped safely.

    Raises:
        ValueError: If the service, month or table identifier is invalid.
    """
    validated_service: str = validate_service(service)
    validated_year_month: str = validate_year_month(year_month)
    validated_table: str = validate_table_name(table)
    if ingested.get((validated_service, validated_year_month)) != etag:
        return False
    if not spark.catalog.tableExists(validated_table):
        return False
    condition: Any = F.col("year_month") == validated_year_month
    return spark.table(validated_table).where(condition).limit(1).count() > 0


def missing_target_columns(
    source_columns: Sequence[str],
    target_fields: Mapping[str, Any],
) -> list[str]:
    """Return required target columns absent from a source frame.

    Args:
        source_columns: Column names present in the enriched source frame.
        target_fields: Target-table fields keyed by column name, with Spark data
            types exposing ``typeName()``.

    Returns:
        Sorted names of non-void target columns missing from the source.
    """
    present: set[str] = set(source_columns)
    return sorted(
        field_name
        for field_name, data_type in target_fields.items()
        if data_type.typeName() != "void" and field_name not in present
    )


def _align_to_target_schema(
    spark: Any,
    enriched: Any,
    table: str,
    src_count: int,
    max_cast_null_drift: float,
    F: Any,
) -> Any:
    """Cast and align an enriched frame to the existing target table schema.

    Args:
        spark: Active Spark session.
        enriched: Source frame with technical ingestion columns.
        table: Target bronze table name.
        src_count: Source row count.
        max_cast_null_drift: Maximum allowed cast-null drift rate.
        F: ``pyspark.sql.functions`` module.

    Returns:
        The aligned DataFrame ready to write.

    Raises:
        ValueError: If a required target column is missing from the source or
            if cast-null drift exceeds ``max_cast_null_drift``.
    """
    aligned: Any = enriched
    validated_table: str = validate_table_name(table)
    if not spark.catalog.tableExists(validated_table):
        void_columns: list[str] = [
            field.name for field in enriched.schema.fields if field.dataType.typeName() == "void"
        ]
        for column_name in void_columns:
            aligned = aligned.drop(column_name)
        return aligned
    target_fields: dict[str, Any] = {
        field.name: field.dataType for field in spark.table(validated_table).schema.fields
    }
    missing: list[str] = missing_target_columns(enriched.columns, target_fields)
    if missing:
        raise ValueError(
            f"missing target columns in source for {validated_table}: {', '.join(missing)}"
        )
    cast_targets: dict[str, Any] = {}
    for field_name, data_type in target_fields.items():
        if data_type.typeName() != "void" and field_name in enriched.columns:
            cast_targets[field_name] = data_type
    cast_null_expressions: list[Any] = [
        F.sum(F.col(name).isNull().cast("long")).alias(name) for name in cast_targets
    ]
    source_null_row: dict[str, Any] = (
        enriched.agg(*cast_null_expressions).first().asDict() if cast_targets else {}
    )
    for field_name, data_type in target_fields.items():
        if data_type.typeName() == "void":
            continue
        aligned = aligned.withColumn(field_name, F.col(field_name).cast(data_type))
    if cast_targets:
        cast_null_row: dict[str, Any] = aligned.agg(*cast_null_expressions).first().asDict()
        for field_name in cast_targets:
            source_nulls: int = int(source_null_row.get(field_name) or 0)
            cast_nulls: int = int(cast_null_row.get(field_name) or 0)
            drift_rate: float = cast_null_drift_rate(source_nulls, cast_nulls, src_count)
            if drift_rate > max_cast_null_drift:
                new_nulls: int
                source_non_null: int
                new_nulls, source_non_null = cast_null_drift_counts(
                    source_nulls, cast_nulls, src_count
                )
                raise ValueError(
                    f"cast-null drift on {field_name}: {new_nulls}/{source_non_null} "
                    f"= {drift_rate:.4f} exceeds {max_cast_null_drift}"
                )
    return aligned


def run_bronze_ingest(
    spark: Any,
    *,
    manifest: Any,
    config: Mapping[str, Any],
    max_cast_null_drift: float,
    keep_landing: bool,
    landing_dir: str,
    result_dir: str,
    log_table: str,
) -> dict[str, object]:
    """Run the resumable bronze ingestion loop over the selected manifest.

    Args:
        spark: Active Spark session.
        manifest: Filtered, sorted present manifest DataFrame.
        config: Raw ingestion configuration mapping for the summary.
        max_cast_null_drift: Maximum allowed cast-null drift rate.
        keep_landing: Whether downloaded landing files are kept.
        landing_dir: Lakehouse landing directory path.
        result_dir: Directory for progress, summary and error JSON files.
        log_table: Target audit log table.

    Returns:
        The bulk summary written to ``bulk_summary.json``.

    Raises:
        RuntimeError: If any file failed; the summary and error files are kept.
        ValueError: If a manifest row, identifier, downloaded size, ETag,
            cast-null drift or row count fails.
    """
    from pyspark.sql import functions as F

    validated_log_table: str = validate_table_name(log_table)
    missing_columns: set[str] = {"service", "year_month", "url"} - set(manifest.columns)
    if missing_columns:
        raise ValueError(f"manifest is missing columns: {sorted(missing_columns)}")
    manifest_rows: list[tuple[str, str, str, int, str]] = []
    for index, (_, row) in enumerate(manifest.iterrows(), start=1):
        try:
            validated_entry: tuple[str, str, str] = validate_manifest_entry(
                service=str(row["service"]),
                year_month=str(row["year_month"]),
                url=str(row["url"]),
            )
        except ValueError as exc:
            raise ValueError(f"manifest row {index}: {exc}") from exc
        expected_size_value: int = int(row["size"]) if str(row["size"]).isdigit() else 0
        expected_etag_value: str = str(row["etag"]).strip('"')
        manifest_rows.append(
            (
                validated_entry[0],
                validated_entry[1],
                validated_entry[2],
                expected_size_value,
                expected_etag_value,
            )
        )

    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")

    ingested: dict[tuple[str, str], str] = {}
    latest_present_at: dict[tuple[str, str], str] = {}
    if spark.catalog.tableExists(validated_log_table):
        existing_log: Any = spark.table(validated_log_table)
        has_ingested_at: bool = "ingested_at" in existing_log.columns
        selected_columns: list[str] = ["service", "year_month", "etag", "status"]
        if has_ingested_at:
            selected_columns.append("ingested_at")
        for existing in existing_log.select(*selected_columns).collect():
            if existing["status"] != "present":
                continue
            key: tuple[str, str] = (str(existing["service"]), str(existing["year_month"]))
            present_at: str = str(existing["ingested_at"] or "") if has_ingested_at else ""
            if key not in latest_present_at or present_at >= latest_present_at[key]:
                latest_present_at[key] = present_at
                ingested[key] = str(existing["etag"])

    processed: int = 0
    skipped: int = 0
    failed: list[dict[str, str]] = []
    per_service: dict[str, int] = {}
    cdf_enabled: set[str] = set()

    target_tables: set[str] = {f"bronze_{row[0]}" for row in manifest_rows}
    for target_table in sorted(target_tables):
        ensure_cdf_once(spark, target_table, cdf_enabled)

    for manifest_row in manifest_rows:
        service: str = manifest_row[0]
        year_month: str = manifest_row[1]
        url: str = manifest_row[2]
        expected_size: int = manifest_row[3]
        expected_etag: str = manifest_row[4]
        table: str = f"bronze_{service}"

        _write_progress(
            result_dir,
            build_progress_payload(
                processed=processed,
                skipped=skipped,
                failed=failed,
                current=f"{service} {year_month}",
                per_service=per_service,
                updated_at=datetime.now(UTC).isoformat(),
            ),
        )

        if _already_ingested(spark, ingested, service, year_month, expected_etag, table, F):
            skipped += 1
            continue

        local_path: str = f"{landing_dir}/{service}_{year_month}.parquet"
        relative_path: str = f"Files/_landing/{service}_{year_month}.parquet"
        batch_id: str = f"{service}-{year_month}-{uuid.uuid4().hex[:8]}"
        size_bytes: int = 0
        etag: str = ""
        last_modified: str = ""
        ingested_at: str = ""
        try:
            request: Request = Request(url, headers={"User-Agent": "end-to-end-fabric-ml/0.1"})
            for attempt in range(3):
                try:
                    with urlopen(request, timeout=300) as response:
                        etag = response.headers.get("ETag", "").strip('"')
                        last_modified = response.headers.get("Last-Modified", "")
                        with open(local_path, "wb") as handle:
                            while True:
                                chunk: bytes = response.read(4 * 1024 * 1024)
                                if not chunk:
                                    break
                                handle.write(chunk)
                    break
                except Exception:
                    if attempt == 2:
                        raise
                    time.sleep(2 * (attempt + 1))

            size_bytes = os.path.getsize(local_path)
            if expected_size and size_bytes != expected_size:
                raise ValueError(f"size mismatch: {size_bytes} != {expected_size}")
            if expected_etag and etag and etag != expected_etag:
                raise ValueError(f"etag mismatch: {etag} != {expected_etag}")

            raw: Any = spark.read.parquet(relative_path)
            src_count: int = raw.count()
            ingested_at = datetime.now(UTC).isoformat()
            enriched: Any = (
                raw.withColumn("service", F.lit(service))
                .withColumn("year_month", F.lit(year_month))
                .withColumn("_source_url", F.lit(url))
                .withColumn("_etag", F.lit(etag))
                .withColumn("_ingested_at", F.lit(ingested_at))
                .withColumn("_batch_id", F.lit(batch_id))
            )
            enriched = _align_to_target_schema(
                spark, enriched, table, src_count, max_cast_null_drift, F
            )
            (
                enriched.write.mode("overwrite")
                .option("mergeSchema", "true")
                .partitionBy("year_month")
                .format("delta")
                .saveAsTable(table)
            )
            ensure_cdf_once(spark, table, cdf_enabled)

            # Bounded count is equivalent to an exact count check: if the partition
            # has more than src_count rows, limit(src_count + 1) exposes the drift.
            dest_count: int = (
                spark.table(table)
                .where(F.col("year_month") == year_month)
                .limit(src_count + 1)
                .count()
            )
            if dest_count != src_count:
                raise ValueError(f"row-count mismatch: {dest_count} != {src_count}")

            _persist_log_row(
                spark,
                validated_log_table,
                success_log_row(
                    service=service,
                    year_month=year_month,
                    url=url,
                    size_bytes=size_bytes,
                    etag=etag,
                    last_modified=last_modified,
                    row_count=src_count,
                    ingested_at=ingested_at,
                    batch_id=batch_id,
                ),
                F,
            )

            if not keep_landing:
                os.remove(local_path)

            processed += 1
            per_service[service] = per_service.get(service, 0) + 1
            print(f"OK {service} {year_month} rows={src_count} etag={etag}")
        except Exception as exc:
            failed.append({"service": service, "year_month": year_month, "error": str(exc)})
            failed_at: str = datetime.now(UTC).isoformat()
            _persist_log_row(
                spark,
                validated_log_table,
                failure_log_row(
                    service=service,
                    year_month=year_month,
                    url=url,
                    size_bytes=size_bytes,
                    etag=etag,
                    last_modified=last_modified,
                    ingested_at=failed_at,
                    batch_id=batch_id,
                    reason=str(exc),
                ),
                F,
            )
            print(f"FAIL {service} {year_month}: {exc}")

    summary: dict[str, object] = build_ingest_summary(
        manifest_rows=len(manifest),
        processed=processed,
        skipped=skipped,
        failed=failed,
        per_service=per_service,
        config=config,
        finished_at=datetime.now(UTC).isoformat(),
    )
    atomic_write_json(f"{result_dir}/bulk_summary.json", summary, indent=2)
    atomic_write_json(f"{result_dir}/errors.json", failed, indent=2)
    _write_progress(
        result_dir,
        build_progress_payload(
            processed=processed,
            skipped=skipped,
            failed=failed,
            current="done",
            per_service=per_service,
            updated_at=datetime.now(UTC).isoformat(),
        ),
    )
    print(json.dumps(summary, indent=2))
    if failed:
        raise RuntimeError(f"{len(failed)} files failed; see {result_dir}/bulk_summary.json")
    return summary
