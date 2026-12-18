# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "00000000-0000-0000-0000-000000000000",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# CELL ********************

# Generalised bronze ingester: manifest + config driven, resumable.
import json
import os
import re
import time
import uuid
from datetime import datetime, timezone
from urllib.request import Request, urlopen

import pandas as pd
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

MANIFEST_PATH: str = "/lakehouse/default/Files/_config/manifest.csv"
CONFIG_PATH: str = "/lakehouse/default/Files/_config/ingest.json"
WINDOW_PATH: str = "/lakehouse/default/Files/_config/window.json"
LANDING_DIR: str = "/lakehouse/default/Files/_landing"
RESULT_DIR: str = "/lakehouse/default/Files/_ingest_log"
LOG_TABLE: str = "bronze_ingest_log"

RESET_TABLE_PATTERN: re.Pattern[str] = re.compile(
    r"^(?:bronze_(?:yellow|green|fhv|fhvhv)(?:_\d{4}_\d{2})?|bronze_ingest_log)$"
)
YEAR_MONTH_PATTERN: re.Pattern[str] = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")


def validate_reset_table(value: str) -> str:
    """Validate a table name allowed in ``reset_tables``.

    Args:
        value: Candidate table name.

    Returns:
        The unchanged table name.

    Raises:
        ValueError: If the name is not an allowed reset target.
    """
    text: str = str(value).strip()
    if not RESET_TABLE_PATTERN.fullmatch(text):
        raise ValueError(f"invalid reset table: {value!r}")
    return text


def expected_months(start: str, end: str) -> list[str]:
    """Return every inclusive ``YYYY-MM`` month between the bounds.

    Args:
        start: First month.
        end: Last month.

    Returns:
        The ordered month list.

    Raises:
        ValueError: If a month is malformed or the range is reversed.
    """
    for value in (start, end):
        if not YEAR_MONTH_PATTERN.fullmatch(value):
            raise ValueError(f"invalid month: {value!r}")
    first_year, first_month = (int(part) for part in start.split("-"))
    last_year, last_month = (int(part) for part in end.split("-"))
    if (first_year, first_month) > (last_year, last_month):
        raise ValueError(f"start month {start!r} is after {end!r}")
    months: list[str] = []
    year, month = first_year, first_month
    while (year, month) <= (last_year, last_month):
        months.append(f"{year:04d}-{month:02d}")
        month += 1
        if month > 12:
            year, month = year + 1, 1
    return months


os.makedirs(LANDING_DIR, exist_ok=True)
os.makedirs(RESULT_DIR, exist_ok=True)

with open(CONFIG_PATH, encoding="utf-8") as config_handle:
    config: dict[str, object] = json.load(config_handle)

if not os.path.exists(WINDOW_PATH):
    raise FileNotFoundError(
        f"missing {WINDOW_PATH}; upload conf/window.json to lh_bronze/Files/_config"
    )
with open(WINDOW_PATH, encoding="utf-8") as window_handle:
    window: dict[str, object] = json.load(window_handle)

quality_raw: object = config.get("quality", {})
if not isinstance(quality_raw, dict):
    raise ValueError("ingest.json quality must be an object")
quality_settings: dict[str, object] = dict(quality_raw)
if "max_cast_null_drift" not in quality_settings:
    raise ValueError("ingest.json quality requires max_cast_null_drift")
max_cast_null_drift: float = float(str(quality_settings["max_cast_null_drift"]))
if not 0.0 <= max_cast_null_drift <= 1.0:
    raise ValueError("max_cast_null_drift must be between 0 and 1")

services: list[str] = [str(s).strip() for s in config.get("services", []) if str(s).strip()]
if not services:
    services = ["yellow", "green", "fhv", "fhvhv"]
known_services: set[str] = {"yellow", "green", "fhv", "fhvhv"}
unknown_services: list[str] = [name for name in services if name not in known_services]
if unknown_services:
    raise ValueError(f"unknown services: {unknown_services}")
keep_landing: bool = bool(config.get("keep_landing", False))
reset_tables: list[str] = [
    validate_reset_table(str(name)) for name in config.get("reset_tables", [])
]
for table_name in reset_tables:
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")

manifest: pd.DataFrame = pd.read_csv(MANIFEST_PATH, dtype=str).fillna("")
required_manifest_columns: set[str] = {"service", "year_month", "status"}
missing_columns: set[str] = required_manifest_columns - set(manifest.columns)
if missing_columns:
    raise ValueError(f"manifest is missing columns: {sorted(missing_columns)}")
manifest_start: str = str(window.get("start_month", "")).strip()
manifest_end: str = str(window.get("end_month", "")).strip()
if not manifest_start or not manifest_end:
    raise ValueError("window.json requires start_month and end_month")
expected_pairs: set[tuple[str, str]] = {
    (service, month)
    for service in services
    for month in expected_months(manifest_start, manifest_end)
}
manifest_pairs: dict[tuple[str, str], str] = {
    (str(row.service), str(row.year_month)): str(row.status)
    for row in manifest.itertuples(index=False)
    if str(row.service) in services
}
missing_pairs: list[tuple[str, str]] = sorted(
    pair for pair in expected_pairs if pair not in manifest_pairs
)
not_present: list[tuple[str, str, str]] = sorted(
    (service, month, status)
    for (service, month), status in manifest_pairs.items()
    if (service, month) in expected_pairs and status != "present"
)
if missing_pairs or not_present:
    raise RuntimeError(
        "manifest coverage is incomplete: "
        f"missing={missing_pairs[:10]} not_present={not_present[:10]}"
    )
manifest = manifest[manifest["status"] == "present"]
if services:
    manifest = manifest[manifest["service"].isin(services)]
manifest = manifest[
    (manifest["year_month"] >= manifest_start) & (manifest["year_month"] <= manifest_end)
]
manifest = manifest.sort_values(["service", "year_month"]).reset_index(drop=True)

spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")

ingested: dict[tuple[str, str], str] = {}
if spark.catalog.tableExists(LOG_TABLE):
    for existing in (
        spark.table(LOG_TABLE)
        .select("service", "year_month", "etag", "status")
        .collect()
    ):
        if existing["status"] == "present":
            ingested[(existing["service"], existing["year_month"])] = existing["etag"]

processed: int = 0
skipped: int = 0
failed: list[dict[str, str]] = []
log_rows: list[tuple[object, ...]] = []
per_service: dict[str, int] = {}
cdf_enabled: set[str] = set()


def ensure_cdf(table: str) -> None:
    """Enable Delta change data feed on an existing table, once per run.

    Args:
        table: Target table name.
    """
    if table in cdf_enabled or not spark.catalog.tableExists(table):
        return
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES (delta.enableChangeDataFeed = true)")
    cdf_enabled.add(table)


def write_progress(current: str) -> None:
    """Persist a small progress snapshot so the run is observable from the CLI.

    Args:
        current: Short label for the file currently being processed.
    """
    payload: dict[str, object] = {
        "processed": processed,
        "skipped": skipped,
        "failed": len(failed),
        "last_error": failed[-1] if failed else None,
        "current": current,
        "per_service": per_service,
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    with open(f"{RESULT_DIR}/progress.json", "w", encoding="utf-8") as handle:
        json.dump(payload, handle)


def write_log_rows() -> None:
    """Persist all audit rows with one batched Delta write per run.

    Previous rows for the same ``(service, year_month)`` keys are replaced, so
    a rerun stays idempotent and failed attempts remain visible with a reason.
    """
    if not log_rows:
        return
    columns: list[str] = [
        "service",
        "year_month",
        "url",
        "size_bytes",
        "etag",
        "last_modified",
        "row_count",
        "ingested_at",
        "batch_id",
        "status",
        "reason",
    ]
    schema: str = (
        "service string, year_month string, url string, size_bytes long, "
        "etag string, last_modified string, row_count long, ingested_at string, "
        "batch_id string, status string, reason string"
    )
    new_log: DataFrame = spark.createDataFrame(log_rows, schema=schema)
    if spark.catalog.tableExists(LOG_TABLE):
        existing: DataFrame = spark.table(LOG_TABLE)
        for column_name in columns:
            if column_name not in existing.columns:
                existing = existing.withColumn(column_name, F.lit(""))
        keys: DataFrame = new_log.select("service", "year_month")
        merged: DataFrame = existing.select(*columns).join(
            keys, ["service", "year_month"], "left_anti"
        ).unionByName(new_log.select(*columns))
    else:
        merged = new_log
    (
        merged.write.mode("overwrite")
        .partitionBy("service", "year_month")
        .format("delta")
        .saveAsTable(LOG_TABLE)
    )


def already_ingested(service: str, year_month: str, etag: str, table: str) -> bool:
    """Return True when the log etag matches and the target partition exists.

    Args:
        service: Service name (yellow, green, fhv, fhvhv).
        year_month: Month key, ``YYYY-MM``.
        etag: The manifest ETag for the file.
        table: Target bronze table for the service.

    Returns:
        True when the file can be skipped safely.
    """
    if ingested.get((service, year_month)) != etag:
        return False
    if not spark.catalog.tableExists(table):
        return False
    return spark.table(table).where(f"year_month = '{year_month}'").limit(1).count() > 0


# Existing tables keep CDF enabled even when all their months are skipped.
target_tables: set[str] = {f"bronze_{service}" for service in manifest["service"].unique()}
for target_table in sorted(target_tables):
    ensure_cdf(target_table)

for _, row in manifest.iterrows():
    service: str = str(row["service"])
    year_month: str = str(row["year_month"])
    url: str = str(row["url"])
    expected_size: int = int(row["size"]) if str(row["size"]).isdigit() else 0
    expected_etag: str = str(row["etag"]).strip('"')
    table: str = f"bronze_{service}"

    write_progress(f"{service} {year_month}")

    if already_ingested(service, year_month, expected_etag, table):
        skipped += 1
        continue

    local_path: str = f"{LANDING_DIR}/{service}_{year_month}.parquet"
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

        size_bytes: int = os.path.getsize(local_path)
        if expected_size and size_bytes != expected_size:
            raise ValueError(f"size mismatch: {size_bytes} != {expected_size}")
        if expected_etag and etag and etag != expected_etag:
            raise ValueError(f"etag mismatch: {etag} != {expected_etag}")

        raw: DataFrame = spark.read.parquet(relative_path)
        src_count: int = raw.count()
        ingested_at: str = datetime.now(timezone.utc).isoformat()
        enriched: DataFrame = (
            raw.withColumn("service", F.lit(service))
            .withColumn("year_month", F.lit(year_month))
            .withColumn("_source_url", F.lit(url))
            .withColumn("_etag", F.lit(etag))
            .withColumn("_ingested_at", F.lit(ingested_at))
            .withColumn("_batch_id", F.lit(batch_id))
        )
        table_exists: bool = spark.catalog.tableExists(table)
        if table_exists:
            target_fields: dict[str, object] = {
                field.name: field.dataType for field in spark.table(table).schema.fields
            }
            cast_targets: dict[str, object] = {}
            for field_name, data_type in target_fields.items():
                if data_type.typeName() != "void" and field_name in enriched.columns:
                    cast_targets[field_name] = data_type
            cast_null_expressions: list[Column] = [
                F.sum(F.col(name).isNull().cast("long")).alias(name) for name in cast_targets
            ]
            source_null_row: dict[str, object] = (
                enriched.agg(*cast_null_expressions).first().asDict() if cast_targets else {}
            )
            for field_name, data_type in target_fields.items():
                if data_type.typeName() == "void":
                    continue
                if field_name in enriched.columns:
                    enriched = enriched.withColumn(field_name, F.col(field_name).cast(data_type))
                else:
                    enriched = enriched.withColumn(field_name, F.lit(None).cast(data_type))
            if cast_targets:
                cast_null_row: dict[str, object] = (
                    enriched.agg(*cast_null_expressions).first().asDict()
                )
                for field_name in cast_targets:
                    source_nulls: int = int(source_null_row.get(field_name) or 0)
                    cast_nulls: int = int(cast_null_row.get(field_name) or 0)
                    bounded_source: int = min(source_nulls, src_count)
                    source_non_null: int = src_count - bounded_source
                    new_nulls: int = max(0, cast_nulls - bounded_source)
                    drift_rate: float = (
                        0.0
                        if source_non_null <= 0
                        else min(1.0, new_nulls / source_non_null)
                    )
                    if drift_rate > max_cast_null_drift:
                        raise ValueError(
                            f"cast-null drift on {field_name}: {new_nulls}/{source_non_null} "
                            f"= {drift_rate:.4f} exceeds {max_cast_null_drift}"
                        )
        else:
            void_columns: list[str] = [
                field.name
                for field in enriched.schema.fields
                if field.dataType.typeName() == "void"
            ]
            for column_name in void_columns:
                enriched = enriched.drop(column_name)
        (
            enriched.write.mode("overwrite")
            .option("mergeSchema", "true")
            .partitionBy("year_month")
            .format("delta")
            .saveAsTable(table)
        )
        ensure_cdf(table)

        # Bounded count is equivalent to an exact count check: if the partition
        # has more than src_count rows, limit(src_count + 1) exposes the drift.
        dest_count: int = (
            spark.table(table).where(f"year_month = '{year_month}'").limit(src_count + 1).count()
        )
        if dest_count != src_count:
            raise ValueError(f"row-count mismatch: {dest_count} != {src_count}")

        log_rows.append(
            (
                service,
                year_month,
                url,
                size_bytes,
                etag,
                last_modified,
                src_count,
                ingested_at,
                batch_id,
                "present",
                "",
            )
        )

        if not keep_landing:
            os.remove(local_path)

        processed += 1
        per_service[service] = per_service.get(service, 0) + 1
        print(f"OK {service} {year_month} rows={src_count} etag={etag}")
    except Exception as exc:
        failed.append({"service": service, "year_month": year_month, "error": str(exc)})
        failed_at: str = datetime.now(timezone.utc).isoformat()
        log_rows.append(
            (
                service,
                year_month,
                url,
                size_bytes,
                etag,
                last_modified,
                0,
                failed_at,
                batch_id,
                "failed",
                str(exc),
            )
        )
        print(f"FAIL {service} {year_month}: {exc}")

write_log_rows()
summary: dict[str, object] = {
    "manifest_rows": len(manifest),
    "processed": processed,
    "skipped": skipped,
    "failed": failed,
    "per_service": per_service,
    "config": config,
    "finished_at": datetime.now(timezone.utc).isoformat(),
}
with open(f"{RESULT_DIR}/bulk_summary.json", "w", encoding="utf-8") as handle:
    json.dump(summary, handle, indent=2)
with open(f"{RESULT_DIR}/errors.json", "w", encoding="utf-8") as handle:
    json.dump(failed, handle, indent=2)
write_progress("done")
print(json.dumps(summary, indent=2))

if failed:
    raise RuntimeError(f"{len(failed)} files failed; see {RESULT_DIR}/bulk_summary.json")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
