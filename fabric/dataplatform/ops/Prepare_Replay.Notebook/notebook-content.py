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

# PARAMETERS CELL ********************

MONTH: str = "2026-08"
SERVICES: str = ""
SLICE_MINUTES: int = 15
REPLAY_ROOT: str = "Files/_replay"

# CELL ********************

# Pre-split the August monthly files into one parquet folder per 15-minute slot (D9).
import csv
import json
import os
import time
import uuid
from datetime import datetime, timezone
from typing import Any
from urllib.request import Request, urlopen

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

BASE_URL: str = "https://d37ci6vzurychx.cloudfront.net/trip-data"
LANDING_DIR: str = "/lakehouse/default/Files/_landing"

RESULT_DIR: str = "/lakehouse/default/Files/_replay_log"
DEFAULT_SERVICES: tuple[str, ...] = ("yellow", "green", "fhv", "fhvhv")
PICKUP_COLUMNS: dict[str, str] = {
    "yellow": "tpep_pickup_datetime",
    "green": "lpep_pickup_datetime",
    "fhv": "pickup_datetime",
    "fhvhv": "pickup_datetime",
}

import re

MONTH_PATTERN: re.Pattern[str] = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
PATH_COMPONENT_PATTERN: re.Pattern[str] = re.compile(r"^[A-Za-z0-9._-]+$")


def validate_month(value: str) -> str:
    """Validate the ``YYYY-MM`` replay month parameter.

    Args:
        value: Candidate month.

    Returns:
        The unchanged month.

    Raises:
        ValueError: If the month is malformed.
    """
    text: str = str(value).strip()
    if not MONTH_PATTERN.fullmatch(text):
        raise ValueError(f"invalid month: {value!r}")
    return text


def validate_relative_path(value: str) -> str:
    """Validate a relative lakehouse path with safe components.

    Args:
        value: Candidate path.

    Returns:
        The unchanged path.

    Raises:
        ValueError: If the path traverses or contains unsafe characters.
    """
    text: str = str(value).strip()
    if not text or text.startswith(("/", "\\")) or "\\" in text or ":" in text:
        raise ValueError(f"invalid relative path: {value!r}")
    for part in text.split("/"):
        if part in ("", ".", "..") or not PATH_COMPONENT_PATTERN.fullmatch(part):
            raise ValueError(f"invalid path component in {value!r}")
    return text


MONTH = validate_month(MONTH)
REPLAY_ROOT = validate_relative_path(REPLAY_ROOT)
if SLICE_MINUTES <= 0:
    raise ValueError("SLICE_MINUTES must be positive")

spark.conf.set("spark.sql.session.timeZone", "UTC")
os.makedirs(LANDING_DIR, exist_ok=True)
os.makedirs(f"/lakehouse/default/{REPLAY_ROOT}", exist_ok=True)
os.makedirs(RESULT_DIR, exist_ok=True)


def service_list(raw: str) -> list[str]:
    """Parse the service parameter, defaulting to the four channels.

    Args:
        raw: Comma-separated service names; empty for the default set.

    Returns:
        The validated service names.

    Raises:
        ValueError: If a name is unknown.
    """
    names: list[str] = [part.strip() for part in raw.split(",") if part.strip()]
    selected: list[str] = names or list(DEFAULT_SERVICES)
    unknown: list[str] = [name for name in selected if name not in PICKUP_COLUMNS]
    if unknown:
        raise ValueError(f"unknown services: {unknown}")
    return selected


def source_url(service: str, month: str) -> str:
    """Build the official monthly parquet URL for one service.

    Args:
        service: Channel name.
        month: ``YYYY-MM`` month.

    Returns:
        The CloudFront URL.
    """
    return f"{BASE_URL}/{service}_tripdata_{month}.parquet"


def manifest_expectation(service: str, month: str) -> dict[str, str]:
    """Return the manifest size/ETag expectation for a landing file.

    Args:
        service: Channel name.
        month: ``YYYY-MM`` month.

    Returns:
        Mapping with ``size`` and ``etag`` (empty when the manifest is absent).
    """
    manifest_path: str = "/lakehouse/default/Files/_config/manifest.csv"
    if not os.path.exists(manifest_path):
        return {"size": "", "etag": ""}
    with open(manifest_path, encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            if str(row.get("service")) == service and str(row.get("year_month")) == month:
                return {
                    "size": str(row.get("size", "")).strip(),
                    "etag": str(row.get("etag", "")).strip('"').strip(),
                }
    return {"size": "", "etag": ""}


def provenance_path(landing_path: str) -> str:
    """Return the sidecar provenance path for a landing parquet.

    Args:
        landing_path: Landing parquet path.

    Returns:
        The provenance JSON path.
    """
    return f"{landing_path}.provenance.json"


def download(url: str, destination: str) -> dict[str, Any]:
    """Download a monthly parquet file atomically with retries and provenance.

    Args:
        url: Source URL.
        destination: Final landing path; a temporary sibling is renamed on success.

    Returns:
        Provenance mapping with ``url``, ``size``, ``etag`` and ``last_modified``.

    Raises:
        RuntimeError: If the three attempts fail or the response is empty.
    """
    request: Request = Request(url, headers={"User-Agent": "end-to-end-fabric-ml/0.1 replay"})
    temporary: str = f"{destination}.tmp-{uuid.uuid4().hex}"
    for attempt in range(3):
        try:
            with urlopen(request, timeout=300) as response:
                expected: int = int(response.headers.get("Content-Length", "0") or 0)
                etag: str = str(response.headers.get("ETag", "")).strip('"')
                last_modified: str = str(response.headers.get("Last-Modified", ""))
                written: int = 0
                with open(temporary, "wb") as handle:
                    while True:
                        chunk: bytes = response.read(4 * 1024 * 1024)
                        if not chunk:
                            break
                        handle.write(chunk)
                        written += len(chunk)
            if expected and written != expected:
                raise ValueError(f"size mismatch: {written} != {expected}")
            if written == 0:
                raise RuntimeError(f"empty download: {url}")
            os.replace(temporary, destination)
            provenance: dict[str, Any] = {
                "url": url,
                "size": written,
                "etag": etag,
                "last_modified": last_modified,
                "downloaded_at": datetime.now(timezone.utc).isoformat(),
            }
            with open(provenance_path(destination), "w", encoding="utf-8") as handle:
                json.dump(provenance, handle, indent=2)
            return provenance
        except Exception:
            if os.path.exists(temporary):
                os.remove(temporary)
            if attempt == 2:
                raise
            time.sleep(2 * (attempt + 1))
    raise RuntimeError(f"download failed: {url}")


def previous_month(month: str) -> str:
    """Return the calendar month before ``month``.

    Args:
        month: ``YYYY-MM`` month.

    Returns:
        The previous ``YYYY-MM`` month, rolling the year when needed.
    """
    year, number = (int(part) for part in month.split("-"))
    if number == 1:
        return f"{year - 1:04d}-12"
    return f"{year:04d}-{number - 1:02d}"


def month_bounds(month: str) -> tuple[datetime, datetime]:
    """Return the half-open local timestamp range of one month.

    Args:
        month: ``YYYY-MM`` month.

    Returns:
        ``(first_day_00:00, next_month_first_day_00:00)`` with the end exclusive.
    """
    year, number = (int(part) for part in month.split("-"))
    start: datetime = datetime(year, number, 1)
    if number == 12:
        end: datetime = datetime(year + 1, 1, 1)
    else:
        end = datetime(year, number + 1, 1)
    return start, end


def load_month_file(service: str, month: str, url: str) -> DataFrame:
    """Read a monthly landing file after validating integrity, downloading when needed.

    Existing files are reused only when their size and ETag/provenance match the
    manifest expectation; corrupt, truncated or unprovenanced files are
    re-downloaded atomically and the provenance metadata is recorded.

    Args:
        service: Channel name.
        month: ``YYYY-MM`` month.
        url: Official source URL for that month.

    Returns:
        The raw monthly frame.

    Raises:
        RuntimeError: If a reused or freshly downloaded file fails validation.
    """
    local_path: str = f"{LANDING_DIR}/{service}_{month}.parquet"
    relative_path: str = f"Files/_landing/{service}_{month}.parquet"
    meta_path: str = provenance_path(local_path)
    expected: dict[str, str] = manifest_expectation(service, month)
    metadata: dict[str, Any] | None = None
    if os.path.exists(meta_path):
        with open(meta_path, encoding="utf-8") as handle:
            metadata = json.load(handle)
    reuse_ok: bool = False
    if (
        os.path.exists(local_path)
        and os.path.getsize(local_path) > 0
        and isinstance(metadata, dict)
    ):
        size: int = os.path.getsize(local_path)
        expected_size: int = (
            int(expected["size"])
            if expected["size"].isdigit()
            else int(metadata.get("size", 0))
        )
        expected_etag: str = expected["etag"] or str(metadata.get("etag", ""))
        recorded_etag: str = str(metadata.get("etag", ""))
        reuse_ok = (
            str(metadata.get("url", "")) == url
            and size == expected_size
            and written_matches(size, expected_size)
            and (not expected_etag or recorded_etag == expected_etag)
        )
    if not reuse_ok:
        provenance: dict[str, Any] = download(url, local_path)
        size = os.path.getsize(local_path)
        if expected["size"].isdigit() and size != int(expected["size"]):
            raise RuntimeError(
                f"landing size mismatch for {service} {month}: "
                f"{size} != {expected['size']}"
            )
        if expected["etag"] and str(provenance.get("etag", "")) != expected["etag"]:
            raise RuntimeError(
                f"landing etag mismatch for {service} {month}: "
                f"{provenance.get('etag')} != {expected['etag']}"
            )
    return spark.read.parquet(relative_path)


def written_matches(size: int, expected_size: int) -> bool:
    """Return whether a recorded size matches the positive expected size.

    Args:
        size: Actual file size in bytes.
        expected_size: Expected size in bytes.

    Returns:
        ``True`` when the expectation is absent or equal.
    """
    return expected_size <= 0 or size == expected_size


def select_month(
    frame: DataFrame,
    pickup: str,
    year_month: str,
    start: datetime,
    end: datetime,
    url: str,
) -> DataFrame:
    """Keep only the pickups inside a month and tag their source month.

    Args:
        frame: Raw monthly frame.
        pickup: Pickup timestamp column name.
        year_month: Source file month to tag, ``YYYY-MM``.
        start: First local instant of the replay month, inclusive.
        end: First local instant of the next month, exclusive.
        url: Source URL for that file.

    Returns:
        The filtered frame with ``year_month`` and ``_source_url`` set.
    """
    return (
        frame.where(F.col(pickup).isNotNull())
        .where((F.col(pickup) >= F.lit(start)) & (F.col(pickup) < F.lit(end)))
        .withColumn("year_month", F.lit(year_month))
        .withColumn("_source_url", F.lit(url))
    )


def slot_timestamp(column: Column, slice_minutes: int) -> Column:
    """Return the slot start of a pickup timestamp.

    Args:
        column: Naive local pickup timestamp.
        slice_minutes: Slot width in minutes.

    Returns:
        The slot start timestamp.
    """
    seconds: int = slice_minutes * 60
    epoch = F.floor(F.unix_timestamp(column) / seconds) * seconds
    return F.to_timestamp(F.from_unixtime(epoch))


def slot_label(column: Column, slice_minutes: int) -> Column:
    """Return the path-safe slot label of a pickup timestamp.

    Args:
        column: Naive local pickup timestamp.
        slice_minutes: Slot width in minutes.

    Returns:
        The label column, for example ``2026-08-01T0015``.
    """
    start: Column = slot_timestamp(column, slice_minutes)
    return F.concat(
        F.date_format(start, "yyyy-MM-dd"),
        F.lit("T"),
        F.date_format(start, "HHmm"),
    )


def prepare_service(service: str) -> dict[str, Any]:
    """Download the replay month and its predecessor and write per-slot chunks.

    Boundary strays (pickups that belong to the replay month but live in the
    previous month's file) are included and keep their source file's
    ``year_month`` so the silver write stays exactly equivalent to the bulk
    pipeline: the delete is scoped by ``year_month`` (#72).

    Args:
        service: Channel name.

    Returns:
        The per-service summary.
    """
    pickup: str = PICKUP_COLUMNS[service]
    month_start, month_end = month_bounds(MONTH)
    current_url: str = source_url(service, MONTH)
    local_path: str = f"{LANDING_DIR}/{service}_{MONTH}.parquet"
    before_mtime: int = int(os.path.getmtime(local_path)) if os.path.exists(local_path) else -1
    raw_current: DataFrame = load_month_file(service, MONTH, current_url)
    reused: bool = os.path.exists(local_path) and int(os.path.getmtime(local_path)) == before_mtime
    size_bytes: int = os.path.getsize(local_path)
    with open(provenance_path(local_path), encoding="utf-8") as handle:
        provenance: dict[str, Any] = json.load(handle)
    null_pickup: int = raw_current.where(F.col(pickup).isNull()).count()
    frames: list[DataFrame] = [
        select_month(raw_current, pickup, MONTH, month_start, month_end, current_url)
    ]
    previous: str = previous_month(MONTH)
    previous_url: str = source_url(service, previous)
    raw_previous: DataFrame = load_month_file(service, previous, previous_url)
    selected_previous: DataFrame = select_month(
        raw_previous, pickup, previous, month_start, month_end, previous_url
    )
    boundary_rows: int = selected_previous.count()
    if boundary_rows:
        frames.append(selected_previous)
    combined: DataFrame = frames[0]
    for frame in frames[1:]:
        combined = combined.unionByName(frame, allowMissingColumns=True)
    enriched: DataFrame = (
        combined.withColumn("service", F.lit(service))
        .withColumn("_etag", F.lit(str(provenance.get("etag", ""))))
        .withColumn("_ingested_at", F.lit(datetime.now(timezone.utc).isoformat()))
        .withColumn("_batch_id", F.lit(f"{service}-{MONTH}-{uuid.uuid4().hex[:8]}"))
        .withColumn("slice_label", slot_label(F.col(pickup), SLICE_MINUTES))
        .withColumn("slice_day", F.substring(F.col("slice_label"), 1, 10))
    )
    target: str = f"{REPLAY_ROOT}/{service}"
    (
        enriched.repartition(F.col("slice_day"))
        .write.mode("overwrite")
        .partitionBy("slice_day")
        .parquet(target)
    )
    rows: int = enriched.count()
    slots: int = enriched.select("slice_label").distinct().count()
    return {
        "service": service,
        "source_url": current_url,
        "size_bytes": size_bytes,
        "etag": provenance.get("etag"),
        "last_modified": provenance.get("last_modified"),
        "landing_reused": reused,
        "previous_month": previous,
        "previous_url": previous_url,
        "boundary_rows": boundary_rows,
        "rows": rows,
        "slots": slots,
        "dropped_null_pickup": null_pickup,
        "target": target,
    }


def main() -> dict[str, Any]:
    """Pre-split every selected service and write the summary.

    Returns:
        The preparation summary.
    """
    services: list[str] = service_list(SERVICES)
    results: list[dict[str, Any]] = []
    for service in services:
        print(f"Preparing {service} {MONTH}...")
        results.append(prepare_service(service))
    summary: dict[str, Any] = {
        "status": "ok",
        "month": MONTH,
        "slice_minutes": SLICE_MINUTES,
        "services": results,
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }
    with open(f"{RESULT_DIR}/prepare_summary_{MONTH}.json", "w", encoding="utf-8") as handle:
        json.dump(summary, handle, indent=2, default=str)
    return summary


try:
    result: dict[str, Any] = main()
    print(json.dumps(result, indent=2, default=str))
except Exception as exc:
    failure: dict[str, Any] = {
        "status": "failed",
        "month": MONTH,
        "error": str(exc),
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }
    with open(f"{RESULT_DIR}/prepare_summary_{MONTH}.json", "w", encoding="utf-8") as handle:
        json.dump(failure, handle, indent=2, default=str)
    print(json.dumps(failure, indent=2, default=str))
    raise


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
