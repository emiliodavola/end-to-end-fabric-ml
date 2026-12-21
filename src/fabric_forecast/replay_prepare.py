"""Pre-split preparation for the 15-minute August replay (D9).

The preparation downloads the official monthly parquet files, verifies their
integrity against the manifest and provenance sidecars, includes boundary strays
from the previous month with that source file's own provenance (``year_month``,
``_source_url``, ``_etag`` and ``_ingested_at``) and writes day-batched per-slot
chunks into the replay root. The next month's file is intentionally not read:
TLC publishes it only after the replay month has ended, so requiring it would
block preparation on a file that does not exist yet. The Spark adapters import
PySpark lazily so the pure helpers stay usable in an interpreter without
PySpark.
"""

from __future__ import annotations

import csv
import os
import time
import uuid
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from urllib.request import Request, urlopen

from fabric_forecast.atomic_io import atomic_write_json, load_json_object
from fabric_forecast.replay import service_list
from fabric_forecast.replay_split import (
    DEFAULT_SLICE_MINUTES,
    PICKUP_COLUMNS,
    month_bounds,
)
from fabric_forecast.timegrid import parse_month, previous_month
from fabric_forecast.validation import VALID_SERVICES

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame

BASE_URL: str = "https://d37ci6vzurychx.cloudfront.net/trip-data"
LANDING_DIR: str = "/lakehouse/default/Files/_landing"
LANDING_RELATIVE_DIR: str = "Files/_landing"
RESULT_DIR: str = "/lakehouse/default/Files/_replay_log"
MANIFEST_PATH: str = "/lakehouse/default/Files/_config/manifest.csv"
DEFAULT_SERVICES: tuple[str, ...] = VALID_SERVICES

__all__: list[str] = [
    "BASE_URL",
    "DEFAULT_SERVICES",
    "LANDING_DIR",
    "MANIFEST_PATH",
    "PICKUP_COLUMNS",
    "RESULT_DIR",
    "download",
    "load_month_file",
    "manifest_expectation",
    "prepare_service",
    "provenance_path",
    "run_prepare",
    "select_month",
    "slot_label",
    "slot_timestamp",
    "source_url",
    "validate_month",
    "write_prepare_summary",
    "written_matches",
]


def validate_month(value: str) -> str:
    """Validate the ``YYYY-MM`` replay month parameter.

    Args:
        value: Candidate month.

    Returns:
        The unchanged month, trimmed.

    Raises:
        ValueError: If the month is malformed.
    """
    text: str = str(value).strip()
    try:
        parse_month(text)
    except ValueError as error:
        raise ValueError(f"invalid month: {value!r}") from error
    return text


def source_url(service: str, month: str, *, base_url: str = BASE_URL) -> str:
    """Build the official monthly parquet URL for one service.

    Args:
        service: Channel name.
        month: ``YYYY-MM`` month.
        base_url: Official CloudFront trip-data base URL.

    Returns:
        The CloudFront URL.
    """
    return f"{base_url}/{service}_tripdata_{month}.parquet"


def manifest_expectation(
    service: str,
    month: str,
    *,
    manifest_path: str = MANIFEST_PATH,
) -> dict[str, str]:
    """Return the manifest size/ETag expectation for a landing file.

    Args:
        service: Channel name.
        month: ``YYYY-MM`` month.
        manifest_path: Local manifest CSV path.

    Returns:
        Mapping with ``size`` and ``etag`` (empty when the manifest is absent).
    """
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


def written_matches(size: int, expected_size: int) -> bool:
    """Return whether a recorded size matches the positive expected size.

    Args:
        size: Actual file size in bytes.
        expected_size: Expected size in bytes.

    Returns:
        ``True`` when the expectation is absent or equal.
    """
    return expected_size <= 0 or size == expected_size


def write_prepare_summary(summary: dict[str, Any], result_dir: str, month: str) -> None:
    """Write the preparation summary JSON for one month.

    Args:
        summary: Summary payload.
        result_dir: Result directory under the lakehouse Files area.
        month: ``YYYY-MM`` replay month.
    """
    atomic_write_json(f"{result_dir}/prepare_summary_{month}.json", summary, indent=2)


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
                "downloaded_at": datetime.now(UTC).isoformat(),
            }
            atomic_write_json(provenance_path(destination), provenance, indent=2)
            return provenance
        except Exception:
            if os.path.exists(temporary):
                os.remove(temporary)
            if attempt == 2:
                raise
            time.sleep(2 * (attempt + 1))
    raise RuntimeError(f"download failed: {url}")


def load_month_file(
    spark: Any,
    service: str,
    month: str,
    url: str,
    *,
    landing_dir: str = LANDING_DIR,
) -> DataFrame:
    """Read a monthly landing file after validating integrity, downloading when needed.

    Existing files are reused only when their size and ETag/provenance match the
    manifest expectation; corrupt, truncated or unprovenanced files are
    re-downloaded atomically and the provenance metadata is recorded.

    Args:
        spark: Active Spark session.
        service: Channel name.
        month: ``YYYY-MM`` month.
        url: Official source URL for that month.
        landing_dir: Mounted landing directory.

    Returns:
        The raw monthly frame.

    Raises:
        RuntimeError: If a reused or freshly downloaded file fails validation.
        JsonArtifactError: If an existing provenance sidecar is corrupt or not
            a JSON object.
    """
    local_path: str = f"{landing_dir}/{service}_{month}.parquet"
    relative_dir: str = landing_dir.removeprefix("/lakehouse/default/")
    relative_path: str = f"{relative_dir}/{service}_{month}.parquet"
    meta_path: str = provenance_path(local_path)
    expected: dict[str, str] = manifest_expectation(service, month)
    metadata: dict[str, Any] | None = None
    if os.path.exists(meta_path):
        metadata = load_json_object(meta_path, source=meta_path)
    reuse_ok: bool = False
    if (
        os.path.exists(local_path)
        and os.path.getsize(local_path) > 0
        and isinstance(metadata, dict)
    ):
        size: int = os.path.getsize(local_path)
        expected_size: int = (
            int(expected["size"]) if expected["size"].isdigit() else int(metadata.get("size", 0))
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
                f"landing size mismatch for {service} {month}: {size} != {expected['size']}"
            )
        if expected["etag"] and str(provenance.get("etag", "")) != expected["etag"]:
            raise RuntimeError(
                f"landing etag mismatch for {service} {month}: "
                f"{provenance.get('etag')} != {expected['etag']}"
            )
    return spark.read.parquet(relative_path)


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
    from pyspark.sql import functions as F

    return (
        frame.where(F.col(pickup).isNotNull())
        .where((F.col(pickup) >= F.lit(start)) & (F.col(pickup) < F.lit(end)))
        .withColumn("year_month", F.lit(year_month))
        .withColumn("_source_url", F.lit(url))
    )


def _source_provenance(frame: DataFrame, provenance: dict[str, Any]) -> DataFrame:
    """Attach the source file's provenance to a selected frame.

    Args:
        frame: Frame already filtered to the replay window and tagged with its
            source ``year_month`` and ``_source_url``.
        provenance: Provenance sidecar mapping of the source landing file, with
            the ``etag`` and ``downloaded_at`` recorded when it was downloaded.

    Returns:
        The frame with ``_etag`` and ``_ingested_at`` taken from its own source
        file so previous-month strays keep distinct provenance.
    """
    from pyspark.sql import functions as F

    ingested_at: str = str(provenance.get("downloaded_at") or datetime.now(UTC).isoformat())
    return frame.withColumn("_etag", F.lit(str(provenance.get("etag", "")))).withColumn(
        "_ingested_at", F.lit(ingested_at)
    )


def slot_timestamp(column: Column, slice_minutes: int) -> Column:
    """Return the slot start of a pickup timestamp.

    Args:
        column: Naive local pickup timestamp.
        slice_minutes: Slot width in minutes.

    Returns:
        The slot start timestamp.
    """
    from pyspark.sql import functions as F

    seconds: int = slice_minutes * 60
    epoch: Column = F.floor(F.unix_timestamp(column) / seconds) * seconds
    return F.to_timestamp(F.from_unixtime(epoch))


def slot_label(column: Column, slice_minutes: int) -> Column:
    """Return the path-safe slot label of a pickup timestamp.

    Args:
        column: Naive local pickup timestamp.
        slice_minutes: Slot width in minutes.

    Returns:
        The label column, for example ``2026-08-01T0015``.
    """
    from pyspark.sql import functions as F

    start: Column = slot_timestamp(column, slice_minutes)
    return F.concat(
        F.date_format(start, "yyyy-MM-dd"),
        F.lit("T"),
        F.date_format(start, "HHmm"),
    )


def prepare_service(
    spark: Any,
    service: str,
    *,
    month: str,
    replay_root: str,
    slice_minutes: int = DEFAULT_SLICE_MINUTES,
    landing_dir: str = LANDING_DIR,
    base_url: str = BASE_URL,
) -> dict[str, Any]:
    """Download the replay month and its predecessor and write per-slot chunks.

    Boundary strays (pickups that belong to the replay month but live in the
    previous month's file) are included and keep their source file's
    ``year_month`` and provenance (``_source_url``, ``_etag`` and
    ``_ingested_at``) so the silver write stays exactly equivalent to the bulk
    pipeline: the delete is scoped by ``year_month`` (#72).

    The next month's file is intentionally not read: TLC publishes it only
    after the replay month has ended, so requiring it would block preparation
    on a file that does not exist yet (#228).

    Args:
        spark: Active Spark session.
        service: Channel name.
        month: ``YYYY-MM`` replay month.
        replay_root: Lakehouse-relative replay root.
        slice_minutes: Slot width in minutes.
        landing_dir: Mounted landing directory.
        base_url: Official CloudFront trip-data base URL.

    Returns:
        The per-service summary.

    Raises:
        JsonArtifactError: If a landing provenance sidecar is corrupt or not a
            JSON object.
    """
    from pyspark.sql import functions as F

    pickup: str = PICKUP_COLUMNS[service]
    month_start: datetime
    month_end: datetime
    month_start, month_end = month_bounds(month)
    current_url: str = source_url(service, month, base_url=base_url)
    local_path: str = f"{landing_dir}/{service}_{month}.parquet"
    before_mtime: int = int(os.path.getmtime(local_path)) if os.path.exists(local_path) else -1
    raw_current: DataFrame = load_month_file(
        spark, service, month, current_url, landing_dir=landing_dir
    )
    reused: bool = os.path.exists(local_path) and int(os.path.getmtime(local_path)) == before_mtime
    size_bytes: int = os.path.getsize(local_path)
    current_provenance: dict[str, Any] = load_json_object(
        provenance_path(local_path), source=provenance_path(local_path)
    )
    null_pickup: int = raw_current.where(F.col(pickup).isNull()).count()
    selected_current: DataFrame = _source_provenance(
        select_month(raw_current, pickup, month, month_start, month_end, current_url),
        current_provenance,
    )
    frames: list[DataFrame] = [selected_current]
    previous: str = previous_month(month)
    previous_url: str = source_url(service, previous, base_url=base_url)
    previous_path: str = f"{landing_dir}/{service}_{previous}.parquet"
    raw_previous: DataFrame = load_month_file(
        spark, service, previous, previous_url, landing_dir=landing_dir
    )
    previous_provenance: dict[str, Any] = load_json_object(
        provenance_path(previous_path), source=provenance_path(previous_path)
    )
    selected_previous: DataFrame = select_month(
        raw_previous, pickup, previous, month_start, month_end, previous_url
    )
    selected_previous = _source_provenance(selected_previous, previous_provenance)
    boundary_rows: int = selected_previous.count()
    if boundary_rows:
        frames.append(selected_previous)
    combined: DataFrame = frames[0]
    for frame in frames[1:]:
        combined = combined.unionByName(frame, allowMissingColumns=True)
    enriched: DataFrame = (
        combined.withColumn("service", F.lit(service))
        .withColumn("_batch_id", F.lit(f"{service}-{month}-{uuid.uuid4().hex[:8]}"))
        .withColumn("slice_label", slot_label(F.col(pickup), slice_minutes))
        .withColumn("slice_day", F.substring(F.col("slice_label"), 1, 10))
    )
    target: str = f"{replay_root}/{service}"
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
        "etag": current_provenance.get("etag"),
        "last_modified": current_provenance.get("last_modified"),
        "landing_reused": reused,
        "previous_month": previous,
        "previous_url": previous_url,
        "boundary_rows": boundary_rows,
        "rows": rows,
        "slots": slots,
        "dropped_null_pickup": null_pickup,
        "target": target,
    }


def run_prepare(
    spark: Any,
    *,
    month: str,
    services_raw: str,
    slice_minutes: int,
    replay_root: str,
    result_dir: str = RESULT_DIR,
    landing_dir: str = LANDING_DIR,
    base_url: str = BASE_URL,
) -> dict[str, Any]:
    """Pre-split every selected service and write the summary.

    Args:
        spark: Active Spark session.
        month: ``YYYY-MM`` replay month.
        services_raw: Comma-separated service names; empty for all four channels.
        slice_minutes: Slot width in minutes.
        replay_root: Lakehouse-relative replay root.
        result_dir: Result directory under the lakehouse Files area.
        landing_dir: Mounted landing directory.
        base_url: Official CloudFront trip-data base URL.

    Returns:
        The preparation summary.
    """
    services: list[str] = service_list(services_raw)
    results: list[dict[str, Any]] = []
    for service in services:
        print(f"Preparing {service} {month}...")
        results.append(
            prepare_service(
                spark,
                service,
                month=month,
                replay_root=replay_root,
                slice_minutes=slice_minutes,
                landing_dir=landing_dir,
                base_url=base_url,
            )
        )
    summary: dict[str, Any] = {
        "status": "ok",
        "month": month,
        "slice_minutes": slice_minutes,
        "services": results,
        "finished_at": datetime.now(UTC).isoformat(),
    }
    write_prepare_summary(summary, result_dir, month)
    return summary
