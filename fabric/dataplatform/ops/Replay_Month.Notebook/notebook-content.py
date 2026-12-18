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

SERVICE: str = ""
SLICE_LABEL: str = ""
SLICE_MINUTES: int = 15
REPLAY_START: str = "2026-08-01T0000"
REPLAY_END: str = "2026-09-01T0245"
SERVICES: str = ""
MODE: str = "accelerated"
MAX_SLICES: int = 500
RETRY_CAP: int = 3
LEASE_MINUTES: int = 15
STOP_ON_ERROR: bool = True
RUN_ID: str = ""
REPLAY_ROOT: str = "Files/_replay"
TABLE_SUFFIX: str = ""

# CELL ********************

# Replay cycle: ledger/lease, chunk -> silver -> watermark-driven gold hours.
import calendar
import json
import os
import re
import uuid
from contextlib import suppress
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from enum import StrEnum
from typing import Any
from zoneinfo import ZoneInfo

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

DEFAULT_SERVICES: tuple[str, ...] = ("yellow", "green", "fhv", "fhvhv")
TIMEZONE: str = "America/New_York"
LABEL_FORMAT: str = "%Y-%m-%dT%H%M"
YEAR_MONTH_PATTERN: re.Pattern[str] = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
TABLE_SUFFIX_PATTERN: re.Pattern[str] = re.compile(r"^(?:_[A-Za-z0-9_]+)?$")
SLICE_LABEL_PATTERN: re.Pattern[str] = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{4}$")
PATH_COMPONENT_PATTERN: re.Pattern[str] = re.compile(r"^[A-Za-z0-9._-]+$")


def validate_table_suffix(value: str) -> str:
    """Validate the optional replay table suffix.

    Args:
        value: Candidate suffix.

    Returns:
        The unchanged suffix.

    Raises:
        ValueError: If the suffix contains unsafe characters.
    """
    text: str = str(value).strip()
    if not TABLE_SUFFIX_PATTERN.fullmatch(text):
        raise ValueError(f"invalid table suffix: {value!r}")
    return text


def validate_service(value: str) -> str:
    """Validate a channel name against the allowlist.

    Args:
        value: Candidate service name.

    Returns:
        The lower-case service name.

    Raises:
        ValueError: If the service is unknown.
    """
    text: str = str(value).strip().lower()
    if text not in DEFAULT_SERVICES:
        raise ValueError(f"invalid service: {value!r}")
    return text


def validate_slice_label(value: str) -> str:
    """Validate a slot label (``YYYY-MM-DDTHHMM``).

    Args:
        value: Candidate label.

    Returns:
        The unchanged label.

    Raises:
        ValueError: If the label is malformed.
    """
    text: str = str(value).strip()
    if not SLICE_LABEL_PATTERN.fullmatch(text):
        raise ValueError(f"invalid slice label: {value!r}")
    return text


def validate_relative_path(value: str) -> str:
    """Validate a relative lakehouse path with safe components.

    Args:
        value: Candidate path such as ``Files/_replay``.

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


def assert_dst_free_window(start: datetime, end: datetime) -> None:
    """Fail fast when a replay window crosses a US DST transition.

    Args:
        start: Replay window start (timezone-aware).
        end: Replay window end (timezone-aware).

    Raises:
        ValueError: If the local UTC offset changes inside the window.
    """
    zone: ZoneInfo = ZoneInfo(TIMEZONE)
    start_utc: datetime = as_utc(start)
    end_utc: datetime = as_utc(end)
    probe: datetime = start_utc
    previous_offset: timedelta | None = probe.astimezone(zone).utcoffset()
    while probe < end_utc:
        probe = probe + timedelta(hours=1)
        offset: timedelta | None = probe.astimezone(zone).utcoffset()
        if offset != previous_offset:
            raise ValueError(
                "replay window crosses a DST transition; split the window into DST-free ranges"
            )
        previous_offset = offset


TABLE_SUFFIX: str = validate_table_suffix(TABLE_SUFFIX)
REPLAY_ROOT: str = validate_relative_path(REPLAY_ROOT)
SILVER_TABLE: str = f"ws_dataplatform_dev.lh_silver.dbo.silver_trips{TABLE_SUFFIX}"
GOLD_TABLE: str = f"ws_dataplatform_dev.lh_gold.dbo.gold_demand_hourly{TABLE_SUFFIX}"
DAILY_TABLE: str = f"ws_dataplatform_dev.lh_gold.dbo.gold_demand_daily{TABLE_SUFFIX}"
LEDGER_TABLE: str = f"ws_dataplatform_dev.lh_gold.dbo.gold_replay_ledger{TABLE_SUFFIX}"
WATERMARK_TABLE: str = f"ws_dataplatform_dev.lh_gold.dbo.gold_replay_watermark{TABLE_SUFFIX}"
CLOCK_TABLE: str = f"ws_dataplatform_dev.lh_gold.dbo.gold_replay_clock{TABLE_SUFFIX}"
RESULT_DIR: str = "/lakehouse/default/Files/_replay_log"
D_MAX_HOURS: int = 2
D_MAX_SECONDS: int = 2 * 60 * 60
CLOCK_EVERY_ROWS: int = 8
PROGRESS_EVERY_ROWS: int = 25
LEDGER_SCHEMA: StructType = StructType(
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
WATERMARK_SCHEMA: StructType = StructType(
    [
        StructField("service", StringType()),
        StructField("last_hour", TimestampType()),
        StructField("updated_at", TimestampType()),
        StructField("run_id", StringType()),
    ]
)
CLOCK_SCHEMA: StructType = StructType(
    [
        StructField("mode", StringType()),
        StructField("simulated_now", TimestampType()),
        StructField("updated_at", TimestampType()),
        StructField("run_id", StringType()),
    ]
)
GOLD_COLUMNS: list[str] = [
    "service",
    "pickup_hour",
    "trips",
    "year_month",
    "hour_of_day",
    "weekday_iso",
    "iso_year",
    "iso_week",
    "is_dst_fold",
]
CANONICAL_COLUMNS: list[str] = [
    "service",
    "year_month",
    "pickup_ts",
    "dropoff_ts",
    "request_ts",
    "on_scene_ts",
    "pu_zone",
    "do_zone",
    "trip_miles",
    "duration_seconds",
    "fare_amount",
    "tip_amount",
    "total_amount",
    "payment_type",
    "airport_fee",
    "cbd_fee",
    "vendor_id",
    "ratecode_id",
    "trip_type",
    "hvfhs_license_num",
    "sr_flag",
    "valid_for_count",
    "rejection_reasons",
    "_source_url",
    "_etag",
    "_ingested_at",
    "_batch_id",
]

spark.conf.set("spark.sql.session.timeZone", "UTC")
os.makedirs(RESULT_DIR, exist_ok=True)


class ReplayStatus(StrEnum):
    """Lifecycle states of one ``(slice_id, service)`` ledger row."""

    PENDING = "pending"
    RUNNING = "running"
    DONE = "done"
    FAILED = "failed"
    MISSING = "missing"
    QUARANTINED = "quarantined"


@dataclass(frozen=True)
class ReplayPlan:
    """The simulated replay window.

    Attributes:
        replay_start: First simulated slot start.
        replay_end: Last simulated slot start, inclusive.
        services: Channel names in scope.
        slice_minutes: Slot width in minutes.
    """

    replay_start: datetime
    replay_end: datetime
    services: tuple[str, ...]
    slice_minutes: int = 15

    def __post_init__(self) -> None:
        """Validate the window and the slot width."""
        if self.replay_start.tzinfo is None or self.replay_end.tzinfo is None:
            raise ValueError("replay_start and replay_end must be timezone-aware")
        if self.replay_end < self.replay_start:
            raise ValueError("replay_end must not be before replay_start")
        if not self.services:
            raise ValueError("services must not be empty")
        if self.slice_minutes <= 0:
            raise ValueError("slice_minutes must be positive")
        span: int = int((self.replay_end - self.replay_start).total_seconds() // 60)
        if span % self.slice_minutes:
            raise ValueError("the replay window must be a multiple of slice_minutes")

    def slot_count(self) -> int:
        """Return the inclusive number of slots.

        Returns:
            The slot count.
        """
        span: int = int((self.replay_end - self.replay_start).total_seconds() // 60)
        return span // self.slice_minutes + 1

    def slot_at(self, index: int) -> datetime:
        """Return the simulated slot start at ``index``.

        Args:
            index: Zero-based slot index.

        Returns:
            The slot start.

        Raises:
            ValueError: If the index is outside the window.
        """
        if index < 0 or index >= self.slot_count():
            raise ValueError("slot index outside the replay window")
        return self.replay_start + timedelta(minutes=index * self.slice_minutes)

    def ledger_keys(self) -> list[tuple[datetime, str]]:
        """Return the ``(slice_id, service)`` keys in processing order.

        Returns:
            Every service of a slot, then the next slot.
        """
        return [
            (self.slot_at(index), service)
            for index in range(self.slot_count())
            for service in self.services
        ]


@dataclass(frozen=True)
class LedgerRow:
    """One ``gold_replay_ledger`` row.

    Attributes:
        slice_id: Simulated slot start.
        service: Channel name.
        slice_start: Simulated slot start (the D20 duplicate column).
        status: Lifecycle state.
        attempts: Started attempts so far.
        started_at: Last start timestamp.
        ended_at: Last end timestamp.
        run_id: Last run identifier.
    """

    slice_id: datetime
    service: str
    slice_start: datetime
    status: ReplayStatus = ReplayStatus.PENDING
    attempts: int = 0
    started_at: datetime | None = None
    ended_at: datetime | None = None
    run_id: str | None = None

    def __post_init__(self) -> None:
        """Validate that the duplicated slot columns agree."""
        if self.slice_id != self.slice_start:
            raise ValueError("slice_id and slice_start must be the same simulated slot")

    @property
    def key(self) -> tuple[datetime, str]:
        """Return the ledger key ``(slice_id, service)``.

        Returns:
            The composite key.
        """
        return (self.slice_id, self.service)


def initial_ledger(plan: ReplayPlan) -> list[LedgerRow]:
    """Build the pending rows for a plan.

    Args:
        plan: Replay window.

    Returns:
        One pending row per key, in processing order.
    """
    return [
        LedgerRow(slice_id=slot, service=service, slice_start=slot)
        for slot in (plan.slot_at(index) for index in range(plan.slot_count()))
        for service in plan.services
    ]


def merge_ledger(plan: ReplayPlan, existing: list[LedgerRow]) -> list[LedgerRow]:
    """Overlay persisted rows on the plan keys.

    Args:
        plan: Replay window.
        existing: Persisted rows in any order; unknown keys are ignored.

    Returns:
        One row per plan key.
    """
    by_key: dict[tuple[datetime, str], LedgerRow] = {row.key: row for row in existing}
    return [
        by_key.get(
            (slot, service),
            LedgerRow(slice_id=slot, service=service, slice_start=slot),
        )
        for slot, service in plan.ledger_keys()
    ]


def next_actionable(
    rows: list[LedgerRow],
    *,
    now: datetime,
    lease_minutes: int,
    retry_cap: int,
) -> LedgerRow | None:
    """Return the next row to process, in ledger order.

    Args:
        rows: Ledger rows in processing order.
        now: Current timestamp, used only for lease expiry.
        lease_minutes: Lease lifetime in minutes.
        retry_cap: Attempts after which a failed row is quarantined.

    Returns:
        The row to process, or ``None`` when complete or blocked by a live lease.
    """
    for row in rows:
        if row.status in (ReplayStatus.DONE, ReplayStatus.QUARANTINED):
            continue
        if row.status is ReplayStatus.FAILED and row.attempts >= retry_cap:
            continue
        if row.status is ReplayStatus.RUNNING:
            if row.started_at is None or now >= row.started_at + timedelta(
                minutes=lease_minutes
            ):
                return row
            return None
        return row
    return None


def mark_running(row: LedgerRow, *, run_id: str, now: datetime) -> LedgerRow:
    """Return a copy moved to running, counting the attempt.

    Args:
        row: Current ledger row.
        run_id: Unique run identifier.
        now: Start timestamp.

    Returns:
        The updated row.
    """
    return replace(
        row,
        status=ReplayStatus.RUNNING,
        attempts=row.attempts + 1,
        started_at=now,
        ended_at=None,
        run_id=run_id,
    )


def mark_done(row: LedgerRow, *, now: datetime) -> LedgerRow:
    """Return a copy marked done.

    Args:
        row: Current ledger row.
        now: End timestamp.

    Returns:
        The updated row.
    """
    return replace(row, status=ReplayStatus.DONE, ended_at=now)


def mark_failed(row: LedgerRow, *, now: datetime) -> LedgerRow:
    """Return a copy marked failed.

    Args:
        row: Current ledger row.
        now: End timestamp.

    Returns:
        The updated row.
    """
    return replace(row, status=ReplayStatus.FAILED, ended_at=now)


def mark_missing(row: LedgerRow) -> LedgerRow:
    """Return a copy marked missing.

    Args:
        row: Current ledger row.

    Returns:
        The updated row.
    """
    return replace(row, status=ReplayStatus.MISSING)


def quarantine(row: LedgerRow) -> LedgerRow:
    """Return a copy quarantined after the retry cap.

    Args:
        row: Current ledger row.

    Returns:
        The updated row.
    """
    return replace(row, status=ReplayStatus.QUARANTINED)


def apply_row(rows: list[LedgerRow], updated: LedgerRow) -> list[LedgerRow]:
    """Return the ledger with the row of the same key replaced.

    Args:
        rows: Ledger rows.
        updated: Replacement row.

    Returns:
        The ledger with the replacement in place.
    """
    return [updated if row.key == updated.key else row for row in rows]


def summarize(rows: list[LedgerRow]) -> dict[str, int]:
    """Count rows per status value.

    Args:
        rows: Ledger rows.

    Returns:
        The status counts, including zeros.
    """
    counts: dict[str, int] = {status.value: 0 for status in ReplayStatus}
    for row in rows:
        counts[row.status.value] += 1
    return counts


def window_complete(rows: list[LedgerRow]) -> bool:
    """Return whether the window has no actionable work left.

    Args:
        rows: Ledger rows.

    Returns:
        ``True`` when every row is done or quarantined.
    """
    return all(row.status is ReplayStatus.DONE for row in rows)


def as_utc(value: datetime) -> datetime:
    """Normalize a timestamp to UTC.

    Args:
        value: Naive or aware timestamp.

    Returns:
        The UTC-aware timestamp.
    """
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def local_label(value: datetime) -> str:
    """Return the local slot label of a simulated slot.

    Args:
        value: Slot start.

    Returns:
        The path-safe label.
    """
    return as_utc(value).astimezone(ZoneInfo(TIMEZONE)).strftime(LABEL_FORMAT)


def service_list(raw: str) -> list[str]:
    """Parse the services parameter.

    Args:
        raw: Comma-separated names; empty for the four channels.

    Returns:
        The validated service names.

    Raises:
        ValueError: If a name is unknown.
    """
    names: list[str] = [part.strip() for part in raw.split(",") if part.strip()]
    selected: list[str] = names or list(DEFAULT_SERVICES)
    unknown: list[str] = [name for name in selected if name not in DEFAULT_SERVICES]
    if unknown:
        raise ValueError(f"unknown services: {unknown}")
    return selected


def build_plan() -> ReplayPlan:
    """Build the replay plan from the notebook parameters.

    Returns:
        The replay window.

    Raises:
        ValueError: If the window crosses a DST transition or parameters are unsafe.
    """
    start: datetime = slot_aware(REPLAY_START)
    end: datetime = slot_aware(REPLAY_END)
    assert_dst_free_window(start, end)
    return ReplayPlan(
        replay_start=start,
        replay_end=end,
        services=tuple(service_list(SERVICES)),
        slice_minutes=SLICE_MINUTES,
    )


def slot_from_label(label: str) -> datetime:
    """Parse a slot label to a naive local datetime.

    Args:
        label: Slot label in ``LABEL_FORMAT``.

    Returns:
        The naive local slot start.

    Raises:
        ValueError: If the label is malformed.
    """
    try:
        return datetime.strptime(validate_slice_label(label), LABEL_FORMAT)
    except ValueError as error:
        raise ValueError(f"invalid slot label {label!r}") from error


def slot_aware(label: str) -> datetime:
    """Attach the New York timezone to a local slot label.

    Args:
        label: Slot label.

    Returns:
        The timezone-aware slot start.
    """
    return slot_from_label(label).replace(tzinfo=ZoneInfo(TIMEZONE))


def finalized_hour(slice_id: datetime) -> datetime:
    """Return the last hour whose count is final at a slot (D25).

    Args:
        slice_id: Timezone-aware slot start.

    Returns:
        The finalized hour.
    """
    return (slice_id - timedelta(hours=D_MAX_HOURS + 1)).replace(
        minute=0, second=0, microsecond=0
    )


def hours_from_watermark(
    watermark: datetime | None,
    finalized: datetime,
    *,
    not_before: datetime | None = None,
    not_after: datetime | None = None,
) -> list[datetime]:
    """Return the finalized hours still missing after the gold watermark.

    Args:
        watermark: Last finalized hour already written, or ``None``.
        finalized: Last hour finalized by the current slot.
        not_before: Optional lower bound (the replay month start).
        not_after: Optional upper bound (the replay month's last hour).

    Returns:
        The missing hours, oldest first.

    Raises:
        ValueError: If a timestamp is timezone-aware or not an exact hour.
    """
    for value in (watermark, finalized, not_before, not_after):
        if value is None:
            continue
        if value.tzinfo is not None:
            raise ValueError("hours must be naive local wall time")
        if value.minute or value.second or value.microsecond:
            raise ValueError("hours must be truncated to the hour")
    if watermark is not None and watermark > finalized:
        return []
    first: datetime = finalized if watermark is None else watermark + timedelta(hours=1)
    if watermark is None and not_before is not None:
        first = not_before
    elif not_before is not None:
        first = max(first, not_before)
    last: datetime = finalized if not_after is None else min(finalized, not_after)
    if last < first:
        return []
    count: int = int((last - first).total_seconds() // 3600) + 1
    return [first + timedelta(hours=index) for index in range(count)]


def replay_month_bounds() -> tuple[datetime, datetime]:
    """Return the first and last local hour of the replay month.

    Returns:
        ``(first_hour, last_hour)``; the last hour is 23:00 of the month's last
        day, so clock-only September slots cannot write September rows.
    """
    start: datetime = slot_from_label(REPLAY_START)
    last_day: int = calendar.monthrange(start.year, start.month)[1]
    return (
        datetime(start.year, start.month, 1),
        datetime(start.year, start.month, last_day, 23),
    )


def is_clock_only(label: str) -> bool:
    """Return whether a slot only advances the clock past the source month.

    The last hours of the replay month are finalized after midnight on the first
    of the next month; those slots have no source chunk and must not write
    silver, but they still write the gold hours they finalize.

    Args:
        label: Slot label.

    Returns:
        ``True`` when the slot belongs to a later month than the replay start.
    """
    start: datetime = slot_from_label(REPLAY_START)
    return slot_from_label(label).strftime("%Y-%m") > start.strftime("%Y-%m")


def is_dst_fold(hour: datetime) -> bool:
    """Return whether a local hour is the duplicated fall-back hour.

    Args:
        hour: Naive local hour.

    Returns:
        ``True`` for the ambiguous hour.
    """
    zone: ZoneInfo = ZoneInfo(TIMEZONE)
    return hour.replace(tzinfo=zone).utcoffset() != hour.replace(
        tzinfo=zone, fold=1
    ).utcoffset()


def silver_delete_sql(service: str, label: str, year_months: list[str]) -> str:
    """Return the DELETE that clears one slot's trip range.

    The delete is scoped to the ``year_month`` values the slice re-inserts, so a
    cross-file stray owned by another month is never deleted by a replay run
    (#72).

    Args:
        service: Channel name.
        label: Slot label.
        year_months: The ``YYYY-MM`` partitions the slice will append.

    Returns:
        The SQL text with half-open ``pickup_ts`` bounds and a scoped
        ``year_month IN (...)`` predicate.

    Raises:
        ValueError: If the service or the month list is empty.
    """
    service = validate_service(service)
    label = validate_slice_label(label)
    months: list[str] = sorted({str(month).strip() for month in year_months})
    if not months:
        raise ValueError("year_months must not be empty")
    invalid: list[str] = [month for month in months if not YEAR_MONTH_PATTERN.match(month)]
    if invalid:
        raise ValueError(f"invalid year_month: {invalid}")
    start: datetime = slot_from_label(label)
    end: datetime = start + timedelta(minutes=SLICE_MINUTES)
    start_sql: str = start.strftime("%Y-%m-%d %H:%M:%S")
    end_sql: str = end.strftime("%Y-%m-%d %H:%M:%S")
    literals: str = ", ".join(f"'{month}'" for month in months)
    return (
        f"DELETE FROM {SILVER_TABLE} WHERE service = '{service}' "
        f"AND year_month IN ({literals}) "
        f"AND pickup_ts >= TIMESTAMP '{start_sql}' "
        f"AND pickup_ts < TIMESTAMP '{end_sql}'"
    )


def column_or_null(df: DataFrame, names: list[str], data_type: str) -> Column:
    """Return the first existing column cast to a type, or a typed null.

    Args:
        df: Source DataFrame.
        names: Candidate column names, in priority order.
        data_type: Spark SQL type to cast to.

    Returns:
        A column expression with the requested type.
    """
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
            + F.coalesce(
                column_or_null(df, ["congestion_surcharge"], "double"), F.lit(0.0)
            )
            + F.coalesce(column_or_null(df, ["airport_fee"], "double"), F.lit(0.0))
            + F.coalesce(column_or_null(df, ["tips"], "double"), F.lit(0.0))
            + F.coalesce(
                column_or_null(df, ["cbd_congestion_fee"], "double"), F.lit(0.0)
            )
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

    duration = F.unix_timestamp(dropoff) - F.unix_timestamp(pickup)
    reasons = F.array(
        F.when(pickup.isNull() | dropoff.isNull(), F.lit("missing_timestamp")),
        F.when(duration.isNotNull() & (duration <= 0), F.lit("duration<=0")),
        F.when(duration > D_MAX_SECONDS, F.lit("duration>D_max")),
    )
    valid = F.coalesce((duration > 0) & (duration <= D_MAX_SECONDS), F.lit(False))
    mapped = df.select(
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


def read_slice(service: str, label: str) -> DataFrame | None:
    """Read one service's pre-split slot chunk.

    Args:
        service: Channel name.
        label: Slot label.

    Returns:
        The raw chunk rows, or ``None`` when the slot has no trips (an empty
        pre-split slot has no partition folder).
    """
    service = validate_service(service)
    label = validate_slice_label(label)
    root: str = f"{REPLAY_ROOT}/{service}"
    mount: str = f"/lakehouse/default/{root}"
    if not os.path.exists(mount):
        return None
    frame: DataFrame = spark.read.parquet(root)
    # Old slot-partitioned layouts still read through the slice_label column;
    # new day-batched writes also prune by slice_day.
    if "slice_day" in frame.columns:
        frame = frame.where(F.col("slice_day") == label[:10])
    frame = frame.where(F.col("slice_label") == label)
    if frame.limit(1).count() == 0:
        return None
    return frame


def write_silver(service: str, label: str, frame: DataFrame) -> int:
    """Delete and reinsert one slot's canonical silver rows.

    Args:
        service: Channel name.
        label: Slot label.
        frame: Raw chunk rows.

    Returns:
        The number of canonical rows written.
    """
    canonical: DataFrame = canonical_frame(frame, service).coalesce(1)
    count: int = canonical.count()
    if not spark.catalog.tableExists(SILVER_TABLE):
        canonical.write.partitionBy("service", "year_month").format("delta").saveAsTable(
            SILVER_TABLE
        )
        return count
    year_months: list[str] = sorted(
        str(row["year_month"])
        for row in canonical.select("year_month").distinct().collect()
    )
    if year_months:
        spark.sql(silver_delete_sql(service, label, year_months))
    canonical.write.mode("append").format("delta").saveAsTable(SILVER_TABLE)
    return count


def write_gold(service: str, hours: list[datetime]) -> int:
    """MERGE the finalized hours of one service into ``gold_demand_hourly``.

    Args:
        service: Channel name.
        hours: Finalized local hours.

    Returns:
        The number of hour rows merged.
    """
    service = validate_service(service)
    if not hours:
        return 0
    hours_frame: DataFrame = spark.createDataFrame(
        [(hour,) for hour in hours], "pickup_hour timestamp"
    )
    window_start: datetime = hours[0]
    window_end: datetime = hours[-1] + timedelta(hours=1)
    silver: DataFrame = (
        spark.read.table(SILVER_TABLE)
        .where(F.col("service") == service)
        .where(F.col("valid_for_count"))
        .where(F.col("pickup_ts") >= F.lit(window_start))
        .where(F.col("pickup_ts") < F.lit(window_end))
    )
    counts: DataFrame = (
        silver.withColumn("pickup_hour", F.date_trunc("hour", F.col("pickup_ts")))
        .groupBy("pickup_hour")
        .agg(F.count(F.lit(1)).cast("long").alias("trips"))
    )
    grid: DataFrame = hours_frame.join(counts, "pickup_hour", "left").fillna(
        0, subset=["trips"]
    )
    weekday = ((F.dayofweek("pickup_hour") + 5) % 7) + 1
    fold_hours: list[datetime] = [hour for hour in hours if is_dst_fold(hour)]
    fold_column: Column = (
        F.col("pickup_hour").isin(fold_hours) if fold_hours else F.lit(False)
    )
    gold: DataFrame = (
        grid.withColumn("service", F.lit(service))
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
    if not spark.catalog.tableExists(GOLD_TABLE):
        gold.write.format("delta").saveAsTable(GOLD_TABLE)
        return len(hours)
    gold.createOrReplaceTempView("_replay_hourly")
    spark.sql(
        f"MERGE INTO {GOLD_TABLE} AS target USING _replay_hourly AS source "
        "ON target.service = source.service "
        "AND target.pickup_hour = source.pickup_hour "
        "WHEN MATCHED THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *"
    )
    return len(hours)


def ledger_payload(row: LedgerRow) -> dict[str, Any]:
    """Build one persisted ledger row.

    Args:
        row: Ledger row.

    Returns:
        The payload with normalized timestamps.
    """
    return {
        "slice_id": as_utc(row.slice_id),
        "service": row.service,
        "slice_start": as_utc(row.slice_start),
        "status": row.status.value,
        "attempts": row.attempts,
        "started_at": None if row.started_at is None else as_utc(row.started_at),
        "ended_at": None if row.ended_at is None else as_utc(row.ended_at),
        "run_id": row.run_id,
    }


def load_ledger(plan: ReplayPlan) -> list[LedgerRow]:
    """Load the persisted ledger and overlay it on the plan.

    Args:
        plan: Replay window.

    Returns:
        One row per plan key.
    """
    if not spark.catalog.tableExists(LEDGER_TABLE):
        return initial_ledger(plan)
    existing: list[LedgerRow] = []
    for record in spark.read.table(LEDGER_TABLE).collect():
        started = record["started_at"]
        ended = record["ended_at"]
        row = LedgerRow(
            slice_id=as_utc(record["slice_id"]),
            service=str(record["service"]),
            slice_start=as_utc(record["slice_start"]),
            status=ReplayStatus(str(record["status"])),
            attempts=int(record["attempts"] or 0),
            started_at=None if started is None else as_utc(started),
            ended_at=None if ended is None else as_utc(ended),
            run_id=None if record["run_id"] is None else str(record["run_id"]),
        )
        if row.status is ReplayStatus.FAILED and row.attempts >= RETRY_CAP:
            row = quarantine(row)
        existing.append(row)
    return merge_ledger(plan, existing)


def write_ledger(row: LedgerRow) -> None:
    """Upsert one ledger row, updating only when the caller still owns it.

    Args:
        row: Ledger row.
    """
    frame: DataFrame = spark.createDataFrame([ledger_payload(row)], schema=LEDGER_SCHEMA)
    if not spark.catalog.tableExists(LEDGER_TABLE):
        frame.write.format("delta").saveAsTable(LEDGER_TABLE)
        return
    view: str = f"_replay_ledger_{uuid.uuid4().hex}"
    frame.createOrReplaceTempView(view)
    spark.sql(
        f"MERGE INTO {LEDGER_TABLE} AS target USING {view} AS source "
        "ON target.slice_id = source.slice_id "
        "AND target.service = source.service "
        "WHEN MATCHED AND target.run_id = source.run_id THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *"
    )


def claim_ledger(row: LedgerRow, *, lease_minutes: int) -> bool:
    """Claim a ledger row atomically; a live lease held by another run wins.

    The MERGE only writes when the target is not done and either not running or
    its lease expired, so two overlapping cycles cannot both claim the same row.
    Ownership is confirmed by reading the row back.

    Args:
        row: Row to claim, already marked running.
        lease_minutes: Lease lifetime for the running row.

    Returns:
        ``True`` when this run owns the row.
    """
    frame: DataFrame = spark.createDataFrame([ledger_payload(row)], schema=LEDGER_SCHEMA)
    if not spark.catalog.tableExists(LEDGER_TABLE):
        frame.write.format("delta").saveAsTable(LEDGER_TABLE)
        return True
    view: str = f"_replay_claim_{uuid.uuid4().hex}"
    frame.createOrReplaceTempView(view)
    spark.sql(
        f"MERGE INTO {LEDGER_TABLE} AS target USING {view} AS source "
        "ON target.slice_id = source.slice_id "
        "AND target.service = source.service "
        "WHEN MATCHED AND (target.status <> 'done' "
        "AND (target.status <> 'running' OR target.started_at IS NULL "
        f"OR target.started_at < source.started_at - INTERVAL {lease_minutes} MINUTES)) "
        "THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *"
    )
    records = (
        spark.read.table(LEDGER_TABLE)
        .where(F.col("service") == row.service)
        .where(F.col("slice_id") == F.lit(as_utc(row.slice_id)))
        .collect()
    )
    if not records:
        return False
    record = records[0]
    return (
        str(record["status"]) == ReplayStatus.RUNNING.value
        and str(record["run_id"]) == str(row.run_id)
    )


def read_watermark(service: str) -> datetime | None:
    """Read the last finalized hour written for one service.

    Args:
        service: Channel name.

    Returns:
        The naive local hour, or ``None`` when the service has no watermark.
    """
    if not spark.catalog.tableExists(WATERMARK_TABLE):
        return None
    rows = (
        spark.read.table(WATERMARK_TABLE)
        .where(F.col("service") == service)
        .collect()
    )
    if not rows:
        return None
    value = rows[0]["last_hour"]
    return None if value is None else value.replace(tzinfo=None)


def write_watermark(service: str, last_hour: datetime, run_id: str) -> None:
    """Upsert the gold watermark with ownership and monotonic guards.

    A stale run cannot overwrite a newer owner's watermark or move the hour
    backwards: the MERGE only updates same-run forward progress or a strictly
    newer timestamp with a non-decreasing hour.

    Args:
        service: Channel name.
        last_hour: Last finalized hour written.
        run_id: Run that wrote it.
    """
    service = validate_service(service)
    payload: dict[str, Any] = {
        "service": service,
        "last_hour": last_hour,
        "updated_at": datetime.now(timezone.utc),
        "run_id": run_id,
    }
    frame: DataFrame = spark.createDataFrame([payload], schema=WATERMARK_SCHEMA)
    if not spark.catalog.tableExists(WATERMARK_TABLE):
        frame.write.format("delta").saveAsTable(WATERMARK_TABLE)
        return
    view: str = f"_replay_watermark_{uuid.uuid4().hex}"
    frame.createOrReplaceTempView(view)
    spark.sql(
        f"MERGE INTO {WATERMARK_TABLE} AS target USING {view} AS source "
        "ON target.service = source.service "
        "WHEN MATCHED AND source.last_hour >= target.last_hour AND ("
        "(target.run_id = source.run_id) OR (source.updated_at > target.updated_at)) "
        "THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *"
    )


def write_clock(simulated_now: datetime, run_id: str) -> None:
    """Persist the simulated replay clock with ownership and monotonic guards.

    Args:
        simulated_now: Slot that the replay just processed.
        run_id: Cycle run identifier.
    """
    payload: dict[str, Any] = {
        "mode": "replay",
        "simulated_now": as_utc(simulated_now),
        "updated_at": datetime.now(timezone.utc),
        "run_id": run_id,
    }
    frame: DataFrame = spark.createDataFrame([payload], schema=CLOCK_SCHEMA)
    if not spark.catalog.tableExists(CLOCK_TABLE):
        frame.write.format("delta").saveAsTable(CLOCK_TABLE)
        return
    view: str = f"_replay_clock_{uuid.uuid4().hex}"
    frame.createOrReplaceTempView(view)
    spark.sql(
        f"MERGE INTO {CLOCK_TABLE} AS target USING {view} AS source "
        "ON target.mode = source.mode "
        "WHEN MATCHED AND source.simulated_now >= target.simulated_now AND ("
        "(target.run_id = source.run_id) OR (source.updated_at > target.updated_at)) "
        "THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *"
    )


def write_daily(service: str, hours: list[datetime]) -> int:
    """Recompute and MERGE the affected daily gold rows from hourly gold.

    Args:
        service: Channel name.
        hours: Finalized local hours written to hourly gold.

    Returns:
        The number of daily rows merged.
    """
    service = validate_service(service)
    if not hours:
        return 0
    dates: list[Any] = sorted({hour.date() for hour in hours})
    if not spark.catalog.tableExists(DAILY_TABLE):
        return 0
    hourly: DataFrame = spark.table(GOLD_TABLE).where(F.col("service") == service)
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
            F.year(
                F.date_add("date", F.lit(4) - ((F.dayofweek("date") + 5) % 7 + 1))
            ).cast("int"),
        )
        .withColumn("iso_week", F.weekofyear("date").cast("int"))
    )
    if spark.catalog.tableExists(DAILY_TABLE):
        view: str = f"_replay_daily_{uuid.uuid4().hex}"
        daily.createOrReplaceTempView(view)
        spark.sql(
            f"MERGE INTO {DAILY_TABLE} AS target USING {view} AS source "
            "ON target.service = source.service AND target.date = source.date "
            "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
        )
    return len(dates)


def unfinished_horizon(service: str, current_label: str) -> datetime | None:
    """Return the first hour owned by a non-done slice, if any.

    Args:
        service: Channel name.
        current_label: Current slot label.

    Returns:
        The floor hour of the earliest non-done slice up to the current slot,
        or ``None`` when no earlier slice is unfinished.
    """
    if not spark.catalog.tableExists(LEDGER_TABLE):
        return None
    current_slot: datetime = slot_from_label(current_label)
    rows: list[Any] = (
        spark.read.table(LEDGER_TABLE)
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


def run_slice(service: str, label: str, run_id: str) -> dict[str, Any]:
    """Run the data path for one service and slot.

    Args:
        service: Channel name.
        label: Slot label.
        run_id: Cycle run identifier.

    Returns:
        The slice result.
    """
    service = validate_service(service)
    label = validate_slice_label(label)
    clock_only: bool = is_clock_only(label)
    silver_rows: int = 0
    if not clock_only:
        frame: DataFrame | None = read_slice(service, label)
        if frame is not None:
            silver_rows = write_silver(service, label, frame)
    finalized: datetime = (
        finalized_hour(slot_aware(label))
        .astimezone(ZoneInfo(TIMEZONE))
        .replace(tzinfo=None)
    )
    not_before, not_after = replay_month_bounds()
    watermark: datetime | None = read_watermark(service)
    candidate_hours: list[datetime] = hours_from_watermark(
        watermark, finalized, not_before=not_before, not_after=not_after
    )
    horizon: datetime | None = unfinished_horizon(service, label)
    hours: list[datetime] = (
        [hour for hour in candidate_hours if hour < horizon]
        if horizon is not None
        else candidate_hours
    )
    gold_rows: int = write_gold(service, hours) if hours else 0
    daily_rows: int = write_daily(service, hours) if hours else 0
    if hours:
        write_watermark(service, hours[-1], run_id)
    return {
        "service": service,
        "slice_label": label,
        "clock_only": clock_only,
        "silver_rows": silver_rows,
        "gold_hours": [hour.isoformat() for hour in hours],
        "gold_rows": gold_rows,
        "daily_rows": daily_rows,
        "watermark": hours[-1].isoformat() if hours else None,
        "clock": slot_aware(label).isoformat(),
    }


def process_row(row: LedgerRow, run_id: str) -> dict[str, Any]:
    """Process one claimed ledger row.

    Args:
        row: Running ledger row owned by ``run_id``.
        run_id: Cycle run identifier.

    Returns:
        The slice result with its ledger key.
    """
    result: dict[str, Any] = run_slice(
        row.service, local_label(row.slice_id), run_id
    )
    result["slice_id"] = as_utc(row.slice_id).isoformat()
    return result


def batch_limit(mode: str, service_count: int, max_slices: int) -> int:
    """Return how many ledger rows one run may process.

    ``slot`` processes one simulated slot (one row per service); ``accelerated``
    runs until the window is complete, optionally capped by ``max_slices``.

    Args:
        mode: ``slot`` or ``accelerated``.
        service_count: Number of services in the plan.
        max_slices: Optional accelerated cap; ``0`` means no cap.

    Returns:
        The batch size.

    Raises:
        ValueError: If the mode is unknown or the service count is not positive.
    """
    if mode not in ("slot", "accelerated"):
        raise ValueError("mode must be 'slot' or 'accelerated'")
    if service_count < 1:
        raise ValueError("service_count must be positive")
    if mode == "slot":
        return service_count
    return max_slices if max_slices > 0 else 10**9


def write_progress(
    run_id: str,
    batch_mode: str,
    batch_limit: int,
    processed: list[dict[str, Any]],
    ledger: list[LedgerRow],
    failures: list[dict[str, Any]],
) -> None:
    """Persist a best-effort progress heartbeat for the running batch.

    Args:
        run_id: Cycle run identifier.
        batch_mode: ``slot`` or ``accelerated``.
        batch_limit: Rows the run may process.
        processed: Slice results finished so far.
        ledger: Current ledger rows.
        failures: Failures so far.
    """
    silver_rows: int = sum(int(item.get("silver_rows", 0)) for item in processed)
    gold_rows: int = sum(int(item.get("gold_rows", 0)) for item in processed)
    last_slice = max(
        (str(item.get("slice_id")) for item in processed), default=None
    )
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
        "updated_at": datetime.now(timezone.utc).isoformat(),
    }
    with open(f"{RESULT_DIR}/progress.json", "w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, default=str)


def run_ledger() -> dict[str, Any]:
    """Process up to the batch limit in ledger order.

    Returns:
        The cycle summary with the per-status ledger counts.
    """
    plan: ReplayPlan = build_plan()
    ledger: list[LedgerRow] = load_ledger(plan)
    run_id: str = RUN_ID.strip() or str(uuid.uuid4())
    processed: list[dict[str, Any]] = []
    failures: list[dict[str, Any]] = []
    blocked: bool = False
    limit: int = batch_limit(MODE, len(plan.services), MAX_SLICES)
    for _ in range(limit):
        now: datetime = datetime.now(timezone.utc)
        row: LedgerRow | None = next_actionable(
            ledger, now=now, lease_minutes=LEASE_MINUTES, retry_cap=RETRY_CAP
        )
        if row is None:
            break
        running: LedgerRow = mark_running(row, run_id=run_id, now=now)
        if not claim_ledger(running, lease_minutes=LEASE_MINUTES):
            ledger = load_ledger(plan)
            blocked = True
            break
        ledger = apply_row(ledger, running)
        try:
            processed.append(process_row(running, run_id))
        except Exception as exc:
            failed: LedgerRow = mark_failed(running, now=datetime.now(timezone.utc))
            if failed.attempts >= RETRY_CAP:
                failed = quarantine(failed)
            ledger = apply_row(ledger, failed)
            write_ledger(failed)
            failures.append(
                {
                    "slice_id": as_utc(running.slice_id).isoformat(),
                    "service": running.service,
                    "error": str(exc),
                }
            )
            if STOP_ON_ERROR:
                break
            continue
        done: LedgerRow = mark_done(running, now=datetime.now(timezone.utc))
        ledger = apply_row(ledger, done)
        write_ledger(done)
        count: int = len(processed)
        if count % CLOCK_EVERY_ROWS == 0:
            with suppress(Exception):
                write_clock(as_utc(running.slice_id), run_id)
        if count % PROGRESS_EVERY_ROWS == 0:
            with suppress(Exception):
                write_progress(run_id, MODE, limit, processed, ledger, failures)
    if not processed and not window_complete(ledger):
        blocked = True
    if processed:
        last_clock: datetime = max(
            datetime.fromisoformat(str(item["slice_id"])) for item in processed
        )
        write_clock(last_clock, run_id)
        with suppress(Exception):
            write_progress(run_id, MODE, limit, processed, ledger, failures)
    ledger_counts: dict[str, int] = summarize(ledger)
    quarantined: int = int(ledger_counts.get(ReplayStatus.QUARANTINED.value, 0))
    post_run: dict[str, Any] = (
        validate_replay_window(plan) if processed and quarantined == 0 else {}
    )
    status: str = (
        "ok"
        if not failures and quarantined == 0 and bool(post_run.get("ok", True))
        else "partial"
    )
    return {
        "status": status,
        "stage": "ledger-cycle",
        "mode": "ledger",
        "run_id": run_id,
        "batch_mode": MODE,
        "batch_limit": limit,
        "blocked": blocked,
        "plan": {
            "start": REPLAY_START,
            "end": REPLAY_END,
            "services": list(plan.services),
            "slice_minutes": SLICE_MINUTES,
            "replay_root": REPLAY_ROOT,
            "table_suffix": TABLE_SUFFIX,
        },
        "processed": processed,
        "failures": failures,
        "quarantined": quarantined,
        "post_run_validation": post_run,
        "ledger": ledger_counts,
        "complete": window_complete(ledger),
    }


def validate_replay_window(plan: ReplayPlan) -> dict[str, Any]:
    """Compare replay source slices with gold for the replay month.

    Args:
        plan: Replay plan in scope.

    Returns:
        Check payload with ``ok`` and missing source-hour keys.
    """
    not_before, not_after = replay_month_bounds()
    missing: list[dict[str, Any]] = []
    if not spark.catalog.tableExists(GOLD_TABLE):
        return {"ok": False, "missing": [{"reason": "gold table missing"}]}
    for service in plan.services:
        source_path: str = f"{REPLAY_ROOT}/{service}"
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
        gold_rows: DataFrame = (
            spark.table(GOLD_TABLE)
            .where(F.col("service") == service)
            .where(F.col("pickup_hour") >= F.lit(not_before))
            .where(F.col("pickup_hour") <= F.lit(not_after))
            .select("pickup_hour", F.col("trips").cast("long").alias("gold_trips"))
        )
        mismatched: list[Any] = (
            source_counts.join(gold_rows, ["pickup_hour"], "full_outer")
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
    return {"ok": not missing, "missing": missing}


def write_summary(
    summary: dict[str, Any], filename: str = "summary.json"
) -> None:
    """Persist the run summary and the per-slice file in manual mode.

    Args:
        summary: Run summary.
        filename: Summary file name; a blocked fire writes ``blocked.json`` so it
            does not overwrite the active batch.
    """
    with open(f"{RESULT_DIR}/{filename}", "w", encoding="utf-8") as handle:
        json.dump(summary, handle, indent=2, default=str)
    if summary.get("mode") == "manual":
        name: str = f"{summary['service']}_{summary['slice_label']}"
        with open(f"{RESULT_DIR}/slice_{name}.json", "w", encoding="utf-8") as handle:
            json.dump(summary, handle, indent=2, default=str)


def main() -> dict[str, Any]:
    """Run a manual single slice or the ledger-driven cycle.

    Returns:
        The run summary.

    Raises:
        ValueError: If only one of ``SERVICE``/``SLICE_LABEL`` is set.
    """
    service: str = SERVICE.strip().lower()
    label: str = SLICE_LABEL.strip()
    if bool(service) != bool(label):
        raise ValueError("set both SERVICE and SLICE_LABEL, or neither")
    if service:
        service = validate_service(service)
        label = validate_slice_label(label)
    if service and label:
        run_id: str = RUN_ID.strip() or str(uuid.uuid4())
        result: dict[str, Any] = run_slice(service, label, run_id)
        write_clock(slot_aware(label), run_id)
        summary: dict[str, Any] = {
            "status": "ok",
            "stage": "slice-data-path",
            "mode": "manual",
            "run_id": run_id,
            "slice_minutes": SLICE_MINUTES,
            "replay_root": REPLAY_ROOT,
            "table_suffix": TABLE_SUFFIX,
            **result,
            "finished_at": datetime.now(timezone.utc).isoformat(),
        }
    else:
        summary = run_ledger()
        summary["finished_at"] = datetime.now(timezone.utc).isoformat()
        if summary.get("blocked") and not summary.get("processed"):
            write_summary(summary, "blocked.json")
            return summary
    write_summary(summary)
    return summary


try:
    result: dict[str, Any] = main()
    print(json.dumps(result, indent=2, default=str))
except Exception as exc:
    failure: dict[str, Any] = {
        "status": "failed",
        "service": SERVICE,
        "slice_label": SLICE_LABEL,
        "error": str(exc),
        "finished_at": datetime.now(timezone.utc).isoformat(),
    }
    with open(f"{RESULT_DIR}/summary.json", "w", encoding="utf-8") as handle:
        json.dump(failure, handle, indent=2, default=str)
    print(json.dumps(failure, indent=2, default=str))
    raise


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
