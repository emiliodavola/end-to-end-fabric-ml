"""Generate ``conf/manifest.csv`` for the NYC TLC ingestion window.

The manifest pins every monthly parquet file by ``(service, year-month)`` with
its URL, size, ETag and Last-Modified (D7). It is produced by issuing one HTTP
``HEAD`` per file against the official CloudFront source:

- a published month is recorded with ``status=present`` and its metadata;
- a month the TLC does not publish is recorded with ``status=missing`` and
  empty size/etag (never zero);
- a transport failure after retries is recorded with ``status=error``.

Run with::

    uv run python scripts/manifest.py
    uv run python scripts/manifest.py --start 2019-02 --end 2026-07
    uv run python scripts/manifest.py --services yellow,green --workers 8

Re-running rewrites the CSV deterministically; it is safe to run repeatedly.
"""

from __future__ import annotations

import argparse
import csv
import io
import time
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any
from urllib import error, request

from atomic_io import atomic_write_text

ROOT: Path = Path(__file__).resolve().parents[1]
DEFAULT_OUTPUT: Path = ROOT / "conf" / "manifest.csv"

BASE_URL: str = "https://d37ci6vzurychx.cloudfront.net/trip-data"
DEFAULT_SERVICES: tuple[str, ...] = ("yellow", "green", "fhv", "fhvhv")
DEFAULT_START: str = "2019-02"
DEFAULT_END: str = "2026-07"
CSV_FIELDS: tuple[str, ...] = (
    "service",
    "year_month",
    "url",
    "size",
    "etag",
    "last_modified",
    "status",
)
USER_AGENT: str = "end-to-end-fabric-ml/0.1 manifest-build"
RETRYABLE_STATUSES: frozenset[int] = frozenset({429, 500, 502, 503, 504})
BACKOFF_BASE_SECONDS: float = 0.5
BACKOFF_MAX_SECONDS: float = 5.0


@dataclass(frozen=True)
class ManifestRow:
    """One ``(service, year-month)`` entry of the ingestion manifest."""

    service: str
    year_month: str
    url: str
    size: str
    etag: str
    last_modified: str
    status: str


def month_range(start: str, end: str) -> list[str]:
    """Return every ``YYYY-MM`` month from ``start`` to ``end``, inclusive.

    Args:
        start: First month, as ``YYYY-MM``.
        end: Last month, as ``YYYY-MM``.

    Returns:
        The ordered list of months.

    Raises:
        ValueError: If a month is malformed or ``start`` is after ``end``.
    """
    start_year: int
    start_month: int
    start_year, start_month = _parse_month(start)
    end_year: int
    end_month: int
    end_year, end_month = _parse_month(end)
    if (start_year, start_month) > (end_year, end_month):
        raise ValueError(f"start {start!r} is after end {end!r}")
    months: list[str] = []
    year: int
    month: int
    year, month = start_year, start_month
    while (year, month) <= (end_year, end_month):
        months.append(f"{year:04d}-{month:02d}")
        month += 1
        if month > 12:
            year, month = year + 1, 1
    return months


def _parse_month(value: str) -> tuple[int, int]:
    """Split a ``YYYY-MM`` string into ``(year, month)`` integers.

    Args:
        value: Input value.

    Returns:
        Result of ``_parse_month``.
    """
    parts: list[str] = value.split("-")
    if len(parts) != 2 or len(parts[0]) != 4 or not parts[0].isdigit() or not parts[1].isdigit():
        raise ValueError(f"invalid month {value!r}, expected YYYY-MM")
    year: int = int(parts[0])
    month: int = int(parts[1])
    if not 1 <= month <= 12:
        raise ValueError(f"invalid month {value!r}, expected YYYY-MM")
    return year, month


def manifest_url(service: str, year_month: str) -> str:
    """Build the official CloudFront URL for one service and month.

    Args:
        service: Value passed as ``service``.
        year_month: Value passed as ``year_month``.

    Returns:
        Result of ``manifest_url``.
    """
    return f"{BASE_URL}/{service}_tripdata_{year_month}.parquet"


def _clean_etag(value: str) -> str:
    """Drop the surrounding quotes CloudFront puts around an ETag.

    Args:
        value: Input value.

    Returns:
        Result of ``_clean_etag``.
    """
    return value.strip().strip('"')


def http_head(url: str, timeout: float, attempts: int) -> tuple[int, dict[str, str]]:
    """Issue a ``HEAD`` request and return ``(status, headers)``.

    Retries transient network failures ``attempts`` times. An HTTP error
    response (e.g. 403/404 for a missing file) is returned as its status code,
    not raised.

    Args:
        url: Value passed as ``url``.
        timeout: Value passed as ``timeout``.
        attempts: Value passed as ``attempts``.

    Returns:
        Result of ``http_head``.
    """
    last_error: Exception | None = None
    for attempt in range(1, attempts + 1):
        req: request.Request = request.Request(
            url, method="HEAD", headers={"User-Agent": USER_AGENT}
        )
        try:
            with request.urlopen(req, timeout=timeout) as response:
                return int(response.status), dict(response.headers.items())
        except error.HTTPError as exc:
            headers: dict[str, str] = dict(exc.headers.items()) if exc.headers else {}
            if int(exc.code) in RETRYABLE_STATUSES and attempt < attempts:
                time.sleep(min(BACKOFF_BASE_SECONDS * 2 ** (attempt - 1), BACKOFF_MAX_SECONDS))
                continue
            return int(exc.code), headers
        except (error.URLError, TimeoutError, OSError) as exc:
            last_error = exc
            if attempt < attempts:
                time.sleep(min(BACKOFF_BASE_SECONDS * 2 ** (attempt - 1), BACKOFF_MAX_SECONDS))
    raise ConnectionError(f"HEAD failed after {attempts} attempts: {url}") from last_error


def probe(service: str, year_month: str, timeout: float, attempts: int) -> ManifestRow:
    """Probe one month and return its manifest row.

    A 200 is ``present``; a 403/404 is ``missing`` (recorded with empty metadata,
    never zero); any other outcome or transport failure is ``error``.

    Args:
        service: Value passed as ``service``.
        year_month: Value passed as ``year_month``.
        timeout: Value passed as ``timeout``.
        attempts: Value passed as ``attempts``.

    Returns:
        Result of ``probe``.
    """
    url: str = manifest_url(service, year_month)
    base: dict[str, Any] = {"service": service, "year_month": year_month, "url": url}
    try:
        status: int
        headers: dict[str, str]
        status, headers = http_head(url, timeout, attempts)
    except ConnectionError:
        return ManifestRow(**base, size="", etag="", last_modified="", status="error")
    if status == 200:
        return ManifestRow(
            **base,
            size=headers.get("Content-Length", ""),
            etag=_clean_etag(headers.get("ETag", "")),
            last_modified=headers.get("Last-Modified", ""),
            status="present",
        )
    if status in (403, 404):
        return ManifestRow(**base, size="", etag="", last_modified="", status="missing")
    return ManifestRow(**base, size="", etag="", last_modified="", status="error")


def build_rows(
    services: Iterable[str],
    months: list[str],
    timeout: float,
    attempts: int,
    workers: int,
) -> list[ManifestRow]:
    """Probe every ``(service, month)`` pair concurrently and return ordered rows.

    Args:
        services: Value passed as ``services``.
        months: Value passed as ``months``.
        timeout: Value passed as ``timeout``.
        attempts: Value passed as ``attempts``.
        workers: Value passed as ``workers``.

    Returns:
        Result of ``build_rows``.
    """
    service_list: list[str] = list(services)
    rows: dict[tuple[str, str], ManifestRow] = {}
    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        futures: Any = {
            pool.submit(probe, service, month, timeout, attempts): (service, month)
            for service in service_list
            for month in months
        }
        for future in as_completed(futures):
            row: ManifestRow = future.result()
            rows[(row.service, row.year_month)] = row
    return [rows[(service, month)] for service in service_list for month in months]


def write_manifest(rows: list[ManifestRow], output: Path) -> None:
    """Write the manifest rows to ``output`` atomically as UTF-8 CSV.

    Args:
        rows: Manifest rows to write.
        output: Destination CSV path.
    """
    buffer: io.StringIO = io.StringIO(newline="")
    writer: csv.DictWriter = csv.DictWriter(buffer, fieldnames=CSV_FIELDS, lineterminator="\n")
    writer.writeheader()
    for row in rows:
        writer.writerow(asdict(row))
    atomic_write_text(output, buffer.getvalue())


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the command-line arguments.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.

    Returns:
        Result of ``parse_args``.
    """
    parser: argparse.ArgumentParser = argparse.ArgumentParser(
        description="Generate the NYC TLC ingestion manifest (one HEAD per file)."
    )
    parser.add_argument("--start", default=DEFAULT_START, help="First month, YYYY-MM")
    parser.add_argument("--end", default=DEFAULT_END, help="Last month, YYYY-MM")
    parser.add_argument(
        "--services",
        default=",".join(DEFAULT_SERVICES),
        help="Comma-separated services (default: yellow,green,fhv,fhvhv)",
    )
    parser.add_argument("--out", default=str(DEFAULT_OUTPUT), help="Output CSV path")
    parser.add_argument("--timeout", type=float, default=30.0, help="Per-request timeout (s)")
    parser.add_argument("--attempts", type=int, default=3, help="Retries per request")
    parser.add_argument("--workers", type=int, default=8, help="Concurrent requests")
    parser.add_argument(
        "--allow-errors",
        action="store_true",
        help="Write error rows to the manifest instead of refusing to replace it",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Build the manifest and print a summary of the probe outcomes.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.

    Returns:
        Result of ``main``.
    """
    args: argparse.Namespace = parse_args(argv)
    months: list[str] = month_range(str(args.start), str(args.end))
    services: list[str] = [s.strip() for s in str(args.services).split(",") if s.strip()]
    if not services:
        raise SystemExit("no services selected")

    print(
        f"Probing {len(services)} services x {len(months)} months "
        f"= {len(services) * len(months)} files (workers={args.workers})..."
    )
    rows: list[ManifestRow] = build_rows(
        services, months, float(args.timeout), int(args.attempts), int(args.workers)
    )
    output: Path = Path(str(args.out))

    counts: dict[str, int] = {"present": 0, "missing": 0, "error": 0}
    for row in rows:
        counts[row.status] = counts.get(row.status, 0) + 1
    errors: int = counts.get("error", 0)
    if errors and not bool(args.allow_errors):
        print(
            f"Refusing to replace {output}: {errors} probe error row(s). "
            "Fix connectivity or pass --allow-errors to write them."
        )
        print(
            f"  present={counts.get('present', 0)} "
            f"missing={counts.get('missing', 0)} error={errors}"
        )
        return 1
    write_manifest(rows, output)
    print(f"Wrote {len(rows)} rows to {output}")
    print(f"  present={counts.get('present', 0)} missing={counts.get('missing', 0)} error={errors}")
    return 0 if errors == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
