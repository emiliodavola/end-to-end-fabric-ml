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
import time
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any
from urllib import error, request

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
    start_year, start_month = _parse_month(start)
    end_year, end_month = _parse_month(end)
    if (start_year, start_month) > (end_year, end_month):
        raise ValueError(f"start {start!r} is after end {end!r}")
    months: list[str] = []
    year, month = start_year, start_month
    while (year, month) <= (end_year, end_month):
        months.append(f"{year:04d}-{month:02d}")
        month += 1
        if month > 12:
            year, month = year + 1, 1
    return months


def _parse_month(value: str) -> tuple[int, int]:
    """Split a ``YYYY-MM`` string into ``(year, month)`` integers."""
    parts: list[str] = value.split("-")
    if len(parts) != 2 or len(parts[0]) != 4 or not parts[0].isdigit() or not parts[1].isdigit():
        raise ValueError(f"invalid month {value!r}, expected YYYY-MM")
    year: int = int(parts[0])
    month: int = int(parts[1])
    if not 1 <= month <= 12:
        raise ValueError(f"invalid month {value!r}, expected YYYY-MM")
    return year, month


def manifest_url(service: str, year_month: str) -> str:
    """Build the official CloudFront URL for one service and month."""
    return f"{BASE_URL}/{service}_tripdata_{year_month}.parquet"


def _clean_etag(value: str) -> str:
    """Drop the surrounding quotes CloudFront puts around an ETag."""
    return value.strip().strip('"')


def http_head(url: str, timeout: float, attempts: int) -> tuple[int, dict[str, str]]:
    """Issue a ``HEAD`` request and return ``(status, headers)``.

    Retries transient network failures ``attempts`` times. An HTTP error
    response (e.g. 403/404 for a missing file) is returned as its status code,
    not raised.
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
            return int(exc.code), dict(exc.headers.items()) if exc.headers else {}
        except (error.URLError, TimeoutError, OSError) as exc:
            last_error = exc
            if attempt < attempts:
                time.sleep(0.5 * attempt)
    raise ConnectionError(f"HEAD failed after {attempts} attempts: {url}") from last_error


def probe(service: str, year_month: str, timeout: float, attempts: int) -> ManifestRow:
    """Probe one month and return its manifest row.

    A 200 is ``present``; a 403/404 is ``missing`` (recorded with empty metadata,
    never zero); any other outcome or transport failure is ``error``.
    """
    url: str = manifest_url(service, year_month)
    base: dict[str, Any] = {"service": service, "year_month": year_month, "url": url}
    try:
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
    """Probe every ``(service, month)`` pair concurrently and return ordered rows."""
    service_list: list[str] = list(services)
    rows: dict[tuple[str, str], ManifestRow] = {}
    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        futures = {
            pool.submit(probe, service, month, timeout, attempts): (service, month)
            for service in service_list
            for month in months
        }
        for future in as_completed(futures):
            row: ManifestRow = future.result()
            rows[(row.service, row.year_month)] = row
    return [rows[(service, month)] for service in service_list for month in months]


def write_manifest(rows: list[ManifestRow], output: Path) -> None:
    """Write the manifest rows to ``output`` as UTF-8 CSV with a fixed schema."""
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", newline="", encoding="utf-8") as fh:
        writer: csv.DictWriter = csv.DictWriter(fh, fieldnames=CSV_FIELDS)
        writer.writeheader()
        for row in rows:
            writer.writerow(asdict(row))


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the command-line arguments."""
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
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Build the manifest and print a summary of the probe outcomes."""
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
    write_manifest(rows, output)

    counts: dict[str, int] = {"present": 0, "missing": 0, "error": 0}
    for row in rows:
        counts[row.status] = counts.get(row.status, 0) + 1
    print(f"Wrote {len(rows)} rows to {output}")
    print(
        f"  present={counts.get('present', 0)} "
        f"missing={counts.get('missing', 0)} error={counts.get('error', 0)}"
    )
    return 0 if counts.get("error", 0) == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
