"""Tests for the NYC TLC ingestion manifest generator."""

from __future__ import annotations

import csv
import io
import urllib.error
from email.message import Message
from pathlib import Path

import manifest
import pytest


def test_month_range_inclusive_and_ordered() -> None:
    """A month range is inclusive and ordered."""
    assert manifest.month_range("2019-02", "2019-04") == ["2019-02", "2019-03", "2019-04"]


def test_month_range_crosses_year_boundary() -> None:
    """The month range rolls over December into January."""
    assert manifest.month_range("2025-11", "2026-02") == [
        "2025-11",
        "2025-12",
        "2026-01",
        "2026-02",
    ]


def test_month_range_rejects_reversed_bounds() -> None:
    """A start after the end is an error."""
    with pytest.raises(ValueError):
        manifest.month_range("2026-02", "2026-01")


def test_month_range_rejects_malformed_month() -> None:
    """A malformed month is an error."""
    with pytest.raises(ValueError):
        manifest.month_range("2026-13", "2026-13")


def test_manifest_url_uses_official_pattern() -> None:
    """The URL follows the CloudFront trip-data pattern."""
    url: str = manifest.manifest_url("yellow", "2026-07")
    assert url == (
        "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2026-07.parquet"
    )


def test_probe_present_reads_headers(monkeypatch: pytest.MonkeyPatch) -> None:
    """A 200 response yields a present row with cleaned etag and size."""

    def fake_head(url: str, timeout: float, attempts: int) -> tuple[int, dict[str, str]]:
        return 200, {"Content-Length": "123", "ETag": '"abc"', "Last-Modified": "Tue"}

    monkeypatch.setattr(manifest, "http_head", fake_head)
    row = manifest.probe("yellow", "2026-07", 1.0, 1)
    assert row.status == "present"
    assert row.size == "123"
    assert row.etag == "abc"
    assert row.last_modified == "Tue"


def test_probe_missing_has_empty_metadata(monkeypatch: pytest.MonkeyPatch) -> None:
    """A 403/404 is missing and never records a zero size."""

    def fake_head(url: str, timeout: float, attempts: int) -> tuple[int, dict[str, str]]:
        return 404, {}

    monkeypatch.setattr(manifest, "http_head", fake_head)
    row = manifest.probe("fhv", "2026-09", 1.0, 1)
    assert row.status == "missing"
    assert row.size == ""
    assert row.etag == ""


def test_probe_transport_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """A transport failure is recorded as an error row."""

    def fake_head(url: str, timeout: float, attempts: int) -> tuple[int, dict[str, str]]:
        raise ConnectionError("boom")

    monkeypatch.setattr(manifest, "http_head", fake_head)
    row = manifest.probe("yellow", "2026-07", 1.0, 1)
    assert row.status == "error"


def test_write_manifest_uses_fixed_schema(tmp_path: Path) -> None:
    """The CSV has the documented columns and one row per entry."""
    row = manifest.ManifestRow(
        service="yellow",
        year_month="2026-07",
        url="u",
        size="1",
        etag="e",
        last_modified="m",
        status="present",
    )
    output: Path = tmp_path / "manifest.csv"
    manifest.write_manifest([row], output)
    with output.open(newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        assert reader.fieldnames == list(manifest.CSV_FIELDS)
        rows = list(reader)
    assert len(rows) == 1
    assert rows[0]["status"] == "present"


def test_main_refuses_to_overwrite_on_probe_errors(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Probe errors leave the existing manifest untouched unless allowed."""
    output: Path = tmp_path / "manifest.csv"
    output.write_text("existing,good\n", encoding="utf-8")
    row = manifest.ManifestRow(
        service="yellow",
        year_month="2026-07",
        url="u",
        size="",
        etag="",
        last_modified="",
        status="error",
    )
    monkeypatch.setattr(manifest, "build_rows", lambda *args: [row])
    assert manifest.main(["--out", str(output)]) == 1
    assert output.read_text(encoding="utf-8") == "existing,good\n"
    assert "Refusing to replace" in capsys.readouterr().out

    assert manifest.main(["--out", str(output), "--allow-errors"]) == 1
    assert "error" in output.read_text(encoding="utf-8")


def test_write_manifest_is_atomic_on_replace_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failed atomic replace leaves the previous file intact and no temp file."""
    output: Path = tmp_path / "manifest.csv"
    output.write_text("old\n", encoding="utf-8")
    row = manifest.ManifestRow(
        service="yellow",
        year_month="2026-07",
        url="u",
        size="1",
        etag="e",
        last_modified="m",
        status="present",
    )

    def failing_replace(source: object, destination: object) -> None:
        raise OSError("disk full")

    monkeypatch.setattr("atomic_io.os.replace", failing_replace)
    with pytest.raises(OSError):
        manifest.write_manifest([row], output)
    assert output.read_text(encoding="utf-8") == "old\n"
    assert [path.name for path in tmp_path.iterdir()] == ["manifest.csv"]


def test_http_head_retries_transient_status(monkeypatch: pytest.MonkeyPatch) -> None:
    """HTTP 503 is retried with bounded backoff before succeeding."""
    responses: list[object] = [
        urllib.error.HTTPError("https://example.test", 503, "busy", Message(), io.BytesIO(b"")),
        None,
    ]
    sleeps: list[float] = []

    class FakeResponse:
        status: int = 200

        def __init__(self) -> None:
            self.headers: dict[str, str] = {"ETag": '"abc"'}

        def __enter__(self) -> FakeResponse:
            return self

        def __exit__(self, *args: object) -> None:
            return None

    def fake_urlopen(request: object, timeout: float = 0.0) -> FakeResponse:
        item: object = responses.pop(0)
        if isinstance(item, BaseException):
            raise item
        return FakeResponse()

    monkeypatch.setattr(manifest.request, "urlopen", fake_urlopen)
    monkeypatch.setattr(manifest.time, "sleep", sleeps.append)
    status, headers = manifest.http_head("https://example.test", 1.0, 2)
    assert status == 200 and headers["ETag"] == '"abc"'
    assert len(sleeps) == 1 and sleeps[0] <= manifest.BACKOFF_MAX_SECONDS
