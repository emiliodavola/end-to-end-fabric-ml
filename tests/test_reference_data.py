"""Tests for the committed NYC TLC reference code dictionaries."""

from __future__ import annotations

import csv
from collections.abc import Iterator
from pathlib import Path

ROOT: Path = Path(__file__).resolve().parents[1]
CODES: Path = ROOT / "conf" / "reference" / "tlc_codes.csv"
ZONES: Path = ROOT / "conf" / "reference" / "taxi_zone_lookup.csv"


def read_rows(path: Path) -> list[dict[str, str]]:
    """Read a header-row CSV file as a list of string dictionaries.

    Args:
        path: CSV file to read.

    Returns:
        One dictionary per data row, keyed by the header names.
    """
    with path.open(newline="", encoding="utf-8") as handle:
        reader: Iterator[list[str]] = csv.reader(handle)
        header: list[str] = next(reader)
        return [dict(zip(header, values, strict=True)) for values in reader]


def codes_for(rows: list[dict[str, str]], domain: str, service: str) -> set[str]:
    """Return the code set for one domain and service.

    Args:
        rows: Parsed code rows.
        domain: Code domain, such as ``vendor`` or ``payment_type``.
        service: Service name, such as ``yellow`` or ``fhvhv``.

    Returns:
        The codes declared for that domain and service.
    """
    return {row["code"] for row in rows if row["domain"] == domain and row["service"] == service}


def code_labels(rows: list[dict[str, str]]) -> dict[tuple[str, str, str], str]:
    """Map ``(domain, service, code)`` to its official label.

    Args:
        rows: Parsed code rows.

    Returns:
        The label lookup.
    """
    return {(row["domain"], row["service"], row["code"]): row["label"] for row in rows}


def test_code_rows_are_unique() -> None:
    """Every ``(domain, service, code)`` appears exactly once."""
    rows: list[dict[str, str]] = read_rows(CODES)
    keys: list[tuple[str, str, str]] = [
        (row["domain"], row["service"], row["code"]) for row in rows
    ]
    assert len(keys) == len(set(keys))


def test_vendor_codes_match_the_official_dictionaries() -> None:
    """Yellow has Helix (7); green has only the three LPEP providers."""
    rows: list[dict[str, str]] = read_rows(CODES)
    assert codes_for(rows, "vendor", "yellow") == {"1", "2", "6", "7"}
    assert codes_for(rows, "vendor", "green") == {"1", "2", "6"}


def test_ratecode_and_payment_type_codes_are_complete() -> None:
    """Both taxi services carry the full rate and payment enumerations."""
    rows: list[dict[str, str]] = read_rows(CODES)
    expected_rate: set[str] = {"1", "2", "3", "4", "5", "6", "99"}
    expected_payment: set[str] = {"0", "1", "2", "3", "4", "5", "6"}
    for service in ("yellow", "green"):
        assert codes_for(rows, "ratecode", service) == expected_rate
        assert codes_for(rows, "payment_type", service) == expected_payment


def test_sentinel_labels() -> None:
    """Flex Fare and null/unknown sentinels keep their official labels."""
    table: dict[tuple[str, str, str], str] = code_labels(read_rows(CODES))
    assert table[("payment_type", "yellow", "0")] == "Flex Fare trip"
    assert table[("ratecode", "yellow", "99")] == "Null/unknown"
    assert table[("vendor", "yellow", "7")] == "Helix"


def test_green_trip_type_and_hvfhs_licenses() -> None:
    """Green dispatch codes and the HVFHS 2019 license snapshot are present."""
    rows: list[dict[str, str]] = read_rows(CODES)
    assert codes_for(rows, "trip_type", "green") == {"1", "2"}
    assert codes_for(rows, "hvfhs_license", "fhvhv") == {
        "HV0002",
        "HV0003",
        "HV0004",
        "HV0005",
    }


def test_zone_lookup_shape_and_sentinels() -> None:
    """The zone lookup has ids 1-265, with 264/265 as unknown sentinels."""
    rows: list[dict[str, str]] = read_rows(ZONES)
    assert len(rows) == 265
    assert {row["LocationID"] for row in rows} == {str(number) for number in range(1, 266)}
    by_id: dict[str, dict[str, str]] = {row["LocationID"]: row for row in rows}
    assert by_id["264"]["Borough"] == "Unknown"
    assert by_id["264"]["Zone"] == "N/A"
    assert by_id["265"]["Zone"] == "Outside of NYC"
    assert by_id["1"]["Borough"] == "EWR"


def test_reference_rows_have_provenance() -> None:
    """Every code row names its source and revision date."""
    for row in read_rows(CODES):
        assert row["source"]
        assert row["as_of"]
