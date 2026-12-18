"""Parity tests for the shared month helpers."""

from __future__ import annotations

from datetime import datetime

import gold_helpers
import manifest
import month_utils
import pytest
import replay_split


def test_manifest_and_gold_reuse_the_single_month_range() -> None:
    """Manifest and gold helpers share the canonical month parser."""
    assert month_utils.parse_month("2026-07") == (2026, 7)
    assert manifest.month_range("2025-11", "2026-02") == month_utils.month_range(
        "2025-11", "2026-02"
    )
    assert gold_helpers.month_range("2025-11", "2026-02") == month_utils.month_range(
        "2025-11", "2026-02"
    )
    assert gold_helpers.parse_month("2026-07") == (2026, 7)


def test_replay_month_helpers_reuse_the_shared_parser() -> None:
    """Previous-month and half-open bounds agree with the shared parser."""
    assert replay_split.previous_month("2026-08") == month_utils.previous_month("2026-08")
    first: datetime
    last: datetime
    first, last = replay_split.month_bounds("2026-12")
    assert (first, last) == (datetime(2026, 12, 1), datetime(2027, 1, 1))


def test_shared_month_parser_rejects_malformed_values() -> None:
    """Malformed or reversed months raise ValueError consistently."""
    for value in ("2026-8", "2026-13", "2026-00", "bad", ""):
        with pytest.raises(ValueError):
            month_utils.parse_month(value)
    with pytest.raises(ValueError):
        month_utils.month_range("2026-02", "2026-01")
