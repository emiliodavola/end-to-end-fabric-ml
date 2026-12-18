"""Single source of truth for the bulk ingestion window."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from month_utils import month_range

ROOT: Path = Path(__file__).resolve().parents[1]
WINDOW_PATH: Path = ROOT / "conf" / "window.json"


@dataclass(frozen=True)
class IngestionWindow:
    """Canonical inclusive bulk ingestion window.

    Attributes:
        start_month: First included month, as ``YYYY-MM``.
        end_month: Last included month, as ``YYYY-MM``.
    """

    start_month: str
    end_month: str


def load_window(path: Path | None = None) -> IngestionWindow:
    """Load and validate the canonical ingestion window.

    Args:
        path: Optional window config path; defaults to ``conf/window.json``.

    Returns:
        The validated ingestion window.

    Raises:
        OSError: If the window file cannot be read.
        ValueError: If the file is malformed or the month range is invalid.
    """
    target: Path = WINDOW_PATH if path is None else path
    with target.open(encoding="utf-8") as handle:
        raw: Any = json.load(handle)
    if not isinstance(raw, dict):
        raise ValueError(f"{target} must contain a JSON object")
    start: str = str(raw.get("start_month", "")).strip()
    end: str = str(raw.get("end_month", "")).strip()
    if not start or not end:
        raise ValueError(f"{target} requires start_month and end_month")
    month_range(start, end)
    return IngestionWindow(start_month=start, end_month=end)
