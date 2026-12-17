"""Tests that the justfile only wraps implemented scripts."""

from __future__ import annotations

from pathlib import Path

ROOT: Path = Path(__file__).resolve().parents[1]
JUSTFILE: Path = ROOT / "justfile"


def test_justfile_references_existing_scripts() -> None:
    """Every wrapped script exists."""
    text: str = JUSTFILE.read_text(encoding="utf-8")
    for name in (
        "bootstrap.py",
        "deploy.py",
        "status.py",
        "destroy.py",
        "destroy_all.py",
        "versions.py",
    ):
        assert f"scripts/{name}" in text
        assert (ROOT / "scripts" / name).is_file()


def test_justfile_does_not_advertise_unimplemented_scripts() -> None:
    """Ingest and replay stay out until their scripts exist."""
    text: str = JUSTFILE.read_text(encoding="utf-8")
    assert "scripts/ingest.py" not in text
    assert "scripts/replay.py" not in text
