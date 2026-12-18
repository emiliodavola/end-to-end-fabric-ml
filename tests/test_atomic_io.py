"""Tests for atomic generated-file writes."""

from __future__ import annotations

from pathlib import Path

import atomic_io
import pytest


def test_atomic_write_replaces_an_existing_file(tmp_path: Path) -> None:
    """A successful write replaces the destination with the full content.

    Args:
        tmp_path: Temporary directory fixture.
    """
    target: Path = tmp_path / "out.txt"
    target.write_text("old\n", encoding="utf-8")
    atomic_io.atomic_write_text(target, "new\n")
    assert target.read_text(encoding="utf-8") == "new\n"
    assert [path.name for path in tmp_path.iterdir()] == ["out.txt"]


def test_atomic_write_keeps_the_old_file_on_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failing replace leaves the destination intact and removes the temporary file.

    Args:
        tmp_path: Temporary directory fixture.
        monkeypatch: Pytest monkeypatch fixture.
    """
    target: Path = tmp_path / "out.txt"
    target.write_text("old\n", encoding="utf-8")

    def failing_replace(source: object, destination: object) -> None:
        """Raise the configured failure.

        Args:
            source: Value passed as ``source``.
            destination: Value passed as ``destination``.
        """
        raise OSError("replace failed")

    monkeypatch.setattr(atomic_io.os, "replace", failing_replace)
    with pytest.raises(OSError):
        atomic_io.atomic_write_text(target, "new\n")
    assert target.read_text(encoding="utf-8") == "old\n"
    assert [path.name for path in tmp_path.iterdir()] == ["out.txt"]
