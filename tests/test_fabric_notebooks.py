"""Structural tests for the Fabric notebook Git serializations."""

from __future__ import annotations

from pathlib import Path

ROOT: Path = Path(__file__).resolve().parents[1]
NOTEBOOKS: list[Path] = sorted((ROOT / "fabric").rglob("notebook-content.py"))


def test_fabric_notebooks_keep_the_required_marker_layout() -> None:
    """Every notebook keeps the blank lines PyToIPynb requires."""
    assert NOTEBOOKS
    for path in NOTEBOOKS:
        lines: list[str] = path.read_text(encoding="utf-8").splitlines()
        assert lines[0] == "# Fabric notebook source", path
        assert "# META {" in lines, path
        assert "# META }" in lines, path
        cell_indexes: list[int] = []
        metadata_indexes: list[int] = []
        for index, line in enumerate(lines):
            if line.startswith("# CELL "):
                cell_indexes.append(index)
            if line.startswith("# METADATA "):
                metadata_indexes.append(index)
            if line.startswith(("# CELL ", "# METADATA ")):
                assert lines[index + 1] == "", f"{path}: blank line missing after {line!r}"
        assert cell_indexes, path
        assert metadata_indexes, path
        trailing_metadata: int = metadata_indexes[-1]
        assert trailing_metadata > cell_indexes[-1], path
        assert lines[trailing_metadata - 1] == "", f"{path}: missing blank before metadata"
        assert lines[trailing_metadata - 2] == "", f"{path}: need two blanks before metadata"


def test_no_generated_caches_under_fabric() -> None:
    """Item folders must not carry local Python caches into deployment."""
    caches: list[Path] = list((ROOT / "fabric").rglob("__pycache__"))
    bytecode: list[Path] = list((ROOT / "fabric").rglob("*.pyc"))
    assert not caches, caches
    assert not bytecode, bytecode
