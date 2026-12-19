"""Tests for the AGENTS.md rules 8-9 conventions checker."""

from __future__ import annotations

from pathlib import Path

import check_conventions

ROOT: Path = Path(__file__).resolve().parents[1]


def _write_source(root: Path, relative: str, source: str) -> Path:
    """Write a temporary Python source file under a repository root.

    Args:
        root: Temporary repository root.
        relative: Repository-relative destination path.
        source: File content to write.

    Returns:
        The absolute path of the written file.
    """
    target: Path = root / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(source, encoding="utf-8")
    return target


def test_repository_passes_conventions() -> None:
    """The committed repository satisfies the documented rules."""
    errors: list[str] = check_conventions.check_repository(ROOT)
    assert errors == []


def test_clean_module_passes(tmp_path: Path) -> None:
    """A module with full docstrings and annotations produces no violations.

    Args:
        tmp_path: Temporary repository directory.
    """
    source: str = '''"""Clean module."""

from __future__ import annotations

VALUE: int = 1


def add(left: int, right: int) -> int:
    """Add two numbers.

    Args:
        left: First addend.
        right: Second addend.

    Returns:
        The sum.
    """
    total: int = left + right
    return total


class Box:
    """A box with one value."""

    size: int = 0
'''
    path: Path = _write_source(tmp_path, "clean.py", source)
    errors: list[str] = check_conventions.check_file(path, tmp_path)
    assert errors == []


def test_missing_docstrings_sections_and_annotations_are_reported(tmp_path: Path) -> None:
    """Missing sections, docstrings and annotations are all reported.

    Args:
        tmp_path: Temporary repository directory.
    """
    source: str = '''"""Broken module."""


class Empty:
    pass


def add(value: int) -> int:
    """One-line summary."""
    result = value + 1
    return result


def untyped(value):
    """Missing annotations and docstring sections."""
    return value
'''
    path: Path = _write_source(tmp_path, "broken.py", source)
    errors: list[str] = check_conventions.check_file(path, tmp_path)
    joined: str = "\n".join(errors)
    assert "class Empty has no docstring" in joined
    assert "function add docstring lacks Args section" in joined
    assert "function add docstring lacks Returns section" in joined
    assert "assigned name result has no type annotation" in joined
    assert "function untyped has no return annotation" in joined
    assert "parameter value of untyped has no type annotation" in joined


def test_missing_module_docstring_is_reported(tmp_path: Path) -> None:
    """A regular module without a docstring is rejected.

    Args:
        tmp_path: Temporary repository directory.
    """
    source: str = "VALUE: int = 1\n"
    path: Path = _write_source(tmp_path, "nodoc.py", source)
    errors: list[str] = check_conventions.check_file(path, tmp_path)
    assert "module has no docstring" in "\n".join(errors)


def test_enum_members_do_not_need_annotations(tmp_path: Path) -> None:
    """Enum members cannot be annotated in Python and stay exempt.

    Args:
        tmp_path: Temporary repository directory.
    """
    source: str = '''"""Enum module."""

from enum import StrEnum


class Mode(StrEnum):
    """Allowed modes."""

    FAST = "fast"
'''
    path: Path = _write_source(tmp_path, "modes.py", source)
    errors: list[str] = check_conventions.check_file(path, tmp_path)
    assert errors == []


def test_notebook_allows_minimal_imports_and_reports_definitions(tmp_path: Path) -> None:
    """Minimal notebooks pass; function, async and class definitions are rejected.

    Args:
        tmp_path: Temporary repository directory.
    """
    clean_source: str = '''"""Run the notebook."""

from fabric_forecast.validation import validate_table_name

TABLE: str = validate_table_name("silver_trips")
value: int = 1
'''
    clean: Path = _write_source(
        tmp_path, "fabric/Sample.Notebook/notebook-content.py", clean_source
    )
    assert check_conventions.check_file(clean, tmp_path) == []

    broken_source: str = '''def helper() -> None:
    """Not allowed in a notebook."""
    value: int = 1
    print(value)


async def async_helper() -> None:
    """Not allowed in a notebook."""


class LocalThing:
    """Not allowed in a notebook."""

    def nested(self) -> None:
        """Also rejected."""
'''
    broken: Path = _write_source(
        tmp_path, "fabric/Other.Notebook/notebook-content.py", broken_source
    )
    errors: list[str] = check_conventions.check_file(broken, tmp_path)
    joined: str = "\n".join(errors)
    assert "notebook must not define function helper" in joined
    assert "notebook must not define function async_helper" in joined
    assert "notebook must not define class LocalThing" in joined
    assert "notebook must not define function nested" in joined
