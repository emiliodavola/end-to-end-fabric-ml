"""Atomic JSON and text writes plus validated loads for runtime artifacts.

Runtime notebooks and scripts persist summary, progress, ledger, validation
and maintenance artifacts under the lakehouse ``Files`` area. Writes go to a
same-directory temporary file and are moved into place with :func:`os.replace`
so a mid-write crash never leaves a truncated file at the target path. Readers
validate the expected JSON shape and raise a classified error for corrupt or
wrong-shaped artifacts.
"""

from __future__ import annotations

import json
import os
import tempfile
from collections.abc import Sequence
from pathlib import Path
from typing import Any

__all__: list[str] = [
    "JsonArtifactError",
    "atomic_write_json",
    "atomic_write_text",
    "load_json_object",
    "parse_json_object",
]


class JsonArtifactError(ValueError):
    """Classified failure for a corrupt, unreadable or wrongly shaped artifact.

    Attributes:
        source: Artifact path or label that failed validation.
        kind: Failure category: ``corrupt``, ``shape`` or ``serialise``.
        detail: Concise human-readable explanation of the failure.
    """

    def __init__(self, source: str, kind: str, detail: str) -> None:
        """Build a classified JSON artifact error.

        Args:
            source: Artifact path or label.
            kind: Failure category.
            detail: Concise explanation of the failure.
        """
        self.source: str = source
        self.kind: str = kind
        self.detail: str = detail
        if kind == "corrupt":
            prefix: str = f"corrupt JSON artifact {source}"
        elif kind == "shape":
            prefix = f"invalid JSON shape for artifact {source}"
        else:
            prefix = f"invalid JSON artifact {source}"
        super().__init__(f"{prefix}: {detail}")


def atomic_write_text(path: str | os.PathLike[str], text: str) -> None:
    r"""Write ``text`` to ``path`` atomically as UTF-8 with ``\n`` newlines.

    The content is written to a temporary sibling in the target directory so
    the rename stays on the same filesystem, then moved into place with
    :func:`os.replace`. On Fabric ``Files`` mounts (OneLake FUSE) the
    same-directory rename is the supported atomic replace; if the platform
    rejects it, the destination is left untouched and the temporary file is
    removed.

    Args:
        path: Destination file path.
        text: Full file content.

    Raises:
        OSError: If the temporary write or the atomic replace fails. The
            destination is left untouched and the temporary file is removed.
    """
    target: Path = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    descriptor: int
    temporary_name: str
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{target.name}.",
        suffix=".tmp",
        dir=str(target.parent),
    )
    temporary: Path = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(text)
        os.replace(temporary, target)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def atomic_write_json(
    path: str | os.PathLike[str],
    payload: Any,
    *,
    indent: int | None = 2,
) -> None:
    """Serialise ``payload`` as UTF-8 JSON and write it atomically.

    Non-ASCII characters are kept literal (``ensure_ascii=False``) and values
    that are not natively JSON-serialisable fall back to ``str`` so datetimes
    and timestamps in summaries persist deterministically.

    Args:
        path: Destination file path.
        payload: JSON-ready value (mapping, sequence or scalar).
        indent: Indentation width; ``None`` writes compact JSON.

    Returns:
        None.

    Raises:
        JsonArtifactError: If the payload cannot be serialised to JSON.
        OSError: If the atomic write or replace fails; the destination is left
            untouched and the temporary file is removed.
    """
    try:
        text: str = json.dumps(payload, indent=indent, default=str, ensure_ascii=False)
    except (TypeError, ValueError) as exc:
        raise JsonArtifactError(str(path), "serialise", f"cannot serialise payload: {exc}") from exc
    atomic_write_text(path, text)


def parse_json_object(
    text: str,
    *,
    source: str = "<json>",
    required_keys: Sequence[str] = (),
) -> dict[str, Any]:
    """Parse JSON text and validate that it is an object with required keys.

    Args:
        text: JSON document text.
        source: Artifact label used in error messages.
        required_keys: Keys that must exist in the parsed object.

    Returns:
        The parsed JSON object mapping.

    Raises:
        JsonArtifactError: If the text is not valid JSON, is not a JSON
            object, or misses a required key.
    """
    try:
        parsed: Any = json.loads(text)
    except json.JSONDecodeError as exc:
        detail: str = f"{exc.msg} (line {exc.lineno}, column {exc.colno})"
        raise JsonArtifactError(source, "corrupt", detail) from exc
    if not isinstance(parsed, dict):
        raise JsonArtifactError(
            source,
            "shape",
            f"expected a JSON object, got {type(parsed).__name__}",
        )
    mapping: dict[str, Any] = dict(parsed)
    missing: list[str] = [key for key in required_keys if key not in mapping]
    if missing:
        raise JsonArtifactError(
            source,
            "shape",
            f"missing required keys: {', '.join(missing)}",
        )
    return mapping


def load_json_object(
    path: str | os.PathLike[str],
    *,
    source: str | None = None,
    required_keys: Sequence[str] = (),
) -> dict[str, Any]:
    """Read and validate a JSON object from a file.

    The file is read as UTF-8; a missing path raises :class:`FileNotFoundError`
    so callers can preserve their absence semantics. Invalid UTF-8, malformed
    JSON and wrong shapes raise :class:`JsonArtifactError` naming the artifact.

    Args:
        path: File path to read.
        source: Optional artifact label for error messages; defaults to the
            string form of ``path``.
        required_keys: Keys that must exist in the parsed object.

    Returns:
        The parsed JSON object mapping.

    Raises:
        FileNotFoundError: If ``path`` does not exist.
        JsonArtifactError: If the bytes are not UTF-8, are not valid JSON, are
            not a JSON object, or miss a required key.
    """
    artifact: str = str(path) if source is None else source
    raw: bytes = Path(path).read_bytes()
    try:
        text: str = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise JsonArtifactError(artifact, "corrupt", f"not valid UTF-8: {exc}") from exc
    return parse_json_object(text, source=artifact, required_keys=required_keys)
