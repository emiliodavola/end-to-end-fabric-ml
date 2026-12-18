"""Atomic text-file writes for generated repository artifacts.

Generated files (``conf/manifest.csv``, ``fabric/<profile>/parameter.yml`` and
the version snapshots) are written to a temporary sibling and moved into place
with :func:`os.replace`, so a mid-write failure never leaves a truncated file.
"""

from __future__ import annotations

import os
import tempfile
from pathlib import Path
from typing import Any


def atomic_write_text(path: Path, text: str) -> None:
    r"""Write ``text`` to ``path`` atomically as UTF-8 with ``\n`` newlines.

    Args:
        path: Destination file path.
        text: Full file content.

    Raises:
        OSError: If the temporary write or the atomic replace fails. The
            destination is left untouched and the temporary file is removed.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor: Any
    temporary_name: Any
    descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{path.name}.",
        suffix=".tmp",
        dir=str(path.parent),
    )
    temporary: Path = Path(temporary_name)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(text)
        os.replace(temporary, path)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise
