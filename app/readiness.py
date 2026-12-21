"""Run the dashboard SQL readiness probe and emit one structured log line.

The container runs this before starting Streamlit so a deploy can be checked
for SQL/authentication readiness independently of the Streamlit process
liveness endpoint (``/_stcore/health``). The probe only prints status,
category, timeout and a correlation reference; secrets and raw exceptions are
never emitted. When Render provides ``RENDER_GIT_COMMIT``, the line also
carries the deployed commit so the deploy workflow never matches a stale log
line from an earlier deploy.

Run with::

    uv run python app/readiness.py --timeout 10
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

APP_DIR: Path = Path(__file__).resolve().parent
if str(APP_DIR) not in sys.path:
    sys.path.insert(0, str(APP_DIR))

import streamlit_app  # noqa: E402


def _positive_timeout(value: str) -> int:
    """Parse a positive integer timeout in seconds.

    Args:
        value: Raw command-line value.

    Returns:
        The parsed positive integer.

    Raises:
        argparse.ArgumentTypeError: If the value is not a positive integer.
    """
    try:
        parsed: int = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("timeout must be a positive integer") from exc
    if parsed < 1:
        raise argparse.ArgumentTypeError("timeout must be at least 1 second")
    return parsed


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse readiness probe command-line arguments.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.

    Returns:
        Parsed arguments with ``timeout`` in seconds.
    """
    parser: argparse.ArgumentParser = argparse.ArgumentParser(
        description="Probe dashboard SQL and authentication readiness."
    )
    parser.add_argument(
        "--timeout",
        type=_positive_timeout,
        default=streamlit_app.READINESS_TIMEOUT_SECONDS,
        help="Connection and query timeout in seconds (default: 10).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Run the readiness probe and print one structured log line.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.

    Returns:
        ``0`` when the SQL endpoint is ready, ``1`` when it is not ready.
    """
    args: argparse.Namespace = parse_args(argv)
    result: streamlit_app.ReadinessResult = streamlit_app.readiness_probe(
        timeout_seconds=int(args.timeout)
    )
    line: str = result.log_line()
    commit: str = os.environ.get("RENDER_GIT_COMMIT", "").strip()
    if commit:
        line = f"{line} commit={commit}"
    print(line, flush=True)
    return 0 if result.ready else 1


if __name__ == "__main__":
    raise SystemExit(main())
