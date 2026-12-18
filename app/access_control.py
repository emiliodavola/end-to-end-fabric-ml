"""Optional access control for the public Streamlit dashboard.

Credentials come from the environment and are never committed:

* ``DASHBOARD_USERNAME``: allowed login name.
* ``DASHBOARD_PASSWORD_HASH``: PBKDF2-HMAC-SHA256 hash in the format
  ``pbkdf2_sha256$<iterations>$<salt_hex>$<digest_hex>``.

When both variables are unset the dashboard stays public and logs a startup
warning. When only one is set or the hash is malformed the gate fails closed.
Generate a hash interactively with ``uv run python app/access_control.py --hash``.
"""

from __future__ import annotations

import argparse
import getpass
import hashlib
import hmac
import os
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

PBKDF2_ALGORITHM: str = "pbkdf2_sha256"
PBKDF2_ITERATIONS: int = 600_000
PBKDF2_MAX_ITERATIONS: int = 10_000_000
SALT_BYTES: int = 16
DIGEST_BYTES: int = 32
_USERNAME_ENV: str = "DASHBOARD_USERNAME"
_PASSWORD_HASH_ENV: str = "DASHBOARD_PASSWORD_HASH"


@dataclass(frozen=True)
class AccessConfig:
    """Resolved dashboard access-control configuration.

    Attributes:
        auth_required: Whether a login gate is required (including misconfigured
            configurations that fail closed).
        username: Configured username, when valid and present.
        password_hash: Validated PBKDF2 hash, when configured.
        error: Sanitized configuration error message, or ``None`` when valid.
    """

    auth_required: bool
    username: str | None = None
    password_hash: str | None = None
    error: str | None = None


def _parse_hash(stored_hash: str) -> tuple[int, bytes, bytes] | None:
    """Parse a stored PBKDF2 hash string.

    Args:
        stored_hash: Hash in ``pbkdf2_sha256$<iterations>$<salt_hex>$<digest_hex>`` format.

    Returns:
        ``(iterations, salt, digest)`` or ``None`` when malformed.
    """
    parts: list[str] = stored_hash.split("$")
    if len(parts) != 4 or parts[0] != PBKDF2_ALGORITHM:
        return None
    try:
        iterations: int = int(parts[1])
        salt: bytes = bytes.fromhex(parts[2])
        expected: bytes = bytes.fromhex(parts[3])
    except ValueError:
        return None
    if iterations < 1 or iterations > PBKDF2_MAX_ITERATIONS:
        return None
    if not salt or not expected:
        return None
    return iterations, salt, expected


def hash_password(
    password: str,
    *,
    iterations: int = PBKDF2_ITERATIONS,
    salt: bytes | None = None,
) -> str:
    """Hash a password for ``DASHBOARD_PASSWORD_HASH``.

    Args:
        password: Plaintext password to hash; must not be empty.
        iterations: PBKDF2 iteration count; defaults to :data:`PBKDF2_ITERATIONS`.
        salt: Optional explicit salt for deterministic tests; random when omitted.

    Returns:
        The encoded ``pbkdf2_sha256$...`` hash string.

    Raises:
        ValueError: If the password is empty, the iteration count is out of
            range or the provided salt is empty.
    """
    if not password:
        raise ValueError("password must not be empty")
    if iterations < 1 or iterations > PBKDF2_MAX_ITERATIONS:
        raise ValueError(f"iterations must be between 1 and {PBKDF2_MAX_ITERATIONS}")
    salt_bytes: bytes = salt if salt is not None else os.urandom(SALT_BYTES)
    if not salt_bytes:
        raise ValueError("salt must not be empty")
    digest: bytes = hashlib.pbkdf2_hmac(
        "sha256",
        password.encode("utf-8"),
        salt_bytes,
        iterations,
        dklen=DIGEST_BYTES,
    )
    return f"{PBKDF2_ALGORITHM}${iterations}${salt_bytes.hex()}${digest.hex()}"


def verify_password(password: str, stored_hash: str) -> bool:
    """Verify a password against a stored PBKDF2 hash in constant time.

    Args:
        password: Candidate plaintext password.
        stored_hash: Encoded hash string.

    Returns:
        ``True`` only when the password matches a valid stored hash.
    """
    if not password:
        return False
    parsed: tuple[int, bytes, bytes] | None = _parse_hash(stored_hash)
    if parsed is None:
        return False
    iterations: Any
    salt: Any
    expected: Any
    iterations, salt, expected = parsed
    digest: bytes = hashlib.pbkdf2_hmac(
        "sha256",
        password.encode("utf-8"),
        salt,
        iterations,
        dklen=len(expected),
    )
    return hmac.compare_digest(digest, expected)


def load_access_config(environ: Mapping[str, str] | None = None) -> AccessConfig:
    """Resolve dashboard access-control environment variables.

    Args:
        environ: Optional environment mapping; defaults to ``os.environ``.

    Returns:
        The access configuration; misconfigured states fail closed with a
        sanitized error message.
    """
    source: Mapping[str, str] = os.environ if environ is None else environ
    username: str = str(source.get(_USERNAME_ENV, "")).strip()
    stored_hash: str = str(source.get(_PASSWORD_HASH_ENV, "")).strip()
    if not username and not stored_hash:
        return AccessConfig(auth_required=False)
    if not username or not stored_hash:
        return AccessConfig(
            auth_required=True,
            error=(
                "Dashboard access control is misconfigured: set both "
                "DASHBOARD_USERNAME and DASHBOARD_PASSWORD_HASH."
            ),
        )
    if _parse_hash(stored_hash) is None:
        return AccessConfig(
            auth_required=True,
            username=username,
            error=(
                "Dashboard access control is misconfigured: DASHBOARD_PASSWORD_HASH "
                "must be a valid pbkdf2_sha256 hash (generate it with "
                "`python app/access_control.py --hash`)."
            ),
        )
    return AccessConfig(
        auth_required=True,
        username=username,
        password_hash=stored_hash,
    )


def verify_credentials(username: str, password: str, config: AccessConfig) -> bool:
    """Check submitted credentials against a required, valid configuration.

    Args:
        username: Submitted username.
        password: Submitted plaintext password.
        config: Resolved access configuration.

    Returns:
        ``True`` only when authentication is required, configured and matches.
    """
    if not config.auth_required or config.error is not None:
        return False
    if config.username is None or config.password_hash is None:
        return False
    username_ok: bool = hmac.compare_digest(
        username.encode("utf-8"), config.username.encode("utf-8")
    )
    password_ok: bool = verify_password(password, config.password_hash)
    return bool(username_ok and password_ok)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse access-control utility arguments.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.

    Returns:
        Parsed arguments with ``hash`` and ``iterations``.
    """
    parser: argparse.ArgumentParser = argparse.ArgumentParser(
        description="Generate a DASHBOARD_PASSWORD_HASH for the dashboard."
    )
    parser.add_argument(
        "--hash",
        action="store_true",
        help="Prompt for a password and print its pbkdf2_sha256 hash.",
    )
    parser.add_argument(
        "--iterations",
        type=int,
        default=PBKDF2_ITERATIONS,
        help=f"PBKDF2 iterations (default: {PBKDF2_ITERATIONS}).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Run the password-hash helper.

    Args:
        argv: Argument list; defaults to ``sys.argv[1:]``.

    Returns:
        ``0`` on success, ``2`` for invalid input or missing ``--hash``.
    """
    args: argparse.Namespace = parse_args(argv)
    if not args.hash:
        sys.stderr.write("pass --hash to generate DASHBOARD_PASSWORD_HASH\n")
        return 2
    password: str = getpass.getpass("Dashboard password: ")
    try:
        stored_hash: str = hash_password(password, iterations=int(args.iterations))
    except ValueError as exc:
        sys.stderr.write(f"{exc}\n")
        return 2
    print(stored_hash)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
