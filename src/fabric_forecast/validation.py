"""Pure validators for identifiers, lakehouse paths and gold configuration.

SQL table names, replay suffixes and labels, lakehouse paths and reset targets
are validated against strict allowlists before any destructive statement. The
dataplatform scripts and notebooks share these pure validators so their
contracts cannot drift.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from typing import Any
from urllib.parse import SplitResult, urlsplit

from fabric_forecast.config import (
    VALID_INTERVAL_METHODS,
    VALID_RECONCILIATIONS,
    VALID_SERVICES,
)
from fabric_forecast.timegrid import (
    DEFAULT_D_MAX_HOURS,
    DEFAULT_HORIZON_HOURS,
    month_range,
    parse_month,
)

IDENTIFIER_PATTERN: re.Pattern[str] = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
TABLE_NAME_PATTERN: re.Pattern[str] = re.compile(
    r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){0,3}$"
)
TABLE_SUFFIX_PATTERN: re.Pattern[str] = re.compile(r"^(?:_[A-Za-z0-9_]+)?$")
SLICE_LABEL_PATTERN: re.Pattern[str] = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{4}$")
PATH_COMPONENT_PATTERN: re.Pattern[str] = re.compile(r"^[A-Za-z0-9._-]+$")
RESET_TABLE_PATTERN: re.Pattern[str] = re.compile(
    r"^(?:bronze_(?:yellow|green|fhv|fhvhv)(?:_\d{4}_\d{2})?|bronze_ingest_log)$"
)
MANIFEST_URL_HOST: str = "d37ci6vzurychx.cloudfront.net"
MANIFEST_URL_PATH_PREFIX: str = "/trip-data/"
MODEL_URI_PATTERN: re.Pattern[str] = re.compile(
    r"^models:/[A-Za-z0-9_][A-Za-z0-9_.-]*"
    r"(?:/[A-Za-z0-9_][A-Za-z0-9_.-]*|@[A-Za-z0-9_][A-Za-z0-9_.-]*)$"
)

__all__: list[str] = [
    "IDENTIFIER_PATTERN",
    "MANIFEST_URL_HOST",
    "MANIFEST_URL_PATH_PREFIX",
    "MODEL_URI_PATTERN",
    "PATH_COMPONENT_PATTERN",
    "RESET_TABLE_PATTERN",
    "SLICE_LABEL_PATTERN",
    "TABLE_NAME_PATTERN",
    "TABLE_SUFFIX_PATTERN",
    "VALID_SERVICES",
    "validate_gold_config",
    "validate_identifier",
    "validate_interval_method",
    "validate_manifest_url",
    "validate_model_uri",
    "validate_path_component",
    "validate_reconciliation",
    "validate_relative_path",
    "validate_reset_table",
    "validate_service",
    "validate_slice_label",
    "validate_table_name",
    "validate_table_suffix",
    "validate_year_month",
]


def validate_identifier(value: str, *, kind: str = "identifier") -> str:
    """Validate a plain SQL identifier against a strict allowlist pattern.

    Args:
        value: Candidate identifier.
        kind: Human-readable identifier kind for error messages.

    Returns:
        The unchanged identifier.

    Raises:
        ValueError: If the identifier contains unsafe characters.
    """
    text: str = str(value).strip()
    if not IDENTIFIER_PATTERN.fullmatch(text):
        raise ValueError(f"invalid {kind}: {value!r}")
    return text


def validate_table_name(value: str) -> str:
    """Validate a table reference (plain or schema-qualified identifier).

    Args:
        value: Candidate table name.

    Returns:
        The unchanged table name.

    Raises:
        ValueError: If the table name contains unsafe characters.
    """
    text: str = str(value).strip()
    if not TABLE_NAME_PATTERN.fullmatch(text):
        raise ValueError(f"invalid table name: {value!r}")
    return text


def validate_table_suffix(value: str) -> str:
    """Validate a replay table suffix (empty or underscore-prefixed identifier).

    Args:
        value: Candidate suffix.

    Returns:
        The unchanged suffix.

    Raises:
        ValueError: If the suffix contains unsafe characters.
    """
    text: str = str(value).strip()
    if not TABLE_SUFFIX_PATTERN.fullmatch(text):
        raise ValueError(f"invalid table suffix: {value!r}")
    return text


def validate_service(value: str) -> str:
    """Validate a service/channel name against the known allowlist.

    Args:
        value: Candidate service name.

    Returns:
        The lower-cased service name.

    Raises:
        ValueError: If the service is not one of the four channels.
    """
    text: str = str(value).strip().lower()
    if text not in VALID_SERVICES:
        raise ValueError(f"invalid service: {value!r}")
    return text


def validate_reconciliation(value: str) -> str:
    """Validate a reconciliation method against the configured allowlist.

    Args:
        value: Candidate reconciliation method.

    Returns:
        The trimmed reconciliation method.

    Raises:
        ValueError: If the method is not one of the configured allowlist.
    """
    text: str = str(value).strip()
    if text not in VALID_RECONCILIATIONS:
        raise ValueError(
            f"invalid reconciliation method: {value!r}; expected one of {VALID_RECONCILIATIONS}"
        )
    return text


def validate_interval_method(value: str) -> str:
    """Validate an interval method against the configured allowlist.

    Args:
        value: Candidate interval method.

    Returns:
        The trimmed interval method.

    Raises:
        ValueError: If the method is not one of the configured allowlist.
    """
    text: str = str(value).strip()
    if text not in VALID_INTERVAL_METHODS:
        raise ValueError(
            f"invalid interval method: {value!r}; expected one of {VALID_INTERVAL_METHODS}"
        )
    return text


def validate_model_uri(value: str, *, registered_model: str | None = None) -> str:
    """Validate an MLflow model URI against the expected registry pattern.

    Accepted URIs reference a registered model as
    ``models:/<registered>/<version-or-stage>`` or
    ``models:/<registered>@<alias>``.

    Args:
        value: Candidate model URI.
        registered_model: Optional expected registered model name.

    Returns:
        The trimmed model URI.

    Raises:
        ValueError: If the URI is malformed or names a different registered
            model than expected.
    """
    text: str = str(value).strip()
    if not MODEL_URI_PATTERN.fullmatch(text):
        raise ValueError(
            f"invalid model uri: {value!r}; expected models:/<registered>/<version-or-stage>"
        )
    if registered_model is not None:
        expected: str = str(registered_model).strip()
        name: str = text[len("models:/") :].replace("@", "/", 1).split("/", 1)[0]
        if not expected or name != expected:
            raise ValueError(
                f"invalid model uri: {value!r}; expected registered model {expected!r}"
            )
    return text


def validate_slice_label(value: str) -> str:
    """Validate a replay slot label (``YYYY-MM-DDTHHMM``).

    Args:
        value: Candidate label.

    Returns:
        The unchanged label.

    Raises:
        ValueError: If the label is malformed.
    """
    text: str = str(value).strip()
    if not SLICE_LABEL_PATTERN.fullmatch(text):
        raise ValueError(f"invalid slice label: {value!r}")
    return text


def validate_year_month(value: str) -> str:
    """Validate a strict ``YYYY-MM`` manifest month key.

    Args:
        value: Candidate month key.

    Returns:
        The unchanged month key.

    Raises:
        ValueError: If the value is not a valid ``YYYY-MM`` month.
    """
    text: str = str(value)
    parse_month(text)
    return text


def validate_manifest_url(value: str) -> str:
    """Validate a manifest URL against the fixed NYC TLC CloudFront location.

    Args:
        value: Candidate download URL.

    Returns:
        The unchanged URL.

    Raises:
        ValueError: If the scheme, host, path prefix, filename or URL extras
            do not match the fixed CloudFront trip-data location.
    """
    text: str = str(value).strip()
    parts: SplitResult = urlsplit(text)
    if parts.scheme != "https" or parts.netloc != MANIFEST_URL_HOST:
        raise ValueError(f"invalid manifest url: {value!r}")
    if parts.query or parts.fragment or "?" in text or "#" in text:
        raise ValueError(f"invalid manifest url: {value!r}")
    if not parts.path.startswith(MANIFEST_URL_PATH_PREFIX):
        raise ValueError(f"invalid manifest url: {value!r}")
    filename: str = parts.path[len(MANIFEST_URL_PATH_PREFIX) :]
    try:
        validate_path_component(filename)
    except ValueError as exc:
        raise ValueError(f"invalid manifest url: {value!r}") from exc
    return text


def validate_path_component(value: str) -> str:
    """Validate one relative lakehouse path component (no traversal/separators).

    Args:
        value: Candidate component such as a service or slot label.

    Returns:
        The unchanged component.

    Raises:
        ValueError: If the component is empty, traverses or contains separators.
    """
    text: str = str(value).strip()
    if text in ("", ".", "..") or not PATH_COMPONENT_PATTERN.fullmatch(text):
        raise ValueError(f"invalid path component: {value!r}")
    return text


def validate_relative_path(value: str) -> str:
    """Validate a relative lakehouse path with safe components.

    Args:
        value: Candidate relative path such as ``Files/_replay``.

    Returns:
        The unchanged relative path.

    Raises:
        ValueError: If the path is absolute, contains traversal or unsafe characters.
    """
    text: str = str(value).strip()
    if not text or text.startswith(("/", "\\")) or "\\" in text or ":" in text:
        raise ValueError(f"invalid relative path: {value!r}")
    parts: list[str] = text.split("/")
    for part in parts:
        validate_path_component(part)
    return text


def validate_reset_table(value: str) -> str:
    """Validate a table name allowed in ``reset_tables``.

    Args:
        value: Candidate bronze/log table name.

    Returns:
        The unchanged table name.

    Raises:
        ValueError: If the table is not an allowed bronze/log reset target.
    """
    text: str = str(value).strip()
    if not RESET_TABLE_PATTERN.fullmatch(text):
        raise ValueError(f"invalid reset table: {value!r}")
    return text


def validate_gold_config(
    config: Mapping[str, Any],
    window: Mapping[str, Any],
) -> dict[str, Any]:
    """Validate and normalise the gold builder configuration.

    Args:
        config: Parsed ``conf/gold.json`` mapping.
        window: Canonical window mapping with ``start_month`` and ``end_month``.

    Returns:
        A normalised mapping with a concrete service list, validated months and
        integer horizon/``D_max`` values.

    Raises:
        ValueError: If a service, month, horizon or ``D_max`` is invalid.
    """
    raw_services: Any = config.get("services") or []
    services: list[str] = []
    for service in raw_services:
        name: str = str(service).strip()
        if not name:
            continue
        if name not in VALID_SERVICES:
            raise ValueError(f"unknown service: {name!r}")
        if name not in services:
            services.append(name)
    if not services:
        services = list(VALID_SERVICES)

    window_mapping: Mapping[str, Any] = window
    start_month: str = str(window_mapping.get("start_month", "")).strip()
    end_month: str = str(window_mapping.get("end_month", "")).strip()
    if not start_month or not end_month:
        raise ValueError("window requires start_month and end_month")
    month_range(start_month, end_month)

    horizon_hours: int = int(config.get("horizon_hours", DEFAULT_HORIZON_HOURS))
    d_max_hours: int = int(config.get("d_max_hours", DEFAULT_D_MAX_HOURS))
    if horizon_hours <= 0:
        raise ValueError("horizon_hours must be positive")
    if d_max_hours < 0:
        raise ValueError("d_max_hours must be non-negative")

    return {
        "services": services,
        "start_month": start_month,
        "end_month": end_month,
        "horizon_hours": horizon_hours,
        "d_max_hours": d_max_hours,
        "reset_tables": bool(config.get("reset_tables", False)),
    }
