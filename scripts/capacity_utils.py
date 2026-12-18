"""Deterministic Fabric capacity selection shared by scripts.

Bootstrap and version snapshots must resolve the same capacity from the
same payload and explicit overrides; ambiguity is always an error.
"""

from __future__ import annotations

from typing import Any


def fabric_capacity_names(capacities: list[dict[str, Any]]) -> list[str]:
    """Return the sorted display names of the Fabric (``FTL*``/``F*``) capacities.

    Args:
        capacities: Raw capacity payloads from ``fab api -X get capacities``.

    Returns:
        The sorted unique display names.
    """
    names: list[str] = []
    for capacity in capacities:
        name: Any = capacity.get("displayName")
        sku: str = str(capacity.get("sku", ""))
        if name and sku.startswith(("FTL", "F")):
            names.append(str(name))
    return sorted(set(names))


def select_capacity(capacities: list[dict[str, Any]], configured: str, override: str | None) -> str:
    """Resolve the Fabric capacity display name deterministically.

    Args:
        capacities: Raw capacity payloads from ``fab api -X get capacities``.
        configured: The ``capacity`` value from the profile TOML.
        override: The ``FABRIC_CAPACITY`` environment value, if any.

    Returns:
        The capacity display name to use.

    Raises:
        SystemExit: If the requested capacity is unknown, none exists, or the
            automatic resolution is ambiguous.
    """
    candidates: list[str] = fabric_capacity_names(capacities)
    target: str = (override or configured or "").strip()
    if target and target.lower() != "auto":
        if target in candidates:
            return target
        available: str = ", ".join(candidates) or "none"
        raise SystemExit(f"Capacity {target!r} not found among Fabric capacities: {available}")
    if len(candidates) == 1:
        return candidates[0]
    if not candidates:
        raise SystemExit("No Fabric capacity (FTL* or F*) found")
    raise SystemExit(
        "Multiple Fabric capacities found; pin one explicitly with FABRIC_CAPACITY "
        "or the `capacity` key in the profile TOML (conf/<profile>.toml): " + ", ".join(candidates)
    )
