"""Load and validate ``conf/forecast.json``.

The configuration is the single source of truth for the split schemes, the
rolling-origin cross-validation, the selection rule and the tuning budgets. It
is uploaded to ``lh_analytics/Files/_config/forecast.json``; the notebook reads
it from there. The validation here is deliberately strict: a silent fallback in
a forecast job produces a plausible but wrong product.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

VALID_SERVICES: tuple[str, ...] = ("yellow", "green", "fhv", "fhvhv")
VALID_LEVELS: tuple[str, ...] = ("hour", "day", "week")
VALID_RECONCILIATIONS: tuple[str, ...] = ("bottom_up", "mint_ols")
VALID_CV_MODES: tuple[str, ...] = ("rolling",)
VALID_INTERVAL_METHODS: tuple[str, ...] = ("legacy", "origin_bootstrap_v1")
REQUIRED_TUNING_BUDGETS: tuple[str, ...] = ("smoke", "full")
PRODUCT_HORIZON_HOURS: int = 168
D_MAX_HOURS: int = 2


@dataclass(frozen=True)
class SplitScheme:
    """One train/validation/test split scheme.

    The months are inclusive ``YYYY-MM`` strings; the windows must not overlap.
    """

    name: str
    train_start: str
    train_end: str
    val_start: str
    val_end: str
    test_start: str
    test_end: str


@dataclass(frozen=True)
class CrossValidation:
    """Rolling-origin cross-validation settings for selection and intervals."""

    n_windows: int
    step_size: int
    mode: str


@dataclass(frozen=True)
class IntervalCalibration:
    """Origin-bootstrap interval calibration settings (#70)."""

    method: str
    origins: int
    refit_weeks: int
    samples: int
    seed: int
    min_origins: int
    holdout_fraction: float


@dataclass(frozen=True)
class Selection:
    """Which schemes, metrics and reconciliation methods selection compares."""

    schemes: tuple[str, ...]
    primary_metric: str
    levels: tuple[str, ...]
    reconciliation: tuple[str, ...]


@dataclass(frozen=True)
class TuningBudget:
    """One Optuna budget for ``AutoMLForecast.fit``."""

    num_samples: int
    timeout_s: int
    n_windows: int


@dataclass(frozen=True)
class ForecastConfig:
    """Validated forecast configuration."""

    services: tuple[str, ...]
    freq: str
    season_length: int
    d_max_hours: int
    raw_steps: int
    product_horizon: int
    max_missing_hours: int
    intervals: tuple[int, ...]
    interval_calibration: IntervalCalibration
    cv: CrossValidation
    selection: Selection
    splits: dict[str, SplitScheme]
    tuning: dict[str, TuningBudget]


def _mapping(raw: Mapping[str, Any], key: str) -> Mapping[str, Any]:
    """Return a required mapping value.

    Args:
        raw: Parent mapping.
        key: Required key.

    Returns:
        The nested mapping.

    Raises:
        ValueError: If the key is missing or is not a mapping.
    """
    value: Any = raw.get(key)
    if not isinstance(value, Mapping):
        raise ValueError(f"'{key}' must be an object")
    return value


def _positive_int(raw: Mapping[str, Any], key: str) -> int:
    """Return a required positive integer.

    Args:
        raw: Parent mapping.
        key: Required key.

    Returns:
        The integer value.

    Raises:
        ValueError: If the key is missing, not an integer or not positive.
    """
    value: Any = raw.get(key)
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise ValueError(f"'{key}' must be a positive integer")
    return value


def _month_order(first: str, second: str) -> bool:
    """Return whether an inclusive ``YYYY-MM`` range is non-empty.

    Args:
        first: Start month.
        second: End month.

    Returns:
        ``True`` when ``first <= second`` lexicographically.
    """
    return first <= second


def _parse_split(name: str, raw: Mapping[str, Any]) -> SplitScheme:
    """Parse and validate one split scheme.

    Args:
        name: Scheme key.
        raw: Scheme mapping.

    Returns:
        The validated scheme.

    Raises:
        ValueError: If a window is missing, empty or overlaps the next one.
    """
    keys: tuple[str, ...] = (
        "train_start",
        "train_end",
        "val_start",
        "val_end",
        "test_start",
        "test_end",
    )
    values: dict[str, str] = {}
    for key in keys:
        value: Any = raw.get(key)
        if not isinstance(value, str) or not value:
            raise ValueError(f"split '{name}' is missing '{key}'")
        values[key] = value
    scheme: SplitScheme = SplitScheme(name=name, **values)
    if not _month_order(scheme.train_start, scheme.train_end):
        raise ValueError(f"split '{name}': train_start is after train_end")
    if not _month_order(scheme.val_start, scheme.val_end):
        raise ValueError(f"split '{name}': val_start is after val_end")
    if not _month_order(scheme.test_start, scheme.test_end):
        raise ValueError(f"split '{name}': test_start is after test_end")
    if scheme.train_end >= scheme.val_start:
        raise ValueError(f"split '{name}': train overlaps val")
    if scheme.val_end >= scheme.test_start:
        raise ValueError(f"split '{name}': val overlaps test")
    return scheme


def _parse_budget(name: str, raw: Mapping[str, Any]) -> TuningBudget:
    """Parse one tuning budget.

    Args:
        name: Budget key.
        raw: Budget mapping.

    Returns:
        The validated budget.
    """
    return TuningBudget(
        num_samples=_positive_int(raw, "num_samples"),
        timeout_s=_positive_int(raw, "timeout_s"),
        n_windows=_positive_int(raw, "n_windows"),
    )


def parse_forecast_config(raw: Mapping[str, Any]) -> ForecastConfig:
    """Validate a raw forecast configuration mapping.

    Args:
        raw: Parsed ``conf/forecast.json`` content.

    Returns:
        The validated configuration.

    Raises:
        ValueError: If any required value is missing or inconsistent.
    """
    services_raw: Any = raw.get("services", [])
    if not isinstance(services_raw, list) or not all(
        isinstance(item, str) for item in services_raw
    ):
        raise ValueError("'services' must be a list of strings")
    services: tuple[str, ...] = tuple(services_raw)
    unknown_services: set[str] = set(services) - set(VALID_SERVICES)
    if unknown_services:
        raise ValueError(f"unknown services: {', '.join(sorted(unknown_services))}")

    freq: Any = raw.get("freq")
    if freq != "h":
        raise ValueError("'freq' must be 'h'")
    season_length: int = _positive_int(raw, "season_length")
    d_max_hours: int = _positive_int(raw, "d_max_hours")
    raw_steps: int = _positive_int(raw, "raw_steps")
    product_horizon: int = _positive_int(raw, "product_horizon")
    if d_max_hours != D_MAX_HOURS:
        raise ValueError(f"'d_max_hours' must be {D_MAX_HOURS}")
    if product_horizon <= 0 or product_horizon % 168 != 0:
        raise ValueError("'product_horizon' must be a positive multiple of 168")
    if raw_steps != d_max_hours + 1 + product_horizon:
        raise ValueError("'raw_steps' must equal d_max_hours + 1 + product_horizon")
    missing_raw: Any = raw.get("max_missing_hours", 24)
    if not isinstance(missing_raw, int) or isinstance(missing_raw, bool) or missing_raw < 0:
        raise ValueError("'max_missing_hours' must be a non-negative integer")
    max_missing_hours: int = missing_raw

    intervals_raw: Any = raw.get("intervals")
    if not isinstance(intervals_raw, list) or not intervals_raw:
        raise ValueError("'intervals' must be a non-empty list")
    intervals: tuple[int, ...] = tuple(int(value) for value in intervals_raw)
    if not set(intervals) <= {85, 90}:
        raise ValueError("'intervals' must be a subset of [85, 90]")

    calibration_raw: Any = raw.get("interval_calibration")
    if calibration_raw is None:
        interval_calibration: IntervalCalibration = IntervalCalibration(
            method="legacy",
            origins=104,
            refit_weeks=13,
            samples=2000,
            seed=20260801,
            min_origins=60,
            holdout_fraction=0.2,
        )
    else:
        calibration: Mapping[str, Any] = _mapping(raw, "interval_calibration")
        method: str = str(calibration.get("method", ""))
        if method not in VALID_INTERVAL_METHODS:
            raise ValueError(
                f"'interval_calibration.method' must be one of {VALID_INTERVAL_METHODS}"
            )
        seed_raw: Any = calibration.get("seed")
        if not isinstance(seed_raw, int) or isinstance(seed_raw, bool) or seed_raw < 0:
            raise ValueError("'interval_calibration.seed' must be a non-negative integer")
        fraction_raw: Any = calibration.get("holdout_fraction")
        if (
            not isinstance(fraction_raw, (int, float))
            or isinstance(fraction_raw, bool)
            or not 0.0 < float(fraction_raw) < 1.0
        ):
            raise ValueError("'interval_calibration.holdout_fraction' must be between 0 and 1")
        interval_calibration = IntervalCalibration(
            method=method,
            origins=_positive_int(calibration, "origins"),
            refit_weeks=_positive_int(calibration, "refit_weeks"),
            samples=_positive_int(calibration, "samples"),
            seed=seed_raw,
            min_origins=_positive_int(calibration, "min_origins"),
            holdout_fraction=float(fraction_raw),
        )

    cv_raw: Mapping[str, Any] = _mapping(raw, "cv")
    cv: CrossValidation = CrossValidation(
        n_windows=_positive_int(cv_raw, "n_windows"),
        step_size=_positive_int(cv_raw, "step_size"),
        mode=str(cv_raw.get("mode", "")),
    )
    if cv.mode not in VALID_CV_MODES:
        raise ValueError(f"'cv.mode' must be one of {VALID_CV_MODES}")

    selection_raw: Mapping[str, Any] = _mapping(raw, "selection")
    schemes_raw: Any = selection_raw.get("schemes")
    if not isinstance(schemes_raw, list) or not schemes_raw:
        raise ValueError("'selection.schemes' must be a non-empty list")
    selection_schemes: tuple[str, ...] = tuple(str(item) for item in schemes_raw)
    levels_raw: Any = selection_raw.get("levels", list(VALID_LEVELS))
    reconciliation_raw: Any = selection_raw.get("reconciliation", list(VALID_RECONCILIATIONS))
    if not isinstance(levels_raw, list) or not set(map(str, levels_raw)) <= set(VALID_LEVELS):
        raise ValueError(f"'selection.levels' must be a subset of {VALID_LEVELS}")
    if not isinstance(reconciliation_raw, list) or not set(map(str, reconciliation_raw)) <= set(
        VALID_RECONCILIATIONS
    ):
        raise ValueError(f"'selection.reconciliation' must be a subset of {VALID_RECONCILIATIONS}")
    selection: Selection = Selection(
        schemes=selection_schemes,
        primary_metric=str(selection_raw.get("primary_metric", "mase")),
        levels=tuple(map(str, levels_raw)),
        reconciliation=tuple(map(str, reconciliation_raw)),
    )

    splits_raw: Mapping[str, Any] = _mapping(raw, "splits")
    splits: dict[str, SplitScheme] = {
        name: _parse_split(name, _mapping(splits_raw, name)) for name in splits_raw
    }
    missing_schemes: list[str] = [name for name in selection.schemes if name not in splits]
    if missing_schemes:
        raise ValueError(f"selection references unknown splits: {', '.join(missing_schemes)}")

    tuning_raw: Mapping[str, Any] = _mapping(raw, "tuning")
    tuning: dict[str, TuningBudget] = {}
    for name in REQUIRED_TUNING_BUDGETS:
        if name not in tuning_raw:
            raise ValueError(f"'tuning' is missing '{name}'")
        tuning[name] = _parse_budget(name, _mapping(tuning_raw, name))

    return ForecastConfig(
        services=services,
        freq=str(freq),
        season_length=season_length,
        d_max_hours=d_max_hours,
        raw_steps=raw_steps,
        product_horizon=product_horizon,
        max_missing_hours=max_missing_hours,
        intervals=intervals,
        interval_calibration=interval_calibration,
        cv=cv,
        selection=selection,
        splits=splits,
        tuning=tuning,
    )


def load_forecast_config(path: str | Path) -> ForecastConfig:
    """Read and validate a forecast configuration file.

    Args:
        path: Path to ``conf/forecast.json`` (or the uploaded copy).

    Returns:
        The validated configuration.

    Raises:
        FileNotFoundError: If the file does not exist.
        json.JSONDecodeError: If the file is not valid JSON.
        ValueError: If the content is invalid.
    """
    resolved: Path = Path(path)
    with resolved.open(encoding="utf-8") as handle:
        raw: Any = json.load(handle)
    if not isinstance(raw, Mapping):
        raise ValueError("the forecast configuration must be a JSON object")
    return parse_forecast_config(raw)
