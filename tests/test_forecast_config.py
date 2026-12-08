"""Tests for the forecast configuration contract."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from fabric_forecast.config import (
    ForecastConfig,
    load_forecast_config,
    parse_forecast_config,
)

ROOT: Path = Path(__file__).resolve().parents[1]
CONFIG: Path = ROOT / "conf" / "forecast.json"


def raw_config() -> dict[str, Any]:
    """Load the committed forecast configuration as raw JSON."""
    return json.loads(CONFIG.read_text(encoding="utf-8"))


def test_committed_config_matches_the_contract() -> None:
    """The committed file encodes the #28 split, CV and horizon contract."""
    config: ForecastConfig = load_forecast_config(CONFIG)
    assert config.freq == "h"
    assert config.season_length == 24
    assert config.d_max_hours == 2
    assert config.raw_steps == 675
    assert config.product_horizon == 672
    assert config.intervals == (85, 90)
    assert config.cv.n_windows == 8
    assert config.cv.step_size == 168
    assert config.cv.mode == "rolling"
    assert config.selection.schemes == ("A_full", "B_postcovid")
    assert config.splits["A_full"].train_start == "2019-02"
    assert config.splits["A_full"].train_end == "2026-05"
    assert config.splits["A_full"].val_start == "2026-06"
    assert config.splits["A_full"].test_start == "2026-08"
    assert config.tuning["full"].num_samples == 40
    assert config.tuning["smoke"].n_windows == 3


def test_raw_steps_must_match_the_formula() -> None:
    """A raw horizon different from D_max + 1 + product_horizon is rejected."""
    raw: dict[str, Any] = raw_config()
    raw["raw_steps"] = 168
    with pytest.raises(ValueError):
        parse_forecast_config(raw)


def test_product_horizon_must_be_a_positive_multiple_of_168() -> None:
    """The product horizon is a positive multiple of one week."""
    raw: dict[str, Any] = raw_config()
    raw["product_horizon"] = 200
    raw["raw_steps"] = 2 + 1 + 200
    with pytest.raises(ValueError):
        parse_forecast_config(raw)


def test_overlapping_splits_are_rejected() -> None:
    """Train and validation windows cannot overlap."""
    raw: dict[str, Any] = raw_config()
    raw["splits"]["A_full"]["train_end"] = "2026-06"
    with pytest.raises(ValueError):
        parse_forecast_config(raw)


def test_unknown_service_is_rejected() -> None:
    """Only the four channels are allowed."""
    raw: dict[str, Any] = raw_config()
    raw["services"] = ["yellow", "uber"]
    with pytest.raises(ValueError):
        parse_forecast_config(raw)


def test_missing_tuning_budget_is_rejected() -> None:
    """Both smoke and full budgets are required."""
    raw: dict[str, Any] = raw_config()
    del raw["tuning"]["smoke"]
    with pytest.raises(ValueError):
        parse_forecast_config(raw)


def test_missing_selection_split_is_rejected() -> None:
    """Selection cannot reference a split that is not defined."""
    raw: dict[str, Any] = raw_config()
    raw["selection"]["schemes"] = ["D_unknown"]
    with pytest.raises(ValueError):
        parse_forecast_config(raw)
