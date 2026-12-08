"""Tests for the two-phase tuning helpers."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pandas as pd

from fabric_forecast.config import ForecastConfig, SplitScheme, TuningBudget, load_forecast_config
from fabric_forecast.train import fit_final, fit_selection, scheme_window
from fabric_forecast.tune import build_automlforecast, selected_configuration

ROOT: Path = Path(__file__).resolve().parents[1]
CONFIG: ForecastConfig = load_forecast_config(ROOT / "conf" / "forecast.json")
BUDGET: TuningBudget = CONFIG.tuning["smoke"]


@dataclass
class FakeAutoForecast:
    """Capture constructor and fit arguments."""

    init_kwargs: dict[str, Any]
    fit_kwargs: dict[str, Any]

    def __init__(self, **kwargs: Any) -> None:
        """Store the constructor arguments."""
        self.init_kwargs = kwargs
        self.fit_kwargs = {}

    def fit(self, **kwargs: Any) -> FakeAutoForecast:
        """Store the fit arguments and return self."""
        self.fit_kwargs = kwargs
        return self


def factory(**kwargs: Any) -> FakeAutoForecast:
    """Build a fake ``AutoMLForecast``."""
    return FakeAutoForecast(**kwargs)


def test_build_uses_the_configured_frequency_and_seasonality() -> None:
    """The constructor receives freq='h' and season_length=24."""
    auto = build_automlforecast(CONFIG, models={"fake": object()}, factory=factory)
    assert isinstance(auto, FakeAutoForecast)
    assert auto.init_kwargs["freq"] == "h"
    assert auto.init_kwargs["season_length"] == 24
    assert list(auto.init_kwargs["models"]) == ["fake"]


def test_selection_fit_uses_raw_steps_and_the_budget() -> None:
    """Selection fits the configured raw horizon with the smoke budget."""
    frame = pd.DataFrame({"unique_id": ["a"], "ds": [pd.Timestamp("2026-01-01")], "y": [1.0]})
    auto = fit_selection(frame, CONFIG, BUDGET, models={"fake": object()}, factory=factory)
    assert auto.fit_kwargs["h"] == CONFIG.raw_steps
    assert auto.fit_kwargs["n_windows"] == BUDGET.n_windows
    assert auto.fit_kwargs["num_samples"] == BUDGET.num_samples
    assert auto.fit_kwargs["optimize_kwargs"] == {"timeout": BUDGET.timeout_s}
    assert auto.fit_kwargs["fitted"] is True


def test_final_fit_is_the_same_contract_on_train_plus_val() -> None:
    """The final refit uses the documented retrain-on-all call."""
    frame = pd.DataFrame({"unique_id": ["a"], "ds": [pd.Timestamp("2026-01-01")], "y": [1.0]})
    auto = fit_final(frame, CONFIG, BUDGET, models={"fake": object()}, factory=factory)
    assert auto.fit_kwargs["h"] == CONFIG.raw_steps
    assert auto.fit_kwargs["n_windows"] == BUDGET.n_windows


def test_selected_configuration_extracts_the_best_trial() -> None:
    """The tuned lag configuration is read from the Optuna study."""
    auto = SimpleNamespace(
        results_={
            "lgb": SimpleNamespace(
                best_trial=SimpleNamespace(
                    user_attrs={"config": {"mlf_init_params": {"lags": [24, 168]}}}
                )
            )
        }
    )
    selected = selected_configuration(auto)
    assert selected["lgb"]["mlf_init_params"]["lags"] == [24, 168]


def test_scheme_window_filters_by_month() -> None:
    """The train window is inclusive on both month boundaries."""
    frame = pd.DataFrame(
        {"ds": pd.to_datetime(["2026-01-15", "2026-02-15", "2026-03-15"], utc=True)}
    )
    scheme = SplitScheme(
        name="test",
        train_start="2026-01",
        train_end="2026-02",
        val_start="2026-03",
        val_end="2026-03",
        test_start="2026-04",
        test_end="2026-04",
    )
    filtered = scheme_window(scheme, frame)
    assert len(filtered) == 2
