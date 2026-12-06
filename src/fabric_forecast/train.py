"""Two-phase training helpers.

Selection fits on the scheme's train window and evaluates on validation. The
final champion refits the chosen scheme/family on ``train + val``; August is
never used for selection or refit. The helpers are thin so the notebook owns
the split slicing and MLflow logging.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

import pandas as pd

from fabric_forecast.config import ForecastConfig, SplitScheme, TuningBudget
from fabric_forecast.tune import AutomlFactory, build_automlforecast, prediction_intervals


def _fit(
    frame: pd.DataFrame,
    config: ForecastConfig,
    budget: TuningBudget,
    *,
    models: Mapping[str, Any] | None,
    factory: AutomlFactory | None,
) -> Any:
    """Fit an ``AutoMLForecast`` with the shared interval configuration.

    Args:
        frame: Training rows (``unique_id``, ``ds``, ``y``).
        config: Forecast configuration.
        budget: Tuning budget.
        models: Candidate families.
        factory: Constructor override for tests.

    Returns:
        The fitted ``AutoMLForecast``.
    """
    auto_forecast: Any = build_automlforecast(config, models=models, factory=factory)
    auto_forecast.fit(
        df=frame,
        n_windows=budget.n_windows,
        h=config.raw_steps,
        num_samples=budget.num_samples,
        optimize_kwargs={"timeout": budget.timeout_s},
        fitted=True,
        prediction_intervals=prediction_intervals(budget.n_windows, config.raw_steps),
    )
    return auto_forecast


def fit_selection(
    train: pd.DataFrame,
    config: ForecastConfig,
    budget: TuningBudget,
    *,
    models: Mapping[str, Any] | None = None,
    factory: AutomlFactory | None = None,
) -> Any:
    """Tune each family on the scheme's train window.

    Args:
        train: Train rows for one split scheme.
        config: Forecast configuration.
        budget: Tuning budget (the smoke pass for a first measurement).
        models: Candidate families.
        factory: Constructor override for tests.

    Returns:
        The fitted ``AutoMLForecast``; ``models_`` holds one tuned
        ``MLForecast`` per family.
    """
    return _fit(train, config, budget, models=models, factory=factory)


def fit_final(
    train_and_val: pd.DataFrame,
    config: ForecastConfig,
    budget: TuningBudget,
    *,
    models: Mapping[str, Any] | None = None,
    factory: AutomlFactory | None = None,
) -> Any:
    """Refit the chosen scheme/family on ``train + val``.

    Args:
        train_and_val: Train plus validation rows; never August.
        config: Forecast configuration.
        budget: Tuning budget.
        models: The chosen family only, or the full candidate set.
        factory: Constructor override for tests.

    Returns:
        The fitted ``AutoMLForecast`` for the final champion.
    """
    return _fit(train_and_val, config, budget, models=models, factory=factory)


def scheme_window(scheme: SplitScheme, frame: pd.DataFrame) -> pd.DataFrame:
    """Filter a series frame to a scheme's train window.

    Args:
        scheme: Split scheme.
        frame: Model series with ``ds``.

    Returns:
        Rows whose UTC month is inside ``[train_start, train_end]``.
    """
    months: pd.Series = frame["ds"].dt.strftime("%Y-%m")
    mask: pd.Series = (months >= scheme.train_start) & (months <= scheme.train_end)
    return frame.loc[mask].copy()
