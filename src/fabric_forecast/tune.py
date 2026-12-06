"""``AutoMLForecast`` construction and tuned-configuration extraction.

``AutoMLForecast`` is imported lazily so importing the package does not pull
LightGBM, XGBoost or CatBoost. The Fabric Environment installs them; local tests
use a fake factory for the tuning path and a plain ``MLForecast`` for the lag
space.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any

from fabric_forecast.config import ForecastConfig

ModelFactory = Callable[[], Any]
AutomlFactory = Callable[..., Any]


def _load_automlforecast() -> AutomlFactory:
    """Import ``AutoMLForecast`` lazily.

    Returns:
        The ``AutoMLForecast`` class.
    """
    from mlforecast.auto import AutoMLForecast

    return AutoMLForecast


def prediction_intervals(n_windows: int, h: int) -> Any:
    """Build the conformal prediction-interval configuration.

    Args:
        n_windows: Calibration windows.
        h: Calibration horizon (``raw_steps = 171``).

    Returns:
        An ``mlforecast.PredictionIntervals`` instance.
    """
    from mlforecast.utils import PredictionIntervals

    return PredictionIntervals(n_windows=n_windows, h=h, method="conformal_distribution")


def default_models() -> dict[str, Any]:
    """Build the four candidate model families with their search spaces.

    Returns:
        A mapping from family name to an ``Auto`` model.
    """
    from mlforecast.auto import AutoCatboost, AutoLightGBM, AutoModel, AutoXGBoost
    from sklearn.compose import ColumnTransformer
    from sklearn.linear_model import ElasticNet
    from sklearn.pipeline import Pipeline, make_pipeline
    from sklearn.preprocessing import OneHotEncoder, StandardScaler

    pipelines: list[tuple[str, Any, list[str] | str]] = [
        ("encoder", OneHotEncoder(), ["unique_id"]),
        ("scale", StandardScaler(), "passthrough"),
    ]

    def elasticnet_pipeline() -> Pipeline:
        """Build the ElasticNet pipeline with a one-hot series encoder."""
        return make_pipeline(ColumnTransformer(pipelines, remainder="passthrough"), ElasticNet())

    def elasticnet_space(trial: Any) -> dict[str, float]:
        """Suggest ElasticNet hyperparameters.

        Args:
            trial: Optuna trial.

        Returns:
            The estimator-prefixed parameter mapping.
        """
        return {
            "elasticnet__alpha": trial.suggest_float("elasticnet__alpha", 1e-4, 10.0, log=True),
            "elasticnet__l1_ratio": trial.suggest_float("elasticnet__l1_ratio", 0.0, 1.0),
        }

    return {
        "lgb": AutoLightGBM(),
        "xgb": AutoXGBoost(),
        "cat": AutoCatboost(),
        "enet": AutoModel(elasticnet_pipeline(), elasticnet_space),
    }


def build_automlforecast(
    config: ForecastConfig,
    *,
    models: Mapping[str, Any] | None = None,
    num_threads: int = -1,
    factory: AutomlFactory | None = None,
) -> Any:
    """Construct an ``AutoMLForecast`` for the configured frequency.

    Args:
        config: Forecast configuration.
        models: Candidate families; defaults to :func:`default_models`.
        num_threads: Thread count passed to the constructor.
        factory: Constructor override for tests.

    Returns:
        The unfitted ``AutoMLForecast``.
    """
    constructor: AutomlFactory = factory or _load_automlforecast()
    selected_models: Mapping[str, Any] = models if models is not None else default_models()
    return constructor(
        models=dict(selected_models),
        freq=config.freq,
        season_length=config.season_length,
        num_threads=num_threads,
    )


def selected_configuration(auto_forecast: Any) -> dict[str, dict[str, Any]]:
    """Extract the tuned lag/date-feature configuration per family.

    Args:
        auto_forecast: A fitted ``AutoMLForecast``.

    Returns:
        A mapping from family name to its best ``mlf_init_params`` and model
        parameters; missing entries are skipped.
    """
    results: Mapping[str, Any] = getattr(auto_forecast, "results_", {})
    selected: dict[str, dict[str, Any]] = {}
    for name, study in results.items():
        best_trial: Any = getattr(study, "best_trial", None)
        config: Any = getattr(best_trial, "user_attrs", {}).get("config")
        if isinstance(config, Mapping):
            selected[str(name)] = dict(config)
    return selected
