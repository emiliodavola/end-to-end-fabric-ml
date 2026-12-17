"""The hourly job pipeline used by the serving notebook.

The notebook owns I/O: it reads the watermark, loads the champion through the
MLflow flavor, updates the series with the observed hours and writes Delta. This
module owns the deterministic pipeline so it can be tested without Fabric:

``forecast_path -> cross-sectional/temporal reconciliation -> schema ->
validation``. The origin is derived from the last finalized hour by the caller
(``watermark.next_origin``).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import pandas as pd

from fabric_forecast.config import ForecastConfig
from fabric_forecast.horizon import ForecastOrigin, forecast_path
from fabric_forecast.reconcile import reconcile_cross_temporal
from fabric_forecast.schema import (
    attach_origin_columns,
    attach_target_columns,
    validate_predictions,
)


@dataclass(frozen=True)
class HourlyJobResult:
    """The validated product frame and the origin that produced it.

    Attributes:
        predictions: Rows in the ``gold_predictions`` schema.
        origin: Forecast origin.
    """

    predictions: pd.DataFrame
    origin: ForecastOrigin


def run_hourly_job(
    forecast: Any,
    series: pd.DataFrame,
    calibration: pd.DataFrame,
    origin: ForecastOrigin,
    config: ForecastConfig,
    *,
    model_name: str | None = None,
    reconciliation: str = "bottom_up",
    num_samples: int = 1000,
    interval_method: str = "legacy",
    interval_residuals: pd.DataFrame | None = None,
    interval_samples: int = 2000,
    interval_seed: int = 20260801,
    min_origins: int = 60,
    issued_at: datetime | None = None,
    created_at: datetime | None = None,
    model_uri: str = "",
    run_id: str = "local",
) -> HourlyJobResult:
    """Run the deterministic hourly pipeline and validate the product.

    Args:
        forecast: Loaded champion (``MLForecast``-compatible).
        series: Observed model series through ``origin.last_finalized``.
        calibration: Held-out rows with ``unique_id``, ``ds``, ``y`` and
            ``y_hat`` for conformal reconciliation.
        origin: Forecast origin derived from the last finalized hour.
        config: Forecast configuration.
        model_name: Model column to use; defaults to the only fitted model.
        reconciliation: ``bottom_up`` or ``mint_ols``.
        num_samples: Conformal samples for temporal interval aggregation.
        interval_method: ``legacy`` or ``origin_bootstrap_v1``.
        interval_residuals: Long residuals for the origin bootstrap; required
            by ``origin_bootstrap_v1``.
        interval_samples: Origin paths drawn by the bootstrap.
        interval_seed: RNG seed for the bootstrap.
        min_origins: Minimum origins before the bootstrap marks ``backoff``.
        issued_at: Issuance timestamp on the effective clock; defaults to now.
        created_at: Wall-clock row creation timestamp; defaults to ``issued_at``.
        model_uri: MLflow model URI for the audit columns.
        run_id: MLflow run id for the audit columns.

    Returns:
        The product frame and the origin.

    Raises:
        ValueError: If the observed series is behind the origin or the product
            violates the schema.
    """
    last: pd.Timestamp = pd.Timestamp(series["ds"].max())
    if last.tzinfo is None:
        last = last.tz_localize("UTC")
    expected_last: pd.Timestamp = pd.Timestamp(origin.last_finalized)
    if last != expected_last:
        raise ValueError(
            f"the observed series ends at {last.isoformat()}, expected {expected_last.isoformat()}"
        )
    levels: list[int] = list(config.intervals)
    base: pd.DataFrame = forecast_path(
        forecast,
        origin,
        model_name=model_name,
        level=levels,
    )
    selected_model: str = model_name or _single_model_name(forecast)
    hourly: pd.DataFrame = base[["unique_id", "ds", selected_model]].rename(
        columns={selected_model: "y_hat"}
    )
    product: pd.DataFrame = reconcile_cross_temporal(
        hourly,
        calibration,
        method=reconciliation,
        levels=levels,
        num_samples=num_samples,
        product_horizon=origin.product_horizon,
        interval_method=interval_method,
        interval_residuals=interval_residuals,
        interval_samples=interval_samples,
        interval_seed=interval_seed,
        min_origins=min_origins,
    )
    product = attach_target_columns(product, origin)
    stamp: datetime = issued_at or datetime.now(UTC)
    created_stamp: datetime = created_at if created_at is not None else stamp
    product = attach_origin_columns(
        product,
        origin,
        issued_at=stamp,
        model_uri=model_uri,
        run_id=run_id,
        created_at=created_stamp,
    )
    validate_predictions(product, product_horizon=origin.product_horizon)
    return HourlyJobResult(predictions=product, origin=origin)


def _single_model_name(forecast: Any) -> str:
    """Return the only fitted model name.

    Args:
        forecast: Fitted ``MLForecast``-compatible object.

    Returns:
        The model column name.

    Raises:
        ValueError: If the model is ambiguous or missing.
    """
    models: dict[str, Any] = getattr(forecast, "models_", {})
    if len(models) != 1:
        raise ValueError("the champion must expose exactly one fitted model")
    return str(next(iter(models)))
