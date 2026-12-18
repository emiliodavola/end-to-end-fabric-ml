"""Horizon alignment for the hourly forecast product.

The product window follows the #28 contract: at issuance hour ``H`` the last
finalized hour is ``f = H - (D_max + 1)``; the model predicts
``product_horizon + D_max + 1`` steps and the last ``product_horizon`` are the
product, ``H+1 .. H+product_horizon`` (675 raw steps and 672 hours for the
configured 4-week horizon, D40). Predicting ``product_horizon`` steps directly
would start ``D_max + 1`` hours early and is wrong.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, timezone
from typing import Any

import pandas as pd

UTC: timezone = UTC
DEFAULT_D_MAX_HOURS: int = 2
DEFAULT_PRODUCT_HORIZON: int = 168
HOUR: timedelta = timedelta(hours=1)


@dataclass(frozen=True)
class ForecastOrigin:
    """The issuance hour and the derived product window.

    Attributes:
        issuance_hour: Hour ``H`` in UTC, truncated to the hour.
        d_max_hours: Maximum trip duration that defines the finalization lag.
        product_horizon: Number of retained hourly steps (default 168 for
            reusable callers; the forecast config sets 672).
    """

    issuance_hour: datetime
    d_max_hours: int = DEFAULT_D_MAX_HOURS
    product_horizon: int = DEFAULT_PRODUCT_HORIZON

    def __post_init__(self) -> None:
        """Reject a non-UTC or non-truncated issuance hour.

        Raises:
            ValueError: If the timestamp is naive, not UTC or not on the hour.
        """
        value: datetime = self.issuance_hour
        if value.tzinfo is None or value.utcoffset() != timedelta(0):
            raise ValueError("issuance_hour must be a timezone-aware UTC datetime")
        if value.minute or value.second or value.microsecond:
            raise ValueError("issuance_hour must be truncated to the hour")

    @property
    def last_finalized(self) -> datetime:
        """Return ``f = H - (D_max + 1)``, the last finalized hour.

        Returns:
            Result of ``last_finalized``.
        """
        return self.issuance_hour - timedelta(hours=self.d_max_hours + 1)

    @property
    def first_target(self) -> datetime:
        """Return ``H + 1h``, the first product hour.

        Returns:
            Result of ``first_target``.
        """
        return self.issuance_hour + HOUR

    @property
    def raw_steps(self) -> int:
        """Return the raw prediction horizon, ``D_max + 1 + product_horizon``.

        Returns:
            Result of ``raw_steps``.
        """
        return self.d_max_hours + 1 + self.product_horizon

    @classmethod
    def from_utc(cls, value: datetime | pd.Timestamp) -> ForecastOrigin:
        """Build an origin from a UTC timestamp, truncating to the hour.

        Args:
            value: Timezone-aware UTC timestamp.

        Returns:
            The forecast origin.

        Raises:
            ValueError: If the value is naive or not UTC.
        """
        timestamp: pd.Timestamp = pd.Timestamp(value)
        if timestamp.tzinfo is None:
            raise ValueError("a forecast origin needs a timezone-aware UTC timestamp")
        timestamp = timestamp.tz_convert("UTC").floor("h")
        return cls(issuance_hour=timestamp.to_pydatetime())


def forecast_path(
    forecast: Any,
    origin: ForecastOrigin,
    *,
    model_name: str | None = None,
    level: Sequence[int] = (),
    id_col: str = "unique_id",
    time_col: str = "ds",
) -> pd.DataFrame:
    """Predict ``product_horizon + D_max + 1`` steps and keep the last ``product_horizon``.

    Args:
        forecast: A fitted ``mlforecast.MLForecast``-compatible object with
            ``predict`` and ``models_``.
        origin: Forecast origin.
        model_name: Model column to use; defaults to the only fitted model.
        level: Confidence levels for interval columns.
        id_col: Series identifier column.
        time_col: Timestamp column.

    Returns:
        The product frame with one row per series and ``h = 0..product_horizon-1``; interval
        columns from ``mlforecast`` are preserved.

    Raises:
        TypeError: If ``predict`` does not return a DataFrame.
        ValueError: If the model is ambiguous or the window is misaligned.
    """
    levels: list[int] = list(level)
    raw: Any = forecast.predict(h=origin.raw_steps, level=levels or None)
    if not isinstance(raw, pd.DataFrame):
        raise TypeError("forecast.predict must return a pandas DataFrame")
    models: dict[str, Any] = getattr(forecast, "models_", {})
    selected_model: str = model_name or (next(iter(models)) if models else "")
    if not selected_model or selected_model not in raw.columns:
        raise ValueError("the forecast model column is missing from predict()")

    ordered: pd.DataFrame = raw.sort_values([id_col, time_col]).reset_index(drop=True)
    product: pd.DataFrame = (
        ordered.groupby(id_col, group_keys=False).tail(origin.product_horizon).copy()
    )
    product["h"] = product.groupby(id_col, group_keys=False).cumcount()
    product["target_hour_utc"] = product[time_col]
    _validate_product_window(product, origin, id_col=id_col, time_col=time_col)
    return product.reset_index(drop=True)


def _validate_product_window(
    product: pd.DataFrame,
    origin: ForecastOrigin,
    *,
    id_col: str,
    time_col: str,
) -> None:
    """Assert every series has exactly the aligned product window.

    Args:
        product: Sliced product frame.
        origin: Forecast origin.
        id_col: Series identifier column.
        time_col: Timestamp column.

    Raises:
        ValueError: If a series is short, long or starts at the wrong hour.
    """
    for series, group in product.groupby(id_col):
        ordered: pd.DataFrame = group.sort_values(time_col)
        if len(ordered) != origin.product_horizon:
            raise ValueError(
                f"series {series!r} has {len(ordered)} rows, expected {origin.product_horizon}"
            )
        first: pd.Timestamp = pd.Timestamp(ordered[time_col].iloc[0])
        if first.tzinfo is None:
            first = first.tz_localize("UTC")
        expected: pd.Timestamp = pd.Timestamp(origin.first_target)
        if first != expected:
            raise ValueError(
                f"series {series!r} starts at {first.isoformat()}, expected {expected.isoformat()}"
            )
        diffs: pd.Series = ordered[time_col].diff().dropna()
        if not bool((diffs == HOUR).all()):
            raise ValueError(f"series {series!r} is not hourly and gap-free")
