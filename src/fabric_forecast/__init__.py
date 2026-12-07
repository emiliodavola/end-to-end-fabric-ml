"""Shared forecast library for the hourly 168-hour product.

The package is imported by the Fabric training and serving notebooks. It is
built into a pure-Python wheel (``py3-none-any``) and attached to the
``Forecast_Environment`` Fabric Environment as a custom library, so the
notebook runtime is not the local ``uv`` environment.
"""

__version__: str = "0.1.0"

__all__: list[str] = ["__version__"]
