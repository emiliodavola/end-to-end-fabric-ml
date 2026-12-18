# Analytics Serving & Orchestration — ODD feature (#181, children #119/#127)

Objective: reduce hourly serving/monitoring Spark read work (#119) and move notebook orchestration into behaviorally tested `fabric_forecast` functions (#127) without changing persisted outputs.

Branch: `feat/analytics-epic-181`. Delivery: work-unit commits on this branch; PR when requested. Test runner: `uv run pytest`.

## Specs

- S1 (#119): In `Serve_Forecast`, filter `forecast_interval_residuals` in Spark by active `model_version`, `interval_method`, and required origin/time predicates, with column pruning, before `toPandas()`.
- S2 (#119): In `Monitor_Forecast`, apply the 35-day lookback cutoff and required series/origin filters in Spark, with column pruning, before `toPandas()`.
- S3 (#119): Preserve persisted output schemas and interval/monitoring math; add a test or notebook assertion proving filters are pushed into Spark rather than applied after collection.
- S4 (#127): Extract selection, promotion, baseline/version handling, calibration/residual wiring, and summary update phases from `Train_Forecast`, `Serve_Forecast`, and `Monitor_Forecast` into callable `fabric_forecast` functions with narrow Spark/MLflow adapters.
- S5 (#127): Add behavioral unit tests with fake Spark/MLflow adapters that fail if promotion/selection behavior regresses; keep notebooks as thin callers with valid Fabric Git serialization.
- S6: Follow AGENTS.md rules 8-9 (docstrings and annotations), preserve existing behavior/outputs, and keep notebook structural tests green.
- S7: Update runbook/ADR/AGENTS/ODD state and pass `uv run pytest`, conventions, ruff check/format and mypy.

## Tasks

| ID | Specs | Route | Status | Evidence |
| --- | --- | --- | --- | --- |
| T1 | S1-S3 | inline | done | `orchestration.py::load_interval_residuals`/`load_serving_calibration`/`load_monitoring_predictions`/`load_monitoring_actuals`/`load_monitoring_baseline` filter/select before `toPandas`; fake-Spark tests assert calls and results |
| T2 | S4-S6 | inline | done | `orchestration.py` selection/promotion/baseline/calibration/summary phases with protocols; notebooks call the library; 30 behavioral tests in `tests/test_analytics_orchestration.py`; structural notebook tests updated |
| T3 | S7 | inline | done | AGENTS/runbook/ADR updated and list this ODD document; conventions, ruff check/format, mypy and full pytest green |

## Log

L1: User request verbatim: "podés lanzar un subagent para resolver la epic #181?" (authorized implementation of parent #181 and children #119/#127 on this branch).

L2 (2026-12-18): #119 landed. `fabric_forecast.orchestration` now owns the Spark pushdown reads: serving filters `forecast_interval_residuals` by `model_version`/`interval_method` and selects `origin, series, h, residual, run_id` before `toPandas()` (`load_interval_residuals`/`load_serving_calibration`); monitoring filters `gold_predictions` by level/variant, channel series, the 35-day cutoff and selects four columns, filters `gold_demand_hourly` by service and the cutoff-minus-7-day lag lookback in New York local time with three-column projection, and filters `forecast_monitoring_baseline` by `registered_version` with `series`/`r0` projection. Interval/monitoring math, schemas and persisted outputs are unchanged.

L3 (2026-12-18): #127 landed. Selection (`run_selection`), champion refit (`fit_champion`), registration/load-check (`register_champion`), validation baseline (`build_baseline_rows`/`write_baseline_table`), August holdout (`evaluate_august_holdout`), guarded promotion (`apply_promotion_guard`), interval calibration/persistence (`build_interval_calibration`/`persist_interval_artifacts`), serving/monitoring summary builders and monitoring table writes moved into `src/fabric_forecast/orchestration.py` behind narrow Spark/MLflow protocols. Train/Serve/Monitor notebooks are thin callers; Fabric serialization markers preserved. Behavioral fake-adapter tests cover promotion/selection/interval/baseline/monitoring behavior; existing structural notebook tests now assert the delegation.

L4 (2026-12-18): S7 verification observed: `uv run python scripts/check_conventions.py` clean; `uv run ruff check .` passed; `uv run ruff format --check .` reported 138 files already formatted; `uv run mypy scripts src tests` reported success on 104 source files; `uv run pytest -q` reported 600 passed. No commit/push/deploy/Fabric calls performed (parent owns git and deployment).

L5 (2026-12-18): live Fabric synchronization after commit `3bcba02`: bootstrap skipped (no new items/parameterization changes); published `Forecast_Environment` with the new wheel (Full mode, 411.6s) first, then republished the 5 analytics notebooks from `feat/analytics-epic-181`; status analytics still healthy. No data jobs executed; PR pushed/authorized separately by parent.
