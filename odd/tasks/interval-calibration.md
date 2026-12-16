# Per-combination prediction intervals (#70, absorbs #41)

Objective: replace the fixed-width per-series intervals with coherent origin-bootstrap intervals conditioned on series x level x horizon x calendar, with persisted residuals and a per-combination report (issue #70, D23/D40). Branch `feat/interval-calibration`. Test runner: `uv run pytest`.

## Specs

S1. `conf/forecast.json` adds `interval_calibration = {method, origins=104, refit_weeks=13, samples=2000, seed=20260801, min_origins=60, holdout_fraction=0.2}`; `intervals = [85, 90]` stays; `parse_forecast_config` validates the block and the method is `legacy` or `origin_bootstrap_v1`.
S2. `origin_bootstrap_v1` is the new method (default after the calibration holdout passes); `legacy` stays selectable during the migration window.
S3. Coherent paths: draw N origins with replacement (seed), `y_sim[c,h] = point[c,h] + r[o,c,h]`; `total = sum(channels)`; day/week = sum of the same simulated hours; bounds = empirical quantiles (85: 0.075/0.925, 90: 0.05/0.95).
S4. Ordering-safe, non-negative, finite bounds: `lo_90 <= lo_85 <= y_hat <= hi_85 <= hi_90`; widen to the point when a quantile misses it; no NaN/Inf.
S5. Deterministic: same model version, residuals and seed produce identical bounds.
S6. Backoff: a bucket with fewer than `min_origins` origins uses normalized scores `|r| / scale` (`scale = median |r|` per h) and records `backoff = true`; still insufficient fails with a clear message (never serve uncalibrated).
S7. Residuals: rolling-origin backtest (104 weekly origins, refit every 13 weeks, predict 672 h), total residual derived from the channels; persist `forecast_interval_residuals` keyed by `(model_version, interval_method, origin, series, h)`; report per combination in `_train_log`/summary.
S8. Evaluation: `scripts/evaluate_intervals.py` / `intervals.metrics_by` group by `h`, `hour_of_day`, `weekday`, `level`, `series`; compare against legacy; coverage gates and pinball <= legacy.
S9. Notebook wiring: Train writes the residuals, report and method; Serve loads the residuals for the serving version, builds the paths, writes `gold_predictions` and records `interval_method` / `calibration_run_id`.
S10. `gold_predictions` columns/key stay unchanged; schema validates finite bounds.
S11. Tests: synthetic residuals varying by hour-of-day, weekday, series and h; coherence/ordering; backoff/fail; determinism/golden; rewrite the constant day/week width assertion in `tests/test_forecast_reconcile.py`; structural tests for tables/report/notebook wiring.
S12. Docs: D23/D40, runbook interval section, feature doc; the dashboard needs no logic change.

## Tasks

| ID | Specs | Route | Status | Evidence |
| --- | --- | --- | --- | --- |
| T1 | S1, S3, S4, S5, S6, S10, S11 (core) | inline | done | config + `bootstrap_interval_paths` + schema finite + 9 tests; 330 passed, ruff/format/mypy green |
| T2 | S7, S11 (backtest) | inline | partial | `build_interval_residuals` (104 weekly origins, refit every 13, update weekly, 672 h, 4 channels, calendar keys) + 4 tests; 334 passed; report + Delta table wiring pending |
| T2b | S7, S11 (report) | inline | pending | per-combination coverage/pinball report + `forecast_interval_residuals` Delta write in `Train_Forecast` + structural tests |
| T3 | S2, S9, S10 | inline | pending | reconcile/job `interval_method`, Train/Serve notebooks |
| T4 | S8 | inline | pending | evaluation grouping and legacy comparison |
| T5 | S12 | inline | pending | docs and acceptance verification |

## Log

L1 (2026-12-15): started #70 on `feat/interval-calibration` (user: "continuá con #70"). Absorbs #41. Work unit 1: `interval_calibration` config, the pure `bootstrap_interval_paths` (coherent, deterministic, backoff), schema finite-bound validation and tests; `legacy` stays the default in `reconcile_cross_temporal` until the wiring and calibration gates pass.

L2 (2026-12-15): conformal cross-temporal was investigated, not adopted for #70. `hierarchicalforecast` 1.5.3 (latest on PyPI; same checks on `main`) supports conformal only with `temporal=False`; `temporal=True` requires `Y_df=None` while conformal requires `Y_df` (both error paths reproduced). A manual component-wise conformal on a combined cross-temporal hierarchy (Principato et al., arXiv:2411.13479 + Girolimetto et al., IJF 2024) is documented as an alternative in `docs/conformal-cross-temporal.md`. Interval bounds are marginal per node and are not required to be coherent; coherence applies to the point forecasts and to the simulated paths. Decision: keep #70's `origin_bootstrap_v1`; no code reimplementation; T2-T5 continue as planned.

L3 (2026-12-15): T2 residuals backtest implemented. `train.py::build_interval_residuals` builds weekly origins ending at the last full `product_horizon` window inside the calibration history (the test month is never passed in), refits the champion configuration every `refit_weeks` origins and updates it between refits, predicts `h=1..H` for the four channels and returns the residual table with local New York calendar keys (`hour_of_day`, `weekday_iso`). Tests cover origin spacing, refit/update cadence, dropping an incomplete-window origin, and missing-channel/short-frame rejection. 334 passed, ruff/format/mypy green. Pending within T2: the per-combination report and the `forecast_interval_residuals` Delta write in `Train_Forecast`.
