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
| T2 | S7, S11 (backtest) | inline | done | `build_interval_residuals` (104 weekly origins, refit every 13, update weekly, 672 h, 4 channels, calendar keys) + 4 tests; see L3 |
| T2b | S7, S11 (report) | inline | done | `build_interval_report` (80/20 holdout, legacy baseline) + 3 tests; `Train_Forecast` writes `forecast_interval_residuals` and `interval_report.json`; structural test |
| T3 | S2, S9, S10 | inline | done | `job.py` interval params; `Train_Forecast` backtest/table/summary; `Serve_Forecast` loads served-version residuals, records `interval_method`/`calibration_run_id`; job + notebook structural tests |
| T4 | S8 | inline | done | `intervals.add_calendar_columns`; `evaluate_intervals.py` groups by level/series, `h`, `hour_of_day`, `weekday_iso`; legacy pinball comparison in the holdout report; tests |
| T5 | S12 | inline | done (live rollout; two conservative over-coverage caveats) | docs updated; 342 tests; deploy Environment+Notebooks, Train 2026-12-16 (279,552 residuals, 6,330 report rows), Serve reissued origin 2026-09-01 with `origin_bootstrap_v1`; see L5 |

## Log

L1 (2026-12-15): started #70 on `feat/interval-calibration` (user: "continuá con #70"). Absorbs #41. Work unit 1: `interval_calibration` config, the pure `bootstrap_interval_paths` (coherent, deterministic, backoff), schema finite-bound validation and tests; `legacy` stays the default in `reconcile_cross_temporal` until the wiring and calibration gates pass.

L2 (2026-12-15): conformal cross-temporal was investigated, not adopted for #70. `hierarchicalforecast` 1.5.3 (latest on PyPI; same checks on `main`) supports conformal only with `temporal=False`; `temporal=True` requires `Y_df=None` while conformal requires `Y_df` (both error paths reproduced). A manual component-wise conformal on a combined cross-temporal hierarchy (Principato et al., arXiv:2411.13479 + Girolimetto et al., IJF 2024) is documented as an alternative in `docs/conformal-cross-temporal.md`. Interval bounds are marginal per node and are not required to be coherent; coherence applies to the point forecasts and to the simulated paths. Decision: keep #70's `origin_bootstrap_v1`; no code reimplementation; T2-T5 continue as planned.

L3 (2026-12-15): T2 residuals backtest implemented. `train.py::build_interval_residuals` builds weekly origins ending at the last full `product_horizon` window inside the calibration history (the test month is never passed in), refits the champion configuration every `refit_weeks` origins and updates it between refits, predicts `h=1..H` for the four channels and returns the residual table with local New York calendar keys (`hour_of_day`, `weekday_iso`). Tests cover origin spacing, refit/update cadence, dropping an incomplete-window origin, and missing-channel/short-frame rejection. 334 passed, ruff/format/mypy green. Pending within T2: the per-combination report and the `forecast_interval_residuals` Delta write in `Train_Forecast`.

L4 (2026-12-15): T2b-T4 implemented on `feat/interval-calibration`. T2b: `build_interval_report`
evaluates the 80/20 calibration holdout at hour/day/week with calendar keys and adds the legacy
fixed-width pinball baseline; `Train_Forecast` writes the partitioned `forecast_interval_residuals`
table and `_train_log/interval_report.json` and records the interval fields in the summary. T3:
`run_hourly_job` accepts `interval_method`/`interval_residuals`/`interval_samples`/`interval_seed`/
`min_origins`; `Serve_Forecast` selects the method from the training summary (legacy fallback),
loads the served-version residuals and records `interval_method`/`calibration_run_id` (no schema
change). T4: `add_calendar_columns` and `evaluate_intervals.py` grouping by level/series, `h`,
`hour_of_day` and `weekday_iso`. Docs updated in runbook, D40, D23 and README. Local gate: 342
passed, ruff/format/mypy green, notebooks compile. Pending T5: deploy analytics notebooks, run
Train to write residuals/report, verify the holdout coverage/pinball gates and the live serving
before switching from legacy; PR not opened yet.

L5 (2026-12-16): live rollout executed. Deployed `Forecast_Environment` (published 00:51) and the
analytics notebooks; uploaded `conf/forecast.json` to `lh_analytics/Files/_config`. `Train_Forecast`
full-budget completed (06:48 UTC): serving retained at `demand` v3 (candidate v5 retained by the
D22 guard), `interval_method=origin_bootstrap_v1`, 279,552 residuals (104 origins x 4 channels x
672 h) and 6,330 report rows written for version 3. Holdout gates: overall cov85 0.861 and cov90
0.910 pass; pinball 85/90 1016/923 below legacy 1078/964; `backoff=false`; per series x level all
in band except yellow day (cov85 0.910, cov90 0.946) and yellow week (cov90 0.964), which
over-cover conservatively; no bucket below the floors. Width variation: hour 672 distinct per
series and day 28; week has 4 distinct (only 4 h nodes per origin; report 8) below the literal
>=10 criterion. `Serve_Forecast` reissued origin `2026-09-01 06:00` with
`interval_method=origin_bootstrap_v1` and `calibration_run_id=41827ce9-dea3-44c4-b229-2bfa5b2aa368`
(3,520 rows: 3,360 hour + 140 day + 20 week). Diagnostics cleaned up; at that time PR #76 was
still open and #70 stayed open pending the calibration-tuning decision (L6 records the merge and
closure).

L6 (2026-12-16): PR #76 is merged (2026-12-16) and issue #70 is closed; L5 is a historical
snapshot. The interval-calibration tuning follow-up (yellow day/week over-coverage and the
week-level width count) remains an optional follow-up rather than an open issue.
