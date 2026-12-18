# Hourly 672-hour forecast — ODD feature

> **Revised 2026-12-08 (D40):** the product horizon is now 672 h (4 weeks). The original
> 168-hour contract was superseded and the 672 h retrain ran on 2026-12-15 (see L8).

Objective: deliver #27 and its open children #29, #30, #31, #32 on top of the #28 contract.
Branch: `feat/hourly-forecast`. Delivery: one PR per slice (`ask-on-risk`). Test runner:
`uv run pytest`; local Python 3.12, Fabric Runtime **2.0 (Spark 4.1, Python 3.13)**.

## Specs

- **S1 (#29)** — `src/fabric_forecast/` is the single source of truth for forecast logic; the
  repository builds a pure-Python wheel (`py3-none-any`) with `uv build`, and the wheel is **not**
  committed (`fabric/**/Libraries/CustomLibraries/*.whl` is gitignored).
- **S2 (#29)** — `fabric/analytics/<Name>.Environment/` contains `.platform`
  (`"type": "Environment"`), `Libraries/PublicLibraries/environment.yml` with exact `==` pins, and
  `Libraries/CustomLibraries/<pkg>-<version>.whl` staged by `scripts/deploy.py`.
- **S3 (#29)** — `scripts/deploy.py` builds/stages the wheel when the Environment type is in scope
  and supports `--types Environment`; publishing the Environment uses Full mode and is kept out of
  the notebook loop.
- **S4 (#29)** — `conf/forecast.json` exists and is documented as uploaded to
  `lh_analytics/Files/_config/forecast.json`.
- **S5 (#30)** — Modules under `src/fabric_forecast/`: `config`, `horizon`, `series`, `tune`,
  `select`, `reconcile`, `schema`, `job`, `watermark`, `train`.
- **S6 (#30)** — Horizon alignment: `H` = issuance hour; `f = H - (D_max + 1) = H - 3h`;
  `raw_steps = D_max + 1 + 672 = 675`; the load check is `model.predict(config.raw_steps)`; keep
  the last 672 rows per series, which are `H+1 ... H+672`; `h = 0..671`;
  `target_hour_utc = H + 1h + h`.
- **S7 (#30)** — Model grid is a complete UTC hourly grid (gap-free, DST-safe); calendar features
  derive from New York local time; the fall-back repeated 01:00 is assigned to the first occurrence
  and flagged.
- **S8 (#30)** — `gold_predictions` grain/key is `(origin, series, level, h, variant, reconciliation)`
  with the #28 columns exactly: `origin`, `origin_local`, `origin_date_local`, `origin_hour_local`,
  `issued_at`, `series`, `level`, `h`, `target_start_utc`, `target_end_utc`, `target_start_local`,
  `target_end_local`, `target_hour_local`, `y_hat`, `lo_85`, `hi_85`, `lo_90`, `hi_90`,
  `base_y_hat`, `variant`, `reconciliation`, `model_uri`, `run_id`, `created_at`.
- **S9 (#30)** — Intervals are **conformal** at 85/90, base and reconciled
  (`method="conformal_distribution"` for `mlforecast`, `intervals_method="conformal"` for
  `hierarchicalforecast`), with a reserved held-out calibration window; Bootstrap is out of scope.
- **S10 (#30)** — Temporal levels: hour 0..671, day 0..27, week 0..3; day = 28 consecutive 24h
  blocks from the origin (not calendar days); week = 168h (4 blocks); points coherent
  (`total = sum channels`, `day = sum 24h`, `week = sum 168h`); intervals per-node.
- **S11 (#30)** — Selection on `val` (2026-06..07), final refit on `train + val`, August
  (2026-08) evaluated once as a walk-forward with `update` and **no refit**; August never used for
  selection or refit.
- **S12 (#30)** — Idempotency by `(origin, variant, reconciliation)`: delete+insert preserves
  other origins.
- **S13 (#31)** — Training notebook in `ws_analytics_dev` registers the winner with
  `mlforecast.flavor.log_model(...)` as `demand` and attempts the `@champion` alias; Fabric
  returns 404 on aliases, so it falls back to the `Production` stage and records the physical
  `model_uri`. No `champion_prev` initially; loads with `mlforecast.flavor.load_model`.
- **S14 (#32)** — Hourly job writes `gold_predictions` to `lh_analytics`, keeps the four-part
  reference, and exposes it in `lh_gold` through a OneLake shortcut (no copy).
- **S15 (#32)** — `forecast_watermark` columns: `origin` (UTC), `data_through` (UTC),
  `issued_at` (UTC), `status`, `lag_minutes`, `run_id`, `lease_owner`, `lease_until`; key
  `origin`; the lease prevents overlapping runs.
- **S16** — All code, docstrings, type annotations and docs in English; `ruff`, `mypy`, `pytest`
  green; docs (`runbook`, `architecture-decisions`, `fabric-item-deployment`) updated in the same
  PR that changes state.

## Tasks

| ID | Issue | Route | Status | Commit |
|----|-------|-------|--------|--------|
| T1 | #29 | inline | done (Environment published 2026-12-06) | df11e7d |
| T2 | #30 | inline | done | b642ca9 |
| T3 | #31 | inline (notebook) | done (smoke 2026-12-06; full-budget champion 2026-12-07: `B_postcovid`/`lgb` v6; August evaluation complete 2026-12-15/16, serving champion `demand` v3, candidates v4/v5 retained; L9) | 1397188, 88b87cc, 7ad4c4a, 86d64e0 |
| T4 | #32 | inline (live) | done | 7bd54e2, 8213c1f |

## Log

L1 (2026-12-06): user said, verbatim: "comencemos con la implementación del issue #27 y sus
subissues". #28 is closed; #29-#32 are open. Workspace `ws_analytics_dev` reports Runtime 2.0
(Python 3.13). Assumption recorded: distribution `fabric-forecast`, import package
`fabric_forecast`, upstream wheel `py3-none-any`.

L2 (2026-12-06): #29 code committed as df11e7d (packaging + Environment + deploy staging + docs).
#30 implemented: `config`, `horizon`, `series`, `tune`, `train`, `select`, `reconcile`, `schema`,
`job`, `watermark`, with 137 tests green. `hierarchicalforecast` 1.5.3 rejects `Y_df` for
`temporal=True`, so its conformal sampler cannot be fitted on the temporal step; temporal intervals
are the empirical quantiles of the summed cross-sectionally reconciled conformal sample paths
(recorded in D23 and the runbook). The live Environment publish and the notebook (#31/#32) remain.

L3 (2026-12-06): #31 implemented: `Train_Forecast.Notebook` (selection on val, final refit on
train+val, `@champion` alias, August walk-forward), train helpers (`window_frame`,
`evaluate_base`, `calibration_from_cv`, `rolling_origin_mase`, `weekly_lag_present`,
`fit_weekly_lag_candidate`, `august_walk_forward`) and Environment attachment parameterization in
`bootstrap.py`/`conf/analytics.toml`. 145 tests green. Selection uses base MASE/WAPE on val to pick
the scheme/family; product reconciliation and interval validation remain in #32. Live training run
and Environment publish pending.

L4 (2026-12-06): live smoke passed. Environment published on Runtime 2.0; notebooks deployed;
`Train_Forecast` job `863a5d37-f1a3-4379-baf2-04e7a57cca4a` Completed in ~17 min. Eight
scheme/family candidates; champion `B_postcovid`/`xgb`, version 3, `mase_mean=0.4527`,
`rolling_mase=0.3826`, WAPE hour/day/week `0.1404/0.0886/0.0828`; load check 684 rows (4x171).
The tuned winner omits the 168 lag and the explicit `lags=[24,168]` candidate did not beat it, so
`weekly_lag=false` and `candidate_used=false`. Fabric MLflow returns 404 on the alias endpoint; the
notebook falls back to the `Production` stage and records `model_uri=models:/demand/Production`
and `alias_supported=false`. August is pending: gold has only 16 rows through 2026-08-01 03:00, so
no full 168-hour window. Summary: `lh_analytics/Files/_train_log/summary.json`.

L5 (2026-12-06): #32 served live. The champion model item was moved automatically into
`ml/registry` (bootstrap `[ml]` block + `scripts/ml_registry.py`), and the retrain wrote
`forecast_calibration` (5,376 rows). `Serve_Forecast` job `69ccc066-2dfa-43cf-b9a2-1fde6e13748b`
Completed: origin `2026-08-01 06:00`, data through `2026-08-01 03:00`, 880 rows (840 hour + 35 day +
5 week), 5 series, schema validated, `forecast_watermark` issued, `lag_minutes=183896`,
`lag_alert=true` (the replay is not run). A second run `e5861df9-e419-4afc-a3dd-0774ac3ca4b3`
Completed as `skipped` (idempotent). The `lh_gold/Tables/dbo/gold_predictions.Shortcut` shortcut is
readable as `lh_gold.dbo.gold_predictions`; the hourly schedule
`53134f26-9e24-4fd5-9497-efe0832d37e2` is enabled with `Eastern Standard Time`. Negative XGBoost
points and lower bounds are clamped at zero. `docs/fabric-versions.md` /
`conf/fabric-versions.json` snapshot the Fabric platform (Runtime 2.0: Spark 4.1, Python 3.13, Java
21, Scala 2.13.16, Delta 4.2).

L6 (2026-12-07): the full-budget training (`SMOKE=False`) failed on `ws_analytics_dev` after ~1h55m
with the generic `System_Cancelled_Session_Statements_Failed`; `summary.json` held the real error:
`[DELTA_FAILED_TO_MERGE_FIELDS] Failed to merge fields 'y_hat' and 'y_hat'`. The full-budget champion
changed family, so `predict()` returned a different `y_hat` dtype (float32 XGBoost vs float64
LightGBM/ElasticNet); `mode("overwrite")` does not replace the Delta schema by default, so the write
to `forecast_calibration` tried to merge incompatible types. The model had already been registered
and moved to `Production` before the write, so the registry and the old calibration table diverged.
Fix on branch `fix/forecast-calibration-schema`: `build_calibration_frame` casts `y`/`y_hat` to
`float64` and the notebook writes with `.option("overwriteSchema", "true")`; tests cover both. Rerun
the full job after redeploy to rewrite `forecast_calibration` for the new champion.

L7 (2026-12-07): the calibration fix (L6) was deployed (Environment wheel + notebook) and the
full-budget job reran to completion: `status=ok`, champion `B_postcovid`/`lgb` version 6
(`mase_mean=0.2268`, `rolling_mase=0.1436`, WAPE hour/day/week `0.0913/0.0740/0.0733`),
`load_check_rows=684`, `calibration_rows=5,376`. `Production` and `forecast_calibration` now belong
to the same champion; the xgb→lgb family change is what triggered the original dtype mismatch.
August remains pending the replay (D9). PR #45 carries the code and docs fix.

L8 (2026-12-15): #57 live completion verified. `Production` is `demand` v3 (`B_postcovid`/`enet`,
run `24364aaf-1694-4a9a-a74d-d4cac64289a3`, tuned at `raw_steps=675` / `product_horizon=672`,
`smoke=False`); the 2026-12-15 full-budget run registered `demand` v4 (also 675/672) and the D22
guard retained v3 (margin). The live `gold_predictions` latest origin `2026-09-01 06:00` has 672
hour + 28 day + 4 week nodes (5 series x 672/28/4). `Monitor_Forecast` is live with an hourly
schedule (baseline backfilled for the serving v3) and recorded 32 windows; it flagged fhvhv on
2026-08-31 and persisted `retrain_requested`. Horizon docstrings/tests were aligned to 672 (this PR).

L9 (2026-12-18, #156): documentation alignment with live state. The August replay and holdout
completed (2026-12-13/15, rerun 2026-12-16); the serving champion remains `demand` v3 and
candidates v4/v5 were retained. This closes the "August pending" note in T3; L7 remains as the
historical 2026-12-07 record.
