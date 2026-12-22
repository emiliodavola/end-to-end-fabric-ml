# Prediction intervals: `bootstrap_interval_paths` (#70)

This document explains how the origin-bootstrap prediction intervals work in
`fabric_forecast.reconcile.bootstrap_interval_paths` and how they replace the
legacy fixed-width bands. It is implemented end to end and live on the serving
since 2026-12-16 (`interval_method=origin_bootstrap_v1`); the rollout evidence is
in `docs/runbook.md` and `odd/tasks/interval-calibration.md`.

## Why: what the legacy method did

The legacy intervals are wide in one dimension only:

- **Hour level**: `hierarchicalforecast` split conformal per reconciled node
  (`total` + 4 channels), with residuals pooled across every calibration
  timestamp. The half-width is a single number per `(series, level)` and is
  broadcast to all `h`. The bands are flat.
- **Day/week levels**: a per-series split-conformal half-width from block-summed
  residuals, applied as `point_blocks +/- width`. The width is constant across
  all blocks of a series.

So a Tuesday 04:00 trough and a Saturday 20:00 peak share the same width, and
the error at `h = 1` and `h = 672` share it too. #70 conditions the uncertainty
on series x level x horizon x calendar instead.

## What `bootstrap_interval_paths` is

```
fabric_forecast.reconcile.bootstrap_interval_paths(hourly, residuals, *,
    levels=(85, 90), samples=2000, seed=20260801, min_origins=60,
    id_col="series", time_col="ds", point_col="y_hat",
    residual_col="residual") -> pandas.DataFrame
```

It is a pure function (no Spark, no I/O) that turns:

- **`hourly`**: the reconciled hourly point forecast for the five product series
  (`total`, `yellow`, `green`, `fhv`, `fhvhv`), with `series`, `ds` and `y_hat`.
  The point forecast is produced by the existing reconciliation; the bootstrap
  never changes the points.
- **`residuals`**: long backtest residuals for the **four channels only**, with
  `origin`, `series`, `h` (1..H) and `residual = y - y_hat`. Each origin must
  cover every channel and the full horizon `H`.
- **`levels`**: 85 and 90.
- **`samples`, `seed`, `min_origins`**: number of drawn origin paths, the RNG
  seed and the minimum-origin threshold for the backoff flag.

into one row per `(series, level, h)` with `y_hat`, `lo_85`, `hi_85`, `lo_90`,
`hi_90` and a `backoff` flag. `h` is zero-based per level (hour `0..H-1`, day
`0..H/24-1`, week `0..H/168-1`).

## How the bounds are calculated

1. **Points matrix.** Pivot `hourly` to a `(5, H)` matrix in the order
   `[total, yellow, green, fhv, fhvhv]`; require `H` to be a positive multiple of
   168 hours. The total point row is overwritten with the sum of the channel
   rows, so the point forecast is always coherent.
2. **Residual matrices.** Pivot each channel's residuals to an
   `(origins, H)` matrix, require `h = 1..H`, finite values, and keep only the
   origins present for **all four** channels (the common origins).
3. **Whole-origin sampling.** Draw `samples` origin indices with replacement
   from a deterministic `numpy.random.default_rng(seed)`. The **same** index is
   used for every channel and every `h`, so within-block and cross-channel
   correlation is preserved:
   `y_sim[c, h] = point[c, h] + r[o, c, h]`.
4. **Total is derived, never calibrated independently.**
   `y_sim[total, h] = sum over channels y_sim[c, h]`. The total path is the sum
   of the channel paths; its bounds are the marginal quantiles of that path,
   never a sum of the channel bounds.
5. **Day/week are sums of the same hourly paths.** Day paths sum each 24-hour
   block of `y_sim`; week paths sum each 168-hour block. Hour, day and week are
   therefore derived from the same simulated paths; their bounds are marginal
   quantiles of each level, not sums of another level's bounds.
6. **Empirical quantiles.** For confidence level `L`,
   `alpha = (100 - L) / 200`; the bounds are the `alpha` and `1 - alpha`
   quantiles over the sample axis:
   - 85%: `0.075` and `0.925`
   - 90%: `0.05` and `0.95`
7. **Ordering, non-negativity and the point.** Each bound is clamped to zero and
   widened to include the point forecast:
   `lo = max(0, min(q_lo, point))`, `hi = max(q_hi, point)`. Then the levels are
   ordered: `lo_90 = min(lo_90, lo_85)` and `hi_90 = max(hi_90, hi_85)`. The
   result satisfies `lo_90 <= lo_85 <= y_hat <= hi_85 <= hi_90`, all finite and
   non-negative; a non-finite value raises.

```mermaid
flowchart TD
  P0["hourly points: total + 4 channels, H hours"] --> P1["Point matrix P (5 x H)\nP[total] = sum channels"]
  R0["residuals: origin x channel x h=1..H"] --> R1["Per-channel (origins x H)\nintersect common origins"]
  P1 --> S{"origin_count < min_origins?"}
  R1 --> S
  S -- "no" --> B["Draw 'samples' origin indices (seed)\ny_sim[c,h] = point[c,h] + r[o,c,h]"]
  S -- "yes" --> B2["Backoff: sample origin rows directly\nbackoff=true; bounds unchanged"]
  B --> T["total path = sum of channel paths"]
  B2 --> T
  T --> H1["hour: each h"]
  T --> H2["day: sum of 24 h blocks"]
  T --> H3["week: sum of 168 h blocks"]
  H1 --> Q["Empirical quantiles\n85: 0.075 / 0.925 | 90: 0.05 / 0.95"]
  H2 --> Q
  H3 --> Q
  Q --> C["Clamp >= 0; widen to the point;\nlo90 <= lo85 <= point <= hi85 <= hi90"]
  C --> O["rows: series, level, h, y_hat,\nlo_85, hi_85, lo_90, hi_90, backoff"]
```

## Coherent paths, marginal bounds

```mermaid
flowchart LR
  subgraph Paths["Simulated paths (samples x H) for one origin draw"]
    Y["yellow path"] --> S((sum))
    G["green path"] --> S
    F["fhv path"] --> S
    V["fhvhv path"] --> S
    S --> TOT["total path"]
  end
  TOT --> HQ["quantiles -> total bounds"]
  Y --> HQ2["quantiles -> yellow bounds"]
  TOT --> DQ["sum 24h / 168h -> day & week bounds"]
```

The simulated paths are coherent; the interval bounds are marginal per node:

- **Hierarchy**: the total path is the sum of the channel paths; the total bounds
  are the quantiles of that path (not the sum of the channel bounds).
- **Temporal**: day/week paths are sums of the same hourly paths; their bounds
  are the quantiles of those summed paths (not sums of hourly bounds).
- **Ordering**: the 85% band is inside the 90% band and both contain the point.

Interval bounds are not required to be coherent with each other: a quantile of
a sum is not the sum of the quantiles, and each node's interval is the
uncertainty of that node's level. Coherence applies to the point forecasts and
to the simulated paths, not to the bounds.

## Backoff and validation

- If the number of common origins is **fewer than `min_origins`**, the function
  marks every row `backoff = true` and still samples the origin residual rows
  directly with the same bounds: the flag is informational only and performs no
  normalization or rescaling. It makes the small-origin limitation visible to
  the caller.
- **Zero** common origins, a missing channel, an incomplete `h = 1..H` coverage,
  a horizon not divisible by 168, non-finite inputs or an unknown level raise
  `ValueError`; the caller never serves uncalibrated bounds silently.
- The same residuals and `seed` always produce identical bounds (the RNG draw
  order is: one `rng.integers(0, origin_count, size=samples)` call, shared by
  every channel and horizon).

## Where it is wired today

- `conf/forecast.json` carries the `interval_calibration` block
  (`method`, `origins`, `refit_weeks`, `samples`, `seed`, `min_origins`,
  `holdout_fraction`), parsed and validated by `fabric_forecast.config`.
- `Train_Forecast` runs the rolling-origin backtest (`build_interval_residuals`),
  writes `forecast_interval_residuals` (partitioned by
  `model_version`/`interval_method`) under the effective serving version/method
  (recalibrating a retained champion when it uses the bootstrap method), writes
  `_train_log/interval_report.json` (`build_interval_report`), and records
  `interval_method` in the champion block (plus the training summary); a
  retained candidate cannot override the champion's method.
- Residual observations exclude DST/missing rows. `build_interval_residuals`
  carries `is_dst_missing`/`is_dst_fold` from the model series, keeps the
  imputed gap-free values only in the model fit/update inputs, drops flagged
  rows from residual observations and skips an origin whose product window
  contains a flagged row (an incomplete window cannot calibrate). The legacy
  `build_calibration_frame` likewise drops flagged held-out observations, and
  `august_walk_forward` excludes flagged rows from the August MASE/WAPE
  observations while model updates still consume the imputed values. This
  matches the `series.py` `filter_for_metrics` contract.
- `reconcile_cross_temporal` accepts `interval_method` (`legacy` default in the
  library, or `origin_bootstrap_v1`), plus `interval_residuals`,
  `interval_samples`, `interval_seed` and `min_origins`. With
  `origin_bootstrap_v1` it runs the existing point reconciliation, calls
  `bootstrap_interval_paths` with the reconciled hourly points and replaces the
  `lo_*/hi_*` columns for hour, day and week.
- `Serve_Forecast` reads `interval_method` from the champion block (legacy
  fallback for old summaries), loads the residuals for the served model version
  and method and records `interval_method`/`calibration_run_id` in the serving
  summary.
- `scripts/evaluate_intervals.py` groups coverage and pinball by level/series,
  `h`, `hour_of_day` and `weekday_iso`, and compares against the legacy
  fixed-width baseline.
- `schema._validate_intervals` rejects NaN/Inf bounds and checks ordering and
  point containment.

```mermaid
flowchart LR
  AT["Train_Forecast\nrolling-origin residual backtest"] --> RT["forecast_interval_residuals"]
  RT --> BS["Serve_Forecast\norigin_bootstrap_v1"]
  PF["Reconciled point forecast"] --> BS
  BS --> GP["gold_predictions\nlo_85/hi_85/lo_90/hi_90"]
```

## Live rollout (2026-12-16)

The analytics notebooks were deployed with the new config. The full-budget
`Train_Forecast` run wrote **279,552 residuals** (104 origins x 4 channels x 672
h) and **6,330 report rows** for serving version 3; the champion stayed at
`demand` v3 (candidate v5 retained by the D22 guard).

Holdout results:

- **Overall**: coverage 85 = **0.861** (gate 0.82-0.88) and coverage 90 =
  **0.910** (gate 0.87-0.93); pinball 85/90 = **1016/923**, below the legacy
  baseline 1078/964; `backoff = false` on every row.
- **Per series x level**: the rollout used 21 holdout origins, so every report
  bucket has `n <= 21`. The `n >= 60` floor in force at the time matched no
  rows and passed vacuously (#204); the enforced floor is now capped at the
  largest bucket present (see below) and the result reports
  `buckets_evaluated`. Recorded series-by-level coverage showed conservative
  over-coverage for **yellow day** (cov85 0.910, cov90 0.946) and **yellow
  week** (cov90 0.964); no bucket was below the under-coverage floors.
- **Width variation**: hour has 672 distinct widths per series, day has 28 and
  week has 4 in the report (the week level has 4 achievable `h` blocks per
  origin). The week level meets its level-aware threshold of `min(10, 4) = 4`.

## Calibration gates (enforced)

`fabric_forecast.train.evaluate_interval_gates` codifies the gates and
`Train_Forecast` evaluates them on the candidate holdout report before the
promotion decision (`promotion_with_interval_gates`): a failing gate forces
`retain` with reason `interval-gates` while the existing margin/DM/cooldown/
smoke/holdout guards remain. The gate booleans, failing names, overall weighted
metrics, thresholds and the `buckets_evaluated` count are persisted in the
training summary and in `interval_report.json` (object with `gates` and
`rows`).

| Gate | Threshold |
| --- | --- |
| `overall_coverage_85` | `0.82 <= coverage_85 <= 0.88` |
| `overall_coverage_90` | `0.87 <= coverage_90 <= 0.93` |
| `pinball_85_le_legacy` | overall `pinball_85 <= pinball_legacy_85` |
| `pinball_90_le_legacy` | overall `pinball_90 <= pinball_legacy_90` |
| `no_backoff` | every report row has `backoff = false` |
| `bucket_coverage_85_floor` | evaluated buckets have `coverage_85 >= 0.82` |
| `bucket_coverage_90_floor` | evaluated buckets have `coverage_90 >= 0.87` |
| `width_variation` | at least `min(10, blocks for that level)` distinct `width_85` values per series x level (hour/day 10 for a 672-hour horizon, week 4) |

The bucket floor gates evaluate report rows with
`n >= min(min_bucket_n, largest bucket n)`. The default preferred floor is 60,
but the effective floor is capped at the largest bucket achievable in the
report (at most the holdout origin count: with `origins=104` and
`holdout_fraction=0.2`, about 21 holdout origins and `n <= 21`). With the live
configuration the enforced floor is therefore at most 21 instead of an
unreachable 60; the effective threshold never exceeds the largest bucket, so
the evaluated set is non-empty and a bucket at that achievable size below the
coverage floor fails its gate. The gate result reports how many rows were
checked as `buckets_evaluated` and the effective threshold as
`thresholds.min_bucket_n`. An explicit `min_bucket_n` below the largest bucket
still narrows the evaluated set as before.

The width-variation threshold is capped by the number of `h` blocks a level can
produce: with a 672-hour horizon hour has 672 blocks, day has 28 and week has 4.
The week level can never produce ten distinct widths, so its threshold is
`min(10, 4) = 4`; hour and day still require ten distinct widths. A level with
fewer distinct widths than its capped threshold fails the gate. Ordering,
coverage and pinball gates are unchanged; conservative over-coverage above the
band is allowed per bucket (the overall band still applies).

`Serve_Forecast` reissued origin `2026-09-01 06:00` with
`interval_method=origin_bootstrap_v1` and
`calibration_run_id=41827ce9-dea3-44c4-b229-2bfa5b2aa368` (3,520 rows: 3,360 hour
+ 140 day + 20 week). The legacy method remains selectable while the method is
live.
