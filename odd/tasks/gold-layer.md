# Gold layer — ODD feature

Objective: build `lh_gold` dimensions, hourly/daily demand and origin-relative features from
`lh_silver.dbo.silver_trips`, plus a validating notebook, on the critical path 2019-02 → 2026-07.
Branch: `feat/gold-layer`. Delivery: one PR (`Closes #<gold issue>`). Test runner: `uv run pytest`.

## Specs

- **S1 — Dimensions.** `gold_code_lookup` loads `conf/reference/tlc_codes.csv`
  (`domain, service, code, label, source, as_of`); `gold_taxi_zone` loads
  `conf/reference/taxi_zone_lookup.csv` (`LocationID, Borough, Zone, service_zone`) into Delta.
  Both must match the committed CSVs (41 and 265 data rows).
- **S2 — Hourly demand.** `gold_demand_hourly` has one row per `(service, hour)` for the target
  grid. It counts `valid_for_count = true` trips by pickup hour (D25 attribute to pickup hour;
  `D_max = 2 h` already applied by silver). D4: the total is the sum of the four channels; no
  separate total source.
- **S3 — Daily demand.** `gold_demand_daily` sums the hourly rows by New York calendar day; the
  week is the sum of the seven days (no weekly gold table). The forecast product reconciles its
  own week level (D4/D23). It records how many hourly slots exist and never assumes 24 hours/day
  or 168 hours/week (D19).
- **S4 — Time grid.** `America/New_York` local wall time, ISO week, `is_dst_fold` flags the
  duplicated fall-back 01:00 hour and is excluded from metrics (D19). The 2026-11-01 fold must be
  detected by the fold logic.
- **S5 — Features.** `gold_features` is origin-relative only and is the evaluation/serving
  contract; the hourly model uses `mlforecast` internal features over `gold_demand_hourly` (#28).
  Origin `o = 00:00 America/New_York`; last finalized hour `f = o - D_max - 1 h`; lags/rolling
  means end at `f`; calendar features and horizon index `h = 0..167`. No target-relative lags for
  `h > 0` (D23).
- **S6 — Baseline.** The lag-7 baseline series per channel-hour is included. MAE is never summed
  across channels; MASE/WAPE per channel (D21).
- **S7 — Leakage test.** Recompute features from demand truncated at `f` and require exact
  equality with the persisted features.
- **S8 — Deployment.** `fabric/dataplatform/gold/Build_Gold.Notebook/` and
  `fabric/dataplatform/ops/Validate_Gold.Notebook/` follow the Fabric Git serialization layout
  (`docs/fabric-item-deployment.md`).
- **S9 — Bootstrap.** `bootstrap.py` requires `lh_gold`, maps the gold notebooks to it, adds them
  to the workspace-name rule, and creates `lh_gold/Files/reference`.
- **S10 — Reference upload.** Upload `tlc_codes.csv` and `taxi_zone_lookup.csv` to
  `lh_gold/Files/reference/` with `fab cp`.
- **S11 — Subset first.** Run `yellow` + `fhvhv`, `2026-07` only, validate, then run the full
  critical path 2019-02 → 2026-07.
- **S12 — Validation gates.** `Validate_Gold` writes a result JSON and fails loudly on:
  dimension row counts; hourly↔silver reconciliation; `total − Σ channels = 0` per hour;
  `daily − Σ hourly slots = 0` per day; DST fold flagged/excluded; feature leakage; feature
  completeness.
- **S13 — Quality.** `uv run pytest`, `uv run ruff check .`, `uv run ruff format --check .`,
  `uv run mypy .` pass. No `__pycache__`/`*.pyc` under `fabric/dataplatform/`.
- **S14 — Docs.** Runbook, decision record and deployment doc updated in the same PR.

Out of scope: `gold_predictions`, `gold_monitoring`, `gold_replay_ledger`, the model, and the
360-month clean-workspace drill.

## Tasks

| ID | Specs | Route | Status | Evidence |
|----|-------|-------|--------|----------|
| T1 | S1-S7 | inline | done | Build_Gold + Validate_Gold + conf/gold.json |
| T2 | S8-S10 | inline | done | bootstrap gold id/rules/Files/reference; deploy |
| T3 | S11-S12 | delegated job run | done | subset + full validation passed |
| T4 | S13-S14 | inline | done | ruff/format/pytest/mypy green; docs updated |

## Evidence

- Subset (yellow + fhvhv, 2026-07): `gold_demand_hourly` 1,488; `gold_demand_daily` 62;
  `gold_features` 5,712; validation passed (leakage 8 origins / 16 comparisons).
- Full (2019-02 → 2026-07, 4 services): `gold_demand_hourly` 262,816; `gold_demand_daily` 10,952;
  `gold_features` 1,830,528 (2,724 origins); hourly reconciliation 0 mismatches; daily 0 bad
  sums/slots; DST 7 fold hours (28 rows) flagged, 8 spring gaps omitted; 224 null targets/baselines
  only on spring gaps; leakage 8 origins / 32 comparisons, 0 mismatches. `Validate_Gold` passed.
- Fixes found during the run: Spark needs the relative `Files/reference/...` path (absolute
  `/lakehouse/default/...` gave ABFS HEAD 400); the validator mirrors the builder's `year_month`
  range so adjacent-month stray trips reconcile.
- RDD assessment over `main..feat/gold-layer`: risk `medium`, reason `configuration_change`,
  `review_due=false` (`under_budget`); no native review started. PR #14.
- Runbook restructured to a single **from zero to gold** flow (bootstrap -> deploy ->
  configs/reference -> bronze -> validate silver -> subset/full gold -> validate gold); README
  links updated. `#from-zero-to-silver` no longer exists.
- Zero-to-gold dummy drill on `ws_fabric_ml_gold_drill_20261205` (yellow + fhvhv, 2026-07):
  bootstrap -> deploy -> bronze (2/2) -> silver (1/1) -> Validate_Silver passed -> gold
  (1,488 / 62 / 5,712) -> Validate_Gold passed. Evidence:
  `docs/drills/2026-12-05-gold-zero-to-gold.md`.

## Log

L1 (2026-12-05): build the gold layer per the handoff: dimensions + hourly/daily demand, then
origin-relative features and the lag-7 baseline; subset first (yellow + fhvhv, 2026-07), then the
full critical path; issue, branch, PR; docs and tests in the same PR; no model, monitoring or replay.
