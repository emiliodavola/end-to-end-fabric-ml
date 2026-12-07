# Zero-to-gold drill — 2026-12-05

> Historical evidence snapshot (2026-12-05). The current state and commands are in
> [`docs/runbook.md`](../runbook.md).
>
> Clean subset drill on an isolated workspace. This is evidence for PR #14; it does not replace
> the full 360-month clean-workspace drill.

- **Workspace**: `ws_fabric_ml_gold_drill_20261205` (separate from `ws_dataplatform_dev`).
- **Capacity**: Fabric trial `FTL64`.
- **Scope**: full zero-to-gold path, `yellow` + `fhvhv`, `2026-07` only.
- **Isolation**: the drill ran from a temporary copy of the repository with its own
  `conf/fabric.toml` and generated `fabric/parameter.yml` (pre-profile paths; now
  `conf/dataplatform.toml` / `fabric/dataplatform/parameter.yml`). `ws_dataplatform_dev` was not targeted;
  its config and generated parameter file were not modified. The dummy workspace is left in place;
  cleanup is a separate destructive action (`uv run fab rm "..." -f`).
- **Raw evidence**: [`evidence/2026-12-05/`](evidence/2026-12-05/).

## Steps and outcomes

| # | Step | Notebook | Job id | Outcome |
|---|---|---|---|---|
| 1 | Bootstrap | `bootstrap.py` (drill copy) | — | workspace, folders, lakehouses, `Files/reference`, `parameter.yml` created |
| 2 | Deploy | `deploy.py --types Notebook` | — | 6 notebooks published |
| 3 | Bronze | `Ingest_Bronze` | `51fcf8fb-0cae-4b3d-9a40-f8263da0164f` | Completed |
| 4 | Silver | `Build_Silver` | `a1577e7b-b521-4d5d-8aed-1433dc30f7fb` | Completed |
| 5 | Validate silver | `Validate_Silver` | `1afcefb3-16ac-4ad2-9f56-da87a4a33a68` | Completed / passed |
| 6 | Gold (subset) | `Build_Gold` | `a5419049-c5e4-48f2-b2f3-40b164e22063` | Completed |
| 7 | Validate gold | `Validate_Gold` | `8e99ad70-9507-4ba3-80df-76791ecee86f` | Completed / passed |

## Results

### Bronze

- `manifest_rows`: 2, `processed`: 2, `skipped`: 0, `failed`: [].
- Per service: `yellow` 1, `fhvhv` 1.

### Silver

- Months: 1, `processed`: 1, `failed`: [].
- Rows: `fhvhv` 20,921,249 (valid for count 20,908,680); `yellow` 3,530,109 (valid 3,486,195).
- `Validate_Silver`: `status: passed`; schema, row-count reconciliation, CDF and the fhvhv total
  formula all true. Rejections: yellow `duration<=0` 42,316 and `duration>D_max` 1,598; fhvhv
  `duration<=0` 2 and `duration>D_max` 12,567. fhvhv total difference 0.0.

### Gold

- `gold_code_lookup`: 41; `gold_taxi_zone`: 265.
- `gold_demand_hourly`: 1,488 (31 days × 24 hours × 2 services).
- `gold_demand_daily`: 62 (31 days × 2 services).
- `gold_features`: 5,712 (17 origins × 168 horizons × 2 services), origins 2026-07-09 → 2026-07-25.
- `Validate_Gold`: `status: passed`; dimensions, hourly↔silver reconciliation, total coherence,
  daily coherence, DST and the feature leakage test all true. Hourly 0 mismatches; daily 0 bad
  sums/slots; 0 null feature inputs; 0 target/baseline/calendar mismatches; leakage 8 origins /
  16 comparisons with 0 mismatches. July has no DST transition; the 2026-11-01 fold and the
  2026-03-08 gap are covered by the validation's logic tests (`true`).

## Notes

- This is the clean subset drill the handoff listed as pending. It exercises the bootstrap →
  deploy → configs/reference → bronze → silver → gold path as one isolated run.
- The full 360-month clean-workspace drill is **not** run; it remains a separate cost/storage gate
  (D26/D27).
- August 2026 is not part of this drill; the replay produces it (D9).
- The dummy workspace is not part of the data platform. Do not reuse it as `ws_dataplatform_dev`.
