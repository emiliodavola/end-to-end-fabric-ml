# End-to-end process — current state and remaining work

> This document is derived from the **code**: the scripts under `scripts/`, the shared
> library under `src/fabric_forecast/`, the Fabric item definitions under `fabric/`, and
> the configuration under `conf/`. Where the prose docs and the code disagree, the code
> wins; this diagram was read from the code, not from the other `.md` files.
>
> Scope: `main` after #196 (the #191 notebook/shared-logic refactor merged), with the live
> Fabric workspaces at the 2026-12-19 rollout.
> Snapshot: 2026-12-19.

## Legend

| Colour | Meaning |
|---|---|
| Green | Implemented **and** verified live in the current Fabric workspaces. |
| Amber | Implemented and partly run live; the end-to-end outcome is still pending. |
| Red | Not built / not run yet — remaining work. |
| Grey | External or manual step (not expressible in Git). |

## 1. Control plane and item deployment

Read from `scripts/bootstrap.py`, `scripts/deploy.py`, `scripts/check_conventions.py` and the
item definitions under `fabric/`. Bootstrap is idempotent and provisions workspace → folders →
schema-enabled lakehouses → `Files/_config` (+ `Files/reference` in gold) → generated
`parameter.yml` → ML registry. Deploy is `fabric-cicd` create-or-update from `fabric/<profile>/`,
stages the `fabric_forecast` wheel into each profile's Environment, and publishes minimal
notebooks. All 15 notebooks are thin entrypoints (parameters, imports, configuration and
top-level calls); reusable logic lives in `src/fabric_forecast` and `scripts/check_conventions.py`
rejects notebook-local `def`/`class` declarations (AGENTS.md rule 15).

```mermaid
flowchart TB
  subgraph REPO["Repository (source of truth)"]
    DP["conf/dataplatform.toml"]:::done
    AN["conf/analytics.toml"]:::done
    ITEMS["fabric/dataplatform/ + fabric/analytics/"]:::done
    WHEEL["src/fabric_forecast → fabric_forecast wheel"]:::done
    REF["conf/reference/*.csv"]:::done
    MAN["conf/manifest.csv"]:::done
  end

  BS["scripts/bootstrap.py"]:::done
  DEP["scripts/deploy.py (fabric-cicd + wheel staging)"]:::done

  subgraph CP["Control plane — ws_dataplatform_dev / ws_analytics_dev"]
    CAP["Fabric trial FTL64 (portal, one-time)"]:::manual
    WS["Workspace + folders (bronze/silver/gold/ops · ml/ops)"]:::done
    LH["lh_bronze · lh_silver · lh_gold · lh_analytics (schema-enabled)"]:::done
    REG["ml/registry: MLExperiment + MLModel 'demand'"]:::done
    PAR["fabric/{profile}/parameter.yml (generated, gitignored)"]:::done
  end

  subgraph IP["Item plane"]
    NB["Notebooks (15 minimal entrypoints; 0 def/class)"]:::done
    ENV["Forecast_Environment: Runtime 2.0 + Nixtla + wheel (5 analytics notebooks)"]:::done
    DPENV["Dataplatform_Environment: Runtime 2.0 + pandas/numpy + wheel (10 data-platform notebooks)"]:::done
  end

  CAP --> WS
  DP --> BS
  AN --> BS
  WS --> LH
  BS --> WS
  BS --> LH
  BS --> REG
  BS --> PAR
  ITEMS --> DEP
  WHEEL --> DEP
  PAR --> DEP
  DEP --> NB
  DEP --> ENV
  DEP --> DPENV
  ENV --> NB
  DPENV --> NB
  MAN --> NB
  REF --> NB

  classDef done fill:#d4edda,stroke:#28a745,color:#155724;
  classDef partial fill:#fff3cd,stroke:#ffc107,color:#856404;
  classDef pending fill:#f8d7da,stroke:#dc3545,color:#721c24;
  classDef manual fill:#e2e3e5,stroke:#6c757d,color:#383d41;
```

**2026-12-19 live rollout (#191):** bootstrap was idempotent for both profiles;
`Dataplatform_Environment` was published in Full mode in 413.3 s and `Forecast_Environment`
was republished with the updated wheel in 531.5 s; all 10 data-platform and 5 analytics
notebooks were republished; the `Enable_Bronze_CDF` (data-platform import/run) and
`Analytics_Smoke` Fabric jobs both completed.

## 2. End-to-end data + ML pipeline (current state)

Every edge below corresponds to an actual read/write in a notebook or script. Status
colours show what is live today versus what is still pending.

```mermaid
flowchart LR
  TLC["NYC TLC parquet (CloudFront)"]:::done
  MAN["manifest.csv + ingest.json"]:::done

  subgraph DP["ws_dataplatform_dev — medallion"]
    BR["bronze_{service} x4<br/>partition year_month · CDF"]:::done
    SI["silver_trips<br/>canonical · valid_for_count"]:::done
    GO["gold_demand_hourly / daily<br/>gold_features · dims"]:::done
  end

  ING["Ingest_Bronze"]:::done
  BSI["Build_Silver"]:::done
  VSI["Validate_Silver"]:::done
  BGO["Build_Gold"]:::done
  VGO["Validate_Gold"]:::done

  TLC --> MAN --> ING --> BR
  BR --> BSI --> SI
  SI --> VSI
  SI --> BGO --> GO
  GO --> VGO

  subgraph RP["August replay (#35 · D9/D20) — complete 2026-12-13"]
    PRE["Prepare_Replay<br/>download Aug, split per 15-min slot"]:::done
    RA["Replay_Month (slot | accelerated)<br/>chunk → silver delete+insert → gold MERGE"]:::done
    LED["gold_replay_ledger<br/>(slice_id,service) + lease"]:::done
    RWM["gold_replay_watermark<br/>per-service last written hour"]:::done
    CK["gold_replay_clock<br/>mode=replay · simulated_now"]:::done
    VR["Validate_Replay<br/>2026-07 replay vs bulk (full-month T4 optional)"]:::partial
  end
  BR -. August not bulk-ingested .-> PRE
  PRE --> RA
  SI -. delete+insert .-> RA
  RA --> LED
  RA --> RWM
  RA --> CK
  RA --> GO
  RA -. validated by .-> VR

  subgraph ANWS["ws_analytics_dev — consumer + forecast"]
    SMOKE["Analytics_Smoke → analytics_smoke"]:::done
    VANA["Validate_Analytics"]:::done
    TR["Train_Forecast<br/>AutoMLForecast · 672h · D22 guards<br/>interval residuals + report"]:::done
    MODEL["MLflow registry 'demand' v3 → Production<br/>candidate v4/v5 retained (D22)"]:::done
    BASE["forecast_monitoring_baseline<br/>r0 per series/version"]:::done
    IR["forecast_interval_residuals<br/>+ interval_report (v3)"]:::done
    SV["Serve_Forecast (hourly)<br/>H=f+3h · lease · 675→672 · origin_bootstrap_v1"]:::done
    PRED["gold_predictions (lh_analytics)"]:::done
    MON["Monitor_Forecast<br/>R_k 24h · δ=20% · N=3 · DM + 7d cooldown"]:::done
    GMON["gold_monitoring + retrain_requested (persisted)"]:::done
    DISP["Retraining dispatch → challenger pipeline"]:::pending
  end
  GO --> SMOKE --> VANA
  GO --> TR --> MODEL --> SV
  TR --> BASE
  TR --> IR --> SV
  GO --> SV --> PRED
  PRED --> MON
  GO --> MON
  BASE --> MON
  MON --> GMON --> DISP

  SC["OneLake shortcut<br/>lh_gold.dbo.gold_predictions"]:::done
  SCH["schedule_forecast.py<br/>hourly · Eastern Standard Time"]:::done
  DASH["Streamlit dashboard<br/>live on Render (#87/#194/#195)"]:::done
  EVAL["evaluate_intervals.py<br/>coverage / pinball"]:::partial

  PRED --> SC
  SCH --> SV
  PRED --> DASH
  SC --> EVAL
  GO --> EVAL

  classDef done fill:#d4edda,stroke:#28a745,color:#155724;
  classDef partial fill:#fff3cd,stroke:#ffc107,color:#856404;
  classDef pending fill:#f8d7da,stroke:#dc3545,color:#721c24;
  classDef manual fill:#e2e3e5,stroke:#6c757d,color:#383d41;
```

## 3. What each stage does now (code-verified)

**Notebooks and shared library (2026-12-18/19, #191).**

All 15 Fabric notebooks are minimal entrypoints: parameters, imports, configuration and top-level
calls. Reusable validation, calendar/DST, ingest, silver, gold, replay, maintenance, CDF, serving
and analytics logic lives in `src/fabric_forecast/` (including `validation`, `timegrid`, `ingest*`,
`silver*`, `quality`, `cdf*`, `maintenance*`, `gold_*`, `replay*`, `serving_store`,
`analytics_checks` and `orchestration`). The `scripts/*_helpers.py` and `scripts/replay*.py`
modules are compatibility shims re-exporting the shared implementations. `scripts/check_conventions.py`
rejects any notebook-local `def`, `async def` or `class`; the current tree has zero such
declarations.

**Data platform — bulk path (2019-02 → 2026-07), live.**

- `Ingest_Bronze` reads `manifest.csv` + `ingest.json` from `lh_bronze/Files/_config`,
  downloads each month from CloudFront, validates size/etag, and writes one
  `bronze_<service>` table per channel (partitioned by `year_month`) plus the technical
  metadata; it enables CDF and records `bronze_ingest_log` and `Files/_ingest_log/*`.
- `Build_Silver` reads `lh_bronze.dbo.bronze_<service>` and writes the canonical
  `silver_trips` (partitioned by `service, year_month`), with `valid_for_count`
  (`0 < duration ≤ 7200 s`) and `rejection_reasons`.
- `Validate_Silver` checks schema, bronze↔silver counts, validity, reason distribution,
  null-zone rate, duplicates and the fhvhv passenger-total formula.
- `Build_Gold` reads `silver_trips` + `conf/reference/*.csv` and writes
  `gold_code_lookup`, `gold_taxi_zone`, `gold_demand_hourly`, `gold_demand_daily` and
  `gold_features` (full overwrite). `Validate_Gold` checks dims vs CSV, hourly↔silver
  reconciliation, total/daily coherence, DST handling and feature leakage.

**August replay — complete (2026-12-13).**

- `Prepare_Replay` downloads the four August monthly files and writes per-slot chunks to
  `Files/_replay/<service>/slice_label=...`.
- `Replay_Month` (renamed from `Replay_August`, #71) runs one `(service, slot)` data path: read
  the chunk, delete+insert the canonical silver range, then MERGE the newly finalized hours
  (`h` final at `h + 1 h + D_max`) into `gold_demand_hourly`. It persists
  `gold_replay_ledger` (`pending|running|done|failed|missing|quarantined`, retry cap 3,
  lease via a `running` row), `gold_replay_watermark` (per-service last written hour) and
  `gold_replay_clock` (`mode=replay`, simulated slot). The accelerated pass completed
  11,952/11,952 with `failed=0`; the final serving watermark is origin `2026-09-01 02:00` local
  (`2026-09-01 06:00Z`) / `data_through 2026-08-31 23:00` local (`2026-09-01 03:00Z`).
- `Validate_Replay` compares one month of replay tables against the bulk tables with
  `exceptAll` both ways (gold) and per-service aggregates (silver); the July T4 is exact for
  yellow/fhv/fhvhv and the green cross-month stray was fixed by #72. The full-month T4 across all
  four services remains an optional long run.

**Analytics — forecast, serving and monitoring.**

- `Analytics_Smoke` reads `gold_features` + `gold_demand_hourly` cross-workspace (four-part
  reference, no copy) and writes `analytics_smoke`; `Validate_Analytics` compares it to
  live gold. `Analytics_Smoke` was re-run successfully against the 2026-12-19 rollout.
- `Train_Forecast` builds the UTC model series, tunes `AutoMLForecast` per scheme
  (`A_full`, `B_postcovid`) over `lgb/xgb/cat/enet`, selects on `val` by MASE/WAPE, refits
  the winner on `train + val`, registers `demand`, and (on promotion) writes
  `forecast_calibration`. It writes `forecast_monitoring_baseline`, the rolling-origin
  `forecast_interval_residuals` (keyed by the effective serving version/method) and
  `_train_log/interval_report.json`, and `Files/_train_log/summary.json` (champion block
  records `interval_method`; a retained candidate cannot override it). The August walk-forward +
  D22 guards ran on a full window on 2026-12-15 (candidate v4 retained) and 2026-12-16
  (candidate v5 retained; champion remains `demand` v3, 672 h).
- `Serve_Forecast` derives `H = f + (D_max + 1)` from the last finalized hour, resolves the
  replay clock, takes a lease in `forecast_watermark`, updates the champion, predicts
  `raw_steps` and keeps the last `product_horizon`, reconciles cross-sectional + temporal,
  reads the interval method from the champion block (legacy fallback for old summaries) and
  applies it with the served-version residuals, validates the schema, and writes `gold_predictions`
  (delete+insert by origin, partitioned by local date/hour). It is scheduled hourly and live at
  origin `2026-09-01 06:00`.
- `Monitor_Forecast` reads `gold_demand_hourly` + `gold_predictions` (latest origin per
  hour) + the baseline, computes `R_k` on 24 h windows, applies `δ=20%`, `N=3` and writes
  `gold_monitoring` (32 windows for serving v3, hourly schedule `ae2f96e6`); `retrain_requested`
  is persisted but the challenger dispatch is not wired.
- The `gold_predictions` table is exposed in `lh_gold` through a OneLake shortcut; the Streamlit
  dashboard (live at <https://fabric-forecast-dashboard.onrender.com>; #87, redeployed by
  workflow run `50434473959` after the #194/#195 image fix; `/_stcore/health` returned HTTP 200
  on 2026-12-19) and `scripts/evaluate_intervals.py` read it over the SQL endpoint.

## 4. What remains to finish it

The replay, August evaluation, monitoring, origin-bootstrap intervals, Render dashboard
hosting, minimal-notebook shared-wheel rollout (#191, 2026-12-19) and Render image fix
(#194/#195, 2026-12-19) are live. What remains is integration and the trial close.

```mermaid
flowchart LR
  D["Retraining dispatch → challenger pipeline"]:::pending
  T4["Optional full-month T4<br/>across all four services (D20)"]:::partial
  TUNE["Interval calibration tuning follow-up<br/>(yellow day/week over-cover)"]:::partial
  CLOSE["Close: scheduled export + reproducibility drill<br/>+ OneLake footprint measurement"]:::pending
  FREEZE["Freeze 2027-01-20 · trial expiry ~2027-01-25"]:::manual

  D --> CLOSE
  T4 -.-> CLOSE
  TUNE -.-> CLOSE
  CLOSE --> FREEZE

  classDef done fill:#d4edda,stroke:#28a745,color:#155724;
  classDef partial fill:#fff3cd,stroke:#ffc107,color:#856404;
  classDef pending fill:#f8d7da,stroke:#dc3545,color:#721c24;
  classDef manual fill:#e2e3e5,stroke:#6c757d,color:#383d41;
```

| # | Remaining item | Evidence in code | Blocked by |
|---|---|---|---|
| 1 | Retraining dispatch to challenger pipeline | `retrain_requested` persisted by `Monitor_Forecast` | open decision |
| 2 | Close: scheduled export + reproducibility drill + OneLake measurement | `scripts/destroy.py` + `bootstrap.py` + `deploy.py` | decision/time |
| 3 | Optional full-month T4 across all four services | `Validate_Replay` | optional long run |
| 4 | Interval calibration tuning follow-up | `docs/interval-calibration.md` | optional (yellow day/week over-cover) |
| 5 | Scheduler overlap / Phase-0 verification | `src/fabric_forecast/replay.py` lease, `conf` cadence | open decision |

Already done and not on this list: the three-lakehouse medallion, the analytics consumer, the
August replay (11,952/11,952), the 672-hour retrain and live serving (`demand` v3), the August
evaluation and guarded promotion, the hourly `Monitor_Forecast` schedule, the origin-bootstrap
intervals (`origin_bootstrap_v1`, 2026-12-16), the live Render dashboard
(<https://fabric-forecast-dashboard.onrender.com>), the status/destroy/versions tooling, the
Python 3.12/3.13 CI matrix and Ubuntu justfile validation, the enforced GitHub security gates
(secret scanning, push protection, Dependabot alerts/security updates and the ruleset requiring
`Lint, type-check and test` plus `Secret scan`, verified 2026-12-18), the minimal-notebook
shared-wheel refactor and rollouts (#191, 2026-12-18/19), and the Render image shared-package fix
with its CI-gated deploy (#194/#195, 2026-12-19). The Render deploy workflow is CI-gated and
active.

## 5. How this diagram was derived (code references)

| Section | Read from |
|---|---|
| Control plane / deployment | `scripts/bootstrap.py`, `scripts/deploy.py`, `scripts/check_conventions.py`, `scripts/ml_registry.py`, `conf/*.toml` |
| Shared notebook logic (#191) | `src/fabric_forecast/{validation,timegrid,ingest*,silver*,quality,cdf*,maintenance*,gold_*,replay*,serving_store,analytics_checks,orchestration}.py`; all `fabric/**/notebook-content.py` are minimal entrypoints |
| Bronze / Silver / Gold | `fabric/dataplatform/{bronze,silver,gold,ops}/**/notebook-content.py` + `src/fabric_forecast/{ingest*,silver*,gold*,quality,cdf*,maintenance*}.py` |
| Replay | `fabric/dataplatform/ops/{Prepare_Replay,Replay_Month,Validate_Replay}.Notebook/notebook-content.py` + `src/fabric_forecast/replay*.py`; `scripts/replay*.py` are shims |
| Forecast core | `src/fabric_forecast/{config,horizon,series,tune,train,select,reconcile,schema,job,watermark,monitoring,intervals}.py` |
| Train / Serve / Monitor / analytics checks | `fabric/analytics/**/notebook-content.py` + `src/fabric_forecast/{serving_store,analytics_checks,orchestration}.py` |
| Scheduling | `scripts/schedule_forecast.py` |
| Consumption | `scripts/dashboard.py`, `scripts/evaluate_intervals.py`, `app/streamlit_app.py` |
| Environment | `fabric/analytics/ml/Forecast_Environment.Environment/{Setting/Sparkcompute.yml,Libraries/PublicLibraries/environment.yml}`, `fabric/dataplatform/ops/Dataplatform_Environment.Environment/{Setting/Sparkcompute.yml,Libraries/PublicLibraries/environment.yml}` |
| Ops | `scripts/status.py`, `scripts/destroy.py`, `justfile` |
