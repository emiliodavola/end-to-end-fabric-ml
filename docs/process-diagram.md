# End-to-end process — current state and remaining work

> This document is derived from the **code**: the scripts under `scripts/`, the shared
> library under `src/fabric_forecast/`, the Fabric item definitions under `fabric/`, and
> the configuration under `conf/`. Where the prose docs and the code disagree, the code
> wins; this diagram was read from the code, not from the other `.md` files.
>
> Branch scope: `feat/august-replay` (the August 15-minute replay is in progress).
> Snapshot: 2026-12-09.

## Legend

| Colour | Meaning |
|---|---|
| Green | Implemented **and** verified live in the current Fabric workspaces. |
| Amber | Implemented and partly run live; the end-to-end outcome is still pending. |
| Red | Not built / not run yet — remaining work. |
| Grey | External or manual step (not expressible in Git). |

## 1. Control plane and item deployment

Read from `scripts/bootstrap.py` and `scripts/deploy.py`. Bootstrap is idempotent and
provisions workspace → folders → schema-enabled lakehouses → `Files/_config` (+
`Files/reference` in gold) → generated `parameter.yml` → ML registry. Deploy is
`fabric-cicd` create-or-update from `fabric/<profile>/`, and stages the `fabric_forecast`
wheel into the Environment.

```mermaid
flowchart TB
  subgraph REPO["Repository (source of truth)"]
    DP["conf/dataplatform.toml"]:::done
    AN["conf/analytics.toml"]:::done
    ITEMS["fabric/dataplatform/ + fabric/analytics/"]:::done
    REF["conf/reference/*.csv"]:::done
    MAN["conf/manifest.csv"]:::done
  end

  BS["scripts/bootstrap.py"]:::done
  DEP["scripts/deploy.py (fabric-cicd)"]:::done

  subgraph CP["Control plane — ws_dataplatform_dev / ws_analytics_dev"]
    CAP["Fabric trial FTL64 (portal, one-time)"]:::manual
    WS["Workspace + folders (bronze/silver/gold/ops · ml/ops)"]:::done
    LH["lh_bronze · lh_silver · lh_gold · lh_analytics (schema-enabled)"]:::done
    REG["ml/registry: MLExperiment + MLModel 'demand'"]:::done
    PAR["fabric/{profile}/parameter.yml (generated, gitignored)"]:::done
  end

  subgraph IP["Item plane"]
    NB["Notebooks (Fabric Git format)"]:::done
    ENV["Forecast_Environment: Runtime 2.0 + pinned Nixtla + wheel"]:::done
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
  PAR --> DEP
  DEP --> NB
  DEP --> ENV
  ENV --> NB
  MAN --> NB
  REF --> NB

  classDef done fill:#d4edda,stroke:#28a745,color:#155724;
  classDef partial fill:#fff3cd,stroke:#ffc107,color:#856404;
  classDef pending fill:#f8d7da,stroke:#dc3545,color:#721c24;
  classDef manual fill:#e2e3e5,stroke:#6c757d,color:#383d41;
```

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

  subgraph RP["August replay (#35 · D9/D20)"]
    PRE["Prepare_Replay<br/>download Aug, split per 15-min slot"]:::done
    RA["Replay_August (slot | accelerated)<br/>chunk → silver delete+insert → gold MERGE"]:::partial
    LED["gold_replay_ledger<br/>(slice_id,service) + lease"]:::partial
    RWM["gold_replay_watermark<br/>per-service last written hour"]:::partial
    CK["gold_replay_clock<br/>mode=replay · simulated_now"]:::done
    VR["Validate_Replay<br/>2026-07 replay vs bulk"]:::partial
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
    TR["Train_Forecast<br/>A_full/B_postcovid · AutoMLForecast<br/>lgb/xgb/cat/enet · select MASE/WAPE"]:::partial
    MODEL["MLflow registry 'demand' → Production<br/>forecast_calibration (672h retrain pending)"]:::partial
    BASE["forecast_monitoring_baseline<br/>r0 per series/version"]:::done
    SV["Serve_Forecast (hourly)<br/>H=f+3h · lease · 675→672 · reconcile · validate"]:::done
    PRED["gold_predictions (lh_analytics)"]:::done
    MON["Monitor_Forecast<br/>R_k 24h · δ=20% · N=3 · DM + 7d cooldown"]:::partial
    GMON["gold_monitoring + retrain_requested (persisted)"]:::partial
    DISP["Retraining dispatch → challenger (#36)"]:::pending
  end
  GO --> SMOKE --> VANA
  GO --> TR --> MODEL --> SV
  TR --> BASE
  GO --> SV --> PRED
  PRED --> MON
  GO --> MON
  BASE --> MON
  MON --> GMON --> DISP

  SC["OneLake shortcut<br/>lh_gold.dbo.gold_predictions"]:::done
  SCH["schedule_forecast.py<br/>hourly · Eastern Standard Time"]:::done
  DASH["Streamlit dashboard (local)"]:::partial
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

**August replay — live but not complete.**

- `Prepare_Replay` downloads the four August monthly files and writes per-slot chunks to
  `Files/_replay/<service>/slice_label=...`.
- `Replay_August` runs one `(service, slot)` data path: read the chunk, delete+insert the
  canonical silver range, then MERGE the newly finalized hours
  (`h` final at `h + 1 h + D_max`) into `gold_demand_hourly`. It persists
  `gold_replay_ledger` (`pending|running|done|failed|missing|quarantined`, retry cap 3,
  lease via a `running` row), `gold_replay_watermark` (per-service last written hour) and
  `gold_replay_clock` (`mode=replay`, simulated slot). Modes: `slot` and `accelerated`
  (`REPLAY_START 2026-08-01T0000` → `REPLAY_END 2026-09-01T0245`).
- `Validate_Replay` compares one month of replay tables against the bulk tables with
  `exceptAll` both ways (gold) and per-service aggregates (silver).

**Analytics — forecast, serving and monitoring.**

- `Analytics_Smoke` reads `gold_features` + `gold_demand_hourly` cross-workspace (four-part
  reference, no copy) and writes `analytics_smoke`; `Validate_Analytics` compares it to
  live gold.
- `Train_Forecast` builds the UTC model series, tunes `AutoMLForecast` per scheme
  (`A_full`, `B_postcovid`) over `lgb/xgb/cat/enet`, selects on `val` by MASE/WAPE, refits
  the winner on `train + val`, registers `demand`, and (on promotion) writes
  `forecast_calibration`. It writes `forecast_monitoring_baseline` and the
  `Files/_train_log/summary.json`. The August walk-forward + D22 guards run only when a
  full product window exists — currently pending.
- `Serve_Forecast` derives `H = f + (D_max + 1)` from the last finalized hour, resolves the
  replay clock, takes a lease in `forecast_watermark`, updates the champion, predicts
  `raw_steps` and keeps the last `product_horizon`, reconciles cross-sectional + temporal,
  validates the schema, and writes `gold_predictions` (delete+insert by origin, partitioned
  by local date/hour). It is scheduled hourly.
- `Monitor_Forecast` reads `gold_demand_hourly` + `gold_predictions` (latest origin per
  hour) + the baseline, computes `R_k` on 24 h windows, applies `δ=20%`, `N=3` and writes
  `gold_monitoring`; `retrain_requested` is persisted but not dispatched.
- The `gold_predictions` table is exposed in `lh_gold` through a OneLake shortcut; the local
  Streamlit dashboard and `scripts/evaluate_intervals.py` read it over the SQL endpoint.

## 4. What remains to finish it

The gap is almost entirely **runtime validation**, not new features. Code exists for every
stage marked green/amber; the missing outcome is a complete August month flowing through the
replay so the forecast can be evaluated, monitored and promoted on real data.

```mermaid
flowchart LR
  R["Finish the August replay<br/>full accelerated pass + serving watermark"]:::partial
  EQ["Full-month 2026-07 equivalence<br/>(only the bounded 3-hour run passed)"]:::pending
  H["Evaluate the champion on August<br/>(walk-forward + D22 guards)"]:::pending
  M["Deploy · run · schedule Monitor_Forecast<br/>live alerts on a promoted champion"]:::pending
  D["Retraining dispatch → challenger pipeline (#36)"]:::pending
  RT["4-week (672 h) retrain (D40)<br/>mandatory; re-evaluate intervals"]:::pending
  IV["Horizon-aware interval calibration (#41)<br/>coverage / pinball once actuals exist"]:::pending
  CLOSE["Close: scheduled export + reproducibility drill<br/>+ OneLake footprint measurement"]:::pending
  FREEZE["Freeze 2027-01-20 · trial expiry ~2027-01-25"]:::manual

  R --> EQ
  R --> H
  H --> RT
  R --> IV
  R --> M
  M --> D
  RT --> IV
  RT --> CLOSE
  IV --> CLOSE
  D --> CLOSE
  CLOSE --> FREEZE

  classDef done fill:#d4edda,stroke:#28a745,color:#155724;
  classDef partial fill:#fff3cd,stroke:#ffc107,color:#856404;
  classDef pending fill:#f8d7da,stroke:#dc3545,color:#721c24;
  classDef manual fill:#e2e3e5,stroke:#6c757d,color:#383d41;
```

| # | Remaining item | Evidence in code | Blocked by |
|---|---|---|---|
| 1 | Full August accelerated pass; serving watermark advances | `Replay_August` (`MODE=accelerated`), `gold_replay_watermark` | long run |
| 2 | Full-month 2026-07 replay ≡ bulk | `Validate_Replay` (bounded 3 h passed) | run 2 |
| 3 | August evaluation + guarded promotion | `Train_Forecast` `august_walk_forward`, `promotion_decision` | #1 (full 672 h window) |
| 4 | Monitor live: deploy, run, schedule, real alerts | `Monitor_Forecast`, `schedule_forecast.py --item monitor` | promoted champion with baseline |
| 5 | Retraining dispatch (#36) | `retrain_requested` persisted in `Monitor_Forecast` | #4 + replay |
| 6 | 4-week (672 h) retrain (D40) | `conf/forecast.json` `product_horizon=672`; live v6 is 168 h | #3 |
| 7 | Horizon-aware interval calibration (#41) | `src/fabric_forecast/intervals.py`, `reconcile.py` | #1 (actuals) |
| 8 | Dashboard hosting (local today) | `app/streamlit_app.py`, `scripts/dashboard.py` | decision |
| 9 | Reproducibility drill + scheduled export + OneLake measurement | `scripts/destroy.py` + `bootstrap.py` + `deploy.py` | replay finished |
| 10 | Scheduler overlap / Phase-0 verification | `scripts/replay.py` lease, `conf` cadence | open decision |
| 11 | GitHub UI security toggles (secret scanning, Dependabot, ruleset) | manual | manual |

Already done and not on this list: the three-lakehouse medallion, the analytics consumer, the
168-hour forecast (training v6, serving, watermark, shortcut, hourly schedule, dashboard),
the status/destroy/versions tooling, and the code + tests for monitoring and the replay.

## 5. How this diagram was derived (code references)

| Section | Read from |
|---|---|
| Control plane / deployment | `scripts/bootstrap.py`, `scripts/deploy.py`, `scripts/ml_registry.py`, `conf/*.toml` |
| Bronze / Silver / Gold | `fabric/dataplatform/{bronze,silver,gold,ops}/**/notebook-content.py`, `scripts/gold_helpers.py` |
| Replay | `fabric/dataplatform/ops/{Prepare_Replay,Replay_August,Validate_Replay}.Notebook/notebook-content.py`, `scripts/replay*.py` |
| Forecast core | `src/fabric_forecast/{config,horizon,series,tune,train,select,reconcile,schema,job,watermark,monitoring,intervals}.py` |
| Train / Serve / Monitor | `fabric/analytics/ml/{Train_Forecast,Serve_Forecast,Monitor_Forecast}.Notebook/notebook-content.py` |
| Scheduling | `scripts/schedule_forecast.py` |
| Consumption | `scripts/dashboard.py`, `scripts/evaluate_intervals.py`, `app/streamlit_app.py` |
| Environment | `fabric/analytics/ml/Forecast_Environment.Environment/{Setting/Sparkcompute.yml,Libraries/PublicLibraries/environment.yml}` |
| Ops | `scripts/status.py`, `scripts/destroy.py`, `justfile` |
