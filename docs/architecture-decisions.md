# Architecture and design decisions

> Self-contained decision record for the `end-to-end-fabric-ml` PoC. Everything needed to act is
> in this file; `nyc-tlc-dataset-notes.md` holds the same dataset evidence in more detail but is
> **not required** to read this document.
> Status labels: `[decided]` = agreed, `[proposed]` = recommended and awaiting confirmation,
> `[open]` = not decided, `[deferred]` = out of phase 1.
> Units: comma thousands, dot decimals. Dates are ISO (`YYYY-MM-DD`).

## 1. Context and hard constraints

- Platform is **Microsoft Fabric**. The PoC must be reproducible and **anti-clickops**: every
  resource, item and job is created and run from code (`fab`, Fabric REST, `fabric-cicd`, `az`).
  No step may require a portal click.
- Capacity is a **Fabric trial FTL64**: 64 CUs, started 2026-11-27, **expires around
  2027-01-25**. Today is 2026-11-30, so ~56 days remain. The expiry is a hard deadline.
- The team is **one person**, part-time. The plan must fit that, not an imaginary team.
- Workspace `ws_dataplatform_dev`; lakehouses `lh_bronze`, `lh_silver`, `lh_gold` (one per
  medallion layer, D33).
- The Fabric trial is the **only** manual (portal) step. It is one-time and already done.

## 2. Dataset (self-contained summary)

### 2.1 Source and coverage

Official source: `https://d37ci6vzurychx.cloudfront.net/trip-data/<service>_tripdata_<YYYY-MM>.parquet`.
Monthly parquet, published with a **~two-month delay**. The Hugging Face mirror
(`thanhtan2210/nyc-tlc-trip-records`, 14 months) is only a byte-stable CI fixture.

| Service | Months listed | Range | First usable month |
|---|---|---|---|
| yellow | 213 | 2009-01 → 2026-09 | **2011-01** (modern schema) |
| green | 158 | 2013-08 → 2026-09 | **2014-01** (2013-08 … 2013-12 return 404) |
| fhv | 140 | 2015-01 → 2026-08 | 2015-01 |
| fhvhv | 92 | 2019-02 → 2026-09 | 2019-02 |

The page listing is not fully reliable: five green months are advertised and missing, and
**fhv has no 2026-09 file**.

**Schema boundary**: `2011-01` is the first month with modern column names **and populated zone
IDs** (`PULocationID`/`DOLocationID` null count = 0). 2010-12 and earlier use a legacy schema
(`vendor_name`, `Start_Lon`) with no zone columns. The 2011-01 file was rebuilt by the TLC in
2022 (Last-Modified 2022-06-30) and carries retro-added columns.

### 2.2 Column evolution

| Month | Columns | Note |
|---|---|---|
| 2009-01 | 18 | legacy names, no zones |
| 2010-12 | 18 | legacy names, no zones |
| 2011-01 | 19 | modern names, zones populated |
| 2019-01 | 19 | |
| 2025-06 | 20 | + `cbd_congestion_fee` |
| 2026-07 | 21 | + `request_source` (measured in the bronze slice) |

Column counts above are **yellow's**. Green has 21 columns (adds `ehail_fee`, `trip_type`, no
`Airport_fee`); fhvhv has 25 (request/on-scene times, `trip_miles`/`trip_time`, `driver_pay`, the
five `Y/N` flags, money columns); fhv has 7. Do not treat “20 columns” as a cross-service fact.

Casing traps: `Airport_fee` (capital A, yellow from 2020) vs `airport_fee` (lowercase, 2011 and
fhvhv). `PULocationID` (yellow/green/fhvhv, int32) vs `PUlocationID` (fhv, lowercase l, int64).
There is no `Airport_fee` in green; green has `ehail_fee` (100 % null) and `trip_type`.

### 2.3 Canonical union map

| Canonical field | yellow | green | fhv | fhvhv |
|---|---|---|---|---|
| service | — | — | — | — |
| pickup_ts | `tpep_pickup_datetime` | `lpep_pickup_datetime` | `pickup_datetime` | `pickup_datetime` |
| dropoff_ts | `tpep_dropoff_datetime` | `lpep_dropoff_datetime` | `dropOff_datetime` | `dropoff_datetime` |
| request_ts | — | — | — | `request_datetime` |
| on_scene_ts | — | — | — | `on_scene_datetime` |
| pu_zone | `PULocationID` int32 | `PULocationID` int32 | `PUlocationID` int64 | `PULocationID` int32 |
| do_zone | `DOLocationID` int32 | `DOLocationID` int32 | `DOlocationID` int64 | `DOLocationID` int32 |
| trip_miles | `trip_distance` | `trip_distance` | — | `trip_miles` |
| trip_seconds | derived | derived | derived | `trip_time` (int64) |
| fare_amount | `fare_amount` | `fare_amount` | — | `base_passenger_fare` |
| tip_amount | `tip_amount` | `tip_amount` | — | `tips` |
| total_amount | `total_amount` | `total_amount` | — | derived |
| payment_type | `payment_type` | `payment_type` | — | — |
| airport_fee | `Airport_fee` | — | — | `airport_fee` |
| cbd_fee | `cbd_congestion_fee` | `cbd_congestion_fee` | — | `cbd_congestion_fee` |

Exclusive: green `ehail_fee`, `trip_type`; fhv `dispatching_base_num`, `Affiliated_base_number`,
`SR_Flag` (100 % null); fhvhv `hvfhs_license_num`, `dispatching_base_num`,
`originating_base_num`, `tolls`, `bcf`, `sales_tax`, `congestion_surcharge`, `driver_pay`, and
five `Y/N` flags (`shared_request_flag`, `shared_match_flag`, `access_a_ride_flag`,
`wav_request_flag`, `wav_match_flag`).

A `UNION ALL` needs explicit handling per column: select each source column, alias it to its
canonical name, cast the zone IDs (`int32` everywhere, `int64` in fhv), and fill absent columns
with typed nulls (e.g. `airport_fee` is null for green and fhv; `cbd_fee` and the money columns are
null for fhv). Do not rely on case folding: `Airport_fee` (yellow) and `airport_fee` (fhvhv) are
different source names, so select each explicitly and alias it.

For fhvhv, `trip_time` is a precomputed passenger-time column, **not** the counting duration:
`dur_i` for the counting rule is always `dropoff − pickup` (§4, D25), uniformly for all four
services. `trip_time` is kept only as an optional feature / validation column.

### 2.4 Volume

Measured snapshots:

| Service | Rows (2025-06) | File size |
|---|---|---|
| fhvhv | 19,868,009 | 468 MB |
| yellow | 4,322,960 | 70.1 MB |
| fhv | 2,231,731 | 23.2 MB |
| green | 49,390 | 1.2 MB |

Share of trips: fhvhv ~76 %, yellow ~16 %, fhv ~8 %, green ~0.2 %. A demand model on yellow
alone covers only ~16 % of the market.

Estimated total size: **~70 GB** from 2011-01 to 2026-09, of which fhvhv is ~44 GB (~480 MB per
month). From 2019-02: ~50 GB. From 2023-01: ~24 GB. These are estimates from measured samples.
August 2026 yellow is 3,336,716 trips (56.3 MB).

### 2.5 Data quality (measured)

Cleaning funnel for yellow June 2025. The first four rows are the **ETA** funnel; the last row is
the **counting** rule of D3, which is deliberately different (it does not filter on fare or card).

| Filter | Rows | % |
|---|---|---|
| raw | 4,322,960 | 100.00 |
| duration 1 min – 6 h | 4,205,105 | 97.27 |
| + distance 0.1 – 50 mi | 4,077,500 | 94.32 |
| + fare 2.5 – 300 | 3,834,348 | 88.70 |
| + card only (`payment_type = 1`) | 2,510,603 | 58.08 |
| **counting rule of D3** (duration > 0 and ≤ D_max) | *(re-measure; no zone filter)* | — |

- **Null clusters are structural.** Yellow: the 1,212,946 nulls in `RatecodeID` are exactly the
  `payment_type = 0` rows (Flex Fare); the same rows are null in `passenger_count`,
  `store_and_fwd_flag`, `congestion_surcharge` and `Airport_fee`.
- **`ehail_fee` is 100 % null** in green.
- **fhv has 80.53 % null pickup zone**, 15.62 % null drop-off, only 19.47 % with both. Zones are
  therefore **not** a counting requirement (D24); they are a feature and a quality signal.
- **Outliers dominate raw statistics.** `trip_distance` max = 261,262 miles; duration max =
  515,766 s (~6 days). Pearson(duration, distance) over the raw file = 0.0035; on a clean window
  (1–5 mi, 1–60 min) = 0.596. Pearson(fare, distance) on a clean window = 0.9296.
- **Negative fares are real trips.** 6.37 % of yellow rows have `fare_amount < 0`, and most of
  them have positive duration and distance (refunds; measured ≈91 %, dataset-notes §6.4). Money
  filters belong to ETA, not counting.
- **`cbd_congestion_fee`** in yellow June 2025: 3.12 M at 0.75, 1.15 M at 0.00, and 49,930 at
  **−0.75** (negative fee).
- **Stray rows outside the file month.** September 2026 has 22 rows outside September (3,876,044
  in the file, 3,876,022 inside).
- **No vehicle or driver identifier** in any service, and **no trip ID**. The finest identity is
  the company/base (`VendorID`, `dispatching_base_num`, `hvfhs_license_num`).

### 2.6 Demand baselines (exploratory, yellow June 2025, zone-hour)

These baselines were measured at the **zone-hour** grain (257 zones × 24 h) during dataset
exploration. They are evidence that demand is predictable, but they are **not** the target of this
PoC: the target is **channel-hour at city level** (D3, D4, §4), a different grain and scale
(fhvhv ≈ 27,600 trips/h vs green ≈ 69 trips/h, city-wide).

Train 2025-06-01 → 2025-06-20, test 2025-06-21 → 2025-06-30, MAE in trips per zone-hour:

| Baseline | MAE |
|---|---|
| global mean | 31.83 |
| zone-hour mean | 6.97 |
| same hour, previous week (lag-7) | 6.21 |

The **channel-hour lag-7 baseline** the model must beat is computed on the channel-hour series in
Phase 2, separately per channel, and reported with MASE/WAPE (D21). Never compare a zone-hour MAE
against a channel-hour forecast.

### 2.7 Documented shocks (reference only — September is not ingested)

The live month is **August 2026** (D8) because all four services are published. **September 2026 is
not ingested** and is not part of the pipeline: `fhv` has no 2026-09 file and the replay stops at
August. The September evidence below was measured during dataset exploration and is kept only as
**reference** to motivate the three-way trigger semantics (D10):

- **UN General Assembly, 2026-09-21 → 2026-09-25.** NYC DOT declared *Gridlock Alert Days*;
  measured 2026-09-21 had 106,667 trips (**−19.8 %** against the 7-day rolling median), the
  08–10 morning hours were **−35 %** versus other Mondays, and 19–21 were **+10 %**.
- **Nor'easter, 2026-09-23 → 2026-09-29.** State of emergency for NYC, gusts to 81 mph, 1.54 in
  of rain on 2026-09-27, flooded streets. Sunday 2026-09-27 had 122,204 trips versus 128,670 the
  previous Sunday.

Because September is not loaded, the trigger is validated on the **August replay plus fault
injection** (synthetic volume drops, null-zone spikes, injected outages), not on September data.
The three deviations must still produce different decisions: a recurring calendar event (fix the
feature), a transient shock (alert, do not retrain) and a slow regime shift (retrain).

## 3. Decisions

### D1 — Dataset `[decided]`

NYC TLC trip records from the official CloudFront URLs. Monthly files, ~2-month lag. The HF
mirror is only a CI fixture.

### D2 — History window `[decided]`

The **ingestion** window runs from 2019-02 (the first month with the complete four-channel
hierarchy) to 2026-07, plus the August replay. The canonical values live once in
`conf/window.json`; manifest, ingest, silver, gold build and gold validation consume that window
(the same file is uploaded to each lakehouse `_config` before running those notebooks; missing
`window.json` fails fast). `Validate_Gold` extends the effective end month to the latest replay
month in silver for its sample month, expected coverage and replay-month reconciliation. The
dataset's 2011-01 → 2019-01 total-only history
is available but **descoped** (D39). See D28 for the staged ingestion order.

### D3 — Target: `completed_trips` `[decided]`

The target is the **count of completed trips**, not "demand": the dataset only records trips that
happened and cannot separate "nobody asked" from "no car was available".

**Counting rule (all channels)**: `duration > 0` **and** `duration <= D_max = 2 h`.

- **No zone condition.** Zones are not required to count a trip (D24); they are a feature.
- Do **not** drop negative fares: most of them are real trips with a refund (dataset-notes §6.4).
- `D_max = 2 h` is `[decided]`: measured yellow p99 = 71 min and p99.9 = 109 min, so 2 h covers
  ~99.9 % of trips while bounding the truth delay of an hour (D25).

### D4 — Hierarchy `[decided]`

- **Cross-sectional**: total → channel (yellow, green, fhv, fhvhv).
- **Temporal**: hour → day → week. The **week total is derived by summing the seven days** and is
  reconciled with the hourly and daily levels (D23); there is no separate weekly model.
- **Borough is dropped from phase 1.** A trip has two geographies; with no vehicle ID the
  destination borough has no downstream consumer; fhv has 80.6 % null pickup zones; and dropping
  it makes every channel viable.
- **Forecast horizon: 672 hours (4 weeks), refreshed hourly (D40; originally 168 h/D23).**
  The product always forecasts `t` periods, `t` = 28 days and their hours.

### D5 — No target rescaling `[decided]`

Counts stay in trips.

- Dividing by 1,000 is a linear transform: it adds no information. For a tree model with L2 loss
  the split structure is unchanged; for Poisson/Tweedie, fractional labels are not a valid
  count likelihood and the regularizers that depend on the mean do change.
- Use a **Poisson/Tweedie** (or negative binomial) loss for counts.
- Predictions are expectations and may be fractional; keep decimals inside and round only at the
  presentation edge. If integers are required, use largest-remainder rounding so children still
  sum to the parent.

### D6 — Medallion layers `[decided]`

| Layer | Content | Rules |
|---|---|---|
| **Bronze** | The data as received | No business transformations. Only technical metadata: `_source_url`, `_etag`, `_ingested_at`, `_batch_id`; the validated row count is recorded in `bronze_ingest_log` |
| **Silver** | One row per trip, canonical schema | Renames, casts, derived duration, quality **as columns** (`valid_for_count`, `rejection_reasons`); `valid_for_eta` stays deferred with D17; source codes are preserved as typed values and labels are not stored here — rejected rows are kept |
| **Gold** | Aggregates, features and reference dimensions | `gold_demand_hourly`, `gold_demand_daily`, `gold_features`, `gold_predictions`, `gold_monitoring`, `gold_replay_ledger`; `gold_code_lookup` / `gold_taxi_zone` when a consumer needs labels |

The gold dimensions are the star-schema dimensions: `gold_code_lookup` (vendor, rate code, payment
type, green trip type and HVFHS license labels) and `gold_taxi_zone` (the TLC zone lookup). The
demand and features tables are the facts and aggregates. `gold_predictions` and
`gold_monitoring` are produced by the analytics consumer in `lh_analytics` and exposed in `lh_gold`
through a shortcut (no copy, D33). Silver stays at the trip grain and is not the star schema.

Bronze must stay raw so silver can be rebuilt when the criteria change. Monthly ingestion writes
**one bronze table per service** — `bronze_yellow`, `bronze_green`, `bronze_fhv`, `bronze_fhvhv` —
each partitioned by `year_month`, with the source schema untouched plus the technical metadata
(`_source_url`, `_etag`, `_ingested_at`, `_batch_id`). Keeping one table per service avoids a union
schema, which is a silver transformation. The replay uses `bronze_slice` (see D20). There is no
separate “landing” zone: bronze is the raw landing.

Each monthly write is aligned to the table's current schema (cast to the existing column types,
fill missing columns with null) and enables Delta schema evolution for new columns. Month-to-month
schema drift — for example fhv `PUlocationID` type/nullability in 2019-05/06, yellow's
`airport_fee`/`Airport_fee` casing, and the 2025 `cbd_congestion_fee` — therefore does not break
ingestion with `DELTA_FAILED_TO_MERGE_FIELDS`.

`Ingest_Bronze` enables CDF on each `bronze_<service>` table when it creates or updates it. The
`Enable_Bronze_CDF` notebook is a maintenance tool for tables that already exist; it is not part of a
fresh ingestion.

The medallion is implemented as **three separate schema-enabled lakehouses** — `lh_bronze`,
`lh_silver`, `lh_gold` — in one workspace (D33). Each lakehouse is schema-enabled
(`enableSchemas=true`) so source or domain schemas can be added within a layer; the medallion
layers themselves are separate items, not schemas inside a single lakehouse. Gold is a lakehouse,
not a Warehouse (D33).

### D7 — Ingestion and idempotency (monthly) `[decided]`

- A committed **manifest** `(service, year-month, url, size, etag, last_modified, status)` drives
  ingestion, with one row per `(service, year-month)` for the whole ingestion range. The `etag` is
  the file's content hash (CloudFront returns `ETag` and `Last-Modified`, verified) used to detect a
  republication.
- A changed etag means the TLC republished the month → **full partition overwrite**, keyed by
  `(service, year-month)`.
- A republished month **invalidates its downstream partitions**: rebuild silver for that
  `(service, year-month)` and recompute the gold hours/days it contributes. Without a trip ID the
  old silver cannot be patched, so the rebuild is a full-month overwrite, not an update.
- A missing month is recorded as **missing (null)**, never as zero.

### D8 — Temporal split `[decided]`

| Segment | Months | Use |
|---|---|---|
| train | 2019-02 → 2026-05 | fit (all four channels; W1 in D28) |
| val | 2026-06 → 2026-07 | selection and calibration |
| live | **2026-08** (31 days) | real-time replay, monitoring, retraining trigger |

August 2026 has all four services published. The live window is 31 days = 744 hours = **2,976
15-minute cycles** and **2,976 channel-hour rows** (744 × 4; the two figures coincide by
arithmetic, not by meaning). Train and val are **bulk-ingested**; **August is not bulk-ingested**
— it is produced by the 15-minute replay (D9). Bulk ingestion therefore stops at 2026-07. `val`
(2026-06 → 2026-07) is used for **selection and calibration only**; the promotion holdout is
**August live itself** (unseen by every model, walk-forward), so no part of `val` is reserved
(D22, M3).

### D9 — Replay cadence and execution `[decided]`

The medallion runs every **15 minutes** during the live month, in **real time**: one cycle every
15 real minutes, for 31 real days.

- **Calendar**: a full 31-day real-time run must start by **2026-12-20** to end on **2027-01-20**
  (the freeze, D26). If the build finishes later, run as many real-time 15-minute cycles as fit
  before the freeze and process the remaining August slots in a single **accelerated pass** (D9
  fallback, decided 2026-12-07): the same `bronze_slice` → silver → gold path, with a simulated
  clock and no wall-clock wait. The accelerated pass is not a separate pipeline; it writes the
  same ledger and is idempotent. #36 evaluates the union as a walk-forward.
- **Capacity**: 2,976 cycles at ~1 CU and ~1 minute = **~50 CU-hours ≈ 0.05 %** of the trial's
  ~90,600 CU-hours. Capacity is never the constraint; wall clock and reliability are.
- Each cycle is a **Python-kernel notebook** (~1 CU, 2 vCores) that slices the historical file,
  writes the 15-minute slice into **`bronze_slice`** (there is no separate “landing” zone; bronze
  is the raw landing), runs silver → gold, and updates the observed series. It does **not** re-fit
  the model: the model is issued on its own cadence (D23).
- **Pre-split source**: before the real-time run, split the four August monthly files into the
  per-slice chunks the replay consumes (one folder per 15-minute slot). Each cycle then reads only
  its chunk instead of scanning the whole 480 MB fhvhv month — that is what makes the ~1 minute
  cycle budget achievable.
- One notebook per cycle does silver → gold in a **single session**; stop the session at the
  end to avoid the 20-minute idle tail.
- The runner is a **Fabric scheduled pipeline every 15 minutes**, created through the REST
  scheduler API (no laptop, no VPS). Set the schedule end date before the trial expiry.
- **Cadence (A5, decided)**: Phase 0 creates a throwaway pipeline scheduled every 15 minutes for
  ~1 hour and counts firings and overlap behavior. If Fabric supports a ≤ 15-minute minimum, use
  15 minutes (primary). If the minimum is longer, fall back to the longest allowed interval and
  batch `interval/15` slices per cycle (adaptive cadence) — never run a laptop-driven loop.
- **Implementation note (2026-12-18)**: the August replay completed through the accelerated
  fallback. Its actual schedule used `--interval 30` with up to 500 slices per fire (`7845ecad`);
  it was disabled after completion on 2026-12-13. `scripts/schedule_forecast.py` defaults to 15
  minutes for `replay` and 60 minutes for hourly `serve`/`monitor`; the simulated slot width is 15
  minutes.
- The cycle must be idempotent and skip when the previous one is still running (D20).

### D10 — Monitoring and retraining `[decided]`

- Monitor a **rolling error ratio** on non-overlapping 24-hour windows, relative to the lag-7
  baseline (D21), not a single hour. Green moves ~69 trips/hour city-wide, so its Poisson noise is
  √69 ≈ 8 trips (~12 %); a single-hour deviation is meaningless.
- Trigger retraining only on a **sustained** degradation (N consecutive windows, D21).
- Monitor **data quality separately** (invalid row rate, null zone rate, volume vs expected for
  the same weekday/hour): many "model degradations" are broken data.
- **Three kinds of deviation are treated differently**:
  - *Recurring calendar event* (holiday, UN General Assembly week) → the model should carry a
    calendar feature; if it errors, fix the feature, do not retrain.
  - *Transient shock* (e.g. a named storm like the September nor’easter) → alert and do not
    retrain; the following week is normal again.
  - *Regime shift* (a sustained year-over-year decline measured on the series) → this is what
    justifies retraining.
- Retraining is **champion/challenger**: train, compare against the current model on a holdout,
  promote only if it wins. Promotion is the **guarded auto-promotion in D22**: a winner can become
  `champion` automatically only when every guard passes; otherwise it stays in `staging`.
- **Orchestration**: when the trigger fires, the monitoring step calls the `train-challenger`
  pipeline via `POST /items/{id}/jobs/instances`. The challenger trains on the frozen training
  window plus the observed series up to the trigger origin (point-in-time; never on the holdout),
  is registered to `staging` automatically, and is **auto-promoted to `champion` only through the
  guards in D22**.

**Implementation note (#37)**: `fabric_forecast.monitoring` computes `R_k` per series on
non-overlapping 24-hour UTC windows (never summed across channels, D21), with `r0` = median of the
out-of-sample `val` windows persisted in `forecast_monitoring_baseline` and filtered by the serving
`registered_version`. `Monitor_Forecast` writes `gold_monitoring`, excludes incomplete windows
from the alert (pipeline outage), and persists `retrain_requested` with its context. Dispatch of
the challenger run stays CLI/schedule-owned and remains the open integration step; the August
replay is complete (2026-12-13), the monitor is live, and the pure alert and trigger rules are
covered by the D32 tests.

**Implementation note (#119/#127)**: the hourly serving and monitoring reads push their
version/series/time filters and column projections into Spark before `toPandas()`
(`Serve_Forecast` filters `forecast_interval_residuals` by active `model_version` and
`interval_method`; `Monitor_Forecast` applies the 35-day cutoff plus the lag-7 lookback and series
predicates). Notebook orchestration phases (selection, guarded promotion, baseline/version
handling, calibration/residual wiring and summary updates) live in `fabric_forecast.orchestration`
and are covered by behavioral tests with fake Spark/MLflow adapters; persisted output schemas and
interval/monitoring math are unchanged.

### D11 — Anti-clickops map `[decided]`

| Component | Code path | Status |
|---|---|---|
| Trial capacity | portal, one-time | the only manual step (done) |
| Capacity suspend/resume (F-SKU) | `az fabric capacity suspend\|resume` | verified for F-SKU; trial (FTL) support unconfirmed |
| Workspace | `fab mkdir` / `POST /v1/workspaces` | verified |
| Lakehouses | `fab mkdir` / `POST /v1/items` type=Lakehouse | verified |
| Schemas | Spark SQL `CREATE SCHEMA` | code |
| Notebooks / pipelines | `fabric-cicd` from `fabric/<profile>/` | code |
| Schedules | `POST /items/{id}/jobs/Pipeline/schedules` | verified |
| On-demand runs | `POST /items/{id}/jobs/instances?jobType=Pipeline\|RunNotebook` | verified |
| Environment with libraries | `fabric-cicd` | code; publishing takes 20+ minutes |
| MLflow experiments / registry | `mlflow.set_experiment` / `register_model` | code |
| Destroy | `fab rm` / `DELETE` | code; manual and guarded |

**Escape hatch**: if the REST API supports an operation, `fab api` can call it.

### D12 — Event triggers out of scope initially `[decided]`

The orchestrator calls the pipeline by REST (`POST /jobs/instances`). Reflex-based event triggers
are deferred: they depend on the trial capacity supporting Activator and their definition is an
opaque entity graph. The producer of the replay exists either way.

### D13 — No Power BI `[decided]`

- Inside Fabric: Python notebooks (`matplotlib`, `seaborn`, `plotly`) and R notebooks
  (`%%sparkr`, `ggplot2`) for reports. Fabric does not host arbitrary web apps.
- Outside Fabric: any Python/R app (Streamlit, marimo, Dash, Shiny) reading the lakehouse **SQL
  analytics endpoint** over ODBC.
- No Power BI item is part of the PoC.
- **Hosting addendum (#87)**: the external dashboard is configured as a free Render Docker web
  service (`render.yaml`, `Dockerfile`) with GitHub Actions deploying the exact `main` commit
  through the pinned Render CLI. It reads the Fabric SQL endpoint over ODBC with a read-only
  service principal; Hugging Face Spaces (#78) is paused. Snapshot hosting was
  rejected to keep live Accuracy/Monitoring views. The reproduction procedure, field map,
  duplicate-service cleanup and troubleshooting are in `docs/render-deployment.md` (#91).

### D14 — Compute profile and CU efficiency `[decided]`

Facts (Fabric docs): 1 CU = 2 Spark vCores; starter pool = 8 CUs; single-node 4-vCore custom pool
= 2 CUs; the Python kernel is a single node of 2 vCores ≈ 1 CU; billing follows **active session
time**; sessions expire after 20 minutes and **idle time is billed**; background operations are
smoothed over 24 hours.

**One profile per job type**:

| Job | Compute | Cost |
|---|---|---|
| 15-minute replay cycle | Python kernel, 2 vCores | ~1 CU |
| Bulk ingestion (backfill descoped, D39) | Spark single-node, 4 vCores | 2 CUs |
| Training | Spark single-node | 2 CUs |

Ordered by impact: (1) stop the session at the end of every run; (2) use 2 CUs, not the 8-CU
starter pool; (3) process incrementally; (4) measure real cycles in phase 0. The full August
real-time replay (2,976 cycles) is ~50 CU-hours (~0.05 % of the trial).

### D15 — Volume `[decided, estimate]`

Full history 2011-01 → 2026-09 ≈ **70 GB** raw; the **critical path** bulk set (2019-02 → 2026-07)
is ≈ **50 GB**; 2023-01 → 2026-07 ≈ 24 GB; fhvhv dominates the full set (~44 GB, ~480 MB/month).
August is not bulk-ingested (replay slices only). The stored footprint (bronze + silver + gold +
slices) is larger than the raw files: plan the OneLake limit against **~2× the critical-path set
(≈100 GB)**. The 2011–2019 backfill (~20 GB raw) is descoped (D39).

**Measured (2026-12-03, `conf/manifest.csv`)**: the 2019-02 → 2026-07 set is 360 files and
**47.75 GB decimal (44.5 GiB)** raw, of which `fhvhv` is 40.86 GB. All 360 files were present
(no missing month in the critical-path range).

### D16 — Zone flow graph `[deferred]`

Measured on yellow June 2025: 260 nodes, 40,315 directed edges, density 59.64 %, 1 weak component,
reciprocity 0.84, 4.41 % self-loops, top-100 edges carry 15.6 % of trips; five communities that
are regional rather than borough-aligned. It is **not a per-trip predictor**: it is a feature
source and a baseline. May ship as `gold_zone_edges` or stay as an exploration notebook. Features
must use a trailing window to avoid leakage.

**Deferred (2026-12-07)**: it stays an exploration notebook; no `gold_zone_edges` table is built in
phase 1.

### D17 — ETA target `[deferred]`

Measured baselines: global median 9.05 min, pickup-zone median 7.80 min, origin→destination median
4.69 min (destination known). Real per-trip problem, but a second product and not in phase 1.

### D18 — Control-plane IaC: no Terraform `[decided]`

The capacity is a **trial** (`FTL64`): not an ARM resource, portal-only, and explicitly not
supported by the `microsoft/fabric` Terraform provider; `azurerm_fabric_capacity` only accepts
`F0`–`F8192`. The control plane we need (one workspace, one lakehouse, three schemas) is created by
`fab`/REST. Revisit on a paid F-SKU with several environments, using `azurerm_fabric_capacity`
plus `microsoft/fabric`, with `fabric-cicd` still owning the data plane.

### D19 — Time grid, timezone, DST and week `[decided]`

- Timestamps in the dataset are **New York local wall time** (no UTC offset column).
- **The reference timezone is `America/New_York`, not the operator's timezone (Argentina).** The
  data was recorded in New York wall time; the business day, the holidays and the events (UN
  General Assembly) are New York's. Converting to Argentina time would relabel the grid without
  removing the source's DST ambiguity, because the timestamps carry no UTC offset: the duplicated
  01:00 of the fall-back night would still be two different real instants with the same label.
- **Schedules must use a timezone ID, never a fixed offset.** Fabric's scheduler takes
  `localTimeZoneId`; use `Eastern Standard Time` (the Windows ID for `America/New_York`) so the
  hourly issuance stays aligned with New York local time across DST changes. A fixed UTC-3
  offset would drift the issuance by one hour twice a year.
- The **gold/data** grid is the **local wall-time hour**: slot `h` covers `[h, h + 1 h)`.
  Day = local calendar day and week = ISO week for `gold_demand_daily` / `gold_features`.
  The **model** uses a complete UTC hourly grid to avoid DST gaps, with calendar features
  derived from New York local time (#28); the product's reconciled day/week levels are exact
  24 h / 168 h blocks from the origin (#28), not calendar days.
- **DST (daylight saving time)**: twice a year the clock shifts. In spring the 02:00 hour does not
  exist (that day has 23 hours); in autumn the 01:00 hour occurs twice (that day has 25 real
  hours). Rules: mark the duplicated hour (`is_dst_fold`), exclude it from metrics, and **always
  aggregate over the slots that exist for the gold tables** — never assume 24 hours/day or
  168 hours/week there; the product's day/week levels are exact 24 h / 168 h blocks (#28).
  The 2026 US transitions are 2026-03-08 and 2026-11-01, so the August live month is clean; the
  rule matters for the 2019–2026 training history.

### D20 — Slice ledger and replay idempotency `[decided]`

The monthly idempotency of D7 is not enough for a 15-minute replay.

- A **ledger table** `gold_replay_ledger` `(slice_id, service, slice_start, status, attempts,
  started_at, ended_at, run_id)` with upsert. It lives in **gold** (it is operational metadata, not
  a data layer). `slice_id` is the **simulated** slot start (`slot_k`, below), never from `now()`,
  so a delayed or retried run processes the same slice.
- The ledger key is **`(slice_id, service)`**. `status` is
  `pending | running | done | failed | missing | quarantined`; a failed row is retried up to
  **3 attempts** and then quarantined and skipped, so a poison slice never blocks the in-order
  queue forever. A `running` row whose lease expired is retryable. An active slice renews
  `started_at` with an ownership-guarded heartbeat (`renew_lease`/`renew_ledger`) while it runs, so
  a live slice is not reclaimed when its original lease expires.
- **Replay clock vs data time**: each real scheduled tick `k` maps to a fixed simulated slot
  `slot_k = replay_start + k · 15 min`, where `replay_start` is a stored constant (the first August
  slot to emit). `slice_id` is `slot_k`, not the wall-clock time of the run, so a delayed or
  retried tick resolves to the same August slice. The mapping is persisted so a restart resumes the
  same sequence.
- Missing slices are processed **in order** before the current one.
- A lock/lease prevents overlapping cycles; do not assume the scheduler
  serializes them. The replay ledger lease is 15 minutes (`scripts/replay.py`
  `DEFAULT_LEASE_MINUTES`); the separate serving watermark lease is 120 minutes
  (`src/fabric_forecast/watermark.py` `DEFAULT_LEASE_MINUTES`, mirrored by
  `Serve_Forecast.LEASE_MINUTES`).
- Each slice is written with delete + insert or MERGE on the partition key. The replay silver write
  checks ledger ownership before the delete and append, so a previous owner whose slice was
  reclaimed aborts instead of appending duplicate rows.
- **Equivalence test**: replay a **bulk-ingested** month (e.g. 2026-07) through the slice pipeline
  in a test schema and assert its gold equals the bulk gold for the same period. TLC cross-month
  strays are reproduced since #72: `Prepare_Replay` reads the previous month's file too and keeps the
  rows whose pickup falls in the replay month, tagged with their source file's `year_month` and
  provenance (`_source_url`, `_etag`, `_ingested_at`), and `write_silver` scopes the `DELETE` to the
  `year_month` values it re-inserts, so a foreign-month stray is neither deleted nor lost. The
  **next** month's file is deliberately not read: TLC publishes it only after the replay month has
  ended, so requiring it would block preparation on a file that does not exist yet, and future-file
  strays are excluded by policy (#228). (August is not bulk-ingested, so it cannot serve as the
  comparison target.)
- The replay clock is **simulated** in both modes: `lag_minutes` and `lag_alert` must compare
  against the simulated slot, not the wall clock, or every replay run alerts.

### D21 — Evaluation protocol `[decided]`

- **Baseline**: naive seasonal lag-7 (“same hour last week”) and lag-24, computed on the
  **channel-hour** series (city level), not the zone-hour exploratory grain (§2.6). There is no
  single cross-channel MAE: MASE normalises each channel by its own lag-7 train error.
- **Rolling-origin** evaluation with a weekly origin, over the 52 weeks before the end of train,
  in addition to the val window.
- **Cadence**: the product is refreshed hourly (D23); selection and promotion still use the weekly
  origins above, and the hourly path is reported against the same origins.
- **Primary metric**: **MASE per channel** (scale = train MAE of the lag-7 naive). Report
  **WAPE** per level. Never sum MAE across channels: the scales differ ~400× (fhvhv ~27,600/h vs
  green ~69/h).
- **Intervals**: conformal 85/90 (base + reconciled; D23/#28), evaluated with pinball loss at
  τ = 0.1 / 0.5 / 0.9 and empirical coverage. `Bootstrap` is a deferred alternative, not the
  primary. Means are coherent by construction; intervals are per-node.
- **Monitor**: `R_k = Σ|e_model| / Σ|e_lag7|` on non-overlapping 24-hour windows; alert when
  `R_k > (1 + δ)·r0` for `N` consecutive windows, with `r0` = median of `R_k` on val.
  Placeholders: `δ = 20 %`, `N = 3`, calibrated to ≤ 1 false alarm per 31 days.
- **Tuning objective and cadence (#209)**: `fit_selection` passes an explicit loss to
  `AutoMLForecast.fit` derived from `selection.primary_metric`: `mase` minimizes the mean
  per-channel hourly MASE with the lag-168 naive train scale, and `wape` minimizes the city-total
  hourly WAPE (channels summed per timestamp). The CV uses `cv.step_size` (168, weekly origins).
  mlforecast has no CV `mode` switch — its backtest is a rolling/expanding-origin split — so
  `cv.mode` is validated to `rolling` and any other value is rejected. The unused
  `calibration_from_cv`/`rolling_origin_mase` helpers were removed.

### D22 — Model promotion: aliases and guarded auto-promotion `[decided]`

Registry aliases:

- `staging`: assigned automatically when a challenger passes the pre-registered rule.
- `champion`: the model that issues the hourly forecast.
- `champion_prev`: the previous champion, kept for one-step rollback.

**Implementation note (#31)**: the live smoke on 2026-12-06 showed that Fabric's managed MLflow
returns **404** on the registered-model alias endpoint. The training notebook still attempts
`set_registered_model_alias`; on failure it assigns the `Production` stage and records the physical
`model_uri` (`models:/demand/Production`). `@champion` remains the logical contract; the
serving job resolves the physical URI from the training summary until Fabric exposes aliases.

The registered artifact is the winning `MLForecast` produced by the `AutoMLForecast` tuning; its
conformal calibration is stored with the model.

**Holdout (M3)**: promotion is judged on a **holdout neither model saw**. Because no part of `val`
is reserved, the holdout is the **August live series** (walk-forward from the trigger origin), not
June–July. `val` stays for selection and calibration only.

**Guarded auto-promotion (A3)**: a challenger becomes `champion` automatically only when **all**
of these hold:

1. it wins on the unseen holdout by at least the pre-registered relative margin;
2. the gain is significant (Diebold–Mariano; ties go to the champion);
3. at most **one promotion per 7 days**;
4. the previous champion is kept as `champion_prev` for a one-step rollback;
5. the decision is logged with the trigger context and the metric snapshot.

Anything that fails a guard stays in `staging`. The operator can still promote or roll back
manually via CLI/REST, recording who and when.

**Implementation note (#37)**: `Train_Forecast` applies the guards before touching `Production`.
It evaluates the challenger and the serving model on the same August walk-forward windows, compares
the mean of the per-series median `R_k` (never a cross-channel sum), runs the Diebold-Mariano test
on the paired per-window losses and enforces the 7-day cooldown. Smoke runs, a missing full holdout
and an unavailable champion baseline never promote. A retained candidate moves to `Staging`; the
summary keeps `champion` at the serving version and records `candidate`, `promotion` and
`champion_prev`. On a promotion the previous version is archived and recorded for rollback; the
alias-based form of `champion_prev` still waits for #42 because Fabric returns 404 on aliases. The
live holdout validation completed on 2026-12-15 (candidate v4 retained) and again on 2026-12-16
(candidate v5 retained); the August replay is complete (2026-12-13).

### D23 — Forecast product: a 168-hour path, issued hourly `[revised by D40]`

> Revised 2026-12-08 by D40: the horizon is now 672 h (4 weeks). The 168-hour contract below is
> historical; the 672-hour retrain and serving are live (2026-12-15/16).

The product is a **168-hour forecast** (7 days), refreshed **hourly**; the daily issuance is
retired as a misread of the product cadence.

- **Issuance**: every hour, after the replay has produced the last finalized hour (D25), covering
  `H+1 … H+168` (`H` is the issuance hour; `h = 0` is `H+1`). The last finalized hour is
  `f = H − (D_max + 1)`; the model predicts 171 steps and keeps the last 168 (#28). The 15-minute
  replay keeps the observed series up to date; the hourly job advances `H`.
- **Levels**: hour (168 values), day (7 values) and week (1 value). The day and week are sums of
  the hourly slots; the product is coherent across time and across channels (D21/D6).
- **Model**: Nixtla `mlforecast` with its **internal** feature engineering (`lags`,
  `lag_transforms`, `date_features`) over the four channel series; **one tuned `MLForecast` per
  candidate family**, not 168 models and not a target-relative lag model. `AutoMLForecast` runs
  the Optuna tuning for `AutoLightGBM`, `AutoXGBoost`, `AutoCatboost` and an `AutoModel` for
  ElasticNet; the champion is selected by MASE/WAPE (D21) and logged as an `MLForecast` with
  `mlforecast.flavor` (D22). `gold_features` stays the evaluation/serving contract
  (`lag7_baseline`), not the model input.
- **Origin-relative by construction**: the recursive `MLForecast` uses its own past values up to
  the origin; no target-relative `y[t−k]` is used for `h > 1`.
- **Inference**: load the registered champion (the physical URI recorded by training;
  `models:/demand/Production` when aliases are unavailable, D22), call
  `update(new observations since the model's train end)`, `predict(171, level=[85, 90])` and
  keep the last 168 steps (`H+1 … H+168`, #28). The conformal calibration is saved with the model;
  no retraining per hour.
- **Reconciliation**: `hierarchicalforecast` reconciles cross-sectionally (total ↔ 4 channels)
  and temporally (hour ↔ day ↔ week) in a two-step procedure (`aggregate`,
  `get_cross_temporal_tags`). `BottomUp` is the coherence baseline; `MinTrace(method='ols')` is
  the challenger. Intervals: conformal at 85 % and 90 %, base and reconciled
  (`intervals_method='conformal'`).
- **Reconciliation implementation note (#30)**: `hierarchicalforecast` 1.5.3 rejects `Y_df` for a
  `temporal=True` reconciliation, so its conformal sampler cannot be fitted for the temporal step.
  The library reconciles cross-sectionally with a **held-out calibration window** (actuals plus
  fitted values), then sums the cross-sectionally reconciled conformal sample paths over exact
  24 h / 168 h blocks and takes empirical quantiles for the day and week levels. This keeps the
  legacy intervals conformal and the points coherent; `Bootstrap` remains out of scope for that
  path. #70 adds an origin-bootstrap method (`origin_bootstrap_v1`) with coherent simulated paths
  and marginal per-node quantiles, selected from the training summary/config; it is live since
  2026-12-16 and the legacy method remains selectable.
- **Serving**: the hourly batch pipeline writes `gold_predictions` to `lh_analytics`; `lh_gold`
  exposes it through a shortcut (no copy, D6). The table is partitioned by local date/hour
  (America/New_York) for consumers; the model axis and `origin` stay UTC to avoid DST gaps. The
  job is gated by `forecast_watermark` (origin key, lease) and is idempotent by origin; a stale gold
  table makes the forecast lag (`lag_minutes`/`lag_alert`) instead of blocking on the replay. The
  real-time endpoint is optional and limited to a native point model (LightGBM/XGBoost/sklearn);
  the reconciled 672-hour path with intervals stays batch.
- **Evaluation**: D21's rolling-origin protocol (weekly origins) remains the selection and
  promotion benchmark; the hourly refresh is the operational cadence.

### D24 — Zones are features, not filters `[decided]`

The counting target does **not** require valid origin/destination zones. Zones remain available
as features and as a **quality signal** (null-zone rate per channel per hour), and become the
spatial axis in phase 2. This supersedes the earlier per-channel exception for fhv: the rule is
now uniform.

### D25 — Counting timestamp and `D_max` `[decided]`

- Trips are attributed to the **pickup hour** (demand materializes at pickup).
- A trip with `duration > D_max = 2 h` is rejected (`rejection_reasons = 'duration>D_max'`).
- The count for hour `h` is **final at `h + 1 h + D_max`**: a trip that starts in the last minute
  of the hour can last up to `D_max`. With `D_max = 2 h`, the count for 21:00 is final at 00:00
  and the count for 22:00 at 01:00. That is the truth delay of the system, and it is realistic: a
  real operator does not know the hour until the trips end.
- The alternative (attribute by drop-off) makes “completed” and “available” coincide but silently
  changes the business question to “where cars become free”. Rejected for phase 1.

### D26 — Trial expiry, scheduled close and reproducibility drill `[decided]`

- **Freeze** on **2027-01-20**.
- **Scheduled export**: a notebook/pipeline that writes the final report, the manifest, the small
  gold tables and the MLflow run metadata. It can be scheduled with the registry API.
- **Reproducibility drill**: before the freeze, run `destroy` + `bootstrap` + `deploy` on a clean
  workspace (if the tenant allows a second one) and record whether the system rebuilds from the
  repo. `destroy` is destructive and therefore **manual and guarded** (`just drill`), not
  scheduled.
- **Implemented**: `scripts/destroy.py` requires the exact workspace name and `--yes`; without
  `--yes` it prints the plan and changes nothing. An absent workspace is a no-op. Destroy the
  analytics consumer before the dataplatform workspace because it reads `lh_gold`.
  `scripts/destroy_all.py` (#93) is the guarded full teardown before the trial freeze: Render
  Blueprint disconnect → Render service delete → Fabric `analytics` → `dataplatform`, with
  generated parameter cleanup; dry-run by default, `--yes` to execute; it never touches the
  capacity or the GitHub repository.
- After expiry, items and data may become unavailable; do not assume they survive.

### D27 — Storage footprint and maintenance `[open]`

The ~50 GB **critical-path** raw set becomes bronze + silver + gold + slice files; plan for ≥ 2×
(≈100 GB) and check the trial's OneLake limit. The 2011–2019 backfill is descoped (D39), so the
footprint is the critical path plus the replay slices, not the full 70 GB history. 2,976 cycles
create many small Delta files: schedule `OPTIMIZE`/`VACUUM` (e.g. daily) and measure. The SQL
analytics endpoint used by an external app has metadata-sync latency (unverified): measure before
promising freshness.

### D28 — Staged ingestion and training window `[decided]`

- **Stage 1 (critical path)**: bulk-ingest **2019-02 → 2026-07** (~50 GB: train + val) into the
  per-service bronze tables (`bronze_<service>`) and build silver. **August 2026 is not
  bulk-ingested**: it is produced by the 15-minute replay (D9) into `bronze_slice`. Within this
  range every channel has every month
  (yellow, green, fhv and fhvhv are continuous 2019-02 → 2026-07).
- **Stage 2 (descoped, D39)**: the 2011-01 → 2019-01 backfill is not used. It would only add
  *total* history (yellow, plus green from 2014 and fhv from 2015), not four-channel history, and
  it is not on the critical path.
- The training window is a hyperparameter: **W1** from 2019-02, **W2** from 2022-01 (post-COVID),
  **W3** from 2023-01 (~24 GB), evaluated by rolling origin (D21).

### D29 — Scope for one person under the trial deadline `[decided]`

The team is one person. Only the critical path is in scope:

1. Verify (months, etags, OneLake limit, scheduler limits).
2. Ingest 2019-02 → 2026-07 and build silver; August is produced by the replay.
3. Gold hourly + daily, point-in-time features, lag-7 baseline.
4. Model: the 672-hour path (D40; originally 168 h/D23), windows W1–W3.
5. Real-time August replay (or replay-what-fits + backtest if the build slips).
6. Close: export and reproducibility drill.

**Off the critical path**: a separate weekly model (the week is derived by summing days), the
graph, the ETA model and the external dashboard. The 2011–2019 backfill is descoped (D39). A week
per phase is optimistic; the build must finish by ~2026-12-20 for a full real-time August run.

### D30 — Notebook format and item deployment `[decided]`

- A Git-integrated Fabric notebook is stored as `notebook-content.py` in **Fabric Git source
  format**: a `# Fabric notebook source` header, one `# CELL` / `# PARAMETERS CELL` / `# MARKDOWN`
  marker per cell, and a `# METADATA` / `# META {...}` block per cell. It is a serialization, not
  an importable module; a `# %%` script is not valid input.
- Each item lives in `<ItemName>.<ItemType>/` with a `.platform` file. `fabric-cicd` publishes
  create-or-update from that directory; `.platform` is passed through untouched and every other
  text part is parameterized.
- Default lakehouse and workspace are stored as **physical GUIDs** in notebook metadata. They must
  be rewritten per environment with `parameter.yml` `find_replace`, using `$workspace.$id` and
  `$items.Lakehouse.<name>.$id`.
- The repository keeps `.py`; `.ipynb` is only for items exported through the Get Item Definition
  API. Resources and cell outputs are not deployed.
- The forecast code is a pure-Python wheel (`src/fabric_forecast`, `py3-none-any`) built by
  `uv build` and staged by `scripts/deploy.py` into each profile's Environment
  (`fabric/analytics/ml/Forecast_Environment.Environment/` and
  `fabric/dataplatform/ops/Dataplatform_Environment.Environment/`). The wheel is gitignored.
  Both Environments pin Fabric **Runtime 2.0 (Spark 4.1, Python 3.13)** in
  `Setting/Sparkcompute.yml`; `Forecast_Environment` additionally pins the Nixtla stack in
  `Libraries/PublicLibraries/environment.yml`, while `Dataplatform_Environment` keeps only the
  minimal shared pandas/numpy runtime pins. The local `uv` environment remains Python 3.12; it is
  not the notebook runtime.
- Notebooks are minimal entrypoints: parameters, imports, configuration and top-level calls. All
  reusable helpers, business logic, validation and adapters live in `src/fabric_forecast`; from
  #191 onward `scripts/check_conventions.py` rejects any notebook-local `def` or `class` (AGENTS.md
  rule 15). All five analytics notebooks attach `Forecast_Environment` and all ten data-platform
  notebooks attach `Dataplatform_Environment`.
- Full reference: [`fabric-item-deployment.md`](fabric-item-deployment.md).

### D31 — Schedules `[decided]`

Three schedules plus maintenance, all created through the REST scheduler API (no laptop):

| Schedule | Cadence | Purpose | Ref |
|---|---|---|---|
| Replay pipeline | every 15 min (D9 live cadence; accelerated fallback used a 30-min schedule, disabled after completion) | one `bronze_slice` → silver → gold cycle | D9 |
| Forecast issuance | hourly, `localTimeZoneId = Eastern Standard Time` | one 672-hour forecast path per hour | D23, D40 |
| Retraining | on demand, invoked by the monitor when the trigger fires | `train-challenger` → `staging` → guarded promote | D10, D22 |
| Maintenance | daily | `OPTIMIZE` / `VACUUM` on the Delta tables | D27 |

Set every schedule's end date before the freeze (D26).

### D32 — Fault-injection test plan `[decided]`

The trigger is validated on the August replay (and a copy), not on September data (§2.7). Each
injection asserts a decision:

| Injection | How | Expected decision |
|---|---|---|
| Transient dip | drop one day's volume to ~50 % (one 24-h window) | alert, no retraining (below `N = 3` windows) |
| Sustained regime shift | drop three consecutive 24-h windows to ~50 % | retraining trigger, then challenger evaluation (D22) |
| Recurring calendar | inject a holiday-like weekday pattern | feature fix, no retraining |
| Data-quality fault | force a null-zone spike for some hours | data-quality alert, not a model retrain |
| Pipeline outage | skip a block of slices | ledger marks them missing, backfill in order, no false alarm |

**Implementation note (#37)**: `tests/test_forecast_monitoring.py` encodes the decision table:
a transient dip and a calendar one-off do not trigger, three consecutive breached windows do request
retraining, an incomplete window produces no model alert, and a high invalid-row rate raises a
data-quality alert instead of a retrain. The August replay completed on 2026-12-13 and the live
holdout validation completed on 2026-12-15 (candidate v4 retained by the D22 guards; Production
stayed `demand` v3); the 2026-12-16 rerun retained v5.

### D33 — Workspace and medallion topology `[decided]`

One workspace, one schema-enabled lakehouse per medallion layer. This is the
"multiple lakehouses for layers" variant of the one-workspace-per-data-product pattern.

| Layer | Item | Type |
|---|---|---|
| Bronze | `lh_bronze` | Lakehouse (schema-enabled) |
| Silver | `lh_silver` | Lakehouse (schema-enabled) |
| Gold | `lh_gold` | Lakehouse (schema-enabled) |

- **Why one workspace:** a one-person / one-data-product PoC does not need per-layer workspace
  isolation. Workspaces are the unit of permission, capacity assignment and deployment; splitting
  the medallion into three workspaces multiplies that overhead without a present benefit.
- **Why separate lakehouses (not one lakehouse with `bronze`/`silver`/`gold` schemas):** item-level
  separation gives clearer boundaries, independent OneLake paths, and the option of different
  permissions or compute per layer, at a small operational cost. Schemas inside one lakehouse remain
  a valid simpler alternative.
- **Gold is a lakehouse, not a Warehouse.** The gold layer feeds the Spark/ML pipeline (features,
  predictions, monitoring); a Warehouse is T-SQL-first and is the right choice only for a SQL/BI-first
  gold (star schema, RLS/CLS, Power BI). A Warehouse can be added on top later for BI; it does not
  replace the ML-serving gold.
- **Advanced analytics is provisioned as a consumer workspace.** `ws_analytics_dev` was created on
  2026-12-05 with a schema-enabled `ml/lh_analytics`; it reads `lh_gold` by four-part reference
  (`ws_dataplatform_dev.lh_gold.dbo.<table>`) and does not copy data. A OneLake shortcut is a later
  optimization, not the current mechanism. Fabric ML experiments and models remain workspace items
  with their own lifecycle and permissions.
- **Workspace folders.** Items are grouped into `bronze`, `silver`, `gold` and `ops` workspace
  folders. Folders are organizational only: they do not change permissions (workspace-level) or
  item references (GUID-based). `fabric-cicd` mirrors the repository folder hierarchy into
  workspace folders, so the repository layout should match.
- **When to move to workspace-per-layer:** only for regulatory requirements or strict separation of
  duties, where each layer needs its own security and capacity boundary. The same triggers apply to
  splitting additional data products into their own workspaces.

### D34 — Code dictionaries and translation placement `[decided]`

Silver preserves the source codes as typed values (`VendorID`, `RatecodeID`, `payment_type`,
`trip_type`, `SR_Flag`, `hvfhs_license_num`) and does **not** store the human-readable labels. The
code-to-label translations are committed reference data under `conf/reference/`:

- `tlc_codes.csv` — `(domain, service, code, label, source, as_of)` for vendor, rate code, payment
  type, green trip type and HVFHS license.
- `taxi_zone_lookup.csv` — the official `LocationID` → `Borough` / `Zone` / `service_zone` lookup
  (265 rows).

When a consumer needs labels, gold creates `gold_code_lookup` and `gold_taxi_zone` (or joins the
reference data at presentation time). The counting target does not need them.

The gold dimensions form the star schema: `gold_code_lookup` and `gold_taxi_zone` are the dimension
tables; `gold_demand_hourly`, `gold_demand_daily`, `gold_features`, `gold_predictions` and
`gold_monitoring` are the fact/aggregate tables. Silver remains the normalized trip-grain layer and
is not the star schema.

Rules:

- `RatecodeID = 99` is the null/unknown sentinel; `payment_type = 0` is Flex Fare (not unknown).
- Phase 1 builds `valid_for_count` only; `valid_for_eta` stays deferred with D17.
- `total_amount` for fhvhv is derived:
  `base_passenger_fare + tolls + bcf + sales_tax + congestion_surcharge + airport_fee + tips +
  cbd_congestion_fee`, with null components coalesced to zero. `driver_pay` is not a passenger
  charge and is excluded.
- `SR_Flag = 1` is a shared ride chain; null is non-shared. Lyft (`HV0005`) also flags
  requested-but-not-matched shared rides, so its shared count is an overcount.
- Taxi zones `1–263` are real zones; `264` is the Unknown sentinel (`Borough=Unknown`, `Zone=N/A`)
  and `265` is `N/A` / Outside of NYC (`Zone=Outside of NYC`). For zone features and quality
  metrics, treat both as unknown, not as real zones.
- `hvfhs_license_num` is a snapshot: HV0002 Juno, HV0003 Uber, HV0004 Via, HV0005 Lyft (as of
  September 2019). Keep the raw code and version the lookup; do not treat it as a permanent enum.
- `request_source` is not documented in the official dictionaries; it stays out of the canonical
  silver schema.
- `Airport_fee` (yellow) and `airport_fee` (fhvhv) are both handled by the canonical mapping; the
  measured parquet casing is authoritative over the PDF.

Reference data is committed, not raw data: it is small, reviewed and versioned. The Fabric notebooks
read it from `Files/reference/` after a `fab cp` upload; `fabric-cicd` deploys item definitions, not
`Files/`.

Rationale: silver stays lossless and auditable; tiny dimensions replace wide string columns in a
trip-grain layer; a label change does not force a silver rebuild.

### D35 — Generated deployment parameter file `[decided]`

The notebook metadata stores physical workspace and lakehouse ids. `scripts/bootstrap.py` generates
`fabric/<profile>/parameter.yml` (default `fabric/dataplatform/parameter.yml`) with the current
workspace and lakehouse ids and the workspace name; the file is gitignored and `scripts/deploy.py`
requires it. The profile defaults to `dataplatform` and selects `conf/<profile>.toml` and
`fabric/<profile>/`; `analytics` is the consumer profile. The renderer is driven by the profile's
`[parameterization]` block: the lakehouse/item scopes and the workspace-name rule come from
configuration, not from hardcoded item lists. Rerun bootstrap after recreating the workspace.

The generated rules use **static ids**, not `$items.Lakehouse...`: the lakehouses are created by
bootstrap and are not in `repository_directory`, and `fabric-cicd` resolves `$items` variables only
for repository items. Bootstrap also creates the `Files/_config` directories that receive
`manifest.csv`, `ingest.json`, `silver.json` and `gold.json`, plus `Files/reference` in `lh_gold`.

Rationale: a fresh workspace can be bootstrapped and deployed without manual GUID edits; the generated
file is environment-specific state and must not be committed.

### D36 — Gold layer contract `[decided]`

Gold is built by `Build_Gold` from `lh_silver.dbo.silver_trips` and `conf/reference/`; it is the
stable serving boundary consumed by the analytics consumer workspace (`ws_analytics_dev`, D33).

Tables and grains:

- `gold_code_lookup` and `gold_taxi_zone` are the committed reference CSVs, row-for-row (41 code
  rows, 265 zones). Silver keeps raw codes; labels live here (D34).
- `gold_demand_hourly` has one row per `(service, local hour)` for the critical-path grid
  (`2019-02-01 00:00` → `2026-07-31 23:00`), counting `valid_for_count` trips by pickup hour
  (D25). The grid is dense: zero-count hours are written, and the eight spring-forward 02:00 hours
  in range are omitted because they do not exist. `is_dst_fold` flags the seven duplicated
  fall-back 01:00 hours in range and metrics must exclude them. The total is the sum of the four
  channels; no separate total row is stored (D4).
- `gold_demand_daily` sums the hourly rows per `(service, local date)`, records `hour_slots`
  (23 or 24) and `has_dst_fold`, and carries ISO week/year columns. The week is the sum of its
  days; there is no weekly gold table. The forecast product reconciles its own week level in
  `lh_analytics` (D4/D23).
- `gold_features` has one row per `(origin, service, horizon)`: `origin` at 00:00 local,
  `f = origin − D_max − 1 h`, and `h = 0..167`. It is the **evaluation/serving contract**, not the
  model input: the hourly model uses `mlforecast` internal features over `gold_demand_hourly`
  (#28). All columns are **origin-relative**: hourly lags (`lag_1`, `lag_2`, `lag_3`, `lag_24`,
  `lag_168`), rolling means ending at `f` (24 h and 168 h), target calendar fields (hour, ISO
  weekday, month, ISO year/week, weekend, DST fold) and the horizon. No target-relative lag is
  used for `h > 0` (D23). `target_trips` and `lag7_baseline` are labels and baselines evaluated
  after the fact; the baseline is the actual demand at `target_hour − 168 h` (D21).
- Targets and baselines are null only on the eight nonexistent spring-forward slots (224 rows
  each on the full grid).

Time handling: source timestamps are New York local wall time with no offset. The builder pins the
Spark session to UTC so Spark does not re-convert the naive labels, and computes the US DST
transitions with the deterministic rule (second Sunday of March, first Sunday of November). It
never calls `to_utc_timestamp`/`from_utc_timestamp`. This is the D19 gold grid.

Verification: the leakage test recomputes the anchor features from demand truncated at `f` and
requires exact equality; `Validate_Gold` samples origins across the range and fails loudly on any
mismatch. It loads `window.json` like `Build_Gold` and reconciles the hourly table against
`silver_trips` for the effective end month (including a replay month present in silver), checks
`total − Σ channels = 0`, `daily − Σ hourly slots = 0` across all months with the replay month
reported explicitly, the DST flags, expected coverage through the effective end month, and the
feature contract.
Measured on the full critical path: 262,816 hourly rows, 10,952 daily rows, 1,830,528 feature rows
(2,724 origins × 168 × 4), 0 reconciliation mismatches, 28 fold rows (7 hours × 4 services), 0
spring-gap rows.

Idempotency: every table is a full overwrite. Rebuilding gold is expected and safe because silver
and the reference data are the source of truth: the builder extends the configured grid to the
latest `year_month` in silver so replay-produced months are rebuilt consistently, and it fails
before writing when any expected service-month is missing (no silent zero-fill of uncovered
coverage). The replay path updates both `gold_demand_hourly` and `gold_demand_daily`; replay
windows crossing a DST transition are refused explicitly. The full build measured ~4 minutes on
the trial capacity; the expensive part is the one-time hourly aggregation over silver.
Feature-only iteration can later add a stage switch that rebuilds `gold_features` from the
persisted `gold_demand_hourly`; the initial contract keeps one single-pass notebook.

Holiday and UNGA-week features are not in this contract: there is no committed holiday calendar
yet, and adding one is a reference-data decision. The calendar fields currently shipped are
hour-of-day, ISO weekday, month, ISO year/week, weekend and the DST fold flag.

### D37 - CI on GitHub Actions `[decided]`

`ruff`, `mypy` and `pytest` run on every pull request targeting `main` and every push to `main`
through `.github/workflows/ci.yml`. The required `Lint, type-check and test` check uses the
committed `uv.lock` and Python 3.12 from `.python-version`; a `Test (Python 3.12)` /
`Test (Python 3.13)` matrix (job `tests`, `UV_PYTHON` per matrix entry) and a `Justfile recipes
(Ubuntu)` job validate the 3.13 suite and the portable `justfile` (POSIX `sh` on Unix, `pwsh` on
Windows). The workflow needs no Azure, Fabric, or repository secret because the unit tests are
offline. It is a validation gate only: it never deploys items, runs notebooks, touches a lakehouse,
or calls `bootstrap.py` / `deploy.py`.

Security posture: `permissions: contents: read`, no `pull_request_target`, and the third-party
actions pinned to full commit SHAs (`actions/checkout` v7.0.1, `astral-sh/setup-uv` v10.4.2,
`gitleaks/gitleaks-action` v3.0.0, `extractions/setup-just` v4.0.0). A separate `Secret scan` job
scans the full history, and the `checks` job runs `pip-audit` (D38). The jobs run on
`ubuntu-latest`; the suite is OS-independent, and the Windows Azure CLI path in `scripts/deploy.py`
is only a hint that the tests monkeypatch.

A repository ruleset (`main: require CI`, id 28824092) requires both the `Lint, type-check and test`
and `Secret scan` checks on `main`. It has no bypass actors and requires no pull-request approvals,
so a single maintainer can still merge after CI passes; force-push and deletion rules are not part
of it.

CD is deliberately separate: Fabric authentication, `parameter.yml` generation in the runner, and
`fabric-cicd` publication remain out of scope until their own decision and issue. The Render
dashboard deploy workflow (`.github/workflows/deploy-render.yml`) is gated on CI success:
automatic runs use a completed `CI` `workflow_run` for `main` pushes (checking `conclusion ==
success`, `event == push`, `head_branch == main` and the deployable changed paths, including
`src/fabric_forecast/**`), and manual dispatches require a completed successful `CI` push run for
the exact commit. The gate skips a commit superseded by a newer `main` commit with deployable
changes, and the post-deploy readiness check only accepts a `dashboard readiness` line from the new
deploy (deploy start timestamp plus the target commit from `RENDER_GIT_COMMIT`) (#197). The workflow
is active (re-enabled 2026-12-18).

### D38 - Public release security posture `[decided]`

The repository is public under the MIT license (`LICENSE`). Vulnerability reports use the private
GitHub advisory flow in `SECURITY.md`; an unpatched vulnerability must not be described in a public
issue.

- **No secrets in Git.** `.env` and the generated `fabric/<profile>/parameter.yml` stay gitignored.
  Authentication uses the `fab`/Azure CLI session, `DefaultAzureCredential`, or `AZURE_*`
  environment variables; none of them is committed.
- **Secret scanning.** gitleaks runs in pre-commit over staged changes and in CI over the full
  history (`gitleaks-action`, pinned by commit SHA). A finding fails the check.
- **The committed Fabric identifiers are not credentials.** The tenant, capacity, workspace and
  lakehouse ids belong to a Fabric trial that expires and is deprovisioned automatically; keeping
  them makes the runbook and item definitions reproducible.
- **Dependency auditing.** `pip-audit` runs in CI over the `uv` environment and the Fabric runtime
  lock (`conf/forecast-requirements.lock`); Dependabot opens **monthly** `uv`, `github-actions` and
  `docker` updates (`.github/dependabot.yml`).
- **GitHub-native controls** are enabled and were verified read-only via API on 2026-12-18: secret
  scanning with push protection, Dependabot alerts (`vulnerability-alerts` HTTP 204) and Dependabot
  security updates (`automated-security-fixes` enabled). They are repository settings and are not
  expressed in Git.
- **Ruleset.** `main: require CI` (id 28824092, enforcement `active`) requires both
  `Lint, type-check and test` and `Secret scan`; the ruleset has no bypass actors and requires no
  pull-request approvals.

### D39 - 2011–2019 backfill descoped `[decided]`

The 2011-01 → 2019-01 backfill is **not used** (decided 2026-12-07). It adds only *total* history
before the four-channel split (green from 2014, fhv from 2015), so it cannot train the phase-1
channel-hour model, and it would add ~20 GB raw to a trial with a fixed OneLake budget. The
critical path stays 2019-02 → 2026-07 plus the August replay. Revisit only if a total-only model
or a longer history becomes a product requirement.

### D40 - Four-week product horizon `[decided]`

The product horizon is **672 h (4 weeks)**, issued hourly; `conf/forecast.json` sets
`product_horizon=672` and `raw_steps=675`. The levels are hour (672), day (28) and week (4). The
config validator accepts any positive multiple of 168, and `schema.level_max_h(product_horizon)`
derives the per-level `h` range; the temporal reconciliation already aggregates `horizon // 168`
week blocks.

Consequences:

- **Retrain is mandatory.** The 2026-12-15 full-budget run retuned with `h=675` and registered
  `demand` v4; the D22 guard retained `Production` at `demand` v3 (also tuned at `raw_steps=675`),
  and the live serving emits the 672-hour product (verified: 672 hour + 28 day + 4 week nodes).
- **Evaluation caveat.** The val window (8 weeks) yields two non-overlapping 4-week origins and
  August (31 days) yields one; interval coverage must be measured with rolling origins
  (`scripts/evaluate_intervals.py`). Legacy intervals are a per-node split-conformal from the
  calibration residuals (day/week) and the cross-sectional `hierarchicalforecast` conformal (hour);
  #70 (absorbs #41) adds the coherent origin-bootstrap (`origin_bootstrap_v1`) with rolling-origin
  residuals in `forecast_interval_residuals`, a per-combination report and grouping by `h`,
  `hour_of_day`, `weekday_iso`, `level` and `series`; it is live since 2026-12-16 (overall cov85
  0.861 / cov90 0.910, pinball below legacy; yellow day/week over-cover slightly). Interval bounds
  are marginal per node and are not required to be coherent; coherence applies to points and
  simulated paths.
- **Model name.** The registered model is `demand`; the name is a label, not the horizon.
- **Gold features.** `gold_features` stays a 168-hour evaluation/serving contract (D23/D36); it is
  not the model input.

## 4. Formal definitions

- **Grid**: the gold/data grid is local wall-time hour slots in America/New_York (`h` covers
  `[h, h+1 h)`); the model grid is the complete UTC hourly grid (#28). Duplicated DST hours are
  flagged and excluded from metrics.
- **Channel**: `c ∈ {yellow, green, fhv, fhvhv}`. Trip `i` has `pickup_i`, `dropoff_i`,
  `dur_i = dropoff_i − pickup_i` (uniformly, including fhvhv; `trip_time` is not used for V(i)).
- **Valid for counting**: `V(i) = dur_i > 0 ∧ dur_i ≤ D_max` (no zone condition).
- **Target**: `y_{c,h} = Σ_i 1[V(i) ∧ pickup_i ∈ h]`. Total `y_{T,h} = Σ_c y_{c,h}`.
  Aggregates: `y_{c,d} = Σ_{h∈d} y_{c,h}`; the week is `Σ_{d∈w} y_{c,d}` (derived and reconciled
  in the product; D4/D23).
- **Finality**: `y_{c,h}` is final at `h + 1 h + D_max`. The last finalized hour at issuance `H` is
  `f = H − D_max − 1 h`.
- **Forecast**: issued hourly at `H`; product window `H+1…H+672`; horizons `h = 0…671`;
  `ŷ_{c,H+1+h}`.
- **Features**: the model uses `mlforecast` internal origin-relative lags, rolling transforms and
  date features over the series (#28); `gold_features` remains the evaluation contract.
- **Distribution**: `Y_{c,t} | x ~ Tweedie` or negative binomial with mean `μ_{c,t}`; the
  gradient-boosted model uses a count-appropriate objective (D5). Day and week levels are sums of
  the hourly means; intervals are 85/90: the legacy path is conformal (base + reconciled;
  D23/#28), while the live `origin_bootstrap_v1` method simulates coherent paths and takes
  marginal per-node quantiles.
- **Metrics**: `MASE_c = mean|y − ŷ| / mean_train|y_t − y_{t−168}|`; `WAPE = Σ|y − ŷ| / Σ y`;
  pinball `ρ_τ` for τ ∈ {0.1, 0.5, 0.9}.
- **Monitor**: `R_k = Σ|e_model| / Σ|e_lag7|` on non-overlapping 24-hour windows; alert when
  `R_k > (1 + δ)·r0` for `N` consecutive windows.

## 5. Execution plan for one person

| Phase | Target | Content | Exit gate |
|---|---|---|---|
| 0. Verify | 12-01 → 12-05 | Months/etags for the full 2019-02 → 2026-07 range (manifest built programmatically, one HEAD per month), OneLake limit, scheduler limits/identity (confirm the 15-minute cadence and overlap behavior), benchmark 1 and 10 cycles | Questions in §7 resolved; measured cycle cost |
| 1. Ingest + silver | 12-06 → 12-12 | `bootstrap`, `deploy`, ingest 2019-02 → 2026-07 into per-service `bronze_<service>` tables, silver with flags and the schema matrix | Silver reconciles with bronze per month and service |
| 2. Gold + baselines | 12-13 → 12-18 | Hourly and daily gold with the DST grid, origin-relative features, lag-7 baseline, leakage test | total − Σ channels = 0; day − Σ hours = 0; leakage test passes |
| 3. Model | 12-19 → 12-21 | 672-hour hourly path (D40), `AutoMLForecast` tuning, hierarchical reconciliation, 85/90 intervals (legacy conformal; live origin bootstrap) | MASE per channel beats lag-7 on val |
| 4. Monitoring | 12-22 → 12-23 | `R_k`, calibrate δ/N, trigger tests via fault injection on the August replay, staging/champion | Trigger fires on injected faults and stays quiet on normal August weeks |
| 5. Real-time replay | **12-24 → 01-18** | As many August days as fit (26 days = 2,496 cycles); the rest by backtest | Ledger complete; retraining decision recorded |
| 6. Close | 01-19 → 01-20 | Report, scheduled export, `destroy` + `bootstrap` + `deploy` drill | Reproducibility demonstrated |
| Buffer | 01-21 → 01-25 | Contingency | — |
| Optional | parallel | Graph, ETA, external dashboard | Backfill descoped (D39) |

A full 31-day real-time run must start by **2026-12-20** (to end on the 2027-01-20 freeze);
starting on 12-24 covers 26 of the 31 August days in real time and the rest by backtest. The
replay is unattended: one person starts it and reviews the trace. With a single person, expect the
early phases to slip; the "replay what fits + backtest the rest" fallback (D9) is the safety valve.

Phase 3 code (Environment, core library, training/registry and serving) was delivered on
2026-12-06 with the **smoke budget**, and the **full-budget** champion (`B_postcovid`/`lgb`,
version 6) trained on 2026-12-07; the August replay completed on 2026-12-13 and the August
evaluation completed on 2026-12-15 (candidate v4 retained; Production stays `demand` v3).

## 6. Repository layout

```
fabric/                 # item definitions in Git format, one profile per workspace
  dataplatform/         # ws_dataplatform_dev profile
    bronze/             # lh_bronze (via bootstrap) + Ingest_Bronze.Notebook
    silver/             # lh_silver + Build_Silver.Notebook
    gold/               # lh_gold + Build_Gold.Notebook
    ops/                # Enable_Bronze_CDF, Validate_Silver, Validate_Gold, Prepare_Replay,
                        # Replay_Month, Validate_Replay, Maintenance (Notebooks) +
                        # Dataplatform_Environment.Environment
    parameter.yml       # generated by bootstrap; gitignored (workspace/lakehouse ids)
  analytics/            # ws_analytics_dev consumer profile
    ml/                 # lh_analytics + Analytics_Smoke, Train_Forecast, Serve_Forecast,
                        # Monitor_Forecast (Notebooks) + Forecast_Environment.Environment
                        # + ml/registry
    ops/                # Validate_Analytics.Notebook
    parameter.yml       # generated by bootstrap; gitignored
conf/dataplatform.toml  # capacity, workspace, folders, medallion lakehouses
conf/analytics.toml     # capacity, workspace, folders, source_workspace, analytics lakehouse, [ml]
conf/manifest.csv       # (service, year-month, url, size, etag, last_modified, status)
conf/window.json        # canonical ingestion window (start_month, end_month)
conf/ingest.json        # bronze ingester config (services, keep_landing, reset_tables, cast-null quality)
conf/silver.json        # silver config (services, target table, reset, ledger, validation)
conf/gold.json          # gold builder config (services, horizon, D_max, reset flag)
conf/forecast.json      # forecast config (splits A/B/C, cv, selection, raw_steps, product_horizon)
conf/forecast-requirements.{in,lock}  # Nixtla stack pins and the Python 3.13 lock
conf/fabric-versions.json             # generated Fabric platform version snapshot
conf/reference/         # committed reference data: tlc_codes.csv, taxi_zone_lookup.csv
scripts/atomic_io.py    # atomic writes for generated repository artifacts
scripts/bootstrap.py    # workspace + lakehouses + schemas + ml/registry (idempotent)
scripts/deploy.py       # fabric-cicd create-or-update + Environment wheel staging
scripts/manifest.py     # regenerate conf/manifest.csv from conf/window.json (one HEAD per file)
scripts/window_config.py # load/validate the canonical ingestion window
scripts/ingest_helpers.py # compatibility shim re-exporting fabric_forecast.ingest
scripts/quality_helpers.py # compatibility shim re-exporting fabric_forecast.quality
scripts/silver_ledger.py # compatibility shim re-exporting fabric_forecast.silver
scripts/gold_helpers.py # compatibility shim re-exporting fabric_forecast.validation/timegrid
scripts/ml_registry.py  # ensure MLExperiment/MLModel live in ml/registry
scripts/schedule_forecast.py  # hourly Serve_Forecast/Monitor_Forecast schedule
scripts/versions.py     # Fabric platform version snapshot
scripts/replay.py       # compatibility shim re-exporting fabric_forecast.replay
scripts/replay_split.py # compatibility shim re-exporting fabric_forecast.replay_split
scripts/replay_silver.py  # compatibility shim re-exporting fabric_forecast.replay_silver
scripts/replay_gold.py  # compatibility shim re-exporting fabric_forecast.replay_gold
scripts/status.py       # read-only workspace/items/runs/serving summary
scripts/destroy.py      # guarded workspace teardown (exact name + --yes)
scripts/destroy_all.py  # guarded Render + Fabric full teardown
scripts/dashboard.py    # dashboard data contract over the SQL endpoint
scripts/evaluate_intervals.py  # coverage/pinball report over the predictions and actuals
scripts/fabric_cli.py   # single fab wrapper (timeout, bounded read retries, JSON envelope)
scripts/fabric_config.py  # profile paths and config-driven scheduling/status sections
scripts/upload_configs.py  # idempotent profile config/reference upload
scripts/maintenance.py    # start the Maintenance notebook
scripts/maintenance_helpers.py  # compatibility shim re-exporting fabric_forecast.maintenance
scripts/month_utils.py  # compatibility shim re-exporting fabric_forecast.timegrid
scripts/capacity_utils.py  # deterministic Fabric capacity selection
scripts/check_conventions.py  # AGENTS.md rules 8-9/15 docstring/annotation/minimal-notebook checker
justfile                # portable POSIX sh / Windows pwsh; recipes: bootstrap | deploy | status | status-all | upload-configs | maintenance | destroy | destroy-all | versions | test | lint
app/streamlit_app.py    # external forecast dashboard (Streamlit, SQL endpoint)
src/fabric_forecast/    # shared forecast and data-platform library; module inventory in docs/runbook.md
odd/tasks/              # ODD feature documents (analytics-consumer, analytics-serving-orchestration, august-replay, bug-sweep, bug-sweep-2026-12, ci-security-release, dashboard-refresh, dataplatform-profile, dataplatform-reliability, docs-consistency, full-teardown, gold-layer, hourly-forecast, interval-calibration, monitoring, render-deployment, shared-tooling, notebook-functions-refactor)
tests/                  # pytest for scripts, the forecast library, notebooks and provisioning
docs/                   # runbook, ADR, dataset notes, item deployment, fabric-versions, interval-calibration, conformal-cross-temporal, render-deployment, process-diagram, drills/
```

## 7. Open items

- [x] August evaluation of the full-budget champion (`B_postcovid`/`lgb` v6, `SMOKE = False`,
      trained 2026-12-07) completed 2026-12-15: candidate `demand` v4 retained by the D22 guard
      (Production stays `demand` v3); August MASE mean 0.268, WAPE hour 0.086.
- [ ] OneLake storage limit vs the critical-path footprint (≥ 2× ~50 GB ≈ 100 GB); the 2011–2019 backfill is descoped (D39).
- [ ] Scheduler limits for the replay (verify in Phase 0): minimum interval, overlap behavior,
      identity without an operator, ForEach limits. A notebook can be scheduled directly (the
      hourly `Serve_Forecast` and `Monitor_Forecast` schedules are live); the accelerated replay
      fallback ran on a 30-minute schedule (disabled after completion) and the D9 15-minute live
      cadence was not exercised.
- [ ] Whether the trial supports Reflex (event triggers) and capacity suspend.
- [ ] Gold feature expansion (D36): the phase-1 list is decided; holiday/UNGA-week features need a
      committed reference calendar.
- [x] Visualization: an **external app** over the SQL analytics endpoint (decided 2026-12-07;
      implemented in `app/`; not hosted in Fabric).
- [x] Zone flow: **deferred** (2026-12-07); it stays an exploration notebook and does not ship as a
      gold artifact in phase 1.
- [x] Interval calibration: origin-bootstrap (#70) live since 2026-12-16; overall cov85 0.861 /
      cov90 0.910 pass, pinball below legacy; yellow day/week over-cover slightly (see
      `docs/interval-calibration.md`).
- [x] Hosting for the external dashboard: Render Blueprint + GitHub Actions live at
      <https://fabric-forecast-dashboard.onrender.com> (`/_stcore/health`); #87 completed.

## 8. Glossary

- **Replay**: re-emitting historical data as if it were arriving now, at a chosen cadence.
- **Backfill**: loading older months after the main ingestion, to extend history backwards.
- **Slice**: one 15-minute piece of the replay, identified by its scheduled start.
- **Watermark**: the rule that decides when an hour is complete and can be scored.
- **Origin**: the instant a forecast is issued. Features may only use data before it.
- **Origin-relative feature**: a feature expressed from the origin (`y[o−k]`), valid for every
  horizon. A target-relative lag (`y[t−1]`) is only valid for `h = 0`.
- **Horizon**: how many hours ahead a forecast goes. Here, 672 hours (4 weeks, D40).
- **Issuance**: one run that produces a forecast path. Here, once per hour, after the last
  finalized hour; the product window is `H+1…H+672` (4 weeks, D23 revised by D40).
- **DST**: daylight saving time; the clock shifts twice a year, so days are not always 24 hours.
- **D_max**: the maximum trip duration accepted (2 h); it bounds the truth delay of an hour.
- **MASE**: mean absolute error divided by the train error of a naive seasonal baseline; allows
  comparing series of different scale.
- **WAPE**: sum of absolute errors divided by the sum of actuals; a weighted percentage error.
- **Pinball loss**: the quantile loss used to evaluate prediction intervals.
- **Champion/challenger**: the current model and a candidate; the candidate replaces the champion
  only if it wins on a holdout.
- **CU**: Fabric capacity unit; 1 CU ≈ 2 Spark vCores. A trial FTL64 has 64 CUs.
- **Ledger**: the table that records which slices were processed, with status and run id.
