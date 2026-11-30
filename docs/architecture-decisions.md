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
- Workspace `fabric-ml-poc`, lakehouse `lh_poc`.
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
| 2026-09 | 21 | + `request_source` |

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

A `UNION ALL` needs explicit casts: the zone IDs are `int32` everywhere except fhv (`int64`), and
Spark's case-insensitive resolution does not merge `Airport_fee` with `airport_fee`.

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
- **Negative fares are real trips.** 6.37 % of yellow rows have `fare_amount < 0`, and 91 % of
  them have positive duration and distance (refunds). Money filters belong to ETA, not counting.
- **`cbd_congestion_fee`** in yellow June 2025: 3.12 M at 0.75, 1.15 M at 0.00, and 49,930 at
  **−0.75** (negative fee).
- **Stray rows outside the file month.** September 2026 has 22 rows outside September (3,876,044
  in the file, 3,876,022 inside).
- **No vehicle or driver identifier** in any service, and **no trip ID**. The finest identity is
  the company/base (`VendorID`, `dispatching_base_num`, `hvfhs_license_num`).

### 2.6 Demand baselines (measured, yellow June 2025)

Train 2025-06-01 → 2025-06-20, test 2025-06-21 → 2025-06-30, MAE in trips per zone-hour:

| Baseline | MAE |
|---|---|
| global mean | 31.83 |
| zone-hour mean | 6.97 |
| **same hour, previous week (lag-7)** | **6.21** |

These are the numbers the model must beat. Any evaluation that does not report against the
lag-7 baseline is incomplete.

### 2.7 Documented shocks kept for trigger testing

The live month is **August 2026** (D8) because all four services are published. September 2026 is
kept as **test material**, not as the live window, because it contains two documented shocks:

- **UN General Assembly, 2026-09-21 → 2026-09-25.** NYC DOT declared *Gridlock Alert Days*;
  measured 2026-09-21 had 106,667 trips (**−19.8 %** against the 7-day rolling median), the
  08–10 morning hours were **−35 %** versus other Mondays, and 19–21 were **+10 %**.
- **Nor'easter, 2026-09-23 → 2026-09-29.** State of emergency for NYC, gusts to 81 mph, 1.54 in
  of rain on 2026-09-27, flooded streets. Sunday 2026-09-27 had 122,204 trips versus 128,670 the
  previous Sunday.

The monitoring design (D10, D21) uses them to test the trigger: a recurring calendar event, a
transient shock and a slow regime shift must produce different decisions.

## 3. Decisions

### D1 — Dataset `[decided]`

NYC TLC trip records from the official CloudFront URLs. Monthly files, ~2-month lag. The HF
mirror is only a CI fixture.

### D2 — History window `[decided]`

The **ingestion** window runs from 2011-01 (first month with the modern schema and populated
zones), each channel from its own first month. See D28 for the **staged** ingestion order.

### D3 — Target: `completed_trips` `[decided]`

The target is the **count of completed trips**, not "demand": the dataset only records trips that
happened and cannot separate "nobody asked" from "no car was available".

**Counting rule (all channels)**: `duration > 0` **and** `duration <= D_max = 2 h`.

- **No zone condition.** Zones are not required to count a trip (D24); they are a feature.
- Do **not** drop negative fares: 91 % of them are real trips with a refund.
- `D_max = 2 h` is `[proposed]`: measured yellow p99 = 71 min and p99.9 = 109 min, so 2 h covers
  ~99.9 % of trips while bounding the truth delay of an hour (D25).

### D4 — Hierarchy `[decided]`

- **Cross-sectional**: total → channel (yellow, green, fhv, fhvhv).
- **Temporal**: hour → day. The **week total is derived by summing the seven days**; there is no
  separate weekly model and no weekly reconciliation. This was an explicit simplification: a
  weekly level is hard to implement well and the value is low for a one-person PoC.
- **Borough is dropped from phase 1.** A trip has two geographies; with no vehicle ID the
  destination borough has no downstream consumer; fhv has 80.6 % null pickup zones; and dropping
  it makes every channel viable.
- **Forecast horizon: 168 hours (7 days).** The product always forecasts `t` periods, `t` = 7 days
  and their hours (D23).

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
| **Bronze** | The data as received | No business transformations. Only technical metadata: `_source_url`, `_etag`, `_ingested_at`, `_row_count`, `_batch_id` |
| **Silver** | One row per trip, canonical schema | Renames, casts, derived duration, quality **as columns** (`valid_for_count`, `valid_for_eta`, `rejection_reasons`) — rejected rows are kept |
| **Gold** | Aggregates and features | `gold_demand_hourly`, `gold_demand_daily`, `gold_features`, `gold_predictions`, `gold_monitoring` |

Bronze must stay raw so silver can be rebuilt when the criteria change. In the replay there are
**two bronze tables**: `bronze_file` (monthly ingestion, keyed by etag) and `bronze_slice`
(replay slices, see D20).

### D7 — Ingestion and idempotency (monthly) `[decided]`

- A committed **manifest** `(service, year-month, url, size, etag, last_modified, status)` drives
  ingestion. CloudFront returns `ETag` and `Last-Modified` (verified).
- A changed etag means the TLC republished the month → **full partition overwrite**, keyed by
  `(service, year-month)`.
- A missing month is recorded as **missing (null)**, never as zero.

### D8 — Temporal split `[decided]`

| Segment | Months | Use |
|---|---|---|
| train | 2019-02 → 2026-05 | fit (all four channels; W1 in D28) |
| val | 2026-06 → 2026-07 | selection and calibration |
| live | **2026-08** (31 days) | real-time replay, monitoring, retraining trigger |

August 2026 has all four services published. The live window is 31 days = 744 hours = **2,976
15-minute cycles** and **2,976 channel-hour rows** (744 × 4; the two figures coincide by
arithmetic, not by meaning).

### D9 — Replay cadence and execution `[decided]`

The medallion runs every **15 minutes** during the live month, in **real time**: one cycle every
15 real minutes, for 31 real days.

- **Calendar**: a full 31-day real-time run must start by **2026-12-21** to end on 2027-01-21.
  If the build finishes later, replay as many August days as fit before the freeze (2027-01-20)
  and cover the rest with the walk-forward backtest. If it finishes after 2026-12-26, fall back to
  **hybrid**: 7 days real-time (672 cycles) + the remaining days in a single long session.
- **Capacity**: 2,976 cycles at ~1 CU and ~1 minute = **~50 CU-hours ≈ 0.05 %** of the trial's
  ~90,600 CU-hours. Capacity is never the constraint; wall clock and reliability are.
- Each cycle is a **Python-kernel notebook** (~1 CU, 2 vCores) that slices the historical file,
  writes the slice to landing, runs bronze → silver → gold, and updates the observed series. It
  does **not** re-fit the model: the model is issued on its own cadence (D23).
- One notebook per cycle does bronze → silver → gold in a **single session**; stop the session at
  the end to avoid the 20-minute idle tail.
- The runner is a **Fabric scheduled pipeline every 15 minutes**, created through the REST
  scheduler API (no laptop, no VPS). Set the schedule end date before the trial expiry.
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
  - *Transient shock* (the September nor'easter) → alert and do not retrain; the following week
    is normal again.
  - *Regime shift* (the 8.8 % year-over-year decline) → this is what justifies retraining.
- Retraining is **champion/challenger**: train, compare against the current model on a holdout,
  promote only if it wins (D22). Never auto-promote.

### D11 — Anti-clickops map `[decided]`

| Component | Code path | Status |
|---|---|---|
| Trial capacity | portal, one-time | the only manual step (done) |
| Capacity suspend/resume (F-SKU) | `az fabric capacity suspend\|resume` | verified for F-SKU; trial (FTL) support unconfirmed |
| Workspace | `fab mkdir` / `POST /v1/workspaces` | verified |
| Lakehouses | `fab mkdir` / `POST /v1/items` type=Lakehouse | verified |
| Schemas | Spark SQL `CREATE SCHEMA` | code |
| Notebooks / pipelines | `fabric-cicd` from `fabric/` | code |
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

### D14 — Compute profile and CU efficiency `[decided]`

Facts (Fabric docs): 1 CU = 2 Spark vCores; starter pool = 8 CUs; single-node 4-vCore custom pool
= 2 CUs; the Python kernel is a single node of 2 vCores ≈ 1 CU; billing follows **active session
time**; sessions expire after 20 minutes and **idle time is billed**; background operations are
smoothed over 24 hours.

**One profile per job type**:

| Job | Compute | Cost |
|---|---|---|
| 15-minute replay cycle | Python kernel, 2 vCores | ~1 CU |
| Bulk ingestion / backfill | Spark single-node, 4 vCores | 2 CUs |
| Training | Spark single-node | 2 CUs |

Ordered by impact: (1) stop the session at the end of every run; (2) use 2 CUs, not the 8-CU
starter pool; (3) process incrementally; (4) measure real cycles in phase 0. The full August
real-time replay (2,976 cycles) is ~50 CU-hours (~0.05 % of the trial).

### D15 — Volume `[decided, estimate]`

~70 GB raw for 2011-01 → 2026-09; ~50 GB from 2019-02; ~24 GB from 2023-01; fhvhv ~44 GB. The
stored footprint (bronze + silver + gold + slices) is larger than the raw files; compare the
trial's OneLake limit against the **total footprint**, not the raw size (D27).

### D16 — Zone flow graph `[open]`

Measured on yellow June 2025: 260 nodes, 40,315 directed edges, density 59.64 %, 1 weak component,
reciprocity 0.84, 4.41 % self-loops, top-100 edges carry 15.6 % of trips; five communities that
are regional rather than borough-aligned. It is **not a per-trip predictor**: it is a feature
source and a baseline. May ship as `gold_zone_edges` or stay as an exploration notebook. Features
must use a trailing window to avoid leakage.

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
  00:00 issuance stays at New York midnight across DST changes. A fixed UTC-3 offset would drift
  the issuance by one hour twice a year.
- The analysis grid is the **local wall-time hour**: slot `h` covers `[h, h + 1 h)`.
  Day = local calendar day. Week = **ISO week** (Monday 00:00 → Sunday 23:59 local).
- **DST (daylight saving time)**: twice a year the clock shifts. In spring the 02:00 hour does not
  exist (that day has 23 hours); in autumn the 01:00 hour occurs twice (that day has 25 real
  hours). Rules: mark the duplicated hour (`is_dst_fold`), exclude it from metrics, and **always
  aggregate over the slots that exist** — never assume 24 hours/day or 168 hours/week.
  The 2026 US transitions are 2026-03-08 and 2026-11-01, so the August live month is clean; the
  rule matters for the 2019–2026 training history.

### D20 — Slice ledger and replay idempotency `[decided]`

The monthly idempotency of D7 is not enough for a 15-minute replay.

- A **ledger table** `(slice_id, service, slice_start, status, attempts, started_at, ended_at,
  run_id)` with upsert. `slice_id` is derived from the **scheduled** slice start, never from
  `now()`, so a delayed or retried run processes the same slice.
- Missing slices are processed **in order** before the current one.
- A lock/lease prevents overlapping cycles; do not assume the scheduler serializes them.
- Each slice is written with delete + insert or MERGE on the partition key.
- **Equivalence test**: the gold produced by replaying a period must equal the gold produced by
  bulk ingestion of the same period, exactly.

### D21 — Evaluation protocol `[decided]`

- **Baseline**: naive seasonal lag-7 (“same hour last week”) and lag-24. Measured lag-7 MAE for
  yellow June 2025 is **6.21**; any model that does not beat it is not useful.
- **Rolling-origin** evaluation with a weekly origin, over the 52 weeks before the end of train,
  in addition to the val window.
- **Primary metric**: **MASE per channel** (scale = train MAE of the lag-7 naive). Report
  **WAPE** per level. Never sum MAE across channels: the scales differ ~400× (fhvhv ~27,600/h vs
  green ~69/h).
- **Intervals**: pinball loss at τ = 0.1 / 0.5 / 0.9 and empirical coverage. Hierarchical
  intervals are produced by simulation from the hourly predictive distribution (quantiles do not
  add); means are coherent by construction (bottom-up).
- **Monitor**: `R_k = Σ|e_model| / Σ|e_lag7|` on non-overlapping 24-hour windows; alert when
  `R_k > (1 + δ)·r0` for `N` consecutive windows, with `r0` = median of `R_k` on val.
  Placeholders: `δ = 20 %`, `N = 3`, calibrated to ≤ 1 false alarm per 31 days.

### D22 — Model promotion aliases `[decided]`

Two registry aliases:

- `staging`: assigned automatically when a challenger passes a pre-registered rule on a **holdout
  later than both models' training cut** (e.g. the last 14 days), with a minimum relative
  improvement (Diebold–Mariano or a fixed margin; ties go to the champion).
- `champion`: promoted **manually** by CLI/REST, recording who and when.

This resolves the apparent conflict between “never auto-promote” (D10) and “no human on call”
(D9).

### D23 — Forecast product: a 168-hour path, issued daily `[decided]`

The product is a **168-hour forecast** (7 days), because the user needs at least one week of
visibility.

- **Issuance**: once per day at **00:00 America/New_York**, covering `o+1 … o+168`. Each issuance
  is one forecast path; the 15-minute cycle keeps the observed series and the monitoring up to
  date.
- **Levels**: hour (168 values) and day (7 values). The **week total is the sum of the 7 days**;
  no weekly model. Coherence is achieved bottom-up: the day values are the sum of the hourly
  values.
- **Features are origin-relative, not target-relative.** For a target at `o+h`, a feature
  `y[o−k]` (`k ≥ 0`) is known at the origin for every `h`. A target-relative lag like `y[t−1]`
  would be in the future for `h > 1` and must not be used. Features: the last finalized hours
  (`y[f]`, `y[f−1]`, …), rolling means ending at `f`, calendar (hour, weekday, month, holiday,
  UNGA week) and the **horizon index `h`**.
- `f = o − D_max − 1 h` is the last finalized hour (D25). For a daily issuance at 00:00 with
  `D_max = 2 h`, `f` is 21:00 of the previous day.
- **Training rows**: origins × 168 horizons × 4 channels. From 2019-02 to 2026-05 (~2,660 days),
  that is ~1.8 M rows — small for Spark.
- The model is a single gradient-boosted model with `h` as a feature (a “direct” multi-horizon
  model), not 168 separate models.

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
- After expiry, items and data may become unavailable; do not assume they survive.

### D27 — Storage footprint and maintenance `[open]`

The ~70 GB of raw files become bronze + silver + gold + slice files; plan for ≥ 2× the raw size
and check the trial's OneLake limit. 2,976 cycles create many small Delta files: schedule
`OPTIMIZE`/`VACUUM` (e.g. daily) and measure. The SQL analytics endpoint used by an external app
has metadata-sync latency (unverified): measure before promising freshness.

### D28 — Staged ingestion and training window `[decided]`

- **Stage 1 (critical path)**: ingest **2019-02 → 2026-08** (~50 GB). This is where all four
  channels exist, and it is the training window W1.
- **Stage 2 (optional)**: backfill 2011-01 → 2019-01 (~20 GB). It only adds *total* history
  (yellow, plus green from 2014 and fhv from 2015), not four-channel history, so it is not on the
  critical path.
- The training window is a hyperparameter: **W1** from 2019-02, **W2** from 2022-01 (post-COVID),
  **W3** from 2023-01 (~24 GB), evaluated by rolling origin (D21).

### D29 — Scope for one person under the trial deadline `[decided]`

The team is one person. Only the critical path is in scope:

1. Verify (months, etags, OneLake limit, scheduler limits).
2. Ingest 2019-02 → 2026-08 and build silver.
3. Gold hourly + daily, point-in-time features, lag-7 baseline.
4. Model: the 168-hour path (D23), windows W1–W3.
5. Real-time August replay (or hybrid if the build slips).
6. Close: export and reproducibility drill.

**Off the critical path**: a separate weekly model (the week is derived by summing days), the
graph, the ETA model, the external dashboard and the 2011–2019 backfill. A week per phase is
optimistic; the build must finish by ~2026-12-21 for a full real-time August run.

## 4. Formal definitions

- **Grid**: `H` = local wall-time hour slots in America/New_York; slot `h` covers `[h, h+1 h)`.
  Duplicated DST hours are flagged and excluded from metrics.
- **Channel**: `c ∈ {yellow, green, fhv, fhvhv}`. Trip `i` has `pickup_i`, `dropoff_i`,
  `dur_i = dropoff_i − pickup_i`.
- **Valid for counting**: `V(i) = dur_i > 0 ∧ dur_i ≤ D_max` (no zone condition).
- **Target**: `y_{c,h} = Σ_i 1[V(i) ∧ pickup_i ∈ h]`. Total `y_{T,h} = Σ_c y_{c,h}`.
  Aggregates: `y_{c,d} = Σ_{h∈d} y_{c,h}`; the week is `Σ_{d∈w} y_{c,d}` (derived, not modelled).
- **Finality**: `y_{c,h}` is final at `h + 1 h + D_max`. The last finalized hour at origin `o` is
  `f = o − D_max − 1 h`.
- **Forecast**: issued daily at `o = 00:00 America/New_York`; horizons `h = 1…168`; `ŷ_{c,o+h}`.
- **Features**: origin-relative only — `y[f−k]` for `k ≥ 0`, rolling means ending at `f`,
  calendar, and the horizon index `h`.
- **Distribution**: `Y_{c,t} | x ~ Tweedie` or negative binomial with mean `μ_{c,t}`; test
  overdispersion (deviance / df). Day and week levels are sums of the hourly means; intervals are
  produced by simulation from the hourly predictive distribution.
- **Metrics**: `MASE_c = mean|y − ŷ| / mean_train|y_t − y_{t−168}|`; `WAPE = Σ|y − ŷ| / Σ y`;
  pinball `ρ_τ` for τ ∈ {0.1, 0.5, 0.9}.
- **Monitor**: `R_k = Σ|e_model| / Σ|e_lag7|` on non-overlapping 24-hour windows; alert when
  `R_k > (1 + δ)·r0` for `N` consecutive windows.

## 5. Execution plan for one person

| Phase | Target | Content | Exit gate |
|---|---|---|---|
| 0. Verify | 12-01 → 12-05 | Months/etags 2026-06…08, OneLake limit, scheduler limits/identity, benchmark 1 and 10 cycles | Questions in §7 resolved; measured cycle cost |
| 1. Ingest + silver | 12-06 → 12-12 | `bootstrap`, `deploy`, ingest 2019-02 → 2026-08 into `bronze_file`, silver with flags and the schema matrix | Silver reconciles with bronze per month and service |
| 2. Gold + baselines | 12-13 → 12-18 | Hourly and daily gold with the DST grid, origin-relative features, lag-7 baseline, leakage test | total − Σ channels = 0; day − Σ hours = 0; leakage test passes |
| 3. Model | 12-19 → 12-21 | 168-hour path, windows W1–W3, intervals by simulation | MASE per channel beats lag-7 on val |
| 4. Monitoring | 12-22 → 12-23 | `R_k`, calibrate δ/N, trigger tests on the September shocks and fault injection, staging/champion | Trigger fires on shocks and stays quiet on normal weeks |
| 5. Real-time replay | **12-24 → 01-18** | As many August days as fit (26 days = 2,496 cycles); the rest by backtest | Ledger complete; retraining decision recorded |
| 6. Close | 01-19 → 01-20 | Report, scheduled export, `destroy` + `bootstrap` + `deploy` drill | Reproducibility demonstrated |
| Buffer | 01-21 → 01-25 | Contingency | — |
| Optional | parallel | Graph, ETA, external dashboard, 2011–2019 backfill | — |

A full 31-day real-time run must start by **2026-12-21**; starting on 12-24 covers 26 of the 31
August days in real time and the rest by backtest. The replay is unattended: one person starts it
and reviews the trace. With a single person, expect the early phases to slip; the hybrid fallback
(D9) is the safety valve.

## 6. Repository layout

```
fabric/                 # item definitions (notebooks, pipelines) in Git format
conf/manifest.csv       # (service, year-month, url, size, etag, last_modified, status)
conf/deploy.yaml        # capacity, workspace, lakehouses, item names
scripts/bootstrap.py    # workspace + lakehouses + schemas (idempotent)
scripts/deploy.py       # fabric-cicd create-or-update
scripts/ingest.py       # read manifest, land files
scripts/replay.py       # 15-minute slices + REST job runs
scripts/status.py       # job status without the portal
scripts/destroy.py      # explicit and guarded
justfile                # bootstrap | deploy | ingest | replay | status | drill | destroy
src/<pkg>/              # importable Python: ingest, transform, train, score
tests/
```

## 7. Open items

- [ ] OneLake storage limit vs the total footprint (≥ 2× ~50 GB).
- [ ] Scheduler limits: minimum interval, overlap behavior, identity without an operator, ForEach
      limits, whether a notebook can be scheduled directly.
- [ ] Whether the trial supports Reflex (event triggers) and capacity suspend.
- [ ] Exact gold feature list (D21 defines the protocol; the list is still open).
- [ ] Re-measure the counting funnel without the zone filter (§2.5).
- [ ] Visualization: notebooks only, or an external Streamlit/marimo/Shiny app.
- [ ] Whether the zone flow graph ships as a gold artifact.

## 8. Glossary

- **Replay**: re-emitting historical data as if it were arriving now, at a chosen cadence.
- **Backfill**: loading older months after the main ingestion, to extend history backwards.
- **Slice**: one 15-minute piece of the replay, identified by its scheduled start.
- **Watermark**: the rule that decides when an hour is complete and can be scored.
- **Origin**: the instant a forecast is issued. Features may only use data before it.
- **Origin-relative feature**: a feature expressed from the origin (`y[o−k]`), valid for every
  horizon. A target-relative lag (`y[t−1]`) is only valid for `h = 1`.
- **Horizon**: how many hours ahead a forecast goes. Here, 168 hours (7 days).
- **Issuance**: one run that produces a forecast path. Here, once per day at 00:00 local.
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
