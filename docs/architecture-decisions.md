# Architecture and design decisions

> Decision record for the `end-to-end-fabric-ml` PoC.
> Dataset evidence (schemas, quality, baselines, graph) lives in
> [`nyc-tlc-dataset-notes.md`](./nyc-tlc-dataset-notes.md).
> Status: `[decided]` = agreed, `[proposed]` = recommended, awaiting confirmation,
> `[open]` = not decided.

## Context and hard constraints

- Platform is **Microsoft Fabric**. The PoC must be reproducible and **anti-clickops**:
  every resource, item and job is created and run from code (`fab`, Fabric REST,
  `fabric-cicd`, `az`). No step may require a portal click.
- Capacity is a **Fabric trial FTL64**: 64 CUs, started 2026-11-27, expires around
  **2027-01-25**. That expiry is a real deadline for the PoC.
- Workspace `fabric-ml-poc`, lakehouse `lh_poc` (see `docs/runbook.md`).

## D1 — Dataset `[decided]`

NYC TLC trip records, official source:
`https://d37ci6vzurychx.cloudfront.net/trip-data/<service>_tripdata_<YYYY-MM>.parquet`.

- The Hugging Face mirror (`thanhtan2210/nyc-tlc-trip-records`, 14 months) is kept only
  as a byte-stable fixture for CI, not as the canonical source.
- Files are monthly, published with a ~two-month delay.

**Rationale**: 56 natural ingest batches in the mirror, 603 in the official source; four
independent services with different schemas; real supervised targets.

## D2 — History window: from 2011-01 `[decided]`

- **2011-01** is the first month with the modern schema **and** populated zone IDs
  (`PULocationID` / `DOLocationID` null count = 0).
- 2009-2010 are excluded: legacy schema (`vendor_name`, `Start_Lon`), no zone columns.
- Each channel starts later and is ingested from its own first month:
  yellow 2011-01, green **2014-01**, fhv 2015-01, fhvhv 2019-02.
  (The official page lists green 2013-08 … 2013-12, but those URLs return 404.)

**Consequence**: the four-channel hierarchy is only complete from **2019-02**. Before that
the total series exists (yellow + green + fhv) but the channel split does not.

## D3 — Target: `completed_trips` `[decided]`

The target is the **count of completed trips**, not "demand".

- The dataset only records trips that happened. "Demand" would be a misleading name: it
  cannot separate "nobody asked" from "no car was available".
- Counting rule: `duration > 0` **and** both zones in 1–263. For yellow June 2025 that keeps
  **4,222,232 of 4,322,960 rows (97.67 %)**.
- **Do not** drop negative fares for counting: 6.37 % of yellow rows have `fare_amount < 0`,
  and **91 % of those have positive duration and distance** — they are real trips with a
  refund. Money filters belong to ETA, not to counting.

## D4 — Hierarchy: total → channel, hour → day → week `[proposed]`

- **Cross-sectional**: total → channel (yellow, green, fhv, fhvhv).
- **Temporal**: hour → day → week.
- **Borough is dropped from phase 1.** A trip has two geographies (origin and destination),
  so "trips per borough" is ambiguous; with no vehicle ID, the destination borough has no
  downstream consumer; and fhv has 80.6 % null pickup zones. Dropping it also makes every
  channel viable (green goes from 5 trips/month in Staten Island to ~69 trips/hour city-wide).
- **Horizon: 168 hours** (one full week), so hour → 7 days → 1 week nests cleanly. A 24-hour
  horizon would leave partial days and break the reconciliation.

**Consequence**: phase 1 has no spatial dimension. It is a scope reduction, not a data
limitation; phase 2 adds pickup borough for yellow + fhvhv only.

## D5 — No target rescaling `[proposed]`

Counts stay in trips. Dividing by 1,000 is a linear transform: it changes no information and
no model fit.

- Use a **Poisson/Tweedie** loss for counts instead of L2.
- Predictions are expectations and may be fractional; keep decimals inside and round only at
  the presentation edge. If integers are required, use largest-remainder rounding so the
  children still sum to the parent.

## D6 — Medallion layers `[decided]`

| Layer | Content | Rules |
|---|---|---|
| **Bronze** | The file as received | **No business transformations.** Only technical metadata: `_source_url`, `_etag`, `_ingested_at`, `_row_count` |
| **Silver** | One row per trip, canonical schema | Renames, casts, derived duration, quality **as columns** (`is_valid`, `rejection_reason`) — rejected rows are kept, not deleted |
| **Gold** | Aggregates and features | `gold_demand_hourly`, `_daily`, `_weekly`, `gold_features`, `gold_predictions`, `gold_monitoring` |

**Rationale**: bronze must stay raw so silver can be rebuilt when the criteria change.

## D7 — Ingestion and idempotency `[decided]`

- A committed **manifest** `(service, year-month, url, size, etag, last_modified)` drives
  ingestion. CloudFront returns `ETag` and `Last-Modified` (verified).
- A changed etag means the TLC republished the month → **full partition overwrite**.
- There is **no trip ID** in the dataset, so upsert by key is impossible. Idempotency is
  per partition `(service, year-month)`.

## D8 — Temporal split `[proposed]`

| Segment | Months | Use |
|---|---|---|
| train | 2011-01 → 2026-05 | fit |
| val | 2026-06 → 2026-07 | selection and calibration |
| live | 2026-08 → 2026-09 | backtest, monitoring, retraining trigger |

The live window is 61 days = 1,464 hours = 5,856 channel-hour rows.

## D9 — Replay cadence: every 15 minutes `[decided]`, execution window `[open]`

The medallion runs every **15 minutes** during the live window. Ingesting everything first also
allows a **walk-forward backtest** for the full period without re-running the medallion.

- 15-minute cadence over the 61-day live window = **5,856 runs** (61 × 24 × 4). At ~2 minutes
  per run (kernel start + job orchestration), that is ~8 days of continuous wall clock — while
  consuming only ~0.4–0.6 % of the trial's CU-hours. **The constraint is wall clock, not
  capacity.**
- One simulated day = **96 runs** ≈ 3 hours. That is the practical size for a demo.
- Each 15-minute slice carries ~9,200 trips (yellow ~1,500, fhvhv ~6,900, fhv ~775,
  green ~17). That is a Python-kernel job (DuckDB/Polars), not a Spark job.
- One notebook per run does bronze → silver → gold in a **single session**; stopping the
  session at the end avoids the 20-minute idle tail.
- **Processing cadence ≠ forecast granularity**: gold is updated 4× per hour, but the target
  and the forecast stay hourly. An hour is scored only once its four slices have landed
  (watermark), so a partial hour is never treated as final.
- Features must be point-in-time: lags (`y[t-1]`, `y[t-24]`, `y[t-168]`) and rolling means
  ending at `t-1`. Never compute a rolling statistic over the whole month.
- A short replay through the medallion proves the incremental ingestion path; repeating it for
  61 days proves nothing extra.
- The producer can run on a laptop or in a Fabric notebook. **No VPS is required** unless it
  must run unattended 24/7.

### Real-time cadence (simulated time = wall clock) `[proposed]`

Running one cycle every 15 **real** minutes for the live window is feasible on capacity:

- The cycle is a single Python-kernel notebook (~1 CU, 2 vCores) that slices the historical
  file, writes the slice to landing, runs bronze → silver → gold, scores the next hour and
  updates the monitoring table.
- ~1 minute per cycle → ~98 CU-hours over 5,856 cycles (~0.1 % of the trial). At 2 minutes,
  ~195 CU-hours (~0.2 %). Even leaving each session to expire (20 idle minutes) stays near 2 %.
  Peak load is ~1 CU of 64 for about one minute out of fifteen.
- **Capacity is not the constraint; the calendar is.** The trial expires around 2027-01-25,
  which leaves ~56 days from today, and the build phase must finish first. A 61-day real-time
  run starting today would outlive the trial.
- **Operational constraint**: a multi-week run needs an always-on runner. Use a Fabric
  **scheduled pipeline every 15 minutes**, created through the REST scheduler API, so nothing
  depends on a laptop. Set the schedule end date to the trial expiry.
- The cycle must be idempotent and skip when the previous one is still running, so a slow cycle
  or a retry never double-counts a slice.
- A real-time run does not require a human on call. Monitoring is automated and reviewed
  afterwards; only a failure that needs intervention waits until someone looks.

## D10 — Monitoring and retraining `[proposed]`

- Monitor a **rolling metric** (e.g. 24-hour MAE) against the baseline measured on val,
  not a single hour. Green moves ~69 trips/hour city-wide, so its Poisson noise is
  √69 ≈ 8 trips (~12 %); a single-hour deviation is meaningless.
- Trigger retraining on a **relative threshold sustained over N consecutive windows**.
- Monitor **data quality separately** (invalid row rate, null zone rate, volume vs expected):
  many "model degradations" are broken data.
- Retraining is **champion/challenger**: train, compare against the current model on a
  holdout, promote only if it wins. Never auto-promote.

## D11 — Anti-clickops map `[decided]`

| Component | Code path | Status |
|---|---|---|
| Trial capacity | portal, one-time | **the only manual step** (already done) |
| Capacity suspend/resume (F-SKU) | `az fabric capacity suspend\|resume` | verified; trial (FTL) support unconfirmed |
| Workspace | `fab mkdir` / `POST /v1/workspaces` | verified in runbook |
| Lakehouses | `fab mkdir` / `POST /v1/items` type=Lakehouse | verified in runbook |
| Schemas | Spark SQL `CREATE SCHEMA` | code |
| Notebooks / pipelines | `fabric-cicd` from `fabric/` | code |
| Schedules | `POST /items/{id}/jobs/Pipeline/schedules` | verified |
| On-demand runs | `POST /items/{id}/jobs/instances?jobType=Pipeline\|RunNotebook` | verified |
| Event triggers | `POST /reflexes` with `ReflexEntities.json` | possible, fragile, depends on capacity support |
| Environment with libraries | `fabric-cicd` | code; publishing takes 20+ minutes |
| MLflow experiments / registry | `mlflow.set_experiment` / `register_model` from notebooks | code |
| Destroy | `fab rm` / `DELETE` | code |

**Escape hatch**: if the REST API supports an operation, `fab api` can call it.

## D12 — Event triggers out of scope initially `[proposed]`

The orchestrator calls the pipeline by REST (`POST /jobs/instances`). A Reflex-based event
trigger is deferred: it depends on the trial capacity being "supported", its definition is an
opaque entity graph, and the producer of the replay exists either way.

## D13 — No Power BI `[decided]`

- Inside Fabric: Python notebooks (`matplotlib`, `seaborn`, `plotly`) and R notebooks
  (`%%sparkr`, `ggplot2`) for reports. Fabric does not host arbitrary web apps.
- Outside Fabric: any Python/R app (Streamlit, marimo, Dash, Shiny) reading the lakehouse
  **SQL analytics endpoint** over ODBC.
- No Power BI item is part of the PoC.

## D14 — CU efficiency `[decided]`

Facts: 1 CU = 2 Spark vCores; starter pool = 8 CUs; single-node 4-vCore custom pool = 2 CUs;
billing follows active session time; sessions expire after 20 minutes and **idle time is
billed**; background operations are smoothed over 24 hours.

Ordered by impact:

1. **Stop the session** at the end of every run (the 20-minute idle tail is the biggest waste).
2. **Use 2 CUs** (single-node) by default, not the 8-CU starter pool.
3. **Process incrementally** instead of recomputing the full history.
4. The replay is not a capacity problem: 5,856 15-minute runs ≈ 390–590 CU-hours
   (~0.4–0.6 % of the trial's ~93,700 CU-hours); 1,464 hourly runs ≈ 146 CU-hours (~0.16 %);
   a backtest in one notebook ≈ 0.5 CU-hours. **At a 15-minute cadence, wall clock is the real
   cost, not CU.**

## D15 — Volume `[decided]`

Estimated from measured samples: ~70 GB for the full 2011-01 → 2026-09 window, of which
fhvhv is ~44 GB (~480 MB/month). From 2019-02 it is ~50 GB; from 2023-01, ~24 GB.
The trial's OneLake storage limit must be checked before the full ingestion.

## D16 — Zone flow graph `[open]`

Built and measured (see the dataset notes), but it is **not a per-trip predictor**: it is a
feature source and a baseline. It may ship as a gold artifact (`zone_edges`) or stay as an
exploration notebook. If used, features must be built over a trailing window to avoid leakage.

## D17 — ETA target `[deferred]`

Measured baselines: global median 9.05 min, pickup-zone median 7.80 min, origin→destination
median 4.69 min (destination known). It is a real per-trip problem, but it is a second product
and not part of phase 1.

## D18 — Control-plane IaC: no Terraform for the PoC `[decided]`

Terraform is a declarative infrastructure-as-code tool: you describe the desired end state, it
computes a plan and applies it, and it records what exists in a state file.

Microsoft's own end-to-end automation tutorial splits Fabric into two planes:

- **Control plane** (capacity, workspaces, domains, connections, RBAC, Git wiring) → Terraform.
- **Data plane** (notebooks, lakehouses, pipelines, semantic models) → `fabric-cicd` + Git.

Terraform is **not used** in this PoC:

- The capacity is a **trial** (`FTL64`). Microsoft's official `microsoft/fabric` Terraform
  provider explicitly **does not support trial capacities** ("Only self-provisioned Fabric
  Capacity on Azure is supported"), and `azurerm_fabric_capacity` only accepts `F0`–`F8192`.
- The trial cannot be created by code anyway: it is portal-only and one-time (already done).
- The control plane we actually need — one workspace, one lakehouse, three schemas — is already
  created by `fab` / REST, which is anti-clickops. Terraform would be a second toolchain for the
  same output, plus a state file to keep in sync.

**Revisit when** the project moves to a paid F-SKU and/or needs several environments
(dev/test/prod). The recommended path then is `azurerm_fabric_capacity` (AzureRM) plus
`microsoft/fabric` for workspaces and role assignments, with `fabric-cicd` still owning the data
plane.

## Proposed repository layout

```
fabric/                 # item definitions (notebooks, pipelines) in Git format
conf/manifest.csv       # (service, year-month, url, etag) pinned list
conf/deploy.yaml        # capacity, workspace, lakehouses, item names
scripts/bootstrap.py    # workspace + lakehouses + schemas (idempotent)
scripts/deploy.py       # fabric-cicd create-or-update
scripts/ingest.py       # read manifest, land files
scripts/replay.py       # hourly slices + REST job runs
scripts/status.py       # job status without the portal
scripts/destroy.py      # explicit and guarded
justfile                # bootstrap | deploy | ingest | replay | status | destroy
src/<pkg>/              # importable Python: ingest, transform, train, score
tests/
```

## Open items

- [ ] Modeling window for the channel hierarchy: 2019-02 (all four channels) or total from
      2011 with the channel split from 2019-02.
- [ ] Exact gold schema: feature list and target definition at hourly grain.
- [ ] Whether the trial supports Reflex (event triggers) and capacity suspend.
- [ ] Trial OneLake storage limit vs the ~70 GB ingestion.
- [ ] Whether the zone flow graph ships as a gold artifact.
- [ ] Visualization: notebooks only, or an external Streamlit/marimo/Shiny app.
- [ ] Backfill staging: 2019-02+ first, then 2011-2019.
