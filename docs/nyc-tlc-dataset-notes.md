# NYC TLC trip records — dataset notes

> Working notes for the `end-to-end-fabric-ml` PoC.
> Every number below was measured against the actual parquet files (June 2025) on 2026-11-28,
> not estimated. Where a figure is derived rather than measured, it is marked as such.

## 1. Source, mirror and history window

- **Canonical source (decided)**: the official TLC files at
  `https://d37ci6vzurychx.cloudfront.net/trip-data/<service>_tripdata_<YYYY-MM>.parquet`,
  listed on <https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page>.
  Published monthly with a **two-month delay**; latest at the time of writing is 2026-09.
- **Mirror**: `thanhtan2210/nyc-tlc-trip-records` on Hugging Face — 56 files, **7.99 GB**,
  **376,425,148 rows**, 4 services × 14 months (2025-06 → 2026-07). It is a **slice**, useful
  as a byte-stable CI fixture, not as the canonical source.
- **License**: NYC Open Data terms (the mirror declares `other` because it is a redistribution).
  Raw data is **not** committed to this repository.

### 1.1 Official coverage (measured 2026-11-28)

| Service | Months listed | Range | Note |
|---|---|---|---|
| yellow | 213 | 2009-01 → 2026-09 | parquet exists back to 2009; 2009-2010 use a legacy schema |
| green | 158 | 2013-08 → 2026-09 | **2013-08 … 2013-12 are listed but return 404**; first usable month is 2014-01 |
| fhv | 140 | 2015-01 → 2026-08 | starts with the FHV reporting mandate |
| fhvhv | 92 | 2019-02 → 2026-09 | starts with Local Law 149 |

The page listing is not fully reliable: five green months are advertised and missing.

### 1.2 Schema boundary: 2011-01

| Month | Columns | Zones | Note |
|---|---|---|---|
| 2009-01 | 18 | no | legacy names: `vendor_name`, `Trip_Pickup_DateTime`, `Start_Lon` |
| 2010-12 | 18 | no | legacy names: `vendor_id`, `pickup_datetime` |
| **2011-01** | 19 | **yes, 0 nulls** | modern names; `PULocationID`/`DOLocationID` fully populated |
| 2019-01 | 19 | yes | |
| 2025-06 | 20 | yes | + `cbd_congestion_fee` |
| 2026-07 (measured) | 21 | yes | + `request_source` (already present in the ingested yellow file) |

Retro-added columns exist in the old files: 2011-01 already carries `congestion_surcharge`
(100 % null) and `airport_fee` (lowercase, unlike the later `Airport_fee`). The 2011-01 file
was last modified on 2022-06-30, so the old months were rebuilt into the modern shape by the
TLC.

**Decision**: the dataset's modern-schema history starts at **2011-01**, but the phase-1 model
ingests **2019-02 → 2026-07**; the 2011–2019 backfill is descoped (D39).

### 1.3 Channel availability vs the hierarchy

The four-channel hierarchy is only complete from **2019-02**:

| Channel | First month |
|---|---|
| yellow | 2011-01 |
| green | 2014-01 |
| fhv | 2015-01 |
| fhvhv | 2019-02 |

Before 2019-02 the **total** series still exists (yellow + green + fhv), but the channel split
does not. Two options: model the total from 2011 and the split from 2019-02, or start the whole
hierarchy at 2019-02 (92 months). **Decided (D28): start the whole hierarchy at 2019-02; the
2011–2019 backfill is descoped (D39).**

### 1.4 Ingestion manifest

Because the TLC republishes months, each file is identified by
`(service, year-month, url, size, etag, last_modified)`. A changed etag means a republished
month, which must be re-ingested as a **full partition overwrite** — there is no trip ID to
upsert by. CloudFront returns both headers (verified with `HEAD`).

### 1.5 Volume (estimated from measured samples)

Measured: yellow 2011-01 = 159 MB / 13.5 M rows; yellow 2025-06 = 70 MB / 4.3 M rows;
fhvhv 2019-02 = 489 MB / 20.2 M rows; green 2015-01 = 21.7 MB; fhv 2015-01 = 11.6 MB.

| Window | Estimate |
|---|---|
| 2019-02 → 2026-07, all channels | **~44.5 GiB measured** (360 files, `conf/manifest.csv`) |
| 2023-01 → 2026-07, all channels | ~24 GB (estimate) |
| 2011-01 → 2026-07, all channels | ~70 GB (estimate) |

Bulk ingestion stops at 2026-07; August 2026 is produced by the replay (D9), not bulk loaded.
The measured critical-path total is 47.75 GB decimal (44.5 GiB), of which `fhvhv` is 40.86 GB.

fhvhv dominates (~480 MB/month). The storage limit of the trial capacity must be checked
before ingesting the full window.

## 2. Candidates considered

| Dataset | Size | Rows | Natural batches | License | Note |
|---|---|---|---|---|---|
| `thanhtan2210/nyc-tlc-trip-records` | 7.99 GB | 376.4 M | 56 files (service × month) | NYC Open Data | chosen |
| `criteo/CriteoClickLogs` | 257 GB parquet | 4.37 B | 24 days (`day=YYYY-MM-DD`) | CC-BY-NC-SA-4.0 | ~10.7 GB/day; non-commercial |
| `hsnalmasri/favorita` | 903 MB | 125.5 M | single file + `date` column | undeclared (Kaggle) | daily time series |
| `McAuley-Lab/Amazon-Reviews-2023` | >10 B rows | per category | per-category files | research | overkill |

## 3. Volume per service (June 2025, measured)

| Service | Rows/month | File size | Share of trips |
|---|---|---|---|
| fhvhv | 19,868,009 | 468 MB | ~76 % (derived) |
| yellow | 4,322,960 | 70.1 MB | ~16 % |
| fhv | 2,231,731 | 23.2 MB | ~8 % |
| green | 49,390 | 1.2 MB | ~0.2 % |

A demand model built on yellow alone would cover only ~16 % of the market.

## 4. Schemas (as read from the parquet, June 2025)

### 4.1 Yellow — 20 columns

| Column | Type | Nulls | Meaning |
|---|---|---|---|
| `VendorID` | int32 | 0 | TPEP provider: 1 Creative Mobile, 2 Curb, 6 Myle, 7 Helix |
| `tpep_pickup_datetime` | timestamp[us] | 0 | Meter engaged (New York local time) |
| `tpep_dropoff_datetime` | timestamp[us] | 0 | Meter disengaged |
| `passenger_count` | int64 | 28.1 % | Driver-entered passenger count |
| `trip_distance` | double | 0 | Miles reported by the meter |
| `RatecodeID` | int64 | 28.1 % | 1 standard · 2 JFK · 3 Newark · 4 Nassau/Westchester · 5 negotiated · 6 group ride · 99 null |
| `store_and_fwd_flag` | large_string | 28.1 % | `Y`/`N`: record buffered in the vehicle before sending |
| `PULocationID` | int32 | 0 | TLC taxi zone (1–263) of pickup |
| `DOLocationID` | int32 | 0 | TLC taxi zone of drop-off |
| `payment_type` | int64 | 0 | 0 Flex Fare · 1 card · 2 cash · 3 no charge · 4 dispute · 5 unknown · 6 voided |
| `fare_amount` | double | 0 | Time-and-distance fare from the meter |
| `extra` | double | 0 | Miscellaneous extras and surcharges |
| `mta_tax` | double | 0 | Automatic MTA tax |
| `tip_amount` | double | 0 | Tip — **card only**; cash tips are not recorded |
| `tolls_amount` | double | 0 | Tolls paid |
| `improvement_surcharge` | double | 0 | Improvement surcharge (since 2015) |
| `total_amount` | double | 0 | Total charged (excludes cash tips) |
| `congestion_surcharge` | double | 28.1 % | NYS congestion surcharge |
| `Airport_fee` | double | 28.1 % | Airport fee (LGA/JFK only). **Capital A** |
| `cbd_congestion_fee` | double | 0 | MTA Congestion Relief Zone fee (since 2025-01-05) |

### 4.2 Green — 21 columns

Same family as yellow, with five differences:

| Column | Type | Nulls | Meaning |
|---|---|---|---|
| `VendorID` | int32 | 0 | 1 Creative Mobile, 2 Curb, 6 Myle |
| `lpep_pickup_datetime` | timestamp[us] | 0 | Meter engaged (**`lpep_` prefix**) |
| `lpep_dropoff_datetime` | timestamp[us] | 0 | Meter disengaged |
| `store_and_fwd_flag` | large_string | 7.7 % | Same as yellow |
| `RatecodeID` | int64 | 7.7 % | Same codes |
| `PULocationID` | int32 | 0 | Pickup zone |
| `DOLocationID` | int32 | 0 | Drop-off zone |
| `passenger_count` | int64 | 7.7 % | Passenger count |
| `trip_distance` | double | 0 | Miles |
| `fare_amount` | double | 0 | Meter fare |
| `extra` | double | 0 | Extras |
| `mta_tax` | double | 0 | MTA tax |
| `tip_amount` | double | 0 | Tip (card only) |
| `tolls_amount` | double | 0 | Tolls |
| `ehail_fee` | double | **100 %** | E-hail fee — **dead column, never populated** |
| `improvement_surcharge` | double | 0 | Improvement surcharge |
| `total_amount` | double | 0 | Total charged |
| `payment_type` | int64 | 7.7 % | Same codes |
| `trip_type` | int64 | 7.7 % | 1 street-hail · 2 dispatch |
| `congestion_surcharge` | double | 7.7 % | Congestion surcharge |
| `cbd_congestion_fee` | double | 0 | MTA congestion fee |

No `Airport_fee`.

### 4.3 FHV — 7 columns

| Column | Type | Nulls | Meaning |
|---|---|---|---|
| `dispatching_base_num` | large_string | 0 | TLC base licence that dispatched the trip |
| `pickup_datetime` | timestamp[us] | 0 | Pickup |
| `dropOff_datetime` | timestamp[us] | 0 | Drop-off (**capital `O`**) |
| `PUlocationID` | **int64** | **80.5 %** | Pickup zone (**lowercase `l`**, and `int64`) |
| `DOlocationID` | **int64** | **15.6 %** | Drop-off zone |
| `SR_Flag` | int64 | **100 %** | 1 if part of a shared-ride chain; null otherwise |
| `Affiliated_base_number` | large_string | 0 | Base the vehicle is affiliated with (may differ from dispatching base) |

No money columns at all. Only **19.47 %** of rows have both zones.

### 4.4 HVFHV — 25 columns

| Column | Type | Meaning |
|---|---|---|
| `hvfhs_license_num` | large_string | HVFHS licence: HV0002 Juno · HV0003 Uber · HV0004 Via · HV0005 Lyft |
| `dispatching_base_num` | large_string | Base that dispatched |
| `originating_base_num` | large_string | Base that received the original request |
| `request_datetime` | timestamp[us] | Request time |
| `on_scene_datetime` | timestamp[us] | Driver arrival (accessible vehicles only) |
| `pickup_datetime` | timestamp[us] | Pickup |
| `dropoff_datetime` | timestamp[us] | Drop-off |
| `PULocationID` | int32 | Pickup zone |
| `DOLocationID` | int32 | Drop-off zone |
| `trip_miles` | double | Miles for the passenger trip |
| `trip_time` | **int64** | **Seconds** for the passenger trip (precomputed) |
| `base_passenger_fare` | double | Base fare before tolls, tips, taxes and fees |
| `tolls` | double | Tolls |
| `bcf` | double | Black Car Fund (workers' comp / driver benefits) |
| `sales_tax` | double | NYS sales tax |
| `congestion_surcharge` | double | NYS congestion surcharge |
| `airport_fee` | double | 2.50 at LGA/EWR/JFK (lowercase, unlike yellow) |
| `tips` | double | Tips |
| `driver_pay` | double | Driver pay, excluding tolls and tips, net of commission |
| `shared_request_flag` | large_string | `Y`/`N` |
| `shared_match_flag` | large_string | `Y`/`N` |
| `access_a_ride_flag` | large_string | `Y`/`N` (MTA-administered trip) |
| `wav_request_flag` | large_string | `Y`/`N` |
| `wav_match_flag` | large_string | `Y`/`N` |
| `cbd_congestion_fee` | double | MTA congestion fee |

Null counts for HVFHV were not measured (schema read over HTTP without downloading the file).

## 5. Cross-service inconsistencies

| Concept | yellow | green | fhv | fhvhv |
|---|---|---|---|---|
| pickup | `tpep_pickup_datetime` | `lpep_pickup_datetime` | `pickup_datetime` | `pickup_datetime` |
| drop-off | `tpep_dropoff_datetime` | `lpep_dropoff_datetime` | `dropOff_datetime` | `dropoff_datetime` |
| pickup zone | `PULocationID` int32 | `PULocationID` int32 | `PUlocationID` **int64** | `PULocationID` int32 |
| drop-off zone | `DOLocationID` int32 | `DOLocationID` int32 | `DOlocationID` **int64** | `DOLocationID` int32 |
| airport fee | **`Airport_fee`** | — | — | `airport_fee` |
| distance | `trip_distance` | `trip_distance` | — | `trip_miles` |
| duration | derived | derived | derived | `trip_time` (int64) |
| tip | `tip_amount` | `tip_amount` | — | `tips` |

A `UNION ALL` needs explicit casts: Spark's case-insensitive resolution covers the casing but
not the `int32`/`int64` mismatch, and it will not merge `Airport_fee` with `airport_fee`.

## 6. Data quality (measured, yellow June 2025)

### 6.1 Cleaning funnel

| Filter | Rows | % |
|---|---|---|
| raw | 4,322,960 | 100.00 |
| duration 1 min – 6 h | 4,205,105 | 97.27 |
| + distance 0.1 – 50 mi | 4,077,500 | 94.32 |
| + fare 2.5 – 300 | 3,834,348 | 88.70 |
| + card only (`payment_type = 1`) | 2,510,603 | 58.08 |

### 6.2 Null clusters are structural

- Yellow: the **1,212,946** nulls in `RatecodeID` are **exactly** the rows with
  `payment_type = 0` (Flex Fare). The same rows are null in `passenger_count`,
  `store_and_fwd_flag`, `congestion_surcharge` and `Airport_fee`. This is a distinct reporting
  regime, not random missingness — random imputation would contaminate the data.
- Green: a different 7.7 % cluster (it includes null `payment_type`), and `ehail_fee` is
  100 % null.

### 6.3 Outliers dominate raw correlations

- `trip_distance` max: **261,262 miles**; duration max: **515,766 s (~6 days)**.
- Pearson(duration, distance) over the raw file: **0.0035**.
- Same correlation restricted to 1–5 mi / 1–60 min (n = 2,487,596): **0.596**.
- Pearson(fare, distance) on a clean window: **0.9296**.
- Cleaning is what makes the data usable; it is not an optional step.

### 6.4 Other measured issues

- 68,352 zero-duration rows and 231 negative durations.
- 275,565 negative fares (**6.37 %**), concentrated in Flex Fare (73 %) and dispute (17 %).
- Of the negative-fare rows, ≈91 % still have positive duration and distance (they are refunds of
  real trips, not corrupt rows).
- `cbd_congestion_fee`: 3.12 M rows at 0.75, 1.15 M at 0.00, and **49,930 at −0.75**.
- FHV: 80.53 % null pickup zone, so FHV contributes almost nothing to zone-level analysis.

### 6.5 No vehicle identity

One row is one trip, but **no vehicle or driver identifier is published** in any of the four
datasets. The finest identity is the company/base (`VendorID`, `dispatching_base_num`,
`hvfhs_license_num`). TLC removed medallion and hack-licence fields after the 2014
de-anonymisation incident and has not restored them.

Consequences:

- There is **no trip ID** either. Idempotent ingestion must overwrite by partition
  (`service + year-month`), not upsert by trip key.
- No per-vehicle utilisation, shift, or deadheading analysis.
- `driver_pay` exists per trip but cannot be aggregated per driver.
- Base/company can still be used as a categorical feature.

## 7. Target options (measured baselines)

Evaluation split used throughout: train 1–20 June 2025, test 21–30 June 2025.

### 7.1 Regression

| Target | Evidence | Leakage trap | Verdict |
|---|---|---|---|
| `trip_duration_s` (ETA) | median 13.7 min · p99 71.5 min · 88.7 % of rows survive cleaning | exclude `dropoff_datetime` and `trip_time` | best |
| `tip_amount` | median 3.35 · p90 9.47 · card only (58 %) | `total_amount` **contains** the tip | redundant with classification |
| `tip_ratio` | p50 = 0.20 and p75 = 0.20 | same | no: almost no variance to learn |
| `fare_amount` | corr with distance = 0.93 | the meter is arithmetic | not as a primary target |
| demand per zone-hour | see 7.3 | temporal split mandatory | best (see below) |

### 7.2 Classification

| Target | Balance | Problem | Verdict |
|---|---|---|---|
| `tip_ratio >= 0.20` (card) | 43.81 % positive | none serious | defensible, but decided **after** the trip |
| `tip > 0` | ~93 % positive | extreme imbalance | no |
| `payment_type == cash` | 8.94 % | weak story; acts as a geography proxy | no |
| `duration > 30 min` | 0.61 % → 97.25 % by distance bucket | leaks distance | no |
| `payment_type == dispute` | 2.32 % | rare, likely unlearnable | negative-result experiment |
| `shared_match_flag` (fhvhv) | not measured | imbalance unknown | phase 2 |

Destination zone from pickup zone: top-1 **6.44 %**, top-3 15.95 %, top-5 23.49 %
(global top-1 is 3.51 %). Too weak to carry a PoC.

### 7.3 Demand per zone-hour (chosen direction)

Yellow June 2025, 257 zones × 24 h × 31 days = 195,672 grid cells; 36.43 % are zero.
Distribution: median 2, p75 8, p90 64, max 904 (zero-inflated, heavy tail).

Baselines (MAE, trips per zone-hour):

| Baseline | MAE | RMSE |
|---|---|---|
| global mean | 31.83 | 60.36 |
| zone-hour mean | 6.97 | 22.25 |
| **same hour, previous week** | **6.21** | **18.80** |

Operational binary label: `demand >= 25 trips/hour` → **24.70 % positive** in test
(50/h → 17.74 %, 100/h → 11.18 %). Top zones: JFK 63,154 · Midtown Center 58,469 ·
Upper East Side South 52,951 · Upper East Side North 44,750 · Times Sq 43,904.

Caveat: trip records only capture **completed** trips, so this is *realised* demand — it
conflates demand with supply.

## 8. Zone flow graph (yellow, June 2025)

Built from `PULocationID → DOLocationID`, weight = trip count. 4,289,944 trips used after
restricting zones to 1–263.

| Metric | Value |
|---|---|
| Nodes with at least one edge | **260** of 263 |
| Directed edges observed | **40,315** of 67,600 possible → density **59.64 %** |
| Weakly connected components | **1** |
| Strongly connected components | 6 |
| Reciprocity | **0.84** |
| Average in/out degree | 155.1 of 259 possible |
| Self-loops | 248 edges, **4.41 %** of trips (189,162) |
| Edge weight p50 / p90 / p99 | 6 / 115 / 2,347 |
| Edges with weight 1 | 19.4 % |
| Edges with ≤10 trips | 62.7 % of edges, **2.0 %** of trips |
| Top 100 edges | **15.6 %** of trips |

Top edges: Upper East Side South → North (24,695), reverse (21,030), UES South self-loop
(17,988), Midtown Center → UES South (12,282), JFK self-loop (10,287).

Top departures: UES South 179,620 · JFK 178,553 · Midtown Center 178,099.
Top arrivals: UES South 163,583 · UES North 162,242 · Midtown Center 151,254.
Out-degree leaders: JFK 257 destinations · LaGuardia 253 · Clinton East 243.

Communities (greedy modularity, undirected weighted): **5**, and they are regional rather than
borough-aligned.

| Community | Zones | Composition |
|---|---|---|
| #0 | 111 | Brooklyn 51 · Manhattan 28 · Staten Island 18 |
| #1 | 86 | Bronx 42 · Manhattan 32 · Queens 11 |
| #2 | 56 | Queens 45 |
| #3 | 5 | Midtown / Penn Station / Murray Hill |
| #4 | 2 | Governor's Island, Lower East Side |

Note: weighted PageRank ranks a low-volume Staten Island zone first because it normalises by
out-weight. For intuitive importance, use weighted in-degree.

### 8.1 What the graph is not

- **Not a road network.** Edges are observed trips, not routes.
- **Not vehicle movement.** Without vehicle IDs there is no "next trip" (deadheading) graph;
  only passenger flows are visible.

### 8.2 Graph as a feature source, not an estimator

The graph describes aggregate behaviour. Given a single trip it can only return a **lookup**
(e.g. the historical median duration for that zone pair, which already achieves 4.69 min MAE),
not a per-trip prediction. To score an individual trip, the graph must feed a supervised model:

- edge weight over a trailing window,
- pair median duration,
- origin out-volume and destination in-volume,
- centrality and community id,
- neighbour demand (spatial lag).

Two consequences:

1. **Leakage**: the graph features must be built from a trailing window before the scored trip,
   never from the same period as the target.
2. **Unit of prediction**: ETA is per trip (you can submit a trip); demand is per zone-hour
   (you submit a zone and a timestamp, not a trip).

A GNN could map graph + trip to a prediction in one object, but on 260 nodes with tabular
features a gradient-boosted model over precomputed graph features is simpler and stronger.

### 8.3 Size and tooling

260 nodes is a small graph: a 260×260 sparse matrix fits in memory and NetworkX handles it in
seconds. The Spark work is computing the edge weights from ~4 M trips per month, not the graph
algorithm. GraphFrames, Neo4j or a graph-library Environment item are unnecessary.

## 9. ETA baseline (yellow, June 2025)

| Baseline | MAE |
|---|---|
| global median | 9.05 min |
| per pickup-zone median | 7.80 min |
| per origin→destination median | **4.69 min** (coverage 99.62 %) |

The 4.69 min pair baseline assumes the destination is known at request time (app-style). For a
street hail the destination is unknown, so the bar is 7.80 min.

## 10. Decisions and open items

Decided:

- **Target**: `completed_trips` (not "demand" — the dataset only records fulfilled trips).
- **History window**: **2019-02 → 2026-07** for the four-channel model; the dataset's 2011–2019 total-only history is not ingested (D39).
- **Canonical source**: the official TLC URLs, pinned through a manifest with etag.
- **Hierarchy shape (phase 1)**: total → channel (4), temporal hour → day → week, horizon of
  168 hours. No borough in phase 1.
- **No rescaling of the target**: counts stay in trips; use a Poisson/Tweedie loss instead of
  dividing by 1,000.

Resolved since (see `architecture-decisions.md`):

- [x] Modeling window: start the whole hierarchy at **2019-02** (D28).
- [x] Backfill staging: critical path **2019-02 → 2026-07**; the 2011–2019 backfill is descoped (D39).
- [x] Critical-path volume measured: **360/360 files present**, ~44.5 GiB raw (47.7 GB), recorded
      in `conf/manifest.csv`.

Still open:

- [ ] Whether the zone flow graph ships as a gold artifact (`zone_edges`) or stays as an
      exploration notebook (D16).
- [ ] Confirm the trial capacity's OneLake (storage) limit against the ~2× planning footprint
      (D15/D27).

## Appendix A — Code dictionaries and translation placement

Retrieved from the official TLC source on 2026-12-04: the
[trip record page](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), the yellow, green,
FHV and HVFHS data dictionaries (dated 2025-03-18), the 2019 Trip Record User Guide, and the
[Taxi Zone Lookup Table](https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv).

The committed reference copies live in `conf/reference/`:

- `tlc_codes.csv` — `(domain, service, code, label, source, as_of)` for the discrete code
  enumerations below.
- `taxi_zone_lookup.csv` — the official `LocationID` → `Borough` / `Zone` / `service_zone` table
  (265 rows).

**Placement rule.** Silver preserves the source codes as typed values and does **not** store the
human-readable labels. The translations live in the committed reference data and, when a consumer
needs them, in gold dimensions (`gold_code_lookup`, `gold_taxi_zone`) or a presentation join. The
counting target does not need labels: this keeps silver lossless and avoids wide string columns in
a trip-grain layer.

The gold dimensions are the star-schema dimensions; the gold demand, features, predictions and
monitoring tables are the facts and aggregates. Silver remains the normalized trip-grain layer, not
the star schema.

### A.1 `VendorID`

| Code | Yellow | Green |
|---|---|---|
| 1 | Creative Mobile Technologies, LLC | Creative Mobile Technologies, LLC |
| 2 | Curb Mobility, LLC | Curb Mobility, LLC |
| 6 | Myle Technologies Inc | Myle Technologies Inc |
| 7 | Helix | — |

### A.2 `RatecodeID` (yellow and green)

`1` Standard rate · `2` JFK · `3` Newark · `4` Nassau or Westchester · `5` Negotiated fare ·
`6` Group ride · `99` Null/unknown.

### A.3 `payment_type` (yellow and green)

`0` Flex Fare trip · `1` Credit card · `2` Cash · `3` No charge · `4` Dispute · `5` Unknown ·
`6` Voided trip. Note that `0` is **Flex Fare**, not “unknown”.

### A.4 `trip_type` (green only)

`1` Street-hail · `2` Dispatch.

### A.5 HVFHS license (`hvfhs_license_num`)

`HV0002` Juno · `HV0003` Uber · `HV0004` Via · `HV0005` Lyft. This is the list published as of
September 2019: keep the raw code and treat the lookup as a versioned snapshot, not a permanent
enum.

### A.6 Flags

| Field | Service | Meaning |
|---|---|---|
| `store_and_fwd_flag` | yellow, green | `Y` store and forward; `N` not |
| `SR_Flag` | fhv | `1` part of a shared ride chain; null non-shared. Lyft (`HV0005`) also flags requested-but-not-matched shared rides, so its shared count is an overcount |
| `shared_request_flag` | fhvhv | `Y`/`N`: passenger agreed to a shared ride, matched or not |
| `shared_match_flag` | fhvhv | `Y`/`N`: passenger actually shared with another separately booked passenger |
| `access_a_ride_flag` | fhvhv | `Y`/`N`: trip administered on behalf of the MTA |
| `wav_request_flag` | fhvhv | `Y`/`N`: passenger requested a wheelchair-accessible vehicle |
| `wav_match_flag` | fhvhv | `Y`/`N`: trip occurred in a wheelchair-accessible vehicle |

### A.7 Taxi zones

`LocationID` 1–263 are real zones; `264` is the **Unknown** sentinel (`Borough=Unknown`,
`Zone=N/A`) and `265` is **N/A / Outside of NYC** (`Zone=Outside of NYC`). The lookup also carries
`Borough` and `service_zone` (`EWR`, `Boro Zone`, `Yellow Zone`, `N/A`). For zone features and
quality metrics, treat 264 and 265 as unknown, not as real zones; the counting rule does not use
zones (D3/D24).

### A.8 Caveats that matter for silver

- The data dictionaries are dated **2025-03-18**; the measured parquet is authoritative for column
  names and casing. In particular, the yellow dictionary says `airport_fee` while the measured
  2025-06 parquet has `Airport_fee`; silver handles both.
- `request_source` appears in the measured 2026-07 yellow parquet but is not documented in the
  official dictionary. It stays out of the canonical silver schema until TLC documents it.
- `cbd_congestion_fee` was introduced on 2025-01-05. Negative values were observed (−0.75) and are
  refunds/adjustments, not invalid rows.
- The code mappings do **not** change `valid_for_count`: the counting rule remains
  `duration > 0` and `duration <= 2 h`, with no zone condition.
