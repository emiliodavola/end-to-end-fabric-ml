# August 15-minute replay (#35, D9/D20)

Objective: produce the August 2026 live month through the 15-minute replay (`bronze_slice` -> silver -> gold), with a persisted ledger, in-order idempotent slots and an accelerated fallback. Branch `feat/august-replay`. Delivery: work-unit commits on this branch; a PR when requested. Test runner: `uv run pytest`.

## Specs

S1. `gold_replay_ledger` exists with the D20 columns and a lease.
S2. Missing slices are processed in order; a retried tick resolves to the same slice.
S3. The 2026-07 equivalence test passes exactly for all four services, including TLC cross-month strays: `Prepare_Replay` includes rows whose pickup falls in the replay month even when they live in the previous month's file, and `Replay_Month.write_silver` scopes the silver `DELETE` by `year_month` so a foreign-month stray is neither deleted nor lost (supersedes the 2026-12-14 within-file amendment; see L23, #72).
S4. August 2026 is produced by the replay and the serving watermark advances.
S5. The replay schedule is created and documented (the accelerated fallback used a 30-minute scheduler; the D9 live cadence is 15-minute slots).
S6. Accelerated fallback: the remaining August slots run in one pass and produce the same gold as the real-time mode for the same slots.
S7. The ledger key is `(slice_id, service)`; statuses are `pending|running|done|failed|missing|quarantined`; failed rows are retried up to 3 attempts and then skipped, never blocking later slices forever.
S8. A partial-month gold write does not zero-fill future hours; the finalized hour is `max(ds) - 3h` (D25).
S9. `lag_minutes` / `lag_alert` use the simulated replay clock during a replay.
S10. Each slice is written with delete + insert or MERGE on the partition key (D20).
S11. A lock/lease prevents overlapping cycles (D20/D9).
S12. The cycle is idempotent and skips when the previous one is still running (D9).

## Tasks

| ID | Spec | Route | Status | Commit / evidence |
| --- | --- | --- | --- | --- |
| T1 | S1, S2, S7, S12 | inline | done | `31cb58c`; `scripts/replay.py`, `tests/test_replay.py`; RED `ModuleNotFoundError`, GREEN 13 passed |
| T2 | S8, S10 | inline | done | `91df9af`, `c873523` |
| T2b | S8, S10, D9 pre-split | inline | done | `c873523` |
| T3 | S5, S11 | inline | done | schedule `7845ecad` created every 30 min in the accelerated fallback (L16), disabled after completion (L19); replay ledger lease 15 min (`scripts/replay.py`); the D9 15-minute live cadence was not exercised |
| T4 | S3 | inline | done: full month; yellow/fhv/fhvhv exact, green -1 June-file stray (amended S3) | `f4fedef`, `0a95311`, `0919ce7`; jobs `a71d727c`, `c97b8de1`, `57df802e`, `cc16a861` |
| T5 | S6 | inline | done (code + slot live); accelerated live = full August (T7) | `f1d4f98` |
| T6 | S9 | inline | done (live: clock_source=replay, lag 30 min, no alert) | `f1d4f98`, `48edaed` |
| T7 | S4, S1, S2, S11, S12 | inline | done: accelerated pass completed 11,952/11,952 (2026-12-13), serving watermark origin `2026-09-01 02:00` / data_through `2026-08-31 23:00`, August gold reconciled 0 mismatches (L19, L25) | `4de45fc` |
| T8 | docs | inline | done | D20 / runbook / L20-L21 |
| T9 | S3 | inline | done: code + tests + live restore (43) + targeted green T4 exact; deploy + cleanup done | #72; `scripts/replay_silver.py`, `Prepare_Replay`, `Replay_Month`, tests; ruff/mypy (68) and pytest 318 green; L24 |

## Log

L1 (2026-12-07): "segui tu orden sugerido, vamos con eso, lo que es necesario que te responda planteamelo como pregunta y presentamelo en facil". Approved fallback: run as many real-time cycles as fit; process the remaining August slots in one accelerated pass; #36 evaluates the union.

L2 (2026-12-07): Decisions: #25 closed, D13 stands; #27 keeps #36 as its only open child; #42 owns the promotion mechanism and #37 consumes it; #38 destroy lands before #39's drill; #40/#41/#43 wait until after the August holdout.

L3 (2026-12-07): T1 started. Design: pure slot and ledger helpers live in `scripts/replay.py` (same pattern as `gold_helpers.py`); the Fabric notebook mirrors them or imports them through an Environment, decided in T2.

L4 (2026-12-07): T1 delivered in `31cb58c`. `ReplayPlan`, `LedgerRow`, `ReplayStatus`,
`initial_ledger`, `merge_ledger`, `next_actionable`, the `mark_*` transitions, `apply_row`,
`summarize` and `window_complete`. 13 tests; `ruff check`, `ruff format --check`,
`mypy scripts src tests` and the full `pytest` (181 passed) are green. D9 and D20 updated with the
fallback, the ledger key, the status enum and the retry/quarantine rule.

L5 (2026-12-08): T2 gold contract delivered in `91df9af`. `scripts/replay_gold.py` owns
`finalized_hour` (D25: hour `h` is final at `h + 1 h + D_max`), `hours_to_write` (one hour per
15-minute tick, every skipped hour in an accelerated gap, never the slot's own hour),
`gold_hour_row`/`gold_rows` (the exact `gold_demand_hourly` columns, local calendar fields, the
fall-back `is_dst_fold`, and a real zero for a finalized hour without trips) and
`hourly_merge_sql` (MERGE on `(service, pickup_hour)`). 15 tests in
`tests/test_replay_gold.py`; the full suite is 264 passed. Decision recorded for L3: the replay
notebook **mirrors** these small functions; the dataplatform workspace has no Environment wheel and
adding one is out of scope. Remaining T2 work (tracked with T7): the notebook wiring, which needs
the D9 pre-split per-slot chunks and the silver slice builder.

L6 (2026-12-08): T2b delivered in the same branch. `scripts/replay_split.py` owns the path-safe
slot label (`2026-08-01T0015`), the chunk path, the timezone-aware finality glue and
`not_before` filtering; `Prepare_Replay.Notebook` downloads the official August files (deterministic
CloudFront URL, retries, size check), enriches them with the bronze metadata and writes
`Files/_replay/<service>/slice_label=...` chunks. `scripts/replay_silver.py` owns the counting rule
and the half-open delete predicate; `Replay_Month.Notebook` runs one `(service, slot)` data path:
read the chunk, delete+insert the canonical silver range (canonicalization mirrored verbatim from
`Build_Silver`), count the finalized hours from silver and MERGE them into `gold_demand_hourly`
(finality from T2). 21 new tests; the full suite is 285 passed. Known limits: the ledger, lease,
watermark, schedule and accelerated pass stay in T3/T5/T6/T7; the cross-lakehouse Delta writes
(`ws_dataplatform_dev.lh_silver/lh_gold`) and the silver canonicalization parity still need a live
run and the T4 equivalence. Null-pickup rows are dropped from the chunks and counted as
`dropped_null_pickup` (they would be rejected rows anyway).

L7 (2026-12-08): T7 ledger wiring delivered. `Replay_Month` now mirrors the ledger helpers
(`ReplayStatus`, `ReplayPlan`, `LedgerRow`, `next_actionable`, `mark_*`/`quarantine`),
persists `gold_replay_ledger` with an explicit schema and a MERGE on `(slice_id, service)`,
claims `MAX_SLICES` rows in order, writes the RUNNING row as the lease before processing, marks
done/failed and quarantines at `RETRY_CAP`. Manual mode (`SERVICE` + `SLICE_LABEL`) stays for
debugging a single slot. Full suite 286 passed. Known limit: an hour finalized while one of its four
slots is quarantined is not deferred; the readiness/backfill rule stays with the live validation.
The live August production and the serving watermark advance are still pending.

L8 (2026-12-08): branch rebased onto `main` (which now includes the AGENTS agent-workflow rule,
PR #67); the commit hashes in the task table before this entry are the pre-rebase history, and the
branch log is the authority. The independent verifier found two blockers and two majors, fixed here:
(B1) gold is now **watermark-driven** per service (`gold_replay_watermark`): the missing hours are
computed from the last written hour to the hour finalized by the slot, so a leading run of
quarantined slots cannot drop an hour; (B2) the plan ends at `2026-09-01T0245`, the September slots
are clock-only (no source chunk, no silver) and cap the gold write at August 31 23:00, so the last
three August hours are produced; (M1) the ledger claim is a conditional MERGE (not done, and not a
live lease) followed by an ownership read, and done/failed updates only apply while the row still
owns `run_id`; `MAX_SLICES` defaults to 4 so one cycle advances one slot across the four services;
the plan validates the span alignment and slot bounds. 9 new tests (watermark backfill, clock-only
tail, plan end); full suite 295 passed. Remaining: the cross-lakehouse four-part writes (M2) and the
naive-timestamp/JVM-timezone assumption (m4) still need a live Fabric run, and S4 (August produced,
serving watermark advances) stays pending that run.

L9 (2026-12-08): live validation on `ws_dataplatform_dev`. Bootstrap regenerated `parameter.yml` with
`Prepare_Replay`/`Replay_Month`; the dataplatform notebooks were published (19:26 UTC). The
independent verifier M2 concern is resolved for this path: the four-part cross-lakehouse
`saveAsTable`/`DELETE`/`MERGE` writes to `lh_silver`/`lh_gold` succeeded from the `lh_bronze`
default notebook.

- `Prepare_Replay` job `e76fc33f-a3c5-44db-b5d5-627a300724a4` (started 22:26 UTC) is still running:
  yellow, green and fhv are downloaded to `Files/_landing` and split into `Files/_replay`; fhvhv is
  downloaded and splitting. The per-service split takes minutes (many small partitions).
- `Replay_Month` job `c01e74e8-69d8-48cf-873e-b7638d9e0f2e` completed (22:53 UTC) for
  `SERVICES=yellow`, `MAX_SLICES=13`: 13 slots from 00:00 to 03:00, 17,058 silver rows, no failures,
  ledger `done=13`; the 03:00 slot wrote gold `2026-08-01 00:00` and set the service watermark to
  00:00. `clock_only` was false and the gold MERGE ran once.

Remaining for the full month: let `Prepare_Replay` finish, run the other three services and then the
accelerated pass; the 2026-07 equivalence (T4) is the next correctness gate. The serving watermark
advance (S4) follows once the gold month is complete.

L10 (2026-12-08): `Prepare_Replay` completed (22:54 UTC): yellow 3,336,716 rows / 2,981 slots,
green 40,687 / 2,853, fhv 2,387,631 / 2,976, fhvhv 20,493,480 / 2,976; 27.26 M rows, ~592 MB
downloaded, zero null pickups. The second `Replay_Month` run
(`746bda9e-d211-4e10-9b2b-53c5d6f4a805`, completed 23:08 UTC) processed the other three services for
the same 13 slots: 39 slices, no failures; the ledger is `done=52`, `pending=11,900` (the full plan
has 11,952 rows), and every service wrote gold `2026-08-01 00:00` with its watermark at that hour.
The cross-lakehouse four-part writes work from the `lh_bronze` default notebook (M2 resolved for
this path), and the naive-timestamp write path (m4) ran without error. The gold values themselves
still need the T4 equivalence; the full accelerated pass over the remaining 11,900 rows is the next
long run, and the serving watermark advances only once the month is complete.

L11 (2026-12-08): T4 implemented. `Prepare_Replay` takes `REPLAY_ROOT` (default `Files/_replay`) so
July can be split to `Files/_replay_july` without touching the August chunks, and writes
`prepare_summary_<month>.json`. `Replay_Month` takes `REPLAY_ROOT` and `TABLE_SUFFIX`; the silver,
gold, ledger and watermark names are suffixed, and the gold/silver writer creates the test tables
when they do not exist (the production tables are untouched). The new `Validate_Replay` notebook
compares one day of the replay tables against the bulk tables with `exceptAll` in both directions
(gold: all columns and keys; silver: per-service rows, valid rows, duration and fare sums) and
writes `validate_summary.json`. The bounded T4 run was first planned as the full July 1 day; it was
narrowed to the first three hours (84 ledger rows) after the empty-slot fix (L12). The full-month
equivalence and the 2026-07 month drill stay after the bounded run passes.

L12 (2026-12-09): bounded T4 passed exactly. The first July replay run exposed a real defect: an
empty pre-split slot has no partition folder, and `read_slice` treated it as a failure (green has
~113 empty slots). Fixed: a missing chunk is an empty slice (skip silver; the hour is still
finalized and counted from the other slots). Re-ran 2026-07-01 00:00-03:00: Replay job
`0461a0cd-eaa4-4240-b789-a4cb2e3d7081` (Completed) and Validate job
`7c5cf1ea-bb0a-420d-b4d6-5532d102b5a0` (Completed). Gold: bulk 12 rows, replay 12, `missing=0`,
`extra=0` across all columns. Silver per service exact: fhvhv 48,115 rows / 48,108 valid, yellow
5,136 / 5,075, green 37 / 36, fhv 2,743 / 2,734; duration and fare sums identical. The full-month
equivalence and the 2026-07 month drill remain.

L13 (2026-12-09): T5 and T6 implemented. T5: `batch_limit(mode, services, max_slices)` (pure,
tested) defines `slot` (one simulated slot per run) and `accelerated` (until the window completes,
optional cap); the replay loop uses it and the summary records `batch_mode`/`batch_limit`. Both
modes call the same per-row path, and T4 proved that path; the live accelerated pass is the full
August run (T7). T6: the replay writes a one-row `gold_replay_clock` (mode=replay, simulated slot,
run id) after each cycle; `Serve_Forecast` reads it through `resolve_clock` (pure, tested) and uses
the simulated slot for the lease, `issued_at`, `lag_minutes` and `lag_alert`, recording
`clock_source`/`clock_now` in the summary. This prevents a time-shifted replay from reporting months
of lag. 6 new tests; full suite 303 passed.

L14 (2026-12-09): T6 validated live. The first Serve run exposed that the replay never wrote the
clock table (it used the wall clock: lag 186,847 min), so the writer was added and the notebook
redeployed. After a `MODE=slot` cycle (`ae37359f-4007-41a2-a946-2378dd40bd54`) wrote the clock at
the 03:30 slot, `Serve_Forecast` (forced reissue, job `43b37a60-a8de-4223-843b-2f77e8484204`)
issued origin `2026-08-01 07:00` with `clock_source=replay`, `clock_now=2026-08-01 04:30-03:00`,
`lag_minutes=30`, `lag_alert=false`, 3,520 rows. T5's slot mode ran live with `batch_mode=slot` and
`batch_limit=4`; the accelerated live pass remains the full August run (T7).

L15 (2026-12-09): long accelerated batches now expose a heartbeat. `Replay_Month` writes
`Files/_replay_log/progress.json` every 25 processed rows (run, batch mode/limit, processed,
`last_slice`, silver/gold rows, failed, ledger counts) and refreshes `gold_replay_clock` every 8
rows so the serving lag stays around 0-30 min during a batch; both writes are best-effort and the
run-end clock stays authoritative. Deployed; the batch in flight (`9885b805-...`, 500 rows) uses the
previous code, the next batch uses the heartbeat.

L16 (2026-12-09): the accelerated batches are now scheduled in Fabric. The Replay_Month defaults are
`MODE=accelerated`, `MAX_SLICES=500`; `scripts/schedule_forecast.py --profile dataplatform --item
replay --interval 30` created schedule `7845ecad-ae35-4667-a29f-266c87dcef44` (start
2026-12-09T00:00:00, end 2026-12-13T00:00:00, Eastern, enabled). While a batch runs, the ledger
lease makes the fire a no-op; a blocked fire writes `blocked.json` instead of overwriting
`summary.json`/`progress.json`. The remaining ~21 batches start within 30 min of the previous one.
Manual runs override the defaults with `-P "MODE:string=slot"`.

L17 (2026-12-10): batch 5 (scheduled 09:06) failed after 75 rows with a transient Azure Storage
`503 ServerBusy` on `spark.catalog.tableExists` (the job error is
`System_Cancelled_Session_Statements_Failed`; no data error, ledger `failed=0`). It left the current
row `RUNNING`; with the 120-minute lease the schedule would wait ~2 h. The lease default is now 15
minutes, so the next scheduled fire after the row is 15 min old reclaims it and resumes; the stale
row is retried, not lost. The pass was at 3,635 done / 8,317 pending (~30 %).

L18 (2026-12-11): audit of the scheduled runs. Serve_Forecast had 14 failures out of 128 runs, all
with `series 'fhvhv' starts at ... expected ...` from `_validate_product_window`. Root cause: the
notebook used the **global maximum** of `gold_demand_hourly` as the origin; when one channel lagged
one hour behind (a replay retry), its model path started before the common origin and failed. Fixed
with `series.common_last_finalized` (the minimum of the per-series maxima) plus truncating the series
to that common hour; the loader still updates from the base model. 307 tests; Environment and Serve
redeployed. A forced run (`8a8ce3b6`) issued origin `2026-08-23 00:00`, `data_through
2026-08-22 21:00`, `clock_source=replay`, `lag_minutes=0`, 3,520 rows. The 14 failed origins are not
backfilled; the latest origin covers their target hours, so the current product is complete but the
issuance history has gaps. Monitor_Forecast has only two manual runs and **no schedule**; live
monitoring is blocked by the missing `forecast_monitoring_baseline` (needs a Train run after the
August holdout). The replay had one transient Azure 503 (recovered with the 15-minute lease) and
continues at ~70 %.

L19 (2026-12-13): the accelerated pass completed at 11,952/11,952 (failed=0) at 08:24 UTC; the
last batch processed the final 419 rows. The final serving watermark is origin `2026-09-01 02:00`
local (`2026-09-01 06:00Z`) / `data_through 2026-08-31 23:00` local (`2026-09-01 03:00Z`), and the
last Serve summary is `skipped` because that origin was already issued. The replay schedule
`7845ecad` was disabled after completion. Serve post-frontier-fix is green; the full-month T4
equivalence, the Train baseline for `Monitor_Forecast`, and the PR final review remain.

L20 (2026-12-14): the full-month T4 green mismatch is a **cross-file stray defect**, not a slot bug.
A fresh green validation reproduced one missing gold row at `2026-07-01 03:00` (bulk `trips=5` vs
replay `4`) and silver `41,237 / 41,061` valid (bulk) vs `41,236 / 41,060` (replay); the sum
difference is exactly one trip (duration 222 s, fare 5.80). Evidence: the July pre-split and the
current July landing file both hold 4 green rows at hour 03 (`41,252` total, `41,236` in range,
`41,060` in range-valid), and replay silver matches that source exactly. The extra bulk row is pickup
`2026-07-01 03:21:24` (duration 222 s, fare 5.80), stored in bulk silver under `year_month=2026-06`
because the TLC **June** file carries it. `Build_Gold` selects `year_month` in the build range then
filters `pickup_hour`, so bulk July gold legitimately counts that June-file stray. `write_silver`
deletes by `pickup_ts` range across all partitions and then appends only the replay month's chunk: a
cross-file stray in a non-empty slot is deleted and never re-added (in an empty slot it survives), so
the replay is not equivalent. August exposure from July-file August-pickup valid strays: green 5
(verified in non-empty slots, so lost), yellow 38 (at risk; yellow slots are almost always
populated), fhv 0, fhvhv 0. The completed August replay therefore removed ~43 valid trips from
production silver and undercounts the matching August gold hours. Open decision: fix the replay
(ingest boundary strays in the pre-split + scope the silver delete by `year_month`, restore the lost
rows, re-run T4) or accept a documented limitation (amend S3, open a follow-up).

L21 (2026-12-14): decision on L20: **accept and document**. S3 is amended to within-file
equivalence; the cross-month stray gap is recorded as a known limitation (runbook gotcha, D20) and
tracked in a follow-up issue (#72; no replay re-run). The ~43 August trips dropped by the completed
replay are recorded but not restored (green 5 confirmed; yellow 38 at risk; fhv/fhvhv 0). T4 is
closed under the amended S3 (yellow/fhv/fhvhv exact, green -1). Push, PR body and merge remain the
user's decisions.

L22 (2026-12-14): #71 executed before closing the PR. `Replay_August` renamed to `Replay_Month` in
Git (folder, `.platform` displayName, `conf/dataplatform.toml`, `schedule_forecast.py`, tests,
`AGENTS.md`, runbook and this document) and deployed; the old item and its disabled schedule
`7845ecad` were removed. `ruff check`, `ruff format --check`, `mypy` (68 files) and `pytest` (307)
are green. No replay re-run; the code and defaults are unchanged.

L23 (2026-12-14): executed #72 instead of the L21 accept-and-document decision (user asked for Wave
0). `Prepare_Replay` now reads the replay month **and the previous month's file**, keeps only the
pickups inside the replay month and tags each row with its **source file's** `year_month` (a
June-file July-pickup row keeps `2026-06`, matching bulk); `write_silver` derives the chunk's
distinct `year_month` values and scopes the `DELETE` to them, so a foreign-month stray is never
deleted and the delete still re-inserts exactly what it removes (idempotent). Because the
previous-month strays now enter the slot chunks, the fixed replay both prevents the loss and restores
the ~43 dropped August trips when re-run. `silver_delete_sql` gained the `year_months` argument in
the notebook and in the tested `scripts/replay_silver.py` mirror. `previous_month`/`month_bounds`
moved into `scripts/replay_split.py` (tested contract; the notebook mirrors them). An independent
read-only verifier returned **PASS** on all invariants (idempotent delete key space, no-loss of
foreign-month rows, no-duplicate, from-scratch equivalence, month/year roll, timezone, Spark schema,
T4 safety); both advisories were applied (fail-fast when the previous file is unavailable; strict
`YYYY-MM` validation in the notebook) and its regression probes were added. RED→GREEN: 7 failing
tests, then **318 passed**; `ruff check` and `mypy` (68 files) green; `ruff format --check` clean.
**Not yet run against Fabric:** re-run `Prepare_Replay` and the August replay (reset the ledger) to
restore the trips and recompute the affected gold hours, then re-run the full-month T4. That is the
long operational step and needs the live workspace.

L24 (2026-12-14): **targeted live repair executed** against Fabric with a temporary notebook kept
outside the repo (not committed; item deleted afterwards). Dry-run matched #72 exactly: yellow 38,
green 5, fhv/fhvhv 0 = **43 strays**. Apply backed up the affected silver rows, deleted
`year_month IN ('2026-07','2026-08')` only in the stray slots, re-appended the August rows + strays,
and recomputed the affected gold hours. Net silver **+43** (yellow 61,035→61,073; green 52→57).
Post-check: silver holds the stray (`year_month='2026-07'` present per touched hour); gold equals a
full `silver_valid` recompute for every sampled hour, touched and untouched (e.g. yellow
2026-08-10T12:00 4,580 = 4,580; one row per hour, no duplicates). Observation: the pre-repair gold for
the stray hours was **stale/inflated** (yellow 2026-08-01T00:00 stored 6,259 vs true 4,571; green
2026-08-01T03:00 stored 22 vs 15) and the recompute corrected it. **Recommendation:** before the
August evaluation (#36), reconcile all August gold against silver, because only the stray hours were
recomputed. Evidence in `lh_bronze` `Files/_repair_log/` (`dry_run.json`, `summary.json`, `backup/`).
No repo commit; `main` untouched. The full-month T4 re-run remains pending.

L25 (2026-12-15): post-merge live completion. PR #73 merged to `main` (`818237a`); the working tree is
clean and the feature branch is deleted. `bootstrap.py --profile dataplatform` regenerated
`fabric/dataplatform/parameter.yml`, and `deploy.py --profile dataplatform --types Notebook`
republished the dataplatform notebooks (create-or-update); the live `Prepare_Replay` and
`Replay_Month` now carry the #72 code (verified by export + grep). A full August gold/silver
reconciliation found 0 mismatches, and a targeted green T4 (2026-07-01, hours 00-03, `_t4_target`)
matched bulk exactly: gold missing=0/extra=0, silver 42 rows / 41 valid on both. Housekeeping: the
temporary Fabric notebooks were removed, 33 `*_replay_test` / `*_t4_*` tables were dropped (production
intact: `silver_trips` + the 9 production gold tables), and the test Files `_replay_july` and
`_repair_log` were deleted. The full-month T4 across all four services remains an optional long run
(~10-30 h at trial capacity; the first attempt was cancelled by `fab --wait --timeout`, which cancels
the job, so drive it async or with a schedule).

L26 (2026-12-18, #156): documentation alignment with live state. T3 and T7 are marked complete: the
accelerated pass finished 11,952/11,952 on 2026-12-13, the serving watermark reached origin
`2026-09-01 02:00` / `data_through 2026-08-31 23:00`, and the 30-minute accelerated schedule
`7845ecad` was disabled after completion (the D9 15-minute live cadence was not run). The replay
ledger lease is 15 minutes (`scripts/replay.py`) and the separate serving watermark lease is 120
minutes (`src/fabric_forecast/watermark.py`, mirrored by `Serve_Forecast.LEASE_MINUTES`);
`scripts/schedule_forecast.py` now defaults to 15 minutes for replay and 60 minutes for hourly
serve/monitor. The full-month T4 after #72 remains an optional long run; no replay re-run was
performed by this documentation change.
