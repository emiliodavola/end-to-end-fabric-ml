# Forecast monitoring and guarded promotion — ODD feature

Objective: deliver issue #37 (D10/D22/D32): `gold_monitoring`, `R_k` on 24-hour windows,
`delta/N` calibration, fault-injection checks, `champion_prev` and guarded auto-promotion.
Branch: `feat/37-monitoring`. Delivery: one PR for the issue (`ask-on-risk`). Test runner:
`uv run pytest`; local Python 3.12, Fabric Runtime **2.0 (Spark 4.1, Python 3.13)**.

## Specs

- **S1 (#37)** — `gold_monitoring` exists with per-window metrics: `R_k = ||e_model|| / ||e_lag7||`
  on non-overlapping 24-hour windows, one row per `(series, level, window_start)`.
- **S2 (#37)** — `R_k` is computed per series, never summed across channels (D21); the alert is
  evaluated per series on the hourly level, and `total` is informational because it is coherent
  with the channels. Day/week levels are not alerted (one aggregate point per window).
- **S3 (#37)** — `r0` is the median `R_k` on the out-of-sample `val` windows (a model fitted on
  `train`, predicting `val`); it is persisted in `forecast_monitoring_baseline` and compared to
  live windows. The configuration is `delta = 20 %`, `N = 3` consecutive windows.
- **S4 (#37)** — A pipeline outage cannot raise a model alert: incomplete windows are marked
  `complete = false`, excluded from the consecutive count and reported as a completeness signal.
- **S5 (#37)** — The fault-injection plan (D32) is executable as tests: transient dip (one
  window) does not trigger, sustained shift (three windows) triggers, a calendar one-off does not
  retrain, a data-quality fault raises a data-quality alert instead of a retrain, and an outage
  produces no false alarm.
- **S6 (#37)** — Guarded promotion (D22) keeps the serving champion unless the challenger wins on
  the unseen holdout by the pre-registered margin, the Diebold-Mariano gain is significant, at
  most one promotion happens every 7 days, and the previous champion is kept as `champion_prev`.
  Smoke runs and runs without a holdout never promote; the summary keeps `champion` pointing at
  the model that serves and records the `candidate` and `promotion` context.
- **S7 (#37)** — The retraining trigger is persisted with its decision context (`retrain_requested`
  plus the triggering series/windows); dispatching the challenger run is CLI/schedule-owned and
  remains the open integration step (the August replay completed and the challenger pipeline is not
  wired to auto-dispatch yet).
- **S8 (#37)** — Docs (`runbook`, `architecture-decisions`, `AGENTS.md`) describe the monitor, the
  table, the trigger and the promotion guards; `ruff`, `mypy` and `pytest` stay green.

## Tasks

| ID | Spec | Route | Status | Commit |
|----|------|-------|--------|--------|
| T1 | S1-S5 | inline | done | be36fe9 |
| T2 | S3, S6 | inline | done | f98bd9c |
| T3 | S1, S4, S7 | inline | done | f98bd9c |
| T4 | S8 | inline | done | 71ef872 |

Delivery: PR #65 (`feat/37-monitoring`), refs #37 without closing it. Live deployment, the August
holdout (2026-12-15; candidate v4 retained, 2026-12-16 rerun retained v5), the August baseline and
the hourly `Monitor_Forecast` schedule (`ae2f96e6`) are complete; the challenger dispatch remains
open. See L6.

## Log

L1 (2026-12-08): user said, verbatim: "continuá lo que estabas haciendo, revisá el trabajo hecho,
creo que estás implementando el issue #37".

L2 (2026-12-08): review of the untracked work. The pure functions existed but the alert used
`history[0]` as `r0` (the first monitored window instead of the `val` calibration), incomplete
windows produced a partial `R_k` (outage false positive), one test compared a `Series` against
`pytest.approx` and failed, and `ruff` reported three errors. Fixed by an explicit `r0`, a
completeness flag and a rewritten test file.

L3 (2026-12-08): the live holdout (August) is still pending the replay (#35) and the challenger
pipeline belongs to #36, so the promotion and retraining paths are implemented and unit-tested but
their live validation stays pending. The summary keeps the serving `champion` untouched when a
candidate is staged.

L4 (2026-12-08): deployed the Environment (published) and the notebooks to `ws_analytics_dev`; the
first `Monitor_Forecast` run (`f86f3f53-d029-4d99-aaaa-6187d5a81cd9`, Completed 2026-12-08
19:14 UTC) reported `no-windows`: the predictions start at 2026-08-01 07:00 and the finalized gold
ends at 2026-08-01 03:00, so only the replay (#35) can make a window overlap. An empty run now
creates `gold_monitoring` with its schema and records both ranges; the redeployed run
(`ed3f3fdb-e4cd-4f37-a1ff-c818e3e2e02e`, Completed 19:19 UTC) reported
`monitoring_table: true`, `predictions_max: 2026-08-29 06:00`, `actuals_max: 2026-08-01 03:00`.
The serving summary is version 3 (`B_postcovid`/`enet`, written 2026-12-08 15:09) and has no
monitoring baseline yet because it predates #37; the next training run writes it.

L5 (2026-12-08): found and fixed a consistency defect introduced by the promotion guard:
`forecast_calibration` was written unconditionally inside the final run, so a **staged** candidate
would have replaced the conformal calibration used by the serving model. The table is now written
only when the candidate is promoted (or on bootstrap) and the summary records `calibration_written`.

L6 (2026-12-18, #156): documentation alignment with live state. The August replay completed
(2026-12-13), `Train_Forecast` backfilled `forecast_monitoring_baseline`, and `Monitor_Forecast` is
live on the hourly schedule `ae2f96e6`; `gold_monitoring` has 32 windows for serving version 3,
status ok, one `fhvhv` alert on 2026-08-31 with `retrain_requested`. The August holdout validation
completed on 2026-12-15 (candidate v4 retained; Production stays `demand` v3) and the 2026-12-16
rerun retained v5. The retraining trigger is persisted; dispatching the challenger pipeline remains
the open integration step.
