# Bug sweep Dec 2026 — fix every open `bug` issue with one subagent per issue

Objective: fix all 50 open GitHub `bug` issues (#199–#267) with one bounded subagent per issue, at most five subagents concurrently, grouped into file-disjoint waves. Branch `fix/bug-sweep-wave-1` (stacked wave branch from `main`); delivery strategy `ask-on-risk` (human owns push/PR); test runner `uv run pytest`.

## Specs

- S1 (#253): "One shared atomic JSON writer (same-directory temp file plus `os.replace`, UTF-8/`ensure_ascii=False`) and a shape-validating loader are used for every summary/progress/ledger/validation artifact. A truncated/corrupt file raises a clear, classified error instead of a generic JSON failure." Acceptance: "Every runtime JSON artifact (summary, progress, ledger, validation, maintenance) is written atomically via the shared helper." / "A simulated mid-write failure never leaves a partially written file at the target path." / "Loaders validate required shape and raise a classified error for corrupt files; `status` reports a clear error instead of aborting unexpectedly." / "Tests cover atomic write failure and malformed JSON handling; Fabric Files path semantics are verified or documented." / "`uv run pytest` and `uv run ruff check .` pass." Scope: "Introduce shared atomic write/validated load helpers in `fabric_forecast` and route every runtime JSON write/read through them. Verify/rename semantics on Fabric Files paths; document any fallback if `os.replace` is unsupported."
- S2 (#245): "The dashboard distinguishes `unavailable` (missing table/empty/failed query) from `stale` (old timestamp), shows the sanitized error reference and guidance for unavailable, and does not claim staleness when no watermark exists." Acceptance: "Missing/empty/failed watermark renders an explicit `unavailable` state with a sanitized reference and guidance, not \"stale\"." / "A present old watermark still renders `stale`; a fresh one renders fresh." / "Tests cover unavailable, stale, and fresh watermark states." / "`uv run pytest` and `uv run ruff check .` pass." Scope: "Represent watermark availability separately from staleness and surface the error reference/guidance. Keep fresh/stale behavior for existing watermarks."
- S3 (#210): "Month filtering uses the New York local timestamp (`ds.tz_convert(NEW_YORK_TIMEZONE).dt.strftime(\"%Y-%m\")`), or the UTC-month semantics are explicitly documented and consistent with the decision records." Acceptance: "Split windows use the New York local month for month-boundary membership, matching the decision records." / "A test at a UTC/local month boundary asserts the row belongs to the local month." / "Training/validation/holdout sizes change only as implied by the corrected boundary." / "`uv run pytest` and `uv run ruff check .` pass." Scope: "Fix split filtering to the intended local-month semantics (preferred) or document the UTC choice and align the ADR. Add boundary tests."
- S4 (#255): "`parameter.yml` records the target workspace name/ID (and generation timestamp) as metadata; deploy rejects the file when its recorded workspace does not match the configured/live workspace, prompting a bootstrap rerun." Acceptance: "`bootstrap.py` writes workspace name/ID (and generation timestamp) into the generated parameter file metadata." / "`deploy.py` rejects a parameter file whose recorded workspace does not match the configured (and live, where checked) workspace, with a clear message to rerun bootstrap." / "Tests cover matching and stale parameter files." / "`docs/fabric-item-deployment.md` documents the metadata/validation." / "`uv run pytest` and `uv run ruff check .` pass." Scope: "Add workspace identity metadata to generated parameter files and validate it in deploy. Keep valid deploy behavior unchanged." Constraint: "do not commit generated parameter files."
- S5 (#225): "The spring-gap logic result is part of the `ok` gate, so a regression fails validation." Acceptance: "`check_dst` `ok` is false when `logic_2026_gap` is false." / "A test simulates a wrong DST-gap result and asserts validation failure; correct behavior passes." / "`uv run pytest` and `uv run ruff check .` pass." Scope: "Include the gap check in the gate and add a regression test."

## Tasks

| ID | Specs | Issue | Route | Status | Evidence |
| --- | --- | --- | --- | --- | --- |
| T1 | S1 | #253 | delegated (gentle-ai-worker) | done | commit `78a203b`; new `src/fabric_forecast/atomic_io.py`, all cited modules routed through it, `status.py` classified errors, runbook note; focused 31 passed, full suite 764 passed, ruff/format/conventions/mypy green |
| T2 | S2 | #245 | delegated (gentle-ai-worker) | done | commit `44648c0`; `watermark_freshness` returns `available`/`state`, unavailable guidance + sanitized reference in Forecast/Accuracy and Monitoring; dashboard/app tests pass (full suite 764 passed after parent synced `--group app`) |
| T3 | S3 | #210 | delegated (gentle-ai-worker) | done | commit `36870a3`; `window_frame`/`scheme_window` use New York local month; EDT/EST boundary tests in `test_forecast_train.py` and `test_forecast_tune.py`; 21 focused passed |
| T4 | S4 | #255 | delegated (gentle-ai-worker) | done | commit `8118321`; bootstrap writes workspace name/id/generated_at header comments, deploy validates configured + live id, docs updated; 71 focused passed, differential probe identical; Risk: item 3 (deploy now rejects metadata-less/stale parameter files, intended) |
| T5 | S5 | #225 | delegated (gentle-ai-worker) | done | commit `c092bfa`; `check_dst` `ok` includes `logic_2026_gap`; wrong-gap failure and correct-pass tests; 26 focused passed |

## Log

L1 (2026-12-21): User request verbatim: "revisá los issues de tipo bug y armate un plan de implementación, es obligatorio que cada issue lo corrija un subagente, no lances más de 5 subagentes a la vez". Follow-ups: "primero sincronizá main local" and "sí arrancá". Local `main` fast-forwarded to `origin/main` (`beb6368`); 50 open `bug` issues reviewed. Constraint: one subagent per issue, maximum five concurrent, so each wave has disjoint edit surfaces (issues sharing a file go in different waves). Wave 1 branched as `fix/bug-sweep-wave-1` from `main`. Feature document named `bug-sweep-2026-12.md` because `odd/tasks/bug-sweep.md` already belongs to the earlier #95–#155 bug sweep (restored untouched).

L2 (2026-12-21): Full wave plan (each issue gets its own `gentle-ai-worker`; max 5 per wave):
- Wave 1: #253, #245, #210, #255, #225
- Wave 2: #207, #219, #248, #227, #213
- Wave 3: #208, #218, #236, #243, #214
- Wave 4: #201, #221, #203, #240, #222
- Wave 5: #199, #217, #204, #215, #224
- Wave 6: #200, #231, #244, #254, #209
- Wave 7: #202, #211, #216, #220, #226
- Wave 8: #205, #228, #233, #235, #238
- Wave 9: #206, #241, #242, #247, #261
- Wave 10: #212, #262, #264, #267
- Wave 11: #234
Order rationale: #253 first (touches nine shared modules); #234 last (depends on champion-block semantics from #205/#206); #261 must re-check the `SystemExit` overlap with #254; #267 snapshot regeneration needs an authenticated `fab` session.

L3 (2026-12-21): Wave 1 delegated to five `gentle-ai-worker` subagents (one per issue, disjoint surfaces). All five returned: #253, #245, #255, #225 reported `partial` only because the local `.venv` lacked the optional `app` group (`streamlit`/`altair`), so the full pytest collection failed; #210 completed. Parent synced `--group forecast --group app` (`uv sync --frozen`) to verify the full suite, removed the scratch directory left by #255 (`%TEMP%\bug255-diff-...`), and restored the pre-existing `odd/tasks/bug-sweep.md`.

L4 (2026-12-21): Wave 1 committed per issue on `fix/bug-sweep-wave-1`: `78a203b` (#253), `44648c0` (#245), `36870a3` (#210), `8118321` (#255), `c092bfa` (#225). Parent verification after all commits and the app-group sync: `uv run pytest -q` 764 passed; `ruff check`, `ruff format --check`, `check_conventions.py`, `mypy scripts src tests` green. Feature doc added to AGENTS/runbook/ADR inventories to satisfy `test_odd_task_documents_are_listed_in_current_state_docs`.
