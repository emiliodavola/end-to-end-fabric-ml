# Documentation consistency issues (#265, #266, #268, #269, #270, #271)

Objective: implement every open `documentation` issue in the repository: onboarding deploy order, analytics notebook wording, repository inventories, the Spanish duplicate, stale current-state claims, and README command coverage, with docs-consistency tests. Branch `docs/docs-consistency-inventories`; delivery strategy `ask-on-risk` (human owns push/PR); test runner `uv run pytest`.

## Specs

- S1 (#265): "Every onboarding/setup path publishes the required Environment(s) before notebooks, and AGENTS/runbook document both commands. A fresh clone following the docs succeeds end to end."
- S2 (#265): "A docs-consistency test verifies the required deploy order appears in the setup instructions."
- S3 (#265, optional): "If feasible, `deploy.py` fails with a clear message when notebooks are staged before their Environment exists."
- S4 (#266): "The paragraph describes thin shared-wheel callers requiring `Forecast_Environment` plus uploaded `forecast.json`, and lists `Monitor_Forecast` among the deployed notebooks."
- S5 (#266): "A docs-consistency test guards against the stale phrase."
- S6 (#268): "All cited layout/item/script/module/docs-index sections match the current repository."
- S7 (#268): "A docs test verifies every source module, script, item folder, and docs file is listed in its inventory/index (or explicitly excluded with a documented allowlist)."
- S8 (#269): "The Spanish duplicate is removed (preferred per rule 5) or explicitly linked and covered by parity/freshness checks if bilingual docs are intentional." and "No broken links remain."
- S9 (#270): "All listed current-state dates, horizons, runtime comments, layout descriptions, task summaries, and open-item references match reality." and "Historical log entries are preserved but clearly historical."
- S10 (#270): "Docs tests pass (extend stale-phrase checks where useful)."
- S11 (#271): "`README.md` lists `just destroy-all` with the other wrappers."
- S12 (#271): "The docs consistency test validates README recipe/command lists against `justfile`."
- S13: "`uv run pytest` and `uv run ruff check .` pass." plus conventions/mypy gates.

## Tasks

| ID | Specs | Route | Status | Evidence |
| --- | --- | --- | --- | --- |
| T1 | S8 | inline | done | removed `docs/process-diagram_ES.md`; refreshed `docs/process-diagram.md` scope; commit `f0c32fb`; docs tests 8 passed |
| T2 | S9, S10 | inline | done | refreshed dates, D40 horizon glossary, runtime/config comments, task summaries, README open item; stale-claim test added; docs tests 9 passed |
| T3 | S1, S2, S3 | inline | done (S3 skipped, see L4) | runbook setup/from-zero/analytics Environment-before-Notebook order; AGENTS lists both Environment commands; README sample order; `test_setup_docs_publish_environments_before_notebooks`; docs tests 15 passed |
| T4 | S4, S5 | inline | done | analytics-consumer paragraph describes thin shared-wheel callers, Forecast_Environment + forecast.json upload, lists all five notebooks incl. Monitor_Forecast; stale phrases guarded; docs tests 11 passed |
| T5 | S6, S7, S13 | inline | done | AGENTS/runbook/ADR item+script inventories, runbook Forecast core library module table, README docs index; `test_repository_inventories_list_modules_scripts_items_and_docs`; docs tests 12 passed |
| T6 | S11, S12 | inline | done | README lists `just destroy-all -- --yes`; docs test requires every recipe in README/AGENTS/runbook and every README `just` invocation to exist in the justfile; 17 focused tests passed |

## Log

L1 (2026-12-21): User request verbatim: "revisá los issues de tipo documentación e implementalos". Scope confirmed as the six open `documentation` issues: #265, #266, #268, #269, #270, #271. Branched `docs/docs-consistency-inventories` from `main` (`a37ae6e`). Baseline: `tests/test_docs_consistency.py` and `tests/test_justfile.py` pass (13 passed). Working inline per ODD; no writer/verifier trigger fired (docs-only passive change).

L2 (2026-12-21): T1 committed `f0c32fb`. Deleted the unreferenced Spanish duplicate `docs/process-diagram_ES.md` (rule 5; no links referenced it), corrected `docs/process-diagram.md` scope to `main` after #196 instead of the merged feature branch, and listed the new feature document in the AGENTS/runbook/ADR task inventories so `tests/test_docs_consistency.py` stays green (8 passed).

L3 (2026-12-21): T2 implemented on the working tree: runbook `Updated` 2026-12-21 (aggregate check against the latest dated decision), fabric-item-deployment review date, ADR glossary product window `H+1…H+672`, pyproject runtime comment, analytics.toml folder comment, interval-calibration L6 merge/closure note (L5 marked historical), notebook-functions-refactor delivery status, README open line dropping closed #39, plus `test_current_state_dates_and_claims_are_current`; docs tests 9 passed. Commit follows.

L4 (2026-12-21): T3 implemented. Setup step 9 and From-zero step 2 now deploy `--profile dataplatform --types Environment` before `--types Notebook`; analytics-consumer commands deploy `--profile analytics --types Environment` first; AGENTS lists both Environment deploy commands and explicit notebook deploys; README sample order publishes Environment first. `test_setup_docs_publish_environments_before_notebooks` guards the order and command presence; docs tests 15 passed. S3 (optional `deploy.py` live guard) skipped: the repo tree always contains both item types, so detecting a missing *published* Environment needs a live Fabric query (outside docs scope and not locally verifiable); the ordering contract is documented and tested. Commit `8c2af56` (first commit attempt was reformatted by the ruff-format hook and committed on retry).

L5 (2026-12-21): T4 implemented. `docs/runbook.md` analytics-consumer section no longer claims the notebooks are self-contained: it documents thin shared-wheel callers attaching `Forecast_Environment`, the required uploaded `forecast.json`, Environment-before-notebooks publish order, and lists `Analytics_Smoke`, `Validate_Analytics`, `Train_Forecast`, `Serve_Forecast` and `Monitor_Forecast`. Tests: stale phrases added to `test_docs_do_not_contain_stale_status_claims` and new `test_analytics_consumer_docs_describe_shared_environment`; docs tests 11 passed, ruff/format/conventions green. Commit follows.

L6 (2026-12-21): T5 implemented. `AGENTS.md` enumerates every item and script (incl. `atomic_io.py`, `replay_split.py`, `replay_silver.py`, `replay_gold.py`, `destroy_all.py`, all ops items); `docs/runbook.md` updates the `ops/` description, adds `Maintenance.Notebook`, the five missing scripts, lists all `docs/*.md`, and expands the Forecast core library table to every `src/fabric_forecast/*.py` module; `docs/architecture-decisions.md` section 6 layout lists every item, script and doc; `README.md` docs index adds `interval-calibration.md` and `conformal-cross-temporal.md`. New `test_repository_inventories_list_modules_scripts_items_and_docs` guards modules, scripts, items and top-level docs (drills documented as evidence). Docs tests 12 passed, ruff/format/conventions green. Commit follows.

L7 (2026-12-21): T6 implemented. `README.md` just-wrapper list adds `just destroy-all -- --yes` after `destroy`; `test_justfile_recipes_are_documented_and_scripts_exist` now includes `README.md` among the docs that must mention every recipe and asserts every `^just <recipe>` line in README resolves to a justfile recipe. Focused tests 17 passed, ruff/format/conventions green. Commit follows.

L8 (2026-12-21): Feature complete on `docs/docs-consistency-inventories` (commits `f0c32fb`, `403e3f0`, `8c2af56`, `7c2bbac`, `9b9b03f`, `bb01f40`). S1-S2, S4-S12 implemented and guarded by docs tests; S3 (optional live `deploy.py` guard) documented as skipped in L4; S13 verified: `uv run pytest -q` 728 passed, `ruff check`, `ruff format --check`, `check_conventions.py` and `mypy scripts src tests` (134 files) clean. Risk: none (documentation and tests only; no runtime behavior). Native assessment `main..HEAD`: risk `medium` (`executable_change` on `AGENTS.md`), `review_due: false`, `review_due_reason: under_budget`; no native review started. Push and PR remain human decisions.
