# Notebook Functions Refactor — ODD feature (#191)

Objective: move all reusable logic out of Fabric notebooks into `src/fabric_forecast`, make Data Platform notebooks able to import the shared package in Fabric, enforce minimal notebooks in `AGENTS.md` and `scripts/check_conventions.py`, and preserve behavior and output schemas.

Branch: `refactor/notebook-shared-logic` (merged in PR #196 on 2026-12-19). Delivery: work-unit commits on this branch; the live Fabric deployment completed 2026-12-19 (T9, L5). Test runner: `uv run pytest`.

## Specs

- S1: User request verbatim: "quiero que las notebooks ejecuten código, no que almacenen funciones que por ahí se repiten, refactorizá" and "utilizá subagents para analizar e implementar".
- S2: User request verbatim: "incorporá a AGENTS.md la obligación de que las notebooks sean minimalistas y que el código reutilizable esté en src/".
- S3 (#191): "`fabric/**/notebook-content.py` contains no `def` or `class` declarations (apart from any explicitly approved, documented exception if a Fabric technical constraint makes it unavoidable)."
- S4 (#191): "Data Platform notebooks can import and run the shared `src/fabric_forecast` logic in Fabric (Environment/wheel deployment path documented and verified)."
- S5 (#191): "Duplicated inline helpers from replay/gold/silver/quality/ingest/ledger are removed; one implementation in `src/fabric_forecast` with tests."
- S6 (#191): "Offline behavioral tests cover extracted logic; existing notebook structural/format tests remain green."
- S7 (#191): "`scripts/check_conventions.py` fails on notebook-local `def`/`class`, with tests."
- S8 (#191): "`AGENTS.md`, runbook, ADR and Fabric item deployment docs describe and enforce the rule."
- S9 (#191): "Full `pytest`, conventions, ruff, format and mypy pass; no behavior or output-schema regressions."
- S10 (#191): "no data rewrite or semantic changes; all extracted logic keeps output schemas and job behavior unchanged."

## Tasks

| ID | Specs | Route | Status | Evidence |
| --- | --- | --- | --- | --- |
| T1 | S5, S9 | delegated | done | `fabric_forecast.validation` + `fabric_forecast.timegrid`; `scripts/month_utils.py` and `scripts/gold_helpers.py` are shims; focused 27 tests + ruff/format/mypy/conventions green |
| T2 | S4, S8-S9 | delegated | done | `Dataplatform_Environment` + analytics/dataplatform `environment_items` + multi-Environment `versions.py`; focused 85 tests green; live publish is T9 |
| T3 | S1-S3, S6, S9-S10 | delegated | done | All 5 analytics notebooks 0 def/class; `serving_store.py`, `analytics_checks.py`, orchestration runners; 80 focused tests |
| T4 | S1-S3, S5-S6, S9-S10 | delegated | done | Bronze/Silver/CDF/Maintenance 0 def/class; ingest/silver/quality/maintenance/cdf modules; script shims; 28 focused tests |
| T5 | S1-S3, S5-S6, S9-S10 | delegated | done | Build_Gold/Validate_Gold 0 def/class; `gold_*` modules; 44 focused tests; config fallback preserved |
| T6 | S1-S3, S5-S6, S9-S10 | delegated | done | Replay notebooks 0 def/class; `replay_*` modules; script shims; 92 focused tests + verifier regression fixes |
| T7 | S2, S7-S8 | delegated | done | `check_conventions.py` rule 15 + tests; `AGENTS.md`, runbook, ADR, item-deployment/process docs aligned |
| T8 | S3, S6, S9-S10 | delegated | done | Full offline verification: 721 tests, ruff/format/mypy/conventions, zero notebook defs/classes, independent verifier blockers fixed |
| T9 | S4 | delegated | done | Live 2026-12-19: bootstrap both profiles; `Dataplatform_Environment` 413.3s + `Forecast_Environment` 531.5s published; 10+5 notebooks deployed; `Enable_Bronze_CDF` and `Analytics_Smoke` jobs completed |

## Log

L1: User request verbatim: "bien, ahora necesito que revises el issue pendiente y te armes un roadmap para implementarlo, veo que muchas notebooks tienen funciones definidas que no tienen sentido que esten ahí, AGENTS.md no tiene una directiva para eso? utilizá subagents para analizar e implementar quiero que las notebooks ejecuten código, no que almacenen funciones que por ahí se repiten, refactorizá"

L2 (2026-12-18): User correction verbatim: "no te olvides de usar subagents cuando haga falta

incorporá a AGENTS.md la obligación de que las notebooks sean minimalistas y que el código reutilizable esté en src/".

L3 (2026-12-18): T1 landed via delegated worker. `fabric_forecast.validation` and `fabric_forecast.timegrid` own the shared pure validators/timegrid contracts; `scripts/month_utils.py` and `scripts/gold_helpers.py` are compatibility shims. Focused tests: 27 passed; ruff/format/mypy/conventions green. No notebooks changed yet.

L4 (2026-12-18): T2-T7 implemented by delegated workers on disjoint surfaces, then parent reconciled shared tests/docs. All 15 notebooks have zero `def`/`class`; every notebook carries zero-GUID environment metadata; `Dataplatform_Environment` and all five analytics attachments configured; scripts are compatibility shims over `src/fabric_forecast`; `check_conventions.py` enforces rule 15. Independent `gentle-ai-verify` review found two parity blockers: `gold_hour_row` ignored its `timezone` argument, and `slot_from_label` accepted noncanonical labels; both were restored to baseline behavior with regression tests, and the multi-profile `versions.py` missing-Environment path plus Environment docs were tightened. Offline verification: full `uv run pytest -q` 721 passed, ruff check/format, mypy 134 files, and check_conventions clean; static probes confirm zero notebook definitions. T9 live Fabric publish/import verification remains pending separate authorization.

L5 (2026-12-19): T9 live rollout completed with user authorization. `bootstrap.py` succeeded idempotently for `dataplatform` and `analytics`; `deploy.py --profile dataplatform --types Environment` published `Dataplatform_Environment` in 413.3s; `deploy.py --profile analytics --types Environment` published the updated `Forecast_Environment` wheel in 531.5s; then all 10 data-platform and 5 analytics notebooks deployed with `--types Notebook`. Live smoke: `Enable_Bronze_CDF.Notebook` job `7923bcfe-e984-4be4-8656-1211bf13feb2` completed (Data Platform shared-package import/run) and `Analytics_Smoke.Notebook` job `80da6422-e7fb-4265-8401-f0ab9fd161c7` completed; no data jobs were run.
