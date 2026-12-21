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
| T1 | S8 | inline | pending | remove `docs/process-diagram_ES.md`; refresh stale branch line in `docs/process-diagram.md` |
| T2 | S9, S10 | inline | pending | dates, horizon glossary, runtime/config comments, task summaries, README open item |
| T3 | S1, S2, S3 | inline | pending | runbook + AGENTS deploy order and docs test |
| T4 | S4, S5 | inline | pending | runbook analytics-consumer paragraph and stale-phrase test |
| T5 | S6, S7, S13 | inline | pending | inventories in AGENTS/runbook/ADR/README and inventory test |
| T6 | S11, S12 | inline | pending | README `destroy-all` and justfile/README test |

## Log

L1 (2026-12-21): User request verbatim: "revisá los issues de tipo documentación e implementalos". Scope confirmed as the six open `documentation` issues: #265, #266, #268, #269, #270, #271. Branched `docs/docs-consistency-inventories` from `main` (`a37ae6e`). Baseline: `tests/test_docs_consistency.py` and `tests/test_justfile.py` pass (13 passed). Working inline per ODD; no writer/verifier trigger fired (docs-only passive change).
