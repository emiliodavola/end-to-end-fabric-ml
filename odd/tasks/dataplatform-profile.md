# Dataplatform profile refactor — ODD feature

Objective: make the repository layout and deploy tooling profile-based so the dataplatform workspace
lives under `fabric/dataplatform/` and reads `conf/dataplatform.toml`, leaving room for a future
`fabric/analytics/` + `conf/analytics.toml`. Closes issue #15.

Branch: `refactor/dataplatform-profile`. Delivery: one PR (`Closes #15`). Test runner: `uv run pytest`.

## Specs

- **S1** — `conf/fabric.toml` becomes `conf/dataplatform.toml`; no `conf/fabric.toml` references
  remain.
- **S2** — item definitions move to `fabric/dataplatform/{bronze,silver,gold,ops}`.
- **S3** — `deploy.py` uses `repository_directory="fabric/dataplatform"` so the workspace folders
  stay `bronze` / `silver` / `gold` / `ops` (no extra `dataplatform` folder).
- **S4** — `bootstrap.py` writes `fabric/dataplatform/parameter.yml`; `.gitignore` ignores
  `fabric/*/parameter.yml`.
- **S5** — `bootstrap.py` and `deploy.py` accept `--profile` (default `dataplatform`), read
  `conf/<profile>.toml`, and use `fabric/<profile>/`.
- **S6** — tests updated; `ruff`, `format --check`, `mypy` and `pytest` pass.
- **S7** — docs (`AGENTS.md`, runbook, decision record, deployment doc, README) and the drill
  evidence note use the new paths.
- **S8** — a deploy to `ws_dataplatform_dev` is a create-or-update no-op for the items and keeps the
  workspace folders unchanged.
- **S9** — out of scope: creating `ws_analytics_dev`, `fabric/analytics/`, `conf/analytics.toml`,
  the analytics bootstrap or any data rebuild.

## Tasks

| ID | Specs | Route | Status | Evidence |
|----|-------|-------|--------|----------|
| T1 | S1-S5 | inline | done | `conf/dataplatform.toml`, `fabric/dataplatform/`, `--profile` |
| T2 | S6-S7 | inline | done | 70 tests; ruff/format/mypy; docs updated |
| T3 | S8 | delegated deploy | done | 6 notebooks published; workspace folders unchanged |

## Evidence

- `uv run python scripts/bootstrap.py` (default `--profile dataplatform`) regenerated
  `fabric/dataplatform/parameter.yml` and was idempotent.
- `uv run python scripts/deploy.py --types Notebook` published all six notebooks to
  `ws_dataplatform_dev`; the workspace root and `bronze` / `silver` / `gold` / `ops` folders show
  the same items, with no extra `dataplatform` folder.
- `uv run ruff check .`, `ruff format --check .`, `mypy .`, `pytest` (70 passed).
- Post-deploy smoke tests on `ws_dataplatform_dev`:
  - `Validate_Silver` (`c6213645-c8e4-44ce-acc3-034d4f6095b0`): passed; all checks true; 0
    row-count mismatches.
  - `Validate_Gold` (`a5b4c43e-87ff-4630-97d6-7035f3792eee`): passed; all checks true; 0
    hourly/daily mismatches; 1,830,528 features.
- RDD assessment over `main..refactor/dataplatform-profile`: risk `medium` (`.gitignore`),
  `review_due=false` (`under_budget`); no native review started. PR #17.

## Log

L1 (2026-12-05): start the refactor tracked by issue #15: rename `conf/fabric.toml` to
`conf/dataplatform.toml`, move the dataplatform items under `fabric/dataplatform/`, add a profile
selector, update tests/docs, and verify the deploy to the existing workspace is unchanged.
