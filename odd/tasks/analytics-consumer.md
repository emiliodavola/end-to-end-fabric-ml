# Analytics consumer profile — ODD feature

Objective: deliver issues #22, #23 and #24 — profile-driven `parameter.yml` rendering, the analytics
profile with its smoke/validation notebooks, and the live provision/run plus docs. #19 is the
umbrella. Branch: `feat/analytics-consumer`. Delivery: one small PR per slice. Test runner:
`uv run pytest`.

## Specs

- **S1 (#22)** — `scripts/bootstrap.py` renders `fabric/<profile>/parameter.yml` from the profile's
  `[parameterization]` block; `conf/dataplatform.toml` gains the block. The dataplatform rules stay
  semantically identical (parsed-YAML golden fixture). The analytics fixture emits the exact rules
  from #19, including a case where `workspace_name_source != source_workspace`.
- **S2 (#22)** — `source_workspace` is resolved and `lh_gold` asserted at `bootstrap.py` execution
  time (unit-tested with monkeypatch; the live check is #24). `ruff check`, `ruff format --check`,
  `mypy scripts tests`, `pytest` pass.
- **S3 (#23)** — `conf/analytics.toml` matches the #19 schema with `folders = ["ml", "ops"]`; the
  `Analytics_Smoke` and `Validate_Analytics` notebooks exist as valid Fabric Git serializations with
  full docstrings and type annotations; writes are idempotent.
- **S4 (#23)** — offline tests: `tests/test_analytics_config.py` and an analytics case in
  `tests/test_deploy.py`; the generated `fabric/analytics/parameter.yml` is not required.
- **S5 (#24)** — live provision of `ws_analytics_dev` + `ml/lh_analytics`, deploy and run the
  notebooks, attach evidence, update docs. Starts with the cross-workspace read spike and the trial
  capacity check.

## Tasks

| ID | Issue | Route | Status | Evidence |
|----|-------|-------|--------|----------|
| T1 | #22 | inline | done | 81 tests; ruff/format/mypy clean; real `parameter.yml` MATCH |
| T2 | #23 | inline | done | analytics config + notebooks + offline tests |
| T3 | #24 | inline (live) | done | `ws_analytics_dev` + `ml/lh_analytics`; smoke `31cb3c9e` Completed; validate `2177022c` passed |

## Log

L1 (2026-12-05): user asked to implement #22, #23 and #24 after reviewing the issues; the
model-training decision is explicitly deferred. "bueno, arrancá con la implementación de #22, #23 y
#24, dejamos para después la decisión del paso siguiente".

L2 (2026-12-05): user rejected hardcoded paths and asked for relative resolution across the
repository. Audit found one absolute path in code, `scripts/deploy.py:AZURE_CLI_DIR`
(the Windows default install root); replaced by `azure_cli_dirs()`, which reads `ProgramFiles` /
`ProgramFiles(x86)` from the environment. Everything else already resolves from
`Path(__file__).resolve().parents[1]`. The remaining literals are deliberate: the notebook
`ws_dataplatform_dev` is the `find_replace` anchor, `lh_gold`/table names are fixed domain names,
and `/lakehouse/default/Files/...` is the Fabric runtime mount required by Python `open`.

L3 (2026-12-05): #24 ran against the live trial. `bootstrap.py --profile analytics` created
`ws_analytics_dev`, the `ml`/`ops` folders and `ml/lh_analytics`; `deploy.py --profile analytics`
published both notebooks. `Analytics_Smoke` (`31cb3c9e-1ecc-4d44-a43f-e5464e5ef5f4`) Completed and
`Validate_Analytics` (`2177022c-ed29-40cb-b5db-4297a5a670a3`) passed: 1,830,528 features, 262,816
hourly rows, 4 services, totals match. Evidence in
`docs/drills/2026-12-05-analytics-consumer.md`.
