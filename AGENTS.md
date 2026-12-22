# AGENTS.md

> Project conventions and hard rules for AI coding agents working in this repository.

## What this repository is

A proof of concept for an **end-to-end supervised machine learning system on Microsoft Fabric**. It must be reproducible and **anti-clickops**: every resource, item, and deployment step is driven from code and the CLI, not from the Fabric portal.

**The target platform is Microsoft Fabric. There is no alternative.** The Azure subscription is used only to obtain a Fabric capacity (the trial `FTL64` today; a paid F-SKU only if the PoC is migrated) and a tenant identity; all data, notebooks, pipelines, and ML artifacts live in Fabric.

## Non-negotiable rules

1. **Anti-clickops.** Provisioning, deployment, and job execution go through `fab`, the Fabric REST APIs, `fabric-cicd`, and `az`. No step may require a portal click. Terraform is not used in the PoC (see "Decisions").
2. **Idempotent.** Running a bootstrap/deploy command twice must not break anything. Prefer create-or-update semantics.
3. **Separate `destroy` from `deploy`.** Deleting a workspace deletes its data. Destroy is explicit and guarded.
4. **No secrets in the repo.** Use environment variables, a local `.env` (gitignored), or a secret store. Never commit tokens, SPN secrets, or connection strings.
5. **Artifacts in English.** Code, comments, docs, commit messages, and UI strings are English by default.
6. **Commit the locks.** `uv.lock` is committed (and `.terraform.lock.hcl` if Terraform is ever introduced). Do not commit `.env`, raw data, or local state.
7. **Never commit to `main`.** All changes go through a pull request — no direct pushes to `main`, even for "small" changes.
8. **Docstrings are mandatory.** Every module, class, and function (public or private) has a docstring describing its purpose, arguments, and return value. This applies to scripts, tests, and the Python code inside Fabric notebook definitions (`notebook-content.py` / `notebook-content.ipynb`).
9. **Annotate at declaration: `name: type = value`.** Every assigned name — module constant, class attribute, parameter, local — carries an explicit type, with the default value where one applies. Every function declares its return type. This applies to scripts, tests, and notebook code.
   Rules 8-9 and 15 are enforced by `scripts/check_conventions.py` in pre-commit and CI. Fabric notebooks are minimal entrypoints (no local `def`/`class`); see `docs/runbook.md#quality-tooling`.
10. **Every issue and pull request has an assignee.** Do not open an issue or a PR without one.
11. **Non-trivial changes start with an issue.** Open an issue first and reference it from the pull request with `Closes #N`, but only when the PR actually completes the issue: GitHub parses the phrase even inside a negative sentence (a body that says "this PR does not close #35" closes #35). Trivial changes (typos, formatting, docs wording, dependency bumps) may open a pull request directly.
12. **Documentation stays aligned with state.** Any change that affects the current state, a command, a resource, a verified milestone, the item/deployment format, or a decision must update the matching document in the same pull request: `docs/runbook.md` (current state, verified commands, gotchas, next steps), `README.md` (user-facing status), `docs/architecture-decisions.md` (decisions and target layout), and `docs/fabric-item-deployment.md`
(notebook format and publishing). A pull request whose docs contradict the code or the live Fabric workspace is not
reviewable. The PR template repeats this check. When the Fabric runtime, capacity, a workspace runtime
or the Forecast Environment runtime changes, rerun `uv run python scripts/versions.py` and commit
`conf/fabric-versions.json` and `docs/fabric-versions.md`.
13. **Security checks are part of the gate.** gitleaks (pre-commit and CI) and `pip-audit` (CI) must
    pass. The `main: require CI` ruleset requires both `Lint, type-check and test` and `Secret scan`;
    GitHub secret scanning with push protection and Dependabot alerts/security updates are enabled.
    Never bypass them, and never `git add -f` an ignored file (`.env`,
    `fabric/*/parameter.yml`, wheels).
14. **Keep the command surface in sync.** When a script, command or recipe is added, removed or
    renamed, update the `justfile` and the documented commands in the same pull request;
    `tests/test_justfile.py` guards that every wrapped script exists.
15. **Minimal notebooks; reusable code in `src/`.** Fabric notebooks (`fabric/**/notebook-content.py`) must stay minimalist: parameters, imports, configuration and top-level calls that execute shared code. All reusable helpers, business logic, validation and adapters belong in `src/fabric_forecast` (or another shared wheel), never as `def` or `class` declarations in a notebook. `scripts/check_conventions.py` rejects notebook-local definitions with no exceptions.

## Git workflow

- `main` is protected; changes arrive only through pull requests.
- Branch from `main` with a descriptive name (`feat/...`, `fix/...`, `docs/...`).
- Keep PRs small and reviewable; ship tests and docs alongside the code.
- Use Conventional Commit messages.
- Enforcement: a repository ruleset on `main` requires both the `Lint, type-check and test` and `Secret scan` CI checks (verified 2026-12-18). Required reviews remain a convention until a second reviewer or bot exists. A rule in this file is a convention; the ruleset is the guard.

## Agent workflow

- **Evaluate delegation on a large task.** When a task spans several sessions, needs broad
  read-only exploration, or has several independent work units, evaluate whether a subagent should
  carry part of it: a read-only explorer for the first map, a bounded writer for a disjoint unit, or
  an independent verifier for a high-risk change. Keep the parent context thin and synthesize the
  result. Do not delegate work that is already understood and fits inline, and never split one
  behavior across writers.
- **Verify high-risk changes independently.** A change that can delete or corrupt stored data,
  touch credentials or permissions, or alter a public contract gets its own checks plus an
  independent read-only verification before it is reported as done.

## Environment & tooling

- **Python**: managed with **uv** (Python 3.12 locally; CI tests Python 3.12 and 3.13). Use `uv add`, `uv sync --frozen --group forecast` (the group installs the forecast stack needed by the tests), `uv run`. Never `pip install` into the project.
- **Pre-commit hooks**: run `uv run pre-commit install` once after cloning. Hooks live in `.git/hooks` and are not cloned or committed, so every fresh clone must install them.
- **Fabric CLI**: `fab` from `ms-fabric-cli`, pinned as a dev dependency; run with `uv run fab`. Zero-install fallback: `uvx --from ms-fabric-cli fab` (note: `uvx fab` resolves to the wrong package). It is also pre-installed in Fabric notebooks.
- **Deployment library**: `fabric-cicd` is a project dependency, imported by the deploy scripts.
- **Fabric runtime**: both workspaces run **Runtime 2.0** (Spark 4.1, Python 3.13, Delta 4.2); the local `uv` environment stays on Python 3.12. The effective platform versions are in [`docs/fabric-versions.md`](docs/fabric-versions.md), generated by `scripts/versions.py`.
- **Control-plane IaC**: **no Terraform in the PoC**. The capacity is a Fabric trial (portal-only, one-time); the workspace and lakehouse are created with `fab` / REST. Terraform is revisited only on a paid F-SKU with several environments — see [`docs/architecture-decisions.md`](docs/architecture-decisions.md) (D18).

## Architecture: three planes, two environments

### Three planes

1. **Control plane** — capacity, workspace, workspace identity, service principal, RBAC, tenant settings, connections. Changes rarely. `fab` / REST (`az` only if a paid F-SKU capacity must be created).
2. **Item plane** — notebooks, lakehouses, pipelines, environments, ML experiments/models. Changes every iteration. Git + `fabric-cicd` (`fab deploy`).
3. **Data plane** — OneLake files, tables, shortcuts. Managed by Spark and pipelines, not by Git.

### Two environments (do not conflate)

- **Local/CI environment** (uv): lint, tests, and the deploy scripts.
- **Fabric notebook runtime**: governed by the **Environment item** (published libraries), not by uv. `uv` does not travel to Fabric.

Reproducibility requires both to be declared. A perfect local lockfile with an unpinned Fabric runtime is clickops in disguise.

## Fabric constraints that bite

- `fabric-cicd` deploys **definitions, not data**. A deployed lakehouse is empty; loading it is a pipeline/notebook job.
- **Environments with libraries** can take 20+ minutes to publish, and `find_replace` is not applied to them.
- **Shortcuts** created through `fabric-cicd` need the `enable_shortcut_publish` feature flag; this
  repository creates the `lh_gold` OneLake shortcut directly with `fab mklink`. **Dataflows** need
  an initial publish/refresh.
- **Connections** are not source-controlled; create or parameterize them explicitly.
- **Trial capacity**: 60 days, 64 CU, requires a work/school account and the tenant's trial setting enabled.
- **F-SKU cost** is billed hourly; suspend the capacity when idle.
- **`fabric-cicd` publishes every file in an item folder.** A `__pycache__` left by local compilation
  fails with `definition parts with empty payload`; `scripts/deploy.py` cleans it and a test guards
  the tree.
- **Deployment ids are generated.** `bootstrap.py` writes `fabric/<profile>/parameter.yml`
  (default `fabric/dataplatform/parameter.yml`, gitignored) with the current workspace and lakehouse
  ids; `deploy.py` requires it. Rerun bootstrap after recreating the workspace.
- **MLflow items start at the workspace root.** Fabric creates `MLExperiment`/`MLModel` at the root;
  `bootstrap.py` reads the `[ml]` block and creates or moves them into `ml/registry`
  (`scripts/ml_registry.py`). Model aliases return 404 in Fabric; the training notebook falls back
  to the `Production` stage and records the physical `model_uri`. Promotion is guarded (D22): a
  candidate stays in `Staging` unless it wins the August holdout by the margin, the
  Diebold-Mariano gain is significant and the 7-day cooldown allows it; the previous version is
  archived as `champion_prev`.
- **Monitoring is per series, never a cross-channel sum.** `Monitor_Forecast` writes
  `gold_monitoring` with `R_k` on 24-hour UTC windows and `r0` from the out-of-sample `val` windows
  in `forecast_monitoring_baseline`; incomplete windows raise a completeness signal, not a model
  alert. The retraining trigger is persisted with its context and dispatched by the CLI/schedule,
  never by a portal click.
- **Hourly reads are pushed into Spark before collection.** `Serve_Forecast` filters
  `forecast_interval_residuals` by the active `model_version`/`interval_method` and selects only the
  bootstrap columns before `toPandas()`; `Monitor_Forecast` applies the 35-day cutoff, the lag-7
  lookback, the series and level/variant filters and column pruning in Spark. Notebook orchestration
  phases live in `fabric_forecast.orchestration` with behavioral tests using fake Spark/MLflow
  adapters; persisted output schemas and interval/monitoring math are unchanged.
- **`fab mklink` needs `-f` headless.** Without it the CLI looks for a Windows console and fails;
  the shortcut is created with `--type oneLake --target <relative path> -f`.
- **A stale gold table makes the forecast lag.** The serving job computes `H = f + 3h` from the last
  finalized gold hour, records `lag_minutes` in `forecast_watermark` and reports `lag_alert` in the
  serving summary; it never blocks on the replay.

## Repository layout (current)

```text
.github/       # CI (ruff/mypy/pytest, Python 3.12/3.13 matrix, justfile, gitleaks, pip-audit) and Dependabot
LICENSE        # MIT
SECURITY.md    # private vulnerability reporting
fabric/        # Fabric item definitions in Git format, one profile per workspace
               # dataplatform/: bronze/ (Ingest_Bronze), silver/ (Build_Silver),
               #               gold/ (Build_Gold), ops/ (Enable_Bronze_CDF, Validate_Silver,
               #               Validate_Gold, Prepare_Replay, Replay_Month, Validate_Replay,
               #               Maintenance, Dataplatform_Environment.Environment)
               # analytics/: ml/ (Analytics_Smoke, Train_Forecast, Serve_Forecast,
               #               Monitor_Forecast, Forecast_Environment.Environment,
               #               ml/registry: demand.MLExperiment / demand.MLModel),
               #               ops/ (Validate_Analytics)
conf/          # dataplatform.toml, analytics.toml, window.json, manifest.csv, ingest.json,
               # silver.json, gold.json, forecast.json, forecast-requirements.{in,lock},
               # fabric-versions.json, reference/
scripts/       # bootstrap.py, deploy.py, manifest.py, window_config.py, ingest_helpers.py,
               # quality_helpers.py, silver_ledger.py, gold_helpers.py, ml_registry.py,
               # schedule_forecast.py, versions.py, replay.py, replay_split.py,
               # replay_silver.py, replay_gold.py, atomic_io.py, fabric_cli.py,
               # fabric_config.py, month_utils.py, capacity_utils.py, upload_configs.py,
               # maintenance.py, maintenance_helpers.py, status.py, destroy.py,
               # destroy_all.py, dashboard.py, evaluate_intervals.py, check_conventions.py
app/           # external Streamlit dashboard over the SQL endpoint
Dockerfile     # Render image: Python 3.12, ODBC Driver 18, app group + shared package
.dockerignore  # excludes secrets, generated configs and non-runtime files
render.yaml    # Render free Docker web service Blueprint (#87)
.github/workflows/deploy-render.yml  # pinned Render CLI deploy on main (exact commit)
src/fabric_forecast/  # shared forecast and data-platform library, built into the pure-Python wheel
odd/tasks/     # ODD feature documents: analytics-consumer, analytics-serving-orchestration,
               # august-replay, bug-sweep, bug-sweep-2026-12, ci-security-release, dashboard-refresh,
               # dataplatform-profile, dataplatform-reliability, docs-consistency,
               # full-teardown, gold-layer,
               # hourly-forecast, interval-calibration, monitoring, render-deployment,
               # shared-tooling, notebook-functions-refactor
tests/         # pytest for scripts, the forecast library, notebooks and provisioning
docs/          # runbook, ADR, dataset notes, item deployment, fabric-versions,
               # interval-calibration, conformal-cross-temporal, render-deployment,
               # process-diagram, drills/
justfile       # portable POSIX sh / Windows pwsh; implemented: bootstrap | deploy | status | status-all | upload-configs | maintenance | destroy | destroy-all | versions | test | lint
               # pending: ingest | drill (replay.py is a library, not a CLI recipe)
```

There is no `infra/` directory: the control plane is created by `scripts/bootstrap.py` (`fab` /
REST). Terraform is reintroduced only on a paid F-SKU with several environments.

Item definitions follow Fabric's Git format: `<ItemName>.<ItemType>/` with `.platform` and the item
content file. A notebook `.py` is Fabric's Git serialization, not a plain script; see
[`docs/fabric-item-deployment.md`](docs/fabric-item-deployment.md) for the format, publishing and
`parameter.yml` rules.

## Commands

Available now:

```bash
uv sync --frozen --group forecast
uv run ruff check .
uv run python scripts/check_conventions.py      # AGENTS.md rules 8-9 docstrings and annotations
uv run pytest
uv run pip-audit                                # dependency vulnerability audit
uv run pre-commit run gitleaks                  # secret scan (staged changes)
uv run fab auth login                           # user; SPN for CI
uv run fab ls
uv run python scripts/bootstrap.py              # dataplatform: workspace + folders + lakehouses
uv run python scripts/bootstrap.py --profile analytics   # consumer workspace + lh_analytics + ml/registry
uv run python scripts/deploy.py --profile dataplatform --types Environment   # publish Dataplatform_Environment first
uv run python scripts/deploy.py --profile dataplatform --types Notebook
uv run python scripts/deploy.py --profile analytics --types Environment      # publish Forecast_Environment first
uv run python scripts/deploy.py --profile analytics --types Notebook
uv run python scripts/ml_registry.py            # idempotent ml/registry check
uv run python scripts/versions.py               # Fabric platform version manifest
uv run python scripts/schedule_forecast.py      # hourly Serve_Forecast schedule
uv run python scripts/schedule_forecast.py --item monitor   # hourly Monitor_Forecast schedule
uv run python scripts/status.py --profile analytics    # read-only: workspace/items/runs/summary
uv run python scripts/upload_configs.py --dry-run       # idempotent config/reference upload plan
uv run python scripts/upload_configs.py                 # idempotent create-or-update upload
uv run python scripts/maintenance.py --dry-run          # Delta OPTIMIZE/VACUUM plan
uv run python scripts/destroy.py --profile analytics --workspace ws_analytics_dev   # plan; add --yes
uv run python scripts/destroy_all.py            # full Render + Fabric teardown plan; add --yes
uv sync --frozen --group app
uv run streamlit run app/streamlit_app.py               # dashboard (needs FABRIC_SQL_* env)
uv run python scripts/evaluate_intervals.py             # coverage/pinball (needs FABRIC_GOLD_SQL_* env)
uv run fab job start "ws_analytics_dev.Workspace/ml.Folder/Train_Forecast.Notebook" --json
uv run fab job start "ws_analytics_dev.Workspace/ml.Folder/Serve_Forecast.Notebook" --json
docker build -t fabric-forecast-dashboard .              # Render dashboard image (needs Docker)
render blueprints validate render.yaml                    # Render CLI >= 2.35
gh workflow run deploy-render.yml --ref main              # deploy dashboard to Render (needs secrets)
```

`just` wrappers (install `just` first; POSIX `sh` on Linux/macOS, `pwsh` on Windows):

```bash
just bootstrap|deploy|status|status-all|upload-configs|maintenance|destroy|destroy-all|versions|test|lint
```

`ingest` and `drill` wait for their scripts; `scripts/replay.py` is a shared ledger helper. The
Ubuntu CI job validates every recipe with `just --dry-run`.

## Security

- Least privilege for the service principal.
- Secrets via environment/secret store, never in Git. `.env` and generated `fabric/*/parameter.yml`
  are gitignored.
- Secret scanning: gitleaks in pre-commit (staged) and CI (full history); GitHub secret scanning
  with push protection is enabled. Dependency audit: `pip-audit` in CI; Dependabot opens monthly
  `uv`, `github-actions` and `docker` updates, and Dependabot alerts/security updates are enabled.
  The `main: require CI` ruleset requires both `Lint, type-check and test` and `Secret scan`.
- Report vulnerabilities privately per [`SECURITY.md`](SECURITY.md); never open a public issue with
  an unpatched exploit.
- Treat Fabric item definitions as code: review the diff before deploying.
- The repository is MIT-licensed ([`LICENSE`](LICENSE)).

## Decisions

The full record is in [`docs/architecture-decisions.md`](docs/architecture-decisions.md); the
dataset evidence is in [`docs/nyc-tlc-dataset-notes.md`](docs/nyc-tlc-dataset-notes.md).

- **Dataset**: NYC TLC trip records from the official source. Critical-path bulk ingestion
  2019-02 → 2026-07; August 2026 produced by the 15-minute replay. The 2011–2019 backfill is
  descoped (D39).
- **Target**: `completed_trips` per channel × hour (cross-sectional total → channel; temporal
  hour → day → week, 672-hour (4-week) horizon). No borough in phase 1.
- **Control-plane IaC**: no Terraform in the PoC. The capacity is a Fabric trial, which is not an
  ARM resource and is not supported by the `microsoft/fabric` provider; the workspace and
  lakehouse are created with `fab` / REST. Revisit on a paid F-SKU with several environments.
- **Deployment**: `fabric-cicd` from `fabric/<profile>/` (`dataplatform`, `analytics`); workspace Git integration is optional.
- **Model**: 4-week (672-hour) forecast (#27, D40; the registered model is `demand`): `AutoMLForecast` tuning, one `MLForecast` per family, hierarchical reconciliation (hour/day/week), conformal 85/90; predictions in `lh_analytics`, exposed in `lh_gold` via a shortcut. Monitoring (D10/D32) computes `R_k` per series on 24-hour windows and Guards promotion (D22) on the August holdout.
- **Registry**: Fabric MLflow creates the experiment/model at the root; bootstrap keeps them in `ml/registry`. Aliases are unavailable (404), so the physical reference is the `Production` stage (`models:/demand/Production`); `@champion` is the logical name.
- **Platform versions**: `scripts/versions.py` snapshots capacity, workspace runtimes and the Runtime 2.0 component matrix into `conf/fabric-versions.json` and `docs/fabric-versions.md`.
- **Capacity**: Fabric trial `FTL64`, region South Central US (see `docs/runbook.md`).

Open work is tracked in the issue tracker and in [`docs/runbook.md`](docs/runbook.md) (Next steps);
do not duplicate it here.

## References

- Fabric CLI: https://microsoft.github.io/fabric-cli/
- fabric-cicd: https://microsoft.github.io/fabric-cicd/
- Fabric trial: https://learn.microsoft.com/fabric/fundamentals/fabric-trial
- End-to-end automation (two planes): https://learn.microsoft.com/fabric/cicd/tutorial-end-to-end-automation
