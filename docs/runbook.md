# Fabric ML PoC — Runbook & Session Log

> Operational record of the `end-to-end-fabric-ml` proof of concept.
> Platform: **Microsoft Fabric**. Everything is provisioned from the CLI (anti-clickops).

## Status snapshot

- **Updated**: 2026-12-21
- **Tenant**: `estudiantes.untref.edu.ar` (UNTREF student tenant)
- **Account**: student account (no Entra directory roles)
- **Capacity**: Fabric trial, SKU `FTL64` (64 CU), region South Central US, state Active
  - id: `f616ebbe-70ae-40e8-b65c-76d8a86d3216`
  - display name: `Trial-20261127T190037Z-wOCDp3Ohh0C6aWhtwhGQIA`
  - started 2026-11-27, ~56 days left as of 2026-11-30 (expires ~2027-01-25)
- **Workspace**: `ws_dataplatform_dev`, id `a0d89c17-b828-455b-9ecc-efd5a056129a`, licensing `Trial`
  - Renamed in place from `fabric-ml-poc`; the workspace id is unchanged.
  - Layout (workspace folders, D33):
    ```text
    ws_dataplatform_dev
    ├── bronze/   lh_bronze (schema-enabled) + Ingest_Bronze notebook
    ├── silver/   lh_silver (schema-enabled)
    ├── gold/     lh_gold (schema-enabled)
    └── ops/      ops notebooks (CDF, validations, replay, maintenance)
                  + Dataplatform_Environment.Environment
    ```
- **Lakehouses (one per medallion layer, D33)**: `lh_bronze`, `lh_silver`, `lh_gold`, each inside its
  layer folder. All are **schema-enabled** (`enableSchemas=true`); the default `dbo` schema is
  available and future source/domain schemas can be added.
  - Gold is a **lakehouse**, not a Warehouse, because it feeds the Spark/ML pipeline (D33).
  - The advanced-analytics/ML workspace (`ws_analytics_dev`) is provisioned as a consumer (D33); it
    reads `lh_gold` by four-part reference and does not copy gold data.
- **Dataset**: NYC TLC trip records (official source); critical-path bulk ingestion
  2019-02 → 2026-07, August 2026 produced by the replay; the 2011–2019 backfill is descoped (D39);
  target `completed_trips` per channel × hour. See `docs/architecture-decisions.md`.
- **Ingestion manifest**: `conf/manifest.csv` — 360/360 files present for 2019-02 → 2026-07
  (canonical window in `conf/window.json`); regenerating refuses missing/error rows unless its
  explicit override flag is passed.
  (4 services × 90 months), ~44.5 GiB raw (47.7 GB), `fhvhv` ≈ 40.9 GB.
- **Bronze**: one table per service (`bronze_yellow`, `bronze_green`, `bronze_fhv`, `bronze_fhvhv`),
  partitioned by `year_month`. Bulk ingestion for 2019-02 → 2026-07 **completed on 2026-12-04**:
  **360/360 partitions** (4 tables × 90 months); `bulk_summary.json` reports 158 processed,
  202 already present and **0 failures**. The legacy `bronze_file` still holds the yellow 2026-07
  slice (3,530,109 rows, idempotent) and is excluded from silver; `bronze_ingest_log` is
  operational metadata, not a data table.
- **Silver**: `lh_silver.dbo.silver_trips` built and validated on 2026-12-05. `Build_Silver`
  processed 90/90 months with 0 failures; `Validate_Silver` passed schema, row-count, CDF and
  fhvhv-total checks. Rows: fhvhv 1,628,196,253; yellow 326,680,512; fhv 137,730,405;
  green 11,607,293.
- **Gold**: `lh_gold` built and validated on 2026-12-05 from `silver_trips` and
  `conf/reference/`. `Build_Gold` produced `gold_code_lookup` (41), `gold_taxi_zone` (265),
  `gold_demand_hourly` (262,816 = 4 × 65,704 existing hours), `gold_demand_daily` (10,952 = 4 ×
  2,738 days) and `gold_features` (1,830,528 = 2,724 origins × 168 × 4; the feature/eval contract) for 2019-02 → 2026-07.
  `Validate_Gold` passed the dimensions, hourly↔silver reconciliation, total coherence, daily
  coherence, DST (7 fold hours flagged, 8 spring gaps omitted) and the feature leakage test.
- **Analytics (consumer workspace, D33)**: `ws_analytics_dev` created on 2026-12-05 with the `ml` and
  `ops` folders and the schema-enabled `ml/lh_analytics`. `Analytics_Smoke` reads
  `ws_dataplatform_dev.lh_gold.dbo.gold_features` and `...gold_demand_hourly` and writes
  `analytics_smoke` + `summary.json`; `Validate_Analytics` passed (4 services, 1,830,528 features,
  262,816 hourly rows, totals match). No gold data is copied.
- **Forecast (analytics workspace)**: `Forecast_Environment` published on Runtime 2.0; the
  registered model is `demand`. The 2026-12-15 full-budget run (`raw_steps=675`) registered
  `demand` v4 (`B_postcovid`/`enet`); the D22 guard retained `Production` at `demand` v3
  (`B_postcovid`/`enet`, also tuned at `raw_steps=675`). The August walk-forward is `status=ok`
  (MASE mean 0.268; WAPE hour 0.086). `Serve_Forecast` is scheduled hourly, exposes
  `gold_predictions` through the `lh_gold` shortcut and emits the **672 h (4 weeks, D40)** product:
  latest origin `2026-09-01 06:00` with 672 hour + 28 day + 4 week nodes.
- **Replay**: August 2026 is not bulk-ingested; it is produced by the 15-minute replay (D9). The
  `Prepare_Replay`/`Replay_Month` notebooks, the `gold_replay_ledger`/`gold_replay_watermark`/
  `gold_replay_clock` tables and the accelerated pass are complete; the 30-minute accelerated
  schedule is disabled after completion (see **Replay (#35)** below). The ledger, slot planner and
  status/quarantine rules live in `src/fabric_forecast/replay.py` (re-exported by the
  `scripts/replay.py` compatibility shim).
- **Dashboard**: a Streamlit app reads `gold_predictions` from the `lh_analytics` SQL endpoint
  (reconciled forecast, hour/day/week, 85/90 bands). It runs outside Fabric (D13) and is not part
  of the critical path.

## Objective

Build a reproducible, end-to-end supervised ML system on Microsoft Fabric. The ML model is
the use case; the real deliverable is the **reproducible platform**: from an empty repo,
provision the platform and run the pipeline with commands, with no portal clicks.

## Decisions

| Date | Decision | Rationale |
|---|---|---|
| 2026-11-27 | Platform is Microsoft Fabric | Required platform to learn; no alternatives. |
| 2026-11-27 | Python env manager: **uv**, Python **3.12** pinned | Fast, lockfile-based, reproducible in CI. |
| 2026-11-27 | Fabric CLI pinned in the repo (`ms-fabric-cli`, dev dependency) | `uvx` uses a global cache and ignores `uv.lock`; pinning guarantees the same `fab` locally and in CI. |
| 2026-11-27 | `fabric-cicd` as runtime dependency | Deploy scripts import it; handles create-or-update and parameterization. |
| 2026-11-27 | Start with the **Fabric trial** capacity | Free, 64 CU, no credit card, per-user — no tenant admin role needed. |
| 2026-11-30 | Dataset: NYC TLC, phase-1 ingestion 2019-02 → 2026-07, target `completed_trips` | Monthly batches, real history, no clickops; the 2011–2019 backfill is descoped (D39); see `docs/architecture-decisions.md`. |
| 2026-11-30 | No Terraform in the PoC | The trial capacity is not an ARM resource and the Fabric provider does not support trials; `fab`/REST cover the control plane. |
| 2026-11-30 | `fabric-cicd` for the data plane | Definitions deploy from Git without wiring the workspace to a repository. |
| 2026-11-30 | Real-time replay window: **August 2026** | 31 days, 2,976 cycles at 15 minutes; bulk ingestion stops at 2026-07, August is produced by the replay. |
| 2026-12-03 | Capacity resolution is **deterministic** | `auto` used to take the first `FTL*`/`F*` match; now an explicit name or `FABRIC_CAPACITY` wins and ambiguity is an error. |
| 2026-12-03 | Ingestion **manifest generated** from the official source | 360/360 files present (4 services × 90 months), ~44.5 GiB raw; recorded in `conf/manifest.csv`. |
| 2026-12-04 | Medallion topology: **one workspace, 3 lakehouses** (D33) | `lh_bronze` / `lh_silver` / `lh_gold`, all schema-enabled. Layer separation as items without the overhead of per-layer workspaces; gold stays a lakehouse for the ML path. Analytics workspace deferred. |
| 2026-12-04 | Workspace folders `bronze` / `silver` / `gold` / `ops` | Items grouped per layer. Folders are organizational only (no permission or GUID-reference change); `fabric-cicd` mirrors repo subfolders into workspace folders. |
| 2026-12-04 | `scripts/deploy.py` + CDF enabled for MLV incremental refresh | `fabric-cicd` create-or-update from `fabric/dataplatform/`; `Enable_Bronze_CDF` sets `delta.enableChangeDataFeed=true` on every `bronze_*` table (verified in `_delta_log`). |
| 2026-12-05 | CI on GitHub Actions (`.github/workflows/ci.yml`) | `ruff`, `mypy` and `pytest` on every pull request and `main` push with the committed `uv.lock`; no Azure/Fabric credentials, actions pinned to commit SHAs. |
| 2026-12-05 | Branch protection via ruleset `main: require CI` | Requires the `Lint, type-check and test` check on `main`; no approvals or bypass, so a single maintainer can merge after CI passes. |
| 2026-12-05 | Analytics consumer workspace `ws_analytics_dev` (D33) | Separate workspace + `ml/lh_analytics`; reads `lh_gold` by four-part reference without copying data; `Analytics_Smoke` and `Validate_Analytics` passed. |
| 2026-12-05 | Hourly 4-week (672-hour) forecast (#27, D40) | `AutoMLForecast` tuning, one `MLForecast` per family, hierarchical reconciliation (hour/day/week), conformal 85/90; `gold_predictions` in `lh_analytics`, exposed in `lh_gold` via a shortcut. |
| 2026-12-06 | Forecast Environment published on Runtime 2.0 | `Forecast_Environment` pins the Nixtla stack and the `fabric_forecast` wheel; the live publish takes ~7–9 minutes. |
| 2026-12-06 | Training smoke and registry | `Train_Forecast` selected `B_postcovid`/`xgb` (version 4) and wrote `forecast_calibration`; the full-budget run followed on 2026-12-07. |
| 2026-12-06 | Hourly serving and platform manifest | `Serve_Forecast` issued 880 rows, wrote `forecast_watermark`, exposed the `lh_gold` shortcut and the hourly schedule; `scripts/versions.py` snapshots the Fabric platform. |
| 2026-12-07 | Full-budget champion and calibration fix | `Train_Forecast` (`SMOKE=False`) selected `B_postcovid`/`lgb` (version 6) and rewrote `forecast_calibration` (5,376 rows); the calibration write casts to `float64` and uses `overwriteSchema=true` so the table survives model-family changes. |
| 2026-12-07 | Replay ledger and D9 fallback | `scripts/replay.py` defines the `(slice_id, service)` ledger, the status enum and the retry/quarantine rule; if the 31-day window cannot start by 2026-12-20, the remaining August slots run in one accelerated pass. |
| 2026-12-13 | August replay complete (#35) | `Prepare_Replay`/`Replay_Month` deployed with `gold_replay_ledger`/`watermark`/`clock`; accelerated pass **complete** 11,952/11,952 (2026-12-13); final serving watermark origin `2026-09-01 02:00` / `data_through 2026-08-31 23:00`; the schedule was disabled after completion. |
| 2026-12-07 | Status and guarded destroy wrappers | `scripts/status.py` reports workspace/items/runs/summary read-only; `scripts/destroy.py` needs the exact workspace name and `--yes`; the justfile exposes only implemented commands. |
| 2026-12-07 | 2011–2019 backfill descoped (D39) | It adds only total history, not the four-channel split, and saves ~20 GB on the trial. |
| 2026-12-18 | Shared tooling consolidation (#182) | `fabric_cli` is the single `fab` wrapper with timeout/retry for idempotent reads; month, capacity and interval helpers are shared; profile schedule/status paths come from `conf/<profile>.toml`; Environment publish logs elapsed time and rejects missing Environment folders. |
| 2026-12-18 | Canonical window + batched ingest live (#180/#110/#104) | Uploaded `conf/window.json` and current `ingest.json`/`silver.json`/`gold.json` to the three lakehouse `_config` folders; republished all 9 dataplatform notebooks from `feat/dataplatform-reliability` (PR #185); each `_config` lists `window.json`. |
| 2026-12-18 | Quality gates + config-derived sample live (#180/#105) | Uploaded updated `conf/ingest.json` (cast-null threshold) and `conf/silver.json` (validation sample/thresholds) to `lh_bronze`/`lh_silver` `_config`; republished all 9 dataplatform notebooks from `feat/dataplatform-quality-gates` (PR #186), including `Ingest_Bronze`, `Build_Silver` and `Validate_Silver`. |
| 2026-12-18 | Silver build ledger config + notebook live (#180/#100) | Uploaded `conf/silver.json` with ledger/reset settings to `lh_silver/Files/_config/silver.json`; republished all 9 dataplatform notebooks from `feat/dataplatform-silver-ledger` (PR #187). `silver_build_ledger` is created/updated by the next `Build_Silver` run. |
| 2026-12-18 | Dataplatform status + config upload live (#180/#108) | Ran `scripts/upload_configs.py` for both profiles (9 dataplatform files incl. reference, 1 analytics `forecast.json`; all verified via `fab ls`) and republished the 9 dataplatform + 5 analytics notebooks from `feat/dataplatform-status-upload` (PR #188). `status.py --profile dataplatform --json` now reports manifest, ingest, validations, replay ledger/watermark/clock state and counts live. |
| 2026-12-18 | Small-file control + Maintenance live (#180/#103) | Regenerated `fabric/dataplatform/parameter.yml` via `bootstrap.py` (includes Maintenance); uploaded all mapped configs/reference for both profiles; republished all 10 dataplatform notebooks (incl. `Maintenance`) and 5 analytics notebooks; republished `Forecast_Environment` (Full mode, 530.3s, elapsed logging verified); status live returns `NotFound`-absent optional maintenance summary as unknown. |
| 2026-12-18 | Analytics pushdown + tested orchestration live (#181/#119/#127) | Republished `Forecast_Environment` with the new `fabric_forecast.orchestration` wheel (411.6s) then the 5 analytics notebooks from `feat/analytics-epic-181`; bootstrap was not needed (no new items/parameterization); status analytics still reports workspace/items/serving summary. No jobs executed. |
| 2026-12-18 | CI, security and release gates (#183/#159/#158/#143) | `justfile` is portable (`sh` on Unix, `pwsh` on Windows) with an Ubuntu recipe-validation CI job; CI tests run on Python 3.12 and 3.13; `deploy-render.yml` is gated on a successful `CI` `workflow_run`; GitHub secret scanning, push protection, Dependabot alerts/security updates and the `main: require CI` ruleset requiring `Lint, type-check and test` plus `Secret scan` were verified read-only via API. |
| 2026-12-18 | Render workflow reactivated + image package fix (#194) | Re-enabled `deploy-render.yml` after #193; the Render image now copies `src/fabric_forecast` onto `PYTHONPATH=/app/src` because `scripts/dashboard.py` imports `fabric_forecast.intervals`; the workflow resumes its CI-gated automatic deploy. |
| 2026-12-18 | Notebooks minimal + shared logic (#191) | Moved all 168 notebook-local `def`/`class` declarations from the 15 Fabric notebooks into `src/fabric_forecast`; added `Dataplatform_Environment` and attached `Forecast_Environment` to all five analytics notebooks; `check_conventions.py` now rejects notebook-local definitions. |
| 2026-12-19 | #191 live Fabric rollout + smoke | Bootstrapped both profiles; published `Dataplatform_Environment` (Full, 413.3s) and `Forecast_Environment` with the updated wheel (Full, 531.5s); republished all 10 data-platform and 5 analytics notebooks; `Enable_Bronze_CDF` and `Analytics_Smoke` Fabric jobs completed. |
| 2026-12-19 | Render deploy rollback + stale readiness fix (#197) | A queued manual dispatch redeployed the pre-fix commit `cb4e180` over the fixed `16d01ed` and matched a stale readiness line; the gate now skips commits superseded by newer deployable `main` changes, includes `src/fabric_forecast/**` in the deploy paths, and the readiness check is scoped to the new deploy (`--start` + `RENDER_GIT_COMMIT` in the log line). Redeployed current `main` (`c13bcad`) with run 50497030003, readiness `status=ready category=ok`. |

## Environment layout (current)

```text
AGENTS.md           # agent conventions and hard rules
.github/            # issue/PR templates, CI (Python 3.12/3.13, justfile, gitleaks) and CI-gated Render deploy workflow
.gitignore
.gitattributes      # EOL normalization
.editorconfig       # editor defaults
.pre-commit-config.yaml
pyproject.toml      # uv project, requires-python >=3.12 (pinned to 3.12)
uv.lock             # committed lockfile
.python-version     # 3.12
.venv/              # local env (gitignored)
justfile            # portable POSIX sh / Windows pwsh; implemented: bootstrap | deploy | status | status-all | upload-configs | maintenance | destroy | destroy-all | versions | test | lint; pending: ingest | drill
conf/
  dataplatform.toml # capacity, workspace, folders, lakehouses, scheduling, dataplatform_status, uploads
  analytics.toml    # capacity, workspace, lakehouse, scheduling, status, uploads
  manifest.csv      # (service, year-month, url, size, etag, last_modified, status)
  window.json       # canonical ingestion window (start_month, end_month); uploaded to each _config
  ingest.json       # bronze ingester config (services, keep_landing, reset_tables, quality)
  silver.json       # silver config (services, target table, reset/ledger, validation sample/thresholds)
  gold.json         # gold builder config (services, horizon, D_max, reset flag)
  forecast.json     # forecast config (splits A/B/C, cv, selection, h=675, product_horizon=672)
  forecast-requirements.in    # direct forecast stack dependencies
  forecast-requirements.lock  # full export resolved for Linux x86_64, Python 3.13
  fabric-versions.json        # generated snapshot of Fabric platform versions
  reference/
    tlc_codes.csv           # (domain, service, code, label, source, as_of)
    taxi_zone_lookup.csv    # official LocationID -> Borough / Zone / service_zone
fabric/             # item definitions in Git format, one profile per workspace
  dataplatform/     # ws_dataplatform_dev profile
    parameter.yml   # generated by bootstrap.py; gitignored (workspace/lakehouse ids)
    bronze/
      Ingest_Bronze.Notebook/
    silver/
      Build_Silver.Notebook/
    gold/
      Build_Gold.Notebook/
    ops/
      Enable_Bronze_CDF.Notebook/
      Validate_Silver.Notebook/
      Validate_Gold.Notebook/
      Prepare_Replay.Notebook/
      Replay_Month.Notebook/
      Validate_Replay.Notebook/
      Maintenance.Notebook/
      Dataplatform_Environment.Environment/  # Runtime 2.0, minimal pandas/numpy + shared wheel
        .platform
        Libraries/PublicLibraries/environment.yml
        Libraries/CustomLibraries/        # built wheel, gitignored, staged by deploy.py
        Setting/Sparkcompute.yml
  analytics/        # ws_analytics_dev consumer profile
    parameter.yml   # generated by bootstrap.py; gitignored (workspace/lakehouse ids)
    ml/
      Analytics_Smoke.Notebook/
      Train_Forecast.Notebook/             # selection, final refit, MLflow registry
      Serve_Forecast.Notebook/             # hourly product job, watermark and predictions
      Monitor_Forecast.Notebook/           # R_k monitoring, alerts and promotion guards
      Forecast_Environment.Environment/   # Runtime 2.0, pinned Nixtla stack + wheel (all 5 analytics notebooks)
        .platform
        Libraries/PublicLibraries/environment.yml
        Libraries/CustomLibraries/        # built wheel, gitignored, staged by deploy.py
        Setting/Sparkcompute.yml
    ops/
      Validate_Analytics.Notebook/
src/
  fabric_forecast/  # shared forecast library, built into the pure-Python wheel
scripts/
  bootstrap.py      # workspace + folders + lakehouses + Files + parameter.yml (reads conf/<profile>.toml)
  deploy.py         # fabric-cicd create-or-update from fabric/<profile>/ (requires its parameter.yml)
  manifest.py       # regenerate conf/manifest.csv from conf/window.json (one HEAD per file)
  window_config.py  # load/validate the canonical ingestion window
  ingest_helpers.py # compatibility shim re-exporting fabric_forecast.ingest
  quality_helpers.py # compatibility shim re-exporting fabric_forecast.quality
  silver_ledger.py  # compatibility shim re-exporting fabric_forecast.silver
  gold_helpers.py   # compatibility shim re-exporting fabric_forecast.validation/timegrid
  replay.py         # compatibility shim re-exporting fabric_forecast.replay
  replay_split.py   # compatibility shim re-exporting fabric_forecast.replay_split
  replay_silver.py  # compatibility shim re-exporting fabric_forecast.replay_silver
  replay_gold.py    # compatibility shim re-exporting fabric_forecast.replay_gold
  atomic_io.py      # atomic writes for generated repository artifacts
  fabric_cli.py     # single fab wrapper (timeout, bounded read retries, JSON envelope)
  fabric_config.py  # profile paths and config-driven scheduling/status sections
  upload_configs.py # idempotent profile config/reference upload via fab cp -f
  maintenance.py    # start the Maintenance notebook (OPTIMIZE/VACUUM)
  maintenance_helpers.py # compatibility shim re-exporting fabric_forecast.maintenance
  month_utils.py    # compatibility shim re-exporting fabric_forecast.timegrid
  capacity_utils.py # deterministic Fabric capacity selection shared by scripts
  status.py         # read-only workspace/items/runs/serving summary (paths from conf)
  check_conventions.py  # AGENTS.md rules 8-9 and 15 docstring/annotation/minimal-notebook checker
  destroy.py        # guarded workspace teardown (exact name + --yes)
  destroy_all.py    # guarded Render + Fabric full teardown
  dashboard.py      # dashboard data contract over the SQL endpoint
  evaluate_intervals.py  # coverage/pinball report over gold_predictions + gold_demand_hourly
  ml_registry.py    # ensure the MLflow experiment/model live in ml/registry
  schedule_forecast.py  # hourly Serve_Forecast schedule
  versions.py       # Fabric platform version snapshot
app/
  streamlit_app.py  # external forecast dashboard (SQL endpoint, hour/day/week, 85/90 bands)
Dockerfile          # Render Docker image (Python 3.12, ODBC 18, app group + shared package)
.dockerignore       # excludes secrets, generated configs and non-runtime files
render.yaml         # Render free Docker web service Blueprint (#87)
.github/workflows/deploy-render.yml  # CI-gated pinned Render CLI deploy of the exact main commit
odd/
  tasks/            # ODD feature documents: analytics-consumer, analytics-serving-orchestration,
                    # august-replay, bug-sweep, bug-sweep-2026-12, ci-security-release, dashboard-refresh,
                    # dataplatform-profile, dataplatform-reliability, docs-consistency,
                    # full-teardown, gold-layer,
                    # hourly-forecast, interval-calibration, monitoring, render-deployment,
                    # shared-tooling, notebook-functions-refactor
tests/              # pytest (scripts, forecast library, notebooks, provisioning)
docs/               # documentation
  runbook.md        # this file
  nyc-tlc-dataset-notes.md      # dataset evidence: schemas, quality, baselines, graph
  architecture-decisions.md     # decision record
  fabric-item-deployment.md     # notebook .py format, fabric-cicd publishing, parameterization
  fabric-versions.md            # generated snapshot of Fabric platform versions
  interval-calibration.md       # origin-bootstrap prediction intervals
  conformal-cross-temporal.md   # manual cross-temporal conformal design sketch (not implemented)
  render-deployment.md          # Render dashboard deployment runbook
  process-diagram.md            # code-derived end-to-end process diagrams
  drills/                       # dated drill evidence records
```

## Setup from scratch (verified)

```powershell
# 1. Install the project environment (the forecast group is needed by the tests)
uv sync --frozen --group forecast

# 2. Authenticate (interactive web browser; uses the Fabric account)
uv run fab auth login

# 3. Confirm the tenant/workspaces
uv run fab ls

# 4. Discover the trial capacity
uv run fab api -X get capacities --json

# 5. Point the CLI at the trial capacity
uv run fab config set default_capacity "<trial-display-name>"

# 6. Create the workspace, the folders, the lakehouses, Files/_config and fabric/dataplatform/parameter.yml
uv run python scripts/bootstrap.py

# 7. Verify
uv run fab ls "ws_dataplatform_dev.Workspace" --json

# 8. Authenticate Azure CLI for fabric-cicd (separate from fab auth).
#    This tenant has no Azure subscriptions, so --allow-no-subscriptions is required.
winget install --id Microsoft.AzureCLI -e
az login --allow-no-subscriptions

# 9. Publish the Environment first, then the item definitions from Git (create-or-update).
#    The Environment must exist before notebooks because parameter.yml resolves its id
#    at publish time. A full Environment publish can take 20+ minutes.
uv run python scripts/deploy.py --profile dataplatform --types Environment
uv run python scripts/deploy.py --profile dataplatform --types Notebook

# 10. Upload the ingestion config to the bronze lakehouse.
#     fabric-cicd deploys item definitions, not Files/: this is a separate, idempotent copy.
uv run fab cp "conf/manifest.csv" "ws_dataplatform_dev.Workspace/bronze.Folder/lh_bronze.Lakehouse/Files/_config/manifest.csv" -f
uv run fab cp "conf/window.json" "ws_dataplatform_dev.Workspace/bronze.Folder/lh_bronze.Lakehouse/Files/_config/window.json" -f
uv run fab cp "conf/ingest.json"  "ws_dataplatform_dev.Workspace/bronze.Folder/lh_bronze.Lakehouse/Files/_config/ingest.json" -f

# 11. Upload the silver config to the silver lakehouse.
uv run fab cp "conf/window.json" "ws_dataplatform_dev.Workspace/silver.Folder/lh_silver.Lakehouse/Files/_config/window.json" -f
uv run fab cp "conf/silver.json"  "ws_dataplatform_dev.Workspace/silver.Folder/lh_silver.Lakehouse/Files/_config/silver.json" -f

# 12. Upload the gold config and reference data.
uv run fab cp "conf/window.json" "ws_dataplatform_dev.Workspace/gold.Folder/lh_gold.Lakehouse/Files/_config/window.json" -f
uv run fab cp "conf/gold.json" "ws_dataplatform_dev.Workspace/gold.Folder/lh_gold.Lakehouse/Files/_config/gold.json" -f
uv run fab cp "conf/reference/tlc_codes.csv" "ws_dataplatform_dev.Workspace/gold.Folder/lh_gold.Lakehouse/Files/reference/tlc_codes.csv" -f
uv run fab cp "conf/reference/taxi_zone_lookup.csv" "ws_dataplatform_dev.Workspace/gold.Folder/lh_gold.Lakehouse/Files/reference/taxi_zone_lookup.csv" -f

# 13. Install pre-commit hooks (once)
uv run pre-commit install
```

The analytics profile (`--profile analytics`) additionally creates `ml/registry` and pre-creates or
moves the MLflow `MLExperiment`/`MLModel` items there. The forecast path starts from the validated
gold layer: see [Forecast Environment](#forecast-environment-runtime-20),
[Training and registry](#training-and-registry-31) and [Hourly serving](#hourly-serving-32).

The bronze notebook reads `/lakehouse/default/Files/_config/manifest.csv`, `ingest.json`, and the
canonical `window.json`; a fresh workspace has none until step 10 runs. The silver notebooks read
`window.json` and `silver.json` from `lh_silver` after step 11. The gold notebooks read
`window.json` and `gold.json` from `lh_gold` and the reference CSVs from
`lh_gold/Files/reference/` after step 12. `conf/window.json` is the single source of truth for
`start_month`/`end_month`; upload the same file to every lakehouse `_config`.

**Required before deploy/run (verified 2026-12-18):** `window.json` must exist in each lakehouse
`Files/_config` before running `Ingest_Bronze`, `Build_Silver`, `Validate_Silver`, `Build_Gold`, or
`Validate_Gold`; those notebooks fail fast with `FileNotFoundError` if it is missing. `Build_Gold`
and `Validate_Gold` load `window.json` the same way, and validation derives the effective end month
(including a replay month present in silver) for its grid, sample-month reconciliation, expected
coverage, and daily replay-month check. `deploy.py`
publishes definitions only and does not upload runtime config files, so upload `conf/window.json`
and the current `ingest.json`/`silver.json`/`gold.json` first. On 2026-12-18 the three `_config`
folders were updated and all 9 dataplatform notebooks were republished from branch
`feat/dataplatform-reliability` (PR #185).

`bootstrap.py` creates the `Files/_config` directories, the
`Files/reference` directory in `lh_gold`, and the generated `fabric/dataplatform/parameter.yml`
(gitignored) with the current workspace and lakehouse ids; `deploy.py` requires that generated file.
Both scripts default to `--profile dataplatform`; the analytics consumer uses `--profile analytics`,
which reads `conf/analytics.toml` and `fabric/analytics/`. `fabric-cicd` deploys definitions, not
runtime files.

Spark reads lakehouse files with the **relative** path `Files/...` (see gotchas); Python `open` uses
`/lakehouse/default/Files/...`. The gold notebook uses `Files/reference/...` for the CSV reads.

The manual equivalent of step 6 (folders + schema-enabled lakehouses):

```powershell
uv run fab mkdir "ws_dataplatform_dev.Workspace" -P capacityName="<trial-display-name>" --json
uv run fab mkdir "ws_dataplatform_dev.Workspace/bronze.Folder" --json
uv run fab mkdir "ws_dataplatform_dev.Workspace/silver.Folder" --json
uv run fab mkdir "ws_dataplatform_dev.Workspace/gold.Folder"   --json
uv run fab mkdir "ws_dataplatform_dev.Workspace/ops.Folder"    --json
uv run fab mkdir "ws_dataplatform_dev.Workspace/bronze.Folder/lh_bronze.Lakehouse" -P enableSchemas=true --json
uv run fab mkdir "ws_dataplatform_dev.Workspace/silver.Folder/lh_silver.Lakehouse" -P enableSchemas=true --json
uv run fab mkdir "ws_dataplatform_dev.Workspace/gold.Folder/lh_gold.Lakehouse"     -P enableSchemas=true --json
```

## Analytics consumer workspace (D33)

`ws_analytics_dev` is a separate consumer workspace that reads `lh_gold` by four-part reference,
without copying data. Its lakehouse is `ml/lh_analytics` (schema-enabled, for ML artifacts only;
gold facts stay in `lh_gold`). The analytics notebooks are thin shared-wheel callers: each attaches
`Forecast_Environment` (Runtime 2.0 with the pinned Nixtla stack and the built `fabric_forecast`
wheel) and imports the shared library, and the consumer needs `conf/forecast.json` uploaded to
`lh_analytics/Files/_config/forecast.json`. The generated `fabric/analytics/parameter.yml`
rewrites each notebook's `environmentId`/`workspaceId`, so publish the Environment before the
notebooks. The five notebooks are `Analytics_Smoke`, `Validate_Analytics`, `Train_Forecast`,
`Serve_Forecast` and `Monitor_Forecast`.

```powershell
# Provision the workspace, the ml/ops folders, ml/lh_analytics, ml/registry and the parameter file.
uv run python scripts/bootstrap.py --profile analytics

# Publish the Environment first, then all analytics notebooks (smoke, validation, training,
# serving and monitoring).
uv run python scripts/deploy.py --profile analytics --types Environment
uv run python scripts/deploy.py --profile analytics --types Notebook

# Run the smoke (reads gold, writes analytics_smoke + summary.json), then the validation.
uv run fab job start "ws_analytics_dev.Workspace/ml.Folder/Analytics_Smoke.Notebook" --json
uv run fab job run-status "ws_analytics_dev.Workspace/ml.Folder/Analytics_Smoke.Notebook" --id <id> --json
uv run fab job start "ws_analytics_dev.Workspace/ops.Folder/Validate_Analytics.Notebook" --json
uv run fab job run-status "ws_analytics_dev.Workspace/ops.Folder/Validate_Analytics.Notebook" --id <id> --json
```

`bootstrap.py` validates that `source_workspace` exists and exposes `lh_gold` before writing the
parameter file. The smoke uses the DataFrame API (`spark.read.table`) for the cross-workspace read;
`Validate_Analytics` compares per-service and total counts against the live gold tables. Evidence:
[`docs/drills/2026-12-05-analytics-consumer.md`](drills/2026-12-05-analytics-consumer.md).

The forecast is implemented on top of this consumer workspace. `conf/forecast.json` is uploaded to
`lh_analytics/Files/_config/forecast.json`; the `gold_predictions` schema (grain, UTC/local columns,
variants, conformal intervals) is in #28. See the Environment, training and serving sections below.

## Forecast Environment (Runtime 2.0)

`ws_analytics_dev` reports Spark runtime **2.0** (Spark 4.1, Python **3.13**):
`uv run fab api -X get "workspaces/<id>/spark/settings" --json` returns
`environment.runtimeVersion = "2.0"`. The local `uv` environment stays on Python 3.12; the two are
declared separately.

The Environment item is `fabric/analytics/ml/Forecast_Environment.Environment/`:

- `Setting/Sparkcompute.yml` pins `runtime_version: 2.0`.
- `Libraries/PublicLibraries/environment.yml` pins the Nixtla stack with exact `==` versions
  (direct pins); the full transitive export is committed at `conf/forecast-requirements.lock`,
  resolved for Linux x86_64 / Python 3.13 with `uv pip compile`.
- `Libraries/CustomLibraries/*.whl` is the `fabric_forecast` wheel, built with `uv build`
  (`py3-none-any`) and **gitignored**. `scripts/deploy.py` builds and stages it whenever
  `Environment` is in `--types`.

`ws_dataplatform_dev` uses the matching `Dataplatform_Environment` item at
`fabric/dataplatform/ops/Dataplatform_Environment.Environment/` (Runtime 2.0, minimal shared
pandas/numpy public pins, same built `fabric_forecast` wheel). All ten data-platform notebooks
attach it; all five analytics notebooks attach `Forecast_Environment` through
`environment_items`. `Dataplatform_Environment` was published in Full mode on 2026-12-19 (413.3s);
`Forecast_Environment` was republished with the updated shared wheel the same day (531.5s). The
`Enable_Bronze_CDF` (Data Platform) and `Analytics_Smoke` Fabric jobs completed against the
published notebooks.

Publish the Environment (Full mode through the staging/publish API; can take 20+ minutes):

```powershell
uv run python scripts/deploy.py --profile dataplatform --types Environment
uv run python scripts/deploy.py --profile analytics --types Environment
```

The deploy waits for the Environment publish state before returning and logs when the publish
starts and finishes (with elapsed seconds). Keep this out of the fast notebook loop. A full
Environment publish can take 20+ minutes, so run it in a terminal or CI job whose timeout leaves
at least 30+ minutes of headroom and do not interrupt it; `deploy.py` refuses `--types Environment`
when no `*.Environment` item folder is staged. Verify the custom library from a notebook attached
to the Environment:
```python
import fabric_forecast

print(fabric_forecast.__version__)
```

Upload the forecast configuration (the notebook reads it from the lakehouse):

```powershell
uv run fab cp "conf/forecast.json" "ws_analytics_dev.Workspace/ml.Folder/lh_analytics.Lakehouse/Files/_config/forecast.json" -f
```

## Forecast core library (#30)

`src/fabric_forecast/` is the tested core; the notebooks stay thin orchestrators:

| Module | Responsibility |
|---|---|
| `__init__.py` | package metadata (`__version__ = "0.1.0"`) |
| `config.py` | load and validate `conf/forecast.json` (splits A/B/C, CV, selection, `raw_steps=675`, `product_horizon=672`) |
| `horizon.py` | `ForecastOrigin` (`H`, `f=H-3h`, `H+1`, 675) and `forecast_path` (predict 675, keep the last 672) |
| `series.py` | `gold_demand_hourly` → complete UTC hourly grid; New York calendar features; fall-back convention |
| `tune.py` | `AutoMLForecast` construction, conformal `PredictionIntervals`, tuned-config extraction |
| `train.py` | `fit_selection(train)` and `fit_final(train+val)`; never August |
| `select.py` | MASE per channel and WAPE per level |
| `reconcile.py` | cross-sectional and temporal reconciliation; legacy conformal and `origin_bootstrap_v1` intervals |
| `schema.py` | `gold_predictions` columns, target windows and validator |
| `job.py` | deterministic hourly pipeline (`forecast_path → reconcile → schema`) |
| `watermark.py` | `H = f + (D_max + 1)`, lag and lease |
| `orchestration.py` | notebook orchestration phases (selection, promotion, baseline/version handling, calibration/residual wiring, summaries) with narrow Spark/MLflow adapters and Spark pushdown reads |
| `monitoring.py` | `R_k` 24-hour windows, completeness/alerts and D22 guarded promotion |
| `intervals.py` | empirical coverage, width and pinball metrics with level/series/h/calendar grouping |
| `serving_store.py` | watermark lease MERGE, replay-clock read and partitioned `gold_predictions` writes |
| `analytics_checks.py` | analytics smoke and validation boundary checks |
| `ingest.py`, `ingest_spark.py` | bronze manifest/audit contracts and the Spark ingestion adapter |
| `silver.py`, `silver_spark.py` | silver canonical columns, build ledger, validation contracts and Spark build adapter |
| `quality.py` | silver quality gates, configured thresholds and cast-null drift checks |
| `gold_common.py`, `gold_build.py`, `gold_validate.py`, `gold_features.py` | gold config/path contracts, builder, validator and leakage-checked feature expressions |
| `cdf.py`, `cdf_spark.py` | Delta change-data-feed contracts and Spark adapters |
| `maintenance.py`, `maintenance_spark.py` | Delta `OPTIMIZE`/`VACUUM` plans and Spark maintenance adapter |
| `replay.py`, `replay_split.py`, `replay_prepare.py`, `replay_silver.py`, `replay_gold.py`, `replay_month.py`, `replay_validate.py` | replay ledger/lease planner, slot split and preparation, silver/gold slice writes, month orchestration and equivalence validation |
| `validation.py`, `timegrid.py` | identifier/path/config validators and New York calendar/DST/origin helpers |

The local test environment installs the same versions through the `forecast` dependency group:

```powershell
uv sync --group forecast
uv run pytest
```

Conformal intervals: the cross-sectional step uses `hierarchicalforecast` with a **held-out
calibration window** (actuals + fitted values), so the sampler is fitted on out-of-sample residuals.
The hourly interval is that cross-sectional conformal interval. `hierarchicalforecast` 1.5.3 rejects
`Y_df` for its temporal path, so the **day and week** intervals use a per-node split-conformal
half-width: the calibration residuals (`actual - fitted`) are summed over each 24 h / 168 h block,
taken absolute, and quantiled per series; the half-width is applied around the reconciled point.
When the calibration window is shorter than one block, the day/week interval falls back to the
summed-sample quantiles. The points stay coherent; `Bootstrap` remains out of scope for this legacy
path (the origin-bootstrap method below replaces it).

Origin-bootstrap intervals (#70): `conf/forecast.json` carries an `interval_calibration` block
(`method=origin_bootstrap_v1`, 104 weekly origins, refit every 13 weeks, 2000 samples, seed
20260801, min_origins 60, holdout 0.2). `Train_Forecast` runs the rolling-origin backtest
(`build_interval_residuals`), writes `forecast_interval_residuals` (partitioned by
`model_version`/`interval_method`) and `_train_log/interval_report.json` (an object with `gates`
and `rows`); the report groups coverage, width and pinball by
`series x level x h x hour_of_day x weekday_iso` and compares with the legacy fixed-width
baseline. The documented calibration gates (`evaluate_interval_gates`) are enforced before
promotion: overall coverage 85 in `0.82-0.88`, coverage 90 in `0.87-0.93`, overall pinball 85/90
at or below the legacy baseline, no `backoff` rows, buckets at the achievable floor above the
under-coverage floors, and at least `min(10, achievable h blocks)` distinct `width_85` values
per series x level (week needs 4, hour/day need 10 for the 672-hour horizon). The bucket floor
is `min(min_bucket_n, largest report bucket)` (at most the holdout origin count: 21 with the
104-origin/0.2 holdout), and the gate result reports `buckets_evaluated`. Gate booleans, failing
names and `buckets_evaluated` are recorded in the report and training summary; a failing gate
turns a would-be promotion into `retain` with reason `interval-gates`. The bootstrap interval path
skips the conformal sampler and does not read `forecast_calibration`. Promotion records
`interval_method` in the champion block; a retained candidate never overrides the serving
champion's method. `Train_Forecast` persists residuals under the effective serving version/method
(recalibrating the serving champion when a bootstrap champion is retained), and `Serve_Forecast`
reads `interval_method` from the champion block (legacy fallback for old summaries), loads the
residuals of the served version and passes them to `run_hourly_job`; `gold_predictions` gains no
new columns. Bounds are
marginal per node (not additive); coherence applies to the point forecasts and the simulated
paths. The method is live since 2026-12-16: `Train_Forecast` wrote 279,552 residuals (104 weekly
origins x 4 channels x 672 h) for serving version 3 and 6,330 report rows; the holdout passed the
overall coverage gates (85: 0.861, 90: 0.910) and pinball was below the legacy baseline (85: 1016
vs 1078, 90: 923 vs 964). Per series x level, yellow day/week over-cover slightly (cov85
0.910/0.893, cov90 0.946/0.964); the week level meets its level-aware 4-block width-variation
threshold. Recorded series-by-level coverage showed no bucket below the under-coverage floors.
`Serve_Forecast` reissued origin
`2026-09-01 06:00` with `interval_method=origin_bootstrap_v1` (3,520 rows, calibration_run_id
`41827ce9-dea3-44c4-b229-2bfa5b2aa368`); the legacy method remains selectable during migration.

Missing hours: `build_model_series` keeps the complete UTC grid for the public
forecast shape but flags every filled hour `is_dst_missing` (and the synthetic
fall-back hour `is_dst_fold`). Training, final refit, interval calibration,
monitoring and serving updates exclude flagged rows via `filter_for_metrics`;
the fold hour is never treated as demand. Per-series missing-hour counts are
logged in the training/serving summaries and `max_missing_hours` in
`conf/forecast.json` (24) raises a clear error when exceeded instead of
silently training on zeros.

## Version manifest

`scripts/versions.py` snapshots the live Fabric platform: capacity SKU/region, each workspace's
Spark runtime and pool, the configured Environment runtimes (`Dataplatform_Environment`,
`Forecast_Environment`) and the Runtime component matrix (Spark, Python, Java, Scala, Delta Lake,
OS). It writes `conf/fabric-versions.json` and `docs/fabric-versions.md`. Repository pins are
intentionally not duplicated; they live in `environment.yml`, `pyproject.toml` and `uv.lock`.
Rerun it after a Fabric runtime, capacity or workspace runtime change, and commit the diff:

```powershell
uv run python scripts/versions.py
uv run python scripts/versions.py --check
```

`--check` exits non-zero on drift; it requires an authenticated `fab` session and is not part of
CI. It compares the committed manifest against the live workspace and validates the snapshot's
provenance: a valid UTC `generated_at`, a matching SHA-256 `content_hash`, and a
`docs/fabric-versions.md` whose timestamp and rendered content match the JSON snapshot. Missing or
corrupt snapshot files also fail with a clear message.

## Training and registry (#31)

`Train_Forecast` runs in `ws_analytics_dev` with the `Forecast_Environment` attached. It reads
`gold_demand_hourly` by four-part reference, builds the UTC model series and:

1. tunes `AutoMLForecast` per scheme (`A_full`, `B_postcovid`) with the smoke or full budget;
2. reports per-family MASE per channel and WAPE per level on `val`, plus the reconciled selection
   score on `selection.primary_metric`;
3. refits the winning scheme/family on `train + val` (never August);
4. writes `forecast_monitoring_baseline` from the **out-of-sample** `val` windows (the model fitted
   on `train` predicting `val`), one median `R_k` per series;
5. registers the winning `MLForecast` as `demand`, evaluates the D22 promotion guards on the
   August holdout and promotes only on a win; otherwise the candidate stays in `Staging`;
6. evaluates the challenger once on August as a walk-forward (`update`, no refit) when August is
   available.

Tuning passes an explicit `AutoMLForecast.fit` loss derived from `selection.primary_metric` (#209):
`mase` minimizes the mean per-channel hourly MASE with the lag-168 naive train scale
(`mase_by_series`), and `wape` minimizes the city-total hourly WAPE (channels summed per timestamp).
The CV cadence uses `cv.step_size` (168, weekly origins). mlforecast has no CV mode switch: its
backtest is a rolling/expanding-origin split, so `cv.mode` is validated to `rolling` and any other
value is rejected. The unused `calibration_from_cv`/`rolling_origin_mase` helpers were removed.

`SMOKE = False` at the top of the notebook selects the full budget (`num_samples=40`,
`timeout=1200`, `n_windows=8`); set it to `True` for the smoke budget (`5`/`300`/`3`). The summary
is written to `lh_analytics/Files/_train_log/summary.json`; the final refit also writes the
held-out `forecast_calibration` table used by serving, but **only when the candidate is promoted**
(or on a bootstrap run): a staged candidate must not change the intervals of the serving model.
The summary keeps `champion` pointing at the model that serves, records the newly trained
`candidate`, the `promotion` decision (`action`, `reason`, `challenger_r`, `champion_r`,
`dm_pvalue`) and the previous `champion_prev`.

The notebook metadata carries an `environment` block with placeholder GUIDs; the generated
`parameter.yml` rewrites `environmentId` to `$items.Environment.<profile Environment>.$id`
(`Forecast_Environment` for analytics, `Dataplatform_Environment` for dataplatform) and
`workspaceId` to `$workspace.$id`, scoped to `environment_items`. Publish the Environment before
the notebook:

```powershell
uv run python scripts/deploy.py --profile analytics --types Environment
uv run python scripts/deploy.py --profile analytics --types Notebook
uv run fab job start "ws_analytics_dev.Workspace/ml.Folder/Train_Forecast.Notebook" --json
```

MLflow uses the Fabric-managed experiment `demand`; the registered model is `demand` with
the `@champion` alias as the logical name. Fabric returns **404** on the alias endpoint, so the
notebook falls back to the `Production` stage and records the physical `model_uri`. The experiment
and model items are kept in `ml/registry` by `bootstrap.py`/`scripts/ml_registry.py`. On a
promotion the previously serving version is moved to `Archived` and recorded as `champion_prev` in
the summary for a one-step rollback; a bootstrap run (no serving champion) promotes the first full
run.

**Live smoke and calibration (2026-12-06)**: the first job completed in ~17 min and registered
version 3; the calibration rerun completed and registered **version 4** with
`forecast_calibration` (5,376 rows). The champion is `B_postcovid`/`xgb` (`mase_mean=0.4527`,
`rolling_mase=0.3826`, WAPE hour/day/week `0.1404/0.0886/0.0828`). The explicit `lags=[24,168]`
candidate was evaluated but did not beat the tuned winner, so the selected feature space omits 168.
Load the champion with `models:/demand/Production` (or read `model_uri` from the summary).
August 2026 is available from the replay (completed 2026-12-13), so the full 672-hour
holdout window exists; the earlier pending note (16 rows) was resolved by the replay.

**Full-budget run (2026-12-07)**: the first attempt tuned a new champion (`B_postcovid`/`lgb`) but
failed at the final calibration write with `[DELTA_FAILED_TO_MERGE_FIELDS] Failed to merge fields
'y_hat' and 'y_hat'` — the winning family's `predict` dtype (XGBoost `float32` vs
LightGBM/ElasticNet `float64`) no longer matched the existing `forecast_calibration` schema, and
`mode("overwrite")` does not replace the schema by default. `build_calibration_frame` now casts
`y`/`y_hat` to `float64` and the notebook writes with `.option("overwriteSchema", "true")`. The
rerun after redeploying the Environment and the notebook completed: `status=ok`, champion
`B_postcovid`/`lgb` (version 6), `mase_mean=0.2268`, `rolling_mase=0.1436`, WAPE hour/day/week
`0.0913/0.0740/0.0733`, `load_check_rows=684`, `calibration_rows=5,376`; `Production` and the
calibration table now belong to the same champion. Evidence:
`lh_analytics/Files/_train_log/summary.json`.




## Hourly serving (#32)

`Serve_Forecast` runs the product job: read `gold_demand_hourly`, derive the latest finalized hour,
compute `H = f + 3h`, acquire the lease, load `models:/demand/Production`, update the champion
with the new hours, predict 675, keep the last 672, reconcile, validate and write
`gold_predictions` in `lh_analytics`. A second run for the same origin is skipped.

The live validation on 2026-12-06:

- Job `69ccc066-2dfa-43cf-b9a2-1fde6e13748b` Completed. Origin `2026-08-01 06:00`, data through
  `2026-08-01 03:00`; **880 rows** (840 hour + 35 day + 5 week) for 5 series; schema validated.
- `forecast_watermark` is `issued`; `lag_minutes=183896` and `lag_alert=true` because the replay
  (D9) has not run. The forecast lags instead of blocking.
- Rerun `e5861df9-e419-4afc-a3dd-0774ac3ca4b3` Completed as `skipped` (idempotent).
- `forecast_calibration` holds 5,376 held-out rows used for the reconciled conformal intervals.
- The unpacked OneLake shortcut `lh_gold/Tables/dbo/gold_predictions.Shortcut` is readable as
  `lh_gold.dbo.gold_predictions`; no copy.
- Negative XGBoost points and lower bounds are clamped at zero before the schema check.

Create the schedule (hourly, `Eastern Standard Time`, ending 2027-01-19 23:00, the last hour
before the D26 freeze on 2027-01-20):

```powershell
uv run python scripts/schedule_forecast.py --dry-run
uv run python scripts/schedule_forecast.py
```

Re-running the command is idempotent: it lists the item's schedule and updates the existing
schedule id with `fab job run-update` instead of creating a duplicate. Invalid intervals, reversed
dates and item/profile mismatches fail before any Fabric call.

The live schedule is `53134f26-9e24-4fd5-9497-efe0832d37e2`, enabled, `interval=60`. Create the
shortcut once (idempotent with `-f`):

```powershell
uv run fab mklink "ws_dataplatform_dev.Workspace/gold.Folder/lh_gold.Lakehouse/Tables/dbo/gold_predictions.Shortcut" --type oneLake --target "../../../../../ws_analytics_dev.Workspace/ml.Folder/lh_analytics.Lakehouse/Tables/dbo/gold_predictions" -f --json
```

## Forcing a serving reissue

The serving is idempotent per origin: once `forecast_watermark` marks an origin `issued`,
`Serve_Forecast` skips it. After a config, model or horizon change, force one reissue of the current
origin (run it when no scheduled run is active; the write deletes and reinserts the origin's
reconciled rows):

```powershell
uv run fab job start "ws_analytics_dev.Workspace/ml.Folder/Serve_Forecast.Notebook" --params "FORCE_REISSUE:bool=true" --json
```

`FORCE_REISSUE` defaults to `false`, so scheduled runs keep the idempotent behaviour. The retrain is
still required for the calibrated 4-week product; the force is for operations and visibility.
Verify with `scripts/status.py --profile analytics --json` (the `serving` summary carries `rows` and
`level_counts`) and the dashboard (`week` shows 4 points). If the CLI rejects the parameter type,
set `FORCE_REISSUE = True` in the notebook, redeploy, run, and set it back to `False`.

## Replay (#35)

August 2026 is not bulk-ingested; the 15-minute replay produces it (D9). `Replay_Month` is the
month-agnostic runner (August is the live month; July 2026 is the T4 target). The live dataplatform
items are:

- **`Prepare_Replay`** downloads the four official monthly files (or reuses `Files/_landing`),
  enriches them with the bronze metadata and writes one parquet folder per 15-minute slot under
  `Files/_replay/<service>/slice_label=YYYY-MM-DDTHHMM` (`MONTH`, `REPLAY_ROOT`; T4 uses
  `Files/_replay_july`). It writes `_replay_log/prepare_summary_<month>.json`.
- **`Replay_Month`** claims one `(slice_id, service)` from `gold_replay_ledger`, reads its chunk,
  canonicalizes it like `Build_Silver`, deletes+inserts the 15-minute silver range, writes the
  finalized gold hours (D25) and advances `gold_replay_watermark` and `gold_replay_clock`. Defaults:
  `MODE=accelerated`, `MAX_SLICES=500`; `MODE=slot` processes one slot and `TABLE_SUFFIX`/
  `REPLAY_ROOT` isolate test runs.

The ledger key is `(slice_id, service)`; statuses `pending|running|done|failed|missing|quarantined`;
each simulated slot is 15 minutes wide (`scripts/replay.py` `DEFAULT_SLICE_MINUTES = 15`) and the
replay ledger lease is 15 minutes (`DEFAULT_LEASE_MINUTES = 15`), a failed slice retries up to 3
attempts and is then quarantined. While a slice is processing, `process_row` sends an
ownership-guarded heartbeat (`renew_lease`/`renew_ledger`) that refreshes the row's `started_at`
before each stage and mutation, so an active slice is not reclaimed when its original lease
expires. The silver write rechecks that ownership before the delete and before the append: if
another run reclaimed the row, the previous owner aborts instead of appending duplicate rows. The
separate serving watermark lease in `forecast_watermark` is
120 minutes (`src/fabric_forecast/watermark.py::DEFAULT_LEASE_MINUTES` and
`Serve_Forecast.LEASE_MINUTES`). Gold is watermark-driven (only finalized hours, no zero-fill of the
future), an empty pre-split slot is an empty slice, and the plan ends at `2026-09-01 02:45` so
clock-only September slots finalize the last three August hours (21:00-23:00).

**Quarantined slices and stuck windows (S7/#219)**: a failed slice retries up to `RETRY_CAP`
attempts; once the cap is reached the row becomes `quarantined` and `next_actionable` skips it.
A quarantined row keeps the window incomplete and blocks gold from its local slot hour onward, so
the watermark never advances past a missing hour. The cycle summary reports `status: "partial"`,
`stuck: true`, `quarantined` and `quarantined_keys` (UTC `slice_id` plus `service`), and
`progress.json` carries the same stuck fields; `scripts/status.py --profile dataplatform --json`
exposes them under `replay.summary` / `replay.progress` (and `replay.ledger.counts.quarantined`).
Post-run validation still runs when rows are quarantined and returns `ok: false` with the
mismatched `missing` hours, `quarantined_keys` and an `incomplete_hours` range per affected
service.

To recover a stuck window:

1. Fix the root cause (inspect `failures` in `summary.json` and the source chunk under
   `Files/_replay/<service>/`).
2. Requeue the quarantined rows by running `Replay_Month` with
   `--params "REQUEUE_QUARANTINED:bool=true"`:

   ```powershell
   uv run fab job start "ws_dataplatform_dev.Workspace/ops.Folder/Replay_Month.Notebook" --params "REQUEUE_QUARANTINED:bool=true" --json
   ```

   The helper `fabric_forecast.replay_month.requeue_quarantined(spark, ledger_table=...)` is the
   programmatic equivalent. Both reset only `quarantined` rows to `pending` with `attempts = 0`
   and cleared timestamps/run id; the same cycle retries them. If the CLI rejects the parameter
   type, set `REQUEUE_QUARANTINED = True` in the notebook, redeploy, run, and set it back to
   `False`.
3. Re-run the normal cycle (or let the schedule fire). Gold resumes from the earliest unblocked
   hour and validation returns `ok: true` once the window is complete.

**Rename (2026-12-14, #71)**: the runner was renamed to `Replay_Month` (month-agnostic; code and
defaults unchanged) and deployed. The previous item and its disabled schedule `7845ecad` were
removed; recreate the schedule with `--item replay` only when the replay runs again.

**Serving watermark (S4)**: `forecast_watermark` has one row per origin `H = f + 3h`; it records
`data_through = f`, `issued_at`, `status`, `lag_minutes`, the lease, `clock_source` (`replay` or
`wall`) and `issued_wall_at` (wall-clock production time; older rows without these columns are
read as null and the dashboard falls back to `issued_at`). The running claim is a conditional
Delta MERGE on status/lease ownership and finalization requires the same `run_id`, so concurrent
runs cannot issue the same origin twice. It makes serving idempotent per origin: the next
`Serve_Forecast` derives `H` from the latest gold and skips an issued origin.
As the replay advances, the latest row moves; the final target is origin `2026-09-01 02:00` with
`data_through 2026-08-31 23:00`. The replay's own `gold_replay_watermark` is per service (the last
gold hour written) and `gold_replay_clock` is the simulated slot used by serving for lag.

**Schedule**: `scripts/schedule_forecast.py` defaults to 60 minutes for the hourly `serve`/`monitor`
schedules and 15 minutes for `replay` (the D9 live cadence); the scheduled item paths and supported
items come from each profile's `[scheduling]` section in `conf/<profile>.toml`. The actual
accelerated fallback pass ran
`uv run python scripts/schedule_forecast.py --profile dataplatform --item replay --interval 30
--start ... --end ...`, which created `7845ecad-ae35-4667-a29f-266c87dcef44` (enabled, every 30
min, end `2026-12-14`, up to 500 slices per fire); it was disabled after completion. While a batch
runs, the 15-minute ledger lease makes the fire a no-op (`_replay_log/blocked.json`);
`progress.json` updates every 25 rows and `summary.json` on completion.

**Live status (2026-12-13 08:24 UTC)**: the accelerated pass **completed** at **11,952/11,952** with
`failed=0`; the final serving watermark is origin `2026-09-01 02:00` local (`2026-09-01 06:00Z`) /
`data_through 2026-08-31 23:00` local (`2026-09-01 03:00Z`), `clock_source=replay`. The 30-minute
schedule `7845ecad` was disabled after completion to stop no-op sessions. Two replay jobs failed on
transient Fabric/Storage session errors (a 503 `ServerBusy` and a cancelled Spark session); the
ledger kept every row and the 15-minute lease resumed. Serve had 15 failed runs before the
common-channel-frontier fix; all post-fix runs are green. `Train_Forecast` backfilled the
`forecast_monitoring_baseline` and `Monitor_Forecast` is live on the hourly schedule (`ae2f96e6`).

**T4 result (2026-12-14)**: the full-month July equivalence is exact for yellow, fhv and fhvhv;
green differs by **one** row (`2026-07-01 03:00`, bulk `5` vs replay `4`). It is a TLC
**cross-month stray** (pickup `2026-07-01 03:21:24`, 222 s, 5.80) that lives in the **June** file, so
bulk stores it under `year_month=2026-06` while the July replay only sees the July file. `Build_Gold`
counts by `pickup_hour`, so bulk is correct. The same gap dropped valid August trips from the
completed replay (green 5 confirmed, yellow 38 at risk; fhv/fhvhv 0). **Fixed in code by #72**
(boundary strays in the pre-split + `year_month`-scoped silver delete); the ~43 dropped August trips
were restored live on 2026-12-14 (yellow 38, green 5), August gold was reconciled against silver
(0 mismatches), a targeted green T4 on 2026-07-01 (hours 00-03) is exact, and the fix is deployed. The
full-month T4 across all four services is an optional long run — see the cross-month stray gotcha and D20.

**Follow-up (done)**: the August holdout baseline and the `Monitor_Forecast` schedule are live
(2026-12-16); the `*_replay_test` / `*_t4_*` tables were dropped on 2026-12-15.

## Monitoring, retraining trigger and guarded promotion (#37)

`Monitor_Forecast` runs in `ws_analytics_dev` with the same `Forecast_Environment`. It reads the
hourly reconciled predictions (`gold_predictions`, latest `origin` per target hour) and the
finalized demand (`gold_demand_hourly`), rebuilds the UTC model series, attaches the lag-7 baseline
and computes, per series and non-overlapping 24-hour UTC window:

`R_k = sum |y - y_hat| / sum |y - y_lag7|`

The alert is evaluated **per series** (never summed across channels, D21): the total is
informational because it is coherent with the channels. Only the hourly level is alerted; a
day/week window holds one aggregate point and its `R_k` is noise. The threshold is
`(1 + delta) * r0` with `delta = 20 %` and `N = 3` consecutive windows, where `r0` is the median
`R_k` of the out-of-sample `val` windows stored in `forecast_monitoring_baseline` by the training
run and filtered by the serving `registered_version`.

An incomplete window (pipeline outage, or the current partial UTC day) is persisted with
`complete = false` and no `R_k`, raises a `dq_alert` with `dq_reason = incomplete-window`, and does
not break the consecutive streak or clear an alert from completed windows; it carries the streak and
alert state of the latest completed window. It is updated on each hourly run while
still incomplete and matures in place once the full 24 hours are observed; a completed row is
frozen. With no baseline for the serving version, the monitor still writes the windows (status
`baseline-missing`) and stays quiet. When the predictions and the finalized demand do not overlap
(a stale gold table), the run reports `no-windows` with both date ranges and still creates
`gold_monitoring` with its documented schema.

`gold_monitoring` columns: `series`, `level`, `window_start`, `window_end`, `hours`, `actual`,
`predicted`, `baseline`, `r_k`, `r0`, `threshold`, `breach`, `consecutive_breaches`, `alert`,
`complete`, `dq_alert`, `dq_reason`, `model_uri`, `run_id`, `created_at`; key
`(series, level, window_start)`. The MERGE inserts new windows and updates a matching row only
while the stored `complete` flag is false: the first-seen partial UTC-day row
(`complete = false`, null `r_k`) is replaced by the full-window row (`complete = true` with a valid
`r_k`), and completed rows are frozen so later runs never rewrite them. `retrain_requested` and
`alerts` in the summary derive from the latest completed window per series, so the trigger clears
when that completed window is clean; `dq_alerts` still reflects the latest window per series,
including a trailing incomplete one.
The run also writes `lh_analytics/Files/_monitor_log/summary.json` with the decision and the
triggering series/windows. The trigger is persisted, not dispatched: wiring the dispatch to
the challenger pipeline remains an open decision; #36 closed after the August evaluation completed
on 2026-12-15.

The hourly reads push their filters and column projections into Spark before `toPandas()` (#119):
`Serve_Forecast` filters `forecast_interval_residuals` by active `model_version`/`interval_method`
and selects only the bootstrap columns plus `run_id`; `Monitor_Forecast` applies the 35-day cutoff,
the 7-day lag-7 lookback, the channel series list, the level/variant predicates and column pruning
(logical version/interval handling stays in `fabric_forecast.orchestration`). The orchestration
phases for training, serving and monitoring live in `fabric_forecast.orchestration` with fake
Spark/MLflow adapter tests (#127); persisted schemas and interval/monitoring math are unchanged.

Schedule the monitor hourly (it is idempotent per window and cheap for a 35-day lookback):

```powershell
uv run python scripts/schedule_forecast.py --item monitor --dry-run
uv run python scripts/schedule_forecast.py --item monitor
```

**Guarded auto-promotion (D22)**: `Train_Forecast` keeps the serving champion unless the
challenger beats it on the unseen August holdout by `delta`, the Diebold-Mariano gain is
significant, the last promotion is at least 7 days old, and the interval calibration gates pass.
The comparison evaluates both models with the August walk-forward on the same windows and
averages per-channel losses (never sums). The walk-forward keeps the most recent origin for each
target hour (`keep="last"`); because overlapping origin horizons are collapsed into one target-hour
series, the DM and `R_k` windows are not independent across overlaps (recorded limitation).
Selection evaluates every configured `(scheme, family, reconciliation)` on reconciled validation
outputs, reports `primary_metric` at each configured level and ranks by their mean; the winner's
configuration is persisted in the summary/model metadata, the final champion is refitted from that
configuration on `train + val` without tuning again, and serving reads the selected reconciliation
method (falling back to `bottom_up` when metadata is absent). The old `rolling_origin_mase`
selection computation and the unused `calibration_from_cv` helper were removed (the tuning objective
and cadence are documented under Training and registry). If the training summary is lost while a
`Production` model exists, bootstrap promotion is refused as `production-without-summary`; it
promotes only when the registry has no Production model. Smoke runs and runs without a full holdout
never promote; the candidate stays in `Staging` and the summary keeps `champion` pointing at the
serving model. The fault-injection plan (D32) is covered
by `tests/test_forecast_monitoring.py`: transient dip and calendar one-offs do not trigger,
three consecutive windows do, an outage produces no false alarm and a data-quality rate raises a
separate alert. Live holdout validation completed on 2026-12-15: the full-budget candidate v4 was
retained by the D22 guards (Production stays `demand` v3); the 2026-12-16 rerun retained v5.

## Status, destroy and the justfile

Read-only status (human-readable by default; `--json` for machines):

```powershell
uv run python scripts/status.py --profile dataplatform
uv run python scripts/status.py --profile analytics --json
uv run python scripts/status.py --profile dataplatform --table-suffix _replay_test
```

`status` lists the workspace items, the scheduled serving runs and the last serving summary
(paths read from the profile's `[status]` section; the analytics profile points at
`lh_analytics/Files/_serve_log/summary.json`). For `--profile dataplatform` it additionally reports
manifest coverage of the canonical window, ingest summary/progress, latest silver/gold validation
results, replay ledger/watermark/clock table presence plus replay summary/progress, and silver/gold
lakehouse table/file-entry counts (all paths from `[dataplatform_status]`). Manifest coverage
derives its expected service channels from `conf/ingest.json` (`services`; empty or absent means
all four) rather than from manifest rows, so a service missing from the manifest is reported
incomplete. Replay table checks honor `TABLE_SUFFIX`: `--table-suffix <suffix>` (default
`$TABLE_SUFFIX`, empty for production) resolves and reports the suffixed
`gold_replay_ledger{suffix}`, `gold_replay_watermark{suffix}` and `gold_replay_clock{suffix}`
tables via `table_suffix` and the per-section table names. It never writes to Fabric; a genuinely
missing summary/validation is reported as unknown, while a Fabric/auth query
failure or malformed payload exits nonzero with the error instead of printing zero runs or an
unknown summary. `scripts/upload_configs.py` (or `just upload-configs`) uploads every file mapped
in the profile's `[uploads]` table with `fab cp ... -f`, so rerunning is idempotent.

## Delta maintenance and small-file control

`fabric/dataplatform/ops/Maintenance.Notebook/` runs `OPTIMIZE` then `VACUUM ... RETAIN 168 HOURS`
on `silver_trips`, `gold_demand_hourly` and the replay ledger/watermark/clock tables (override
`TABLES`, `RETENTION_HOURS >= 168`, `RUN_VACUUM`, or `DRY_RUN`). It records per-table `numFiles` and
`sizeInBytes` before/after in `lh_gold/Files/_maintenance_log/summary.json`; status dataplatform
surfaces that summary. Run it with `just maintenance` or
`uv run fab job start "ws_dataplatform_dev.Workspace/ops.Folder/Maintenance.Notebook" --json`.
`Prepare_Replay` now batches replay chunks into daily `slice_day` partitions (one file per service/
day instead of one per slot), while `Replay_Month` reads both old slot-partitioned and new day-
batched layouts and coalesces each silver/gold append; run Maintenance after a long replay to
compact the Delta files.

Teardown is separate from deploy and never runs implicitly. It requires the exact workspace name and
`--yes`; without `--yes` it prints the plan and exits 2. An absent workspace is a no-op. Destroy the
analytics consumer before the dataplatform workspace because it reads `lh_gold`:

```powershell
uv run python scripts/destroy.py --profile analytics --workspace ws_analytics_dev
uv run python scripts/destroy.py --profile analytics --workspace ws_analytics_dev --yes
uv run python scripts/destroy.py --profile dataplatform --workspace ws_dataplatform_dev --yes
```

`--clean-params` also removes the generated `fabric/<profile>/parameter.yml`. A disposable workspace
not in the profile TOML (a name containing a `_dev` token, for example the drill workspace) needs
`--allow-unlisted`; a production-looking unlisted name (for example `ws_prod`) is refused unless the
dedicated `--allow-production` override is also passed. Profile names are restricted to
`[a-z0-9_]+` and profile-derived paths stay under `conf/` and `fabric/`.

Full teardown before the Fabric trial expiration (`scripts/destroy_all.py`, issue #93) covers
Render and both Fabric workspaces in the safe order: disconnect the Render Blueprint (so it
cannot recreate the service), delete the Render web service, destroy the `analytics` workspace,
then `dataplatform`, and remove generated `parameter.yml` files. Dry-run is the default and
exits `2`; `--yes` executes. It never touches the Fabric capacity or the GitHub repository:

```powershell
$env:RENDER_API_KEY = "<Render API key with services/blueprints delete access>"
uv run python scripts/destroy_all.py                      # dry-run plan
uv run python scripts/destroy_all.py --yes                # irreversible: Render + Fabric
uv run python scripts/destroy_all.py --target fabric --yes   # Fabric only, no Render key
```

`--target render` is Render-only. A deleted `.onrender.com` slug is not reusable (Render
keeps it retired); run this before the trial freeze on 2027-01-20 if you want to tear down
cleanly rather than let services expire. It is never scheduled or run automatically.

`just` wraps the implemented commands. The `justfile` is portable: POSIX `sh` on Linux/macOS
(`set shell := ["sh", "-cu"]`), `pwsh` on Windows (`set windows-shell := ["pwsh", "-NoProfile",
"-Command"]`), shell-agnostic `uv run ...` recipe bodies and `quote()` on every argument. The Ubuntu
`Justfile recipes` CI job dry-runs every recipe and `tests/test_justfile.py` guards the platform
contract. `ingest` and `drill` wait for their scripts; `scripts/replay.py` is a shared ledger
helper, not a CLI recipe.

```powershell
just --list
just status analytics
just upload-configs dataplatform
just maintenance
just destroy dataplatform ws_dataplatform_dev -- --yes
just destroy-all -- --yes
```

Idempotent config/reference uploads can also be invoked directly:

```powershell
uv run python scripts/upload_configs.py --dry-run
uv run python scripts/upload_configs.py
uv run python scripts/upload_configs.py --profile analytics
```

## Forecast dashboard (external app)

The reconciled path is read from the Fabric SQL analytics endpoint by a Streamlit app
outside Fabric (D13). It is not part of the ML critical path and is not hosted in Fabric.

```powershell
uv sync --frozen --group app
$env:FABRIC_SQL_SERVER = "<workspace>.datawarehouse.fabric.microsoft.com"
$env:FABRIC_SQL_DATABASE = "lh_analytics"
$env:FABRIC_SQL_SCHEMA = "dbo"
# Optional, for actuals overlay and the Accuracy view:
$env:FABRIC_GOLD_SQL_SERVER = "<dataplatform-workspace>.datawarehouse.fabric.microsoft.com"
$env:FABRIC_GOLD_SQL_DATABASE = "lh_gold"
uv run streamlit run app/streamlit_app.py
```

`FABRIC_SQL_SCHEMA` defaults to `dbo`. `FABRIC_SQL_DRIVER` defaults to
`ODBC Driver 18 for SQL Server`. Authentication uses `DefaultAzureCredential` and a
`https://database.windows.net/.default` token; no secret is committed.

The refreshed dashboard is read-only and keeps the forecast chart as the focal point:

- **Toolbar and layout**: narrow Origin (UTC) selectbox, Level segmented control and Series pills
  in one left-aligned row, a compact metadata strip (origin, updated wall-clock time and clock
  source when a watermark is available) and a Refresh button that clears cached queries and
  disposes the SQLAlchemy pools so a fresh token is fetched per new connection. Engines set
  `pool_pre_ping=True` and `pool_recycle=1500` seconds. The theme lives in
  `.streamlit/config.toml`.
- **Forecast view**: hero Altair chart (560 px) with the point line, 85/90 bands, subtle midnight
  rules, unified tooltip and explicit legend; contextual KPI strip (total/peak/trough and 85% band
  width); collapsed data table with formatted values and CSV download. `Compare all series` shows
  the five series as small multiples, each on its own y domain, and overlays the selected
  comparison origin per series. `Compare with another origin` overlays a second recent origin and
  reports the point delta.
- **Actuals and accuracy**: when `FABRIC_GOLD_SQL_SERVER` / `FABRIC_GOLD_SQL_DATABASE` (or the
  primary endpoint) exposes `gold_demand_hourly`, the chart overlays actuals for target windows
  with observed overlap and the `Accuracy` view reports MAE, WAPE, coverage 85/90 and pinball
  85/90 with the same definitions as `scripts/evaluate_intervals.py`, plus per-series metrics and
  delta vs a comparison origin. Actuals failures are classified (missing configuration, endpoint,
  authentication, missing table, no overlap) with distinct sanitized guidance and a reference id;
  raw exception text and internal model/run identifiers are never rendered to visitors, and
  server logs record only the sanitized failure category, operation context and the same
  correlation reference, never raw exception text or tracebacks.
- **Time alignment**: Fabric stores the timezone-aware `target_start_local`/`target_end_local`
  columns as UTC instants in the SQL endpoint, while `gold_demand_hourly.pickup_hour` is naive
  New York wall time. `scripts/dashboard.py` re-derives local times from
  `target_start_utc`/`target_end_utc` and aggregates observed local hours into complete hourly
  buckets; only windows with every interior hour observed are overlaid. Every timestamp label
  declares its timezone: origin controls and watermark/monitoring tables use UTC, charts and
  tooltips use `America/New_York`.
- **Monitoring view**: reads `gold_monitoring` and `forecast_watermark` from the primary analytics
  endpoint. It scopes monitoring rows to the 35-day lookback from the latest window and derives
  alerts/counts from the latest window per series, shows per-series latest `R_k`/breach/alert/DQ
  state, and surfaces wall-clock issuance age/staleness independently of the stored replay lag
  (clock source and replay/legacy labeling included). Missing tables or endpoints render a clear
  sanitized unavailable state with a server-log reference.
- **Bounded queries**: `scripts/dashboard.py` pushes origin/series/level filters, the latest
  watermark row, and the monitoring lookback and display caps into SQL (dialect-aware `TOP` for
  SQL Server / `LIMIT` otherwise), so the SQL endpoint never transfers unbounded history for
  Python-side slicing.
- **Navigation and links**: `Forecast` (default), `Accuracy` and `Monitoring`; state is shareable
  through query parameters `origin`, `level`, `series`, `view` and optional `origin2`, with safe
  fallbacks for invalid values.
- **Snapshot compatibility**: the app keeps SQL imports lazy; the hosted snapshot path (#78) can
  reuse the `scripts/dashboard.py` DataFrame contract without the Azure/ODBC dependency.

If the primary endpoint or `gold_predictions` is missing, the app reports the error instead of
crashing. UI labels are English; numbers use the existing `1.234,5` format.

### Deploying the dashboard on Render (#87)

The dashboard is a free Render Docker web service declared in `render.yaml` (`plan: free`,
`region: virginia`, `runtime: docker`, `healthCheckPath: /_stcore/health`,
`autoDeployTrigger: off`). The image is built from the root `Dockerfile`, whose build inputs are
pinned: the Python base image by digest (tracked by Dependabot's `docker` ecosystem),
`msodbcsql18` by exact Microsoft package version, and `uv` by release SHA-256; `hatchling` is pinned
and the app dependency lower bounds match `uv.lock`. Because `scripts/dashboard.py` imports
`fabric_forecast.intervals`, the image copies `src/fabric_forecast` onto `PYTHONPATH=/app/src`
instead of installing the project (which would pull `fabric-cicd` into the dashboard image). GitHub
Actions (`.github/workflows/deploy-render.yml`) deploys the exact `main` commit through pinned
Render CLI v2.44.0 using GitHub secrets `RENDER_API_KEY` (Deploys: Run) and
`RENDER_SERVICE_ID`. The current live service is the canonical URL
`https://fabric-forecast-dashboard.onrender.com` (health path `/_stcore/health`). The deploy
workflow is active: it was re-enabled with `gh workflow enable deploy-render.yml` on 2026-12-18
and deploys after a successful `CI` run on `main`.

The deploy workflow is gated on CI: its automatic trigger is a completed `CI` `workflow_run` for a
push to `main`, and the `gate` job requires `conclusion == success`, `event == push`,
`head_branch == main` and the same repository, then checks the tested commit's changed paths
against the deploy paths (`app/**`, `scripts/dashboard.py`, `src/fabric_forecast/**`, `Dockerfile`,
`.dockerignore`, `render.yaml`, `.streamlit/config.toml`, `pyproject.toml`, `uv.lock`,
`.github/workflows/deploy-render.yml`). Manual dispatch on `main` also requires a completed
successful `CI` push run for the exact commit (verified through the GitHub API with `actions: read`).
The gate skips a commit that a newer `main` commit with deployable changes has superseded, so a
queued run cannot roll the service back to an older image (#197). The deploy job checks out and
deploys the gated commit (`needs.gate.outputs.commit`); a commit whose
CI failed cannot deploy. The workflow is active (re-enabled 2026-12-18).

The complete, reproducible, field-by-field procedure — Azure service principal and Fabric
workspace roles, exact Fabric SQL hosts, Render workspace/login/API key, Blueprint
`sync: false` env file, service ID, GitHub secrets, deploy trigger, secret rotation, duplicate
service/canonical URL cleanup and troubleshooting (including `AADSTS7000215` secret Value vs
Secret ID, Render 403 key scopes and the CLI binary-name bug) — is in
[`render-deployment.md`](render-deployment.md). Free tier limits (750 instance hours/month,
512 MB / 0.1 CPU, 15-minute spin-down), the Render `agents.md` guidance and the Fabric trial
expiry caveat (D26) are recorded there as well.

The container also runs a bounded SQL/authentication readiness probe (`app/readiness.py`,
`SELECT 1`) before Streamlit starts and logs a structured `dashboard readiness` line. On Render the
line ends with `commit=<RENDER_GIT_COMMIT>`, and the deploy workflow reads logs from the deploy start
timestamp (`--start`) and requires a line matching `status=ready category=ok` for the target commit
in addition to Render's `/_stcore/health` liveness check (#197); the probe categories and
troubleshooting are in `render-deployment.md`.

## Interval evaluation

`scripts/evaluate_intervals.py` measures empirical coverage and pinball loss for the 85/90
intervals. It joins `gold_predictions` with `gold_demand_hourly` in the `lh_gold` SQL endpoint
(the shortcut exposes the predictions) and reports the overall metrics and groups by level/series,
by horizon `h`, by `hour_of_day` and by `weekday_iso`.

```powershell
uv sync --frozen --group app
$env:FABRIC_GOLD_SQL_SERVER = "<dataplatform-host>.datawarehouse.fabric.microsoft.com"
$env:FABRIC_GOLD_SQL_DATABASE = "lh_gold"
uv run python scripts/evaluate_intervals.py
```

Coverage should be close to 85/90; much higher means the bands are conservative, lower means they
are too narrow. The live method is `origin_bootstrap_v1` (since 2026-12-16): its calibration
holdout report in `_train_log/interval_report.json` passed the overall gates (cov85 0.861 / cov90
0.910; pinball below legacy), with yellow day/week over-covering slightly. The legacy method
remains selectable. `scripts/evaluate_intervals.py` groups by level/series, `h`, `hour_of_day`
and `weekday_iso`; because the replay clock ends at `2026-09-01`, the newest live origin has no
future actuals yet, so live coverage is evaluated when later demand arrives.

## From zero to gold

The setup steps above end at a deployed workspace with the configs and reference data in place.
This is the ordered data path from empty lakehouses to the validated gold layer. The bulk path
stops at 2026-07; August 2026 is produced by the 15-minute replay (D8/D9).

1. **Bootstrap**: `uv run python scripts/bootstrap.py` creates the workspace, folders,
   schema-enabled lakehouses, `Files/_config` directories, `Files/reference` in `lh_gold`, and the
   generated `fabric/dataplatform/parameter.yml` with the current workspace and lakehouse ids. It
   defaults to `--profile dataplatform` (reads `conf/dataplatform.toml`).
2. **Deploy the Environment, then the notebooks**:
   ```powershell
   uv run python scripts/deploy.py --profile dataplatform --types Environment
   uv run python scripts/deploy.py --profile dataplatform --types Notebook
   ```
   The Environment is published first because the generated `parameter.yml` resolves
   `$items.Environment.Dataplatform_Environment.$id` at publish time. `deploy.py` requires
   `fabric/dataplatform/parameter.yml`; a fresh clone must run bootstrap first. Deploying
   definitions does not upload runtime files; step 3 uploads `window.json` before any job runs.
3. **Upload the configs and reference data** (bootstrap created the directories; the copies are
   idempotent):
   ```powershell
   uv run fab cp "conf/manifest.csv" "ws_dataplatform_dev.Workspace/bronze.Folder/lh_bronze.Lakehouse/Files/_config/manifest.csv" -f
   uv run fab cp "conf/window.json" "ws_dataplatform_dev.Workspace/bronze.Folder/lh_bronze.Lakehouse/Files/_config/window.json" -f
   uv run fab cp "conf/ingest.json"  "ws_dataplatform_dev.Workspace/bronze.Folder/lh_bronze.Lakehouse/Files/_config/ingest.json" -f
   uv run fab cp "conf/window.json" "ws_dataplatform_dev.Workspace/silver.Folder/lh_silver.Lakehouse/Files/_config/window.json" -f
   uv run fab cp "conf/silver.json"  "ws_dataplatform_dev.Workspace/silver.Folder/lh_silver.Lakehouse/Files/_config/silver.json" -f
   uv run fab cp "conf/window.json" "ws_dataplatform_dev.Workspace/gold.Folder/lh_gold.Lakehouse/Files/_config/window.json" -f
   uv run fab cp "conf/gold.json"    "ws_dataplatform_dev.Workspace/gold.Folder/lh_gold.Lakehouse/Files/_config/gold.json" -f
   uv run fab cp "conf/reference/tlc_codes.csv" "ws_dataplatform_dev.Workspace/gold.Folder/lh_gold.Lakehouse/Files/reference/tlc_codes.csv" -f
   uv run fab cp "conf/reference/taxi_zone_lookup.csv" "ws_dataplatform_dev.Workspace/gold.Folder/lh_gold.Lakehouse/Files/reference/taxi_zone_lookup.csv" -f
   ```
4. **Ingest bronze**:
   ```powershell
   uv run fab job start "ws_dataplatform_dev.Workspace/bronze.Folder/Ingest_Bronze.Notebook" --json
   uv run fab job run-status "ws_dataplatform_dev.Workspace/bronze.Folder/Ingest_Bronze.Notebook" --id <id> --json
   ```
   Monitor `lh_bronze/Files/_ingest_log/progress.json` and `bulk_summary.json`. The ingester
   enables CDF on every `bronze_<service>` table as it creates it, checks each partition with
   bounded reads, and persists each `bronze_ingest_log` audit row immediately as it finishes.
   The log is append-only, keyed by attempt (`batch_id`): failed attempts are written with
   `status='failed'` and a `reason`, a crash after a failed file keeps that row, and a failed
   rerun does not erase an earlier `status='present'` row for the same service-month. The schema
   (`LOG_COLUMNS`) is unchanged; older log tables missing columns have them added as empty strings
   on the next write, and skip checks use the latest `present` row's `ingested_at`/ETag.
5. **Build silver** (~61 minutes for 2019-02 → 2026-07):
   ```powershell
   uv run fab job start "ws_dataplatform_dev.Workspace/silver.Folder/Build_Silver.Notebook" --json
   uv run fab job run-status "ws_dataplatform_dev.Workspace/silver.Folder/Build_Silver.Notebook" --id <id> --json
   ```
   Monitor `lh_silver/Files/_silver_log/progress.json`; the final `summary.json` must show
   `processed: 90` and `failed: []`. `Build_Silver` keeps a `silver_build_ledger` row per
   `(service, year_month)` with the bronze fingerprint (`row_count:etag`), silver row count and
   `status` (`done`/`failed`); an unchanged `done` month with existing silver rows is skipped
   (`skipped` summary), a changed/missing month or a month listed in `conf/silver.json`
   `reset_months` is rebuilt, and `reset_table: true` drops the full target table. Ledger writes
   are one batch per run and failed months remain resumable.
6. **Validate silver** (~3 minutes):
   ```powershell
   uv run fab job start "ws_dataplatform_dev.Workspace/ops.Folder/Validate_Silver.Notebook" --json
   uv run fab job run-status "ws_dataplatform_dev.Workspace/ops.Folder/Validate_Silver.Notebook" --id <id> --json
   ```
   Check `lh_silver/Files/_validation/silver_validation.json`; `status` must be `passed`.
   `conf/silver.json` configures the validation sample (`sample_month=2026-07`,
   `duplicate_service=green`) and gates: validity `>= 0.95`, unknown-zone rate `<= 0.10`
   (pickup and dropoff), duplicate rate `<= 0.001`. `Validate_Silver` also reconciles replay
   silver with its source chunks and ledger: the ledger rows in scope must be `done` and chunk
   pickup-month counts must match silver, exposed as the `replay_reconciliation_ok` gate and the
   `replay` payload in `silver_validation.json` (the check is skipped when no replay ledger rows
   exist). `Build_Silver` also gates validity and unknown-zone rates per month before writing;
   `Ingest_Bronze` rejects cast-null drift above `ingest.json quality.max_cast_null_drift` (`0.01`).
7. **Build and validate gold (subset first, then full)**. Gold reads
   `lh_silver.dbo.silver_trips` and writes five tables in one full-overwrite pass.
   a. **Subset drill** (yellow + fhvhv, 2026-07): upload a subset `gold.json`:
      ```json
      {"services": ["yellow", "fhvhv"], "horizon_hours": 168, "d_max_hours": 2,
       "reset_tables": false}
      ```
      Set the drill window `{"start_month": "2026-07", "end_month": "2026-07"}` in
      `lh_gold/Files/_config/window.json`, run `Build_Gold`, then `Validate_Gold`, and check
      `lh_gold/Files/_validation/gold_validation.json`: `"status": "passed"`, with
      `dst.fold_hours_in_range = 0` (July has no transition; the 2026-11-01 fold is covered by the
      logic test) and `features.leakage.ok = true`. Restore the committed `conf/window.json` before
      the full run.
   b. **Full critical path**: upload the committed `conf/window.json` and `conf/gold.json`
      (2019-02 → 2026-07, all four services), rerun `Build_Gold`, then `Validate_Gold`:
      ```powershell
      uv run fab job start "ws_dataplatform_dev.Workspace/gold.Folder/Build_Gold.Notebook" --json
      uv run fab job run-status "ws_dataplatform_dev.Workspace/gold.Folder/Build_Gold.Notebook" --id <id> --json
      uv run fab job start "ws_dataplatform_dev.Workspace/ops.Folder/Validate_Gold.Notebook" --json
      uv run fab job run-status "ws_dataplatform_dev.Workspace/ops.Folder/Validate_Gold.Notebook" --id <id> --json
      ```
      The builder writes `lh_gold/Files/_gold_log/summary.json`; the validator reads the same
      `window.json` and writes `lh_gold/Files/_validation/gold_validation.json`, failing the job
      on any mismatch. When silver holds a replay month past the configured window end (for
      example August after the 2019-02 → 2026-07 window), validation extends the effective end
      month to that replay month, uses it as the hourly sample month and expected-coverage end,
      and reports the replay month in the daily reconciliation payload.
8. **End state**: `gold_code_lookup` (41), `gold_taxi_zone` (265), `gold_demand_hourly` (262,816),
   `gold_demand_daily` (10,952) and `gold_features` (1,830,528) for 2019-02 → 2026-07. Measured
   2026-12-05: full build ~4 minutes, full validation ~3.5 minutes; 0 reconciliation mismatches;
   28 fold rows (7 hours × 4 services); 0 spring-gap rows.

The clean 2026-07 subset drill on an isolated workspace is recorded in
[`drills/2026-12-05-gold-zero-to-gold.md`](drills/2026-12-05-gold-zero-to-gold.md).

The forecast path starts from the validated gold layer. Run `bootstrap.py --profile analytics`,
upload `conf/forecast.json` to `lh_analytics/Files/_config/`, publish the Environment and the
notebooks, then run `Train_Forecast` and `Serve_Forecast` (see the forecast sections above).

`Enable_Bronze_CDF` is only a maintenance notebook for tables that already exist or were created
outside the ingester. A fresh `Ingest_Bronze` already enables CDF through its internal `ensure_cdf`;
do not run `Enable_Bronze_CDF` as part of the from-zero sequence.

Before a full clean load, check the trial OneLake limit against the bronze + silver + gold footprint;
that open item is tracked in the decision record. The clean-workspace drill is the remaining
reproducibility gate.

### Rebuild gold only

Gold is a full overwrite of the configured grid and is safe to rebuild because silver and the
reference data are the source of truth. The builder extends the grid end to the latest
`year_month` present in silver, so replay-produced months (for example August 2026) are rebuilt
consistently instead of being wiped by the bulk grid; it also fails before writing when any
expected service-month is missing from silver (no zero-fill of uncovered coverage). The replay
keeps `gold_demand_daily` in sync for its affected dates. For a quick smoke test use the subset
config in step 7a; for a full rebuild use `conf/gold.json`. A stage switch for feature-only
rebuilds remains a documented follow-up.

## Quality tooling

- **ruff** — lint + format: `uv run ruff check .`, `uv run ruff format --check .` (CI), `uv run ruff format .` (write)
- **mypy** — type checking (pragmatic, non-strict): `uv run mypy scripts src tests`
- **conventions** — `uv run python scripts/check_conventions.py` enforces AGENTS.md rules 8-9
  (docstrings with Args/Returns and typed declarations) across `scripts/`, `src/`, `tests/`,
  `app/` and the notebooks, plus rule 15: `fabric/**/notebook-content.py` is a minimal Fabric
  serialization (parameters, imports, configuration, top-level calls) and may not declare any
  `def`, `async def` or `class`; extracted logic lives in `src/fabric_forecast` with offline tests.
  The checker runs in pre-commit, `just lint` and CI.
- **pytest** — tests: `uv run pytest` (install the forecast group first: `uv sync --frozen --group forecast`)
- **gitleaks** — secret scanning: the `gitleaks` pre-commit hook scans staged changes; CI scans the
  full history with `gitleaks-action` (pinned by commit SHA). A finding fails the check.
- **pip-audit** — dependency vulnerability audit: `uv run pip-audit` (project environment) and
  `uv run pip-audit -r conf/forecast-requirements.lock --disable-pip --no-deps` (Fabric runtime
  lock). Both run in CI. Two advisories have no patched release yet: Pillow 13.0.0
  (`CVE-2026-137940`, app/forecast transitive via Streamlit/Matplotlib) and LightGBM 4.7.0
  (`CVE-2026-92786`, forecast lock only); CI ignores exactly those two IDs until upstream releases
  a fix, and Dependabot alerts track the patched versions so the ignores can be removed.
- **Dependabot** — monthly `uv`, `github-actions` and `docker` updates in `.github/dependabot.yml`.
  The Docker ecosystem ignores Python minor/major bumps (only 3.12 patch/digest updates), and `uv`
  ignores the pinned forecast-mirror packages (`hierarchicalforecast`, `mlforecast`, `numpy`,
  `pandas`, `scikit-learn`, `scipy`) until the Fabric Environment is deliberately updated.
- **pre-commit** — runs ruff, check_conventions, gitleaks and hygiene hooks and blocks commits to `main`/`master`
- **CI** — `.github/workflows/ci.yml` runs `uv sync --frozen --group forecast`, ruff check/format,
  check_conventions, mypy, pytest and the dependency audit on every pull request and `main` push.
  The required `Lint, type-check and test` check stays on Python 3.12; a `Test (Python 3.12)`
  / `Test (Python 3.13)` matrix (job `tests`) runs the full suite on both versions. A `Justfile
  recipes (Ubuntu)` job installs pinned `just` 1.59.0 and dry-runs every recipe; an `App dependency
  tests` job syncs `uv sync --frozen --group app` and runs the dashboard/Streamlit tests without the
  forecast group; a `Secret scan` job covers the full history. It needs no Azure/Fabric credentials.
- Config: `pyproject.toml` (`[tool.ruff]`, `[tool.mypy]`, `[tool.pytest.ini_options]`) and `.pre-commit-config.yaml`.
- `fabric/` is linted by ruff with per-file ignores (injected `spark`, the notebook metadata docstring,
  runtime-sensitive `datetime.UTC`); mypy still excludes it.

### Enforced GitHub security settings (verified 2026-12-18)

These repository settings are enforced on `emiliodavola/end-to-end-fabric-ml` (they are not expressed
in Git; verification was read-only, without mutating settings):

- **Secret scanning** — enabled (`security_and_analysis.secret_scanning.status == "enabled"`).
- **Push protection** — enabled
  (`security_and_analysis.secret_scanning_push_protection.status == "enabled"`).
- **Dependabot alerts** — enabled (`GET /repos/<owner>/<repo>/vulnerability-alerts` returns HTTP 204).
- **Dependabot security updates** — enabled (`automated-security-fixes` returns
  `{"enabled": true, "paused": false}`).
- **Ruleset `main: require CI`** — id `28824092`, enforcement `active`, requires both
  `Lint, type-check and test` and `Secret scan` on `main` (no bypass actors, no required approvals).

Read-only evidence commands:

```bash
gh api repos/emiliodavola/end-to-end-fabric-ml --jq '.security_and_analysis'
gh api repos/emiliodavola/end-to-end-fabric-ml/vulnerability-alerts
gh api repos/emiliodavola/end-to-end-fabric-ml/automated-security-fixes
gh api repos/emiliodavola/end-to-end-fabric-ml/rulesets/28824092
```

The Render deploy workflow is active (re-enabled 2026-12-18); see the Render section above.

## Gotchas / lessons

- **`uvx fab` is wrong.** The PyPI package is `ms-fabric-cli`; `uvx fab` resolves to an unrelated
  package with no executable. Use `uv run fab` (pinned) or `uvx --from ms-fabric-cli fab`.
- **gitleaks scans Git history.** A secret removed in a later commit is still exposed; rotate it and
  rewrite history if it was real. The committed Fabric trial identifiers are not credentials and are
  kept by decision (D38).
- **`fab mkdir <workspace>` needs a capacity.** Without `default_capacity` (or `-P capacityName=`),
  it fails with `InvalidInput`. A new workspace is not assigned to a capacity automatically.
- **`default_capacity` is user-level config**, not repo state. For reproducible scripts, pass
  `-P capacityName=<name>` explicitly instead of relying on the local config.
- **"My workspace.Personal" is not a Fabric workspace.** It is the personal workspace; it is not on
  a capacity and cannot host Fabric items. Always create a workspace assigned to a capacity.
- **The Fabric trial is per-user.** It does not require a tenant admin role; it requires the tenant
  setting "Users can try Microsoft Fabric paid features" to be enabled. No admin role was needed.
- **Azure student signup gotcha.** Sign in with a personal Microsoft account and use the school
  email only for verification. Signing in with the university account puts the subscription in the
  school tenant where the user is not admin.
- **uv may pick a newer system Python.** `uv init` used the system 3.14 until `uv python pin 3.12`
  was applied.
- **Two capacities exist in the tenant.** `FTL64` (trial, used here) and `PP3`
  ("Premium Per User - Reserved", unused).
- **A REST-created lakehouse is not schema-enabled by default.** `fab mkdir` (and
  `POST /lakehouses`) create a non-schema lakehouse unless `-P enableSchemas=true` is passed.
  Fabric cannot enable schemas in place, so a lakehouse created without it must be recreated
  (empty) before use. `scripts/bootstrap.py` detects this and prints the exact command instead of
  deleting anything.
- **`capacity = "auto"` is deterministic.** It resolves only when exactly one `FTL*`/`F*`
  capacity exists; with several it errors and asks for `FABRIC_CAPACITY` or an explicit
  `capacity` in `conf/dataplatform.toml`. `PP3` is not a Fabric capacity, so auto still resolves to
  `FTL64` — but the explicit pin is preferred.
- **Workspace rename without a console.** `fab set -q displayName` prompts interactively and fails
  headless; use `fab api -X patch workspaces/{id} -i <json-file>`.
- **Moving an item into a folder.** `fab mv` does not support same-workspace moves into a folder
  (`UnsupportedCommand`). Use the REST Move Item API:
  `POST /v1/workspaces/{wsId}/items/{itemId}/move` with `{"targetFolderId": "<folderId>"}`. Child
  items (e.g. the lakehouse SQL endpoint) move with the parent. `fab exists` is the reliable way to
  test for a folder.
- **`rg` skips `.venv`** because it is gitignored; use `rg -uu` when inspecting installed packages.
- **In a schema-enabled lakehouse, `Tables` lists schemas, not tables**; tables live under
  `Tables/<schema>` (e.g. `Tables/dbo/bronze_yellow`).
- **`fab job run` does not return notebook stdout**; write a result to `Files/` and fetch it with
  `fab cp "<ws>/<lh>.Lakehouse/Files/<path>" "<local>"`. The Job Scheduler API is the same: it
  returns `status`/`failureReason` but no stdout, and `exitValue` was not surfaced even with
  `mssparkutils.notebook.exit`.
- **`fab auth login` is not an Azure credential.** `fabric-cicd` needs an azure-core
  `TokenCredential`; `scripts/deploy.py` uses `DefaultAzureCredential` (Azure CLI session, a service
  principal in `AZURE_*`, or managed identity). The `fab` session does not travel to `fabric-cicd`.
- **Tenant without subscriptions.** `az login` fails with "No subscriptions found"; use
  `az login --allow-no-subscriptions`. After `winget install Microsoft.AzureCLI`, the current shell
  may not see `az` yet: restart it, prepend
  `C:\Program Files\Microsoft SDKs\Azure\CLI2\wbin` to `PATH`, or let `scripts/deploy.py` prepend the
  default directory automatically.
- **Bronze schema drift.** Services change columns/types across months (fhv `PUlocationID`
  type/nullability in 2019-05/06, yellow `airport_fee`/`Airport_fee`, 2025 `cbd_congestion_fee`).
  A column that is all-null in the first ingested month is written as `void` (NullType); a later
  month with a concrete type then fails with `cast(... as void)`. The ingester drops `void` columns
  when it creates a table and never casts to `void`; `reset_tables` recreates an affected table.
  It also aligns each write to the table's existing schema (cast + nulls) and enables Delta schema
  evolution; otherwise Delta fails with `DELTA_FAILED_TO_MERGE_FIELDS`.
- **The repository keeps the Fabric Git-format `notebook-content.py`**, not `.ipynb`. `.ipynb` is
  a temporary `fab import` artifact and is gitignored.
- **`bronze_file` and `bronze_ingest_log` are not silver inputs.** `bronze_file` is the legacy yellow
  2026-07 slice (already present in `bronze_yellow`) and `bronze_ingest_log` is operational metadata.
  Silver reads only the four `bronze_<service>` tables; iterating `Tables/dbo/*` would double-count.
- **`Files/_config/` is not deployed by `fabric-cicd`.** `fabric-cicd` deploys item definitions, not
  runtime files. Bootstrap creates the `Files/_config` directories; the bronze notebook reads
  `manifest.csv` and `ingest.json` from the lakehouse `Files/_config/`; upload them with `fab cp`
  (setup steps 10-11), or a fresh workspace cannot ingest.
- **Reference code dictionaries are committed reference data, not raw data.** `conf/reference/`
  holds the TLC code labels and the taxi-zone lookup. Silver keeps the raw codes; gold joins the
  labels. When a gold notebook reads them, upload them to `Files/reference/` with `fab cp` (same
  pattern as `Files/_config`).
- **`fabric/<profile>/parameter.yml` is generated, not committed.** `bootstrap.py` writes it with
  the current workspace and lakehouse ids; `deploy.py` requires it. Rerun bootstrap after recreating
  the workspace. `fabric-cicd` resolves `$items` only for repository items, so the generated file
  uses static ids instead of `$items.Lakehouse...`. The analytics profile writes
  `fabric/analytics/parameter.yml` and scopes the rules to its analytics notebooks.
- **The analytics smoke reads gold cross-workspace.** `Analytics_Smoke` uses the DataFrame API
  (`spark.read.table("ws_dataplatform_dev.lh_gold.dbo.<table>")`) from `ws_analytics_dev`; it does
  not copy data and does not need a shortcut. `Validate_Analytics` compares the `analytics_smoke`
  counts with the live gold tables.
- **`__pycache__` inside a Fabric item folder breaks the deploy.** `fabric-cicd` publishes every file
  in the item folder; a cache left by local compilation fails with `definition parts with empty
  payload`. `scripts/deploy.py` removes `__pycache__` and `*.pyc` under the profile root before publishing,
  and a test guards the tree.
- **`Build_Silver` takes about an hour.** Run it as a Fabric job (`fab job start ...`), not from the
  interactive notebook UI, and do not run two builds concurrently: both target `silver_trips`.
- **Spark reads lakehouse files with the relative path `Files/...`.** A `spark.read.csv` on
  `/lakehouse/default/Files/reference/tlc_codes.csv` failed with an ABFS `HEAD 400` on OneLake;
  `Files/reference/tlc_codes.csv` (relative to the default lakehouse) works. Python `open` keeps
  using `/lakehouse/default/Files/...`.
- **Runtime JSON artifacts are written atomically and validated on read.** Summaries, progress,
  validation, maintenance, replay and gold JSON under lakehouse `Files/` use
  `fabric_forecast.atomic_io`: a same-directory temporary file plus `os.replace`, UTF-8 with
  `ensure_ascii=False`. Readers validate the JSON object shape and raise a classified
  `JsonArtifactError` for truncated, corrupt or wrongly shaped files; `status` reports that as a
  clear nonzero error. Same-directory temporary files keep the rename on the same mount so
  `os.replace` is an atomic rename on Fabric Files (OneLake FUSE); if `os.replace` is unsupported
  or refused, the write raises `OSError`, leaves the target untouched and removes the temporary
  file, so rerunning is safe (never fall back to in-place truncation).
- **Gold timestamps are already New York wall time.** `Build_Gold` and `Validate_Gold` pin
  `spark.sql.session.timeZone = UTC` so Spark does not re-convert the naive labels, and compute the
  US DST transitions with the deterministic rule. Never call `to_utc_timestamp` /
  `from_utc_timestamp`: the data has no UTC offset and converting would shift every hour.
- **DST at the gold grain.** Spring-forward 02:00 hours do not exist, so the grid omits the eight
  in-range slots; the daily table records `hour_slots = 23` on those days. Fall-back 01:00 occurs
  twice under the same naive label, so the grid keeps one merged row flagged `is_dst_fold`; metrics
  and training/serving frames exclude flagged synthetic rows. The 2026-11-01 fold is checked by the
  validator's logic test, not by data (the bulk build stops at 2026-07). The replay slot planner
  fails fast with a clear error when a requested replay window crosses a DST transition instead of
  duplicating or skipping UTC instants.
- **Gold is a full overwrite and is cheap to rebuild.** The expensive part is the one-time hourly
  aggregation over `silver_trips` (~4 minutes for the full critical path); `gold_features` alone is
  a window over the 262k-row hourly table. A future stage switch can rebuild only features from the
  persisted `gold_demand_hourly`.
- **Validation failures preserve their details.** `Validate_Gold` writes
  `gold_validation.json` with per-check counts before it raises; on failure the payload carries a
  `details` object. It loads `window.json` like `Build_Gold` and extends the effective end month to
  the latest replay month in silver, so the hourly reconciliation filter, sample month and expected
  coverage include that replay month; the daily check also reports the replay month explicitly.
  The hourly reconciliation mirrors the builder's `year_month` range, so stray trips in an adjacent
  month partition are not double-counted or missed. Callers that omit `window.json` and have no
  legacy month keys in `gold.json` fall back to the default months with a `RuntimeWarning`.
- **Fabric MLflow creates `MLExperiment`/`MLModel` at the workspace root.** `bootstrap.py` reads the
  `[ml]` block and creates or moves them into `ml/registry` (`scripts/ml_registry.py`). `fab mkdir`
  can create an ML item directly in a nested folder; `fab mv` does not support ML items, so the
  move uses `POST /v1/workspaces/{wsId}/items/{itemId}/move`.
- **Model aliases are unavailable in Fabric MLflow.** The alias endpoint returns 404. The training
  notebook attempts `@champion`, then falls back to the `Production` stage and records the physical
  `model_uri` (`models:/demand/Production`); `@champion` remains the logical name.
- **`fab mklink` needs `-f` headless.** Without `-f` the CLI looks for a Windows console and fails;
  the OneLake shortcut is created with `--type oneLake --target <relative path> -f`.
- **`forecast_calibration` is a serving dependency.** The training notebook writes the held-out
  8-week calibration frame; `Serve_Forecast` reads it for the reconciled conformal intervals. A
  missing or empty table fails the serving job before writing predictions.
- **`forecast_calibration` schema drifts across model families.** `predict()` returns `float32`
  (XGBoost) or `float64` (LightGBM/ElasticNet); `mode("overwrite")` does not replace the Delta
  schema, so a family change on a full-budget run failed with `DELTA_FAILED_TO_MERGE_FIELDS`.
  `build_calibration_frame` casts `y`/`y_hat` to `float64` and the notebook writes with
  `overwriteSchema=true`, keeping the table schema stable across champions.
- **Negative XGBoost points are clamped at zero.** The schema validator rejects negative counts;
  `reconcile.py` clips points, `base_y_hat` and lower bounds at zero (and keeps the interval
  ordering) before the check.
- **A stale gold table makes the forecast lag.** Serving derives `H = f + 3h` from the last
  finalized gold hour, records `lag_minutes` in `forecast_watermark` and reports `lag_alert` in the
  serving summary; it never blocks on the replay. The 2026-12-06 live run had `lag_minutes=183896`
  because August was not replayed.
- **Serving uses the common channel frontier.** The origin is the **minimum of the per-series last
  finalized hours**, not the global maximum: a channel lagging one hour behind (a replay retry or a
  transient failure) would otherwise build a path before the origin and fail
  `_validate_product_window` (`series '...' starts at ..., expected ...`). The notebook truncates the
  series to the common hour and the next runs catch up. The 2026-12-11 audit found 14 failed Serve
  runs (of 128) from the global-max version; the fix is `series.common_last_finalized`.
- **Cross-month strays are handled by the replay since #72.** A monthly file carries rows outside its
  month (the July 2026 green file even has 2008 rows and August pickups), and `Build_Gold` counts by
  `pickup_hour` over a `year_month` range, so a stray in the June file with a July pickup belongs to
  July. `Prepare_Replay` now reads the replay month **and the previous month's file**, keeps the rows
  whose pickup falls in the replay month and tags each with its **source file's** `year_month` and
  provenance (`_source_url`, `_etag`, `_ingested_at`), so the pre-split is pickup-month complete and
  boundary strays keep their own file's provenance; `Replay_Month.write_silver` scopes the `DELETE`
  to the `year_month` values it re-inserts, so a foreign-month stray is neither deleted nor lost.
  The **next** month's file is deliberately not read: TLC publishes it only after the replay month
  has ended, so requiring it would block preparation on a file that does not exist yet, and strays
  in that future file are excluded by policy (#228). Merged in #73 and deployed to Fabric on
  2026-12-14; the ~43 dropped August trips were restored live (yellow 38, green 5), August gold was
  reconciled against silver (0 mismatches) and the targeted green T4 is exact. The full-month T4
  across all four services remains an optional long run (D20).
- **`SMOKE` is a notebook constant.** The committed notebook has `SMOKE = False` (full budget:
  40 trials/1200 s/8 windows); set it to `True` for the ~17-minute smoke and redeploy the notebook.
  The full run can take hours and, from #37 on, promotes only through the D22 guards.
- **`r0` is calibrated out of sample.** The baseline is the median `R_k` of the `val` windows of a
  model fitted on `train`; computing `R_k` on `val` with the final `train + val` model would be
  optimistic. The baseline is keyed by `registered_version`, so a staged candidate does not change
  the threshold of the serving champion.
- **A staged candidate never replaces the serving model.** `Serve_Forecast` resolves the champion
  from `summary.json`; the training summary keeps `champion` at the serving version and records the
  candidate and the decision separately. Do not point `champion` at a `Staging` version, and do not
  rewrite `forecast_calibration` for a candidate that is not serving: the conformal intervals must
  belong to the same model that issues the forecast.
- **Monitoring must not alert on missing hours.** A window with fewer than 24 rows is incomplete:
  it has no `R_k`, breaks the consecutive count and raises a completeness signal, so a pipeline
  outage never looks like model degradation.

## Trial storage, freeze and backfill

- **Trial cap**: the Fabric trial includes up to **1 TB of OneLake storage**
  ([Microsoft Learn](https://learn.microsoft.com/fabric/fundamentals/fabric-trial)). Treat it as the
  hard budget; the critical path plus replay slices is ~2× the ~50 GB raw set.
- **Measurement**: `scripts/status.py` reports items and the serving summary, not bytes. Measure the
  footprint with `fab ls -l` on each lakehouse `Tables`/`Files` (verify the size column) before the
  replay and after the last August cycle, and record both numbers here. If the CLI does not expose
  sizes, use the Fabric REST API; the portal is not a required step.
- **Freeze/expiry**: internal freeze **2027-01-20** (D26), trial expiry **~2027-01-25**. The hourly
  schedule ends 2027-01-19 23:00. After expiry, workspaces revert to Pro, non-Power BI items go
  inactive, content survives 7 days, and reactivation needs a paid F/P capacity.
- **Export before the freeze**: final report, manifest, small gold tables and the MLflow run metadata.
- **Backfill**: the 2011–2019 backfill is **descoped** (D39); do not ingest it.

## Verified milestones

- [x] Fabric trial active (64 CU, expires ~2027-01-25)
- [x] CLI authenticated against the tenant
- [x] Capacity discovery via REST
- [x] Workspace `ws_dataplatform_dev` created on the trial capacity, from CLI
- [x] Ingestion manifest generated: 360/360 files present, ~44.5 GiB (2019-02 → 2026-07)
- [x] Medallion lakehouses `lh_bronze` / `lh_silver` / `lh_gold` created schema-enabled, from CLI
- [x] Workspace folders `bronze` / `silver` / `gold` / `ops` created; items moved in; bootstrap folder-aware
- [x] Vertical slice: `yellow` 2026-07 → `lh_bronze.dbo.bronze_file`, 3,530,109 rows; size/etag verified; idempotent rerun
- [x] `fabric/dataplatform/bronze/Ingest_Bronze.Notebook/` deployed and run with `fab` (no clickops)
- [x] Generalised bronze ingester: manifest+config driven, one table per service, resumable; Git-format `notebook-content.py` source
- [x] `scripts/deploy.py`: `fabric-cicd` create-or-update from `fabric/dataplatform/`, no orphan deletion
- [x] `Enable_Bronze_CDF` deployed and run; `_delta_log` shows `delta.enableChangeDataFeed=true` on all four `bronze_*` tables
- [x] Bulk bronze ingestion (2019-02 → 2026-07, all services) — 360/360 partitions, 0 failures (2026-12-04)
- [x] Silver canonical layer (`lh_silver`) — built and validated (2026-12-05)
- [x] `Validate_Silver`: schema, row-count reconciliation, CDF and fhvhv total passed
- [x] Gold subset drill: yellow + fhvhv, 2026-07 — build and validation passed
- [x] Zero-to-gold dummy drill (yellow + fhvhv, 2026-07) on `ws_fabric_ml_gold_drill_20261205` — bootstrap → deploy → bronze → silver → gold all Completed; evidence in `docs/drills/2026-12-05-gold-zero-to-gold.md`
- [x] Gold layer (`lh_gold`) — dimensions, hourly/daily demand and origin-relative features built and validated for 2019-02 → 2026-07 (2026-12-05)
- [x] `Validate_Gold`: dimensions, hourly↔silver reconciliation, total/daily coherence, DST and feature leakage passed
- [x] Analytics consumer workspace `ws_analytics_dev` created with `ml` / `ops` folders and the schema-enabled `ml/lh_analytics` (2026-12-05)
- [x] `Analytics_Smoke` read `ws_dataplatform_dev/lh_gold` cross-workspace, wrote `analytics_smoke` + `summary.json` (1,830,528 features, 262,816 hourly rows, 4 services)
- [x] `Validate_Analytics` passed: services, per-service and total counts match; evidence in `docs/drills/2026-12-05-analytics-consumer.md`
- [x] Ruleset `main: require CI` active: the `Lint, type-check and test` check is required on `main` (2026-12-05); extended 2026-12-18 to also require `Secret scan`
- [x] Security gates verified via read-only API: secret scanning + push protection enabled, Dependabot alerts + security updates enabled, ruleset requires both checks (2026-12-18)
- [x] CI runs tests on Python 3.12 and 3.13 and validates the portable justfile on Ubuntu; Render deploy workflow gated on CI success and re-enabled (2026-12-18)
- [x] `Forecast_Environment` published on Runtime 2.0 with the `fabric_forecast` wheel (2026-12-06)
- [x] #191 notebook functions refactor: all 15 notebooks have zero `def`/`class`; `fabric_forecast` is attached via `Dataplatform_Environment` and `Forecast_Environment`; `check_conventions.py` rejects notebook-local definitions; offline tests/checks and the live Environment/notebook rollout with `Enable_Bronze_CDF` + `Analytics_Smoke` smoke jobs pass
- [x] `Train_Forecast` smoke/calibration: `B_postcovid`/`xgb` v4, `forecast_calibration` 5,376 rows; experiment/model in `ml/registry` (2026-12-06)
- [x] `Train_Forecast` full-budget (`SMOKE=False`): `B_postcovid`/`lgb` v6, `calibration_rows` 5,376, `status=ok` (2026-12-07)
- [x] `Serve_Forecast`: 880 rows, `forecast_watermark` issued, idempotent rerun skipped, `lh_gold` shortcut and hourly schedule (2026-12-06)
- [x] Forecast dashboard (Streamlit) reads `lh_analytics.dbo.gold_predictions` over the SQL endpoint (2026-12-08)
- [x] Monitoring (#37) code: `Monitor_Forecast`, `gold_monitoring`, `R_k` windows, `r0` baseline,
  retraining trigger and guarded promotion, with the D32 fault-injection tests (2026-12-08);
  deployed with the August baseline, 32 windows for serving v3 and hourly schedule `ae2f96e6`
  (2026-12-16); the live August holdout validation completed on 2026-12-15
- [x] `scripts/versions.py` platform manifest (`conf/fabric-versions.json`, `docs/fabric-versions.md`)
- [x] Public-release hardening: MIT license, `SECURITY.md`, gitleaks (pre-commit + CI), `pip-audit` and monthly Dependabot (2026-12-07)

## Next steps

- [x] Commit the foundation on `feat/repo-foundation` (never `main`).
- [x] Add a minimal `README.md` and the `tests/` scaffold.
- [x] Decide the dataset and target: NYC TLC, `completed_trips` per channel × hour.
- [x] Idempotent `scripts/bootstrap.py`: workspace + folders + three schema-enabled medallion lakehouses.
- [x] Generate `conf/manifest.csv`: 360/360 files present, 2019-02 → 2026-07 (~44.5 GiB raw).
- [ ] Phase 0: verify scheduler overlap (no auto-serialization; lock/lease per D20) and benchmark 1/10 cycles.
- [x] Merge the CI workflow (`.github/workflows/ci.yml`) and confirm a green run on `main` (run [47548442562](https://github.com/emiliodavola/end-to-end-fabric-ml/actions/runs/47548442562), 2026-12-05).
- [x] Protect `main` with a ruleset that requires the `Lint, type-check and test` and `Secret scan` checks (no approvals, no bypass; extended 2026-12-18).
- [x] Enable and verify secret scanning + push protection and Dependabot alerts/security updates via API, and add the `Secret scan` check to the `main: require CI` ruleset (2026-12-18).
- [x] Re-enable the CI-gated `deploy-render.yml` workflow (`gh workflow enable deploy-render.yml`) (2026-12-18).
- [x] Add the `deploy` wrapper (`scripts/deploy.py`, create-or-update).
- [x] Add `status` / `destroy` wrappers (`destroy` explicit and guarded; 2026-12-07).
- [x] Declare the Fabric runtime with an **Environment item** (libraries pinned), separate from uv:
      `Forecast_Environment` published on Runtime 2.0 (2026-12-06).
- [x] Deploy and run `Build_Silver`: one canonical row per trip, `valid_for_count` +
      `rejection_reasons`, excluding `bronze_file` and `bronze_ingest_log`; enable CDF.
- [x] Run `Validate_Silver` and attach `silver_validation.json`: row counts, rejection distribution,
      null-zone rate, duplicate sample and the fhvhv total formula.
- [x] Build gold: hourly and daily aggregates, DST grid, origin-relative features, lag-7 baseline;
      load `conf/reference/` into `gold_code_lookup`/`gold_taxi_zone`.
- [x] Train the 4-week (672-hour) forecast (#27, D40): `AutoMLForecast` tuning, `MLForecast` registry,
      hourly batch pipeline, hierarchical reconciliation and conformal 85/90 intervals (D21/D22/D23)
      — code, smoke training, registry, serving, watermark and shortcut are live (2026-12-06).
- [x] Run the **full-budget** training (`SMOKE = False`) — completed 2026-12-07
      (`B_postcovid`/`lgb` v6, `forecast_calibration` 5,376 rows) after the
      `overwriteSchema`/`float64` calibration fix.
- [x] Finish the August replay accelerated pass and verify the serving watermark reaches origin
      `2026-09-01 02:00` / `data_through 2026-08-31 23:00` (completed 2026-12-13).
- [x] Run the full-month T4 equivalence (July): yellow/fhv/fhvhv exact, green −1 cross-month stray
      (amended S3; D20).
- [x] #72: fixed in code (merged in #73) and deployed; the ~43 dropped August trips were restored
      live (yellow 38, green 5); August gold was reconciled against silver (0 mismatches); the
      targeted green T4 (2026-07-01, hours 00-03) is exact. The full-month T4 is an optional long run.
- [x] Drop the `*_replay_test` / `*_t4_*` tables after diagnosis (33 dropped 2026-12-15; production
      tables intact).
- [x] Evaluate the full-budget champion on August (#36): full-budget run completed 2026-12-15;
      candidate `demand` v4 retained by the D22 guard (Production stays `demand` v3); August
      MASE mean 0.268, WAPE hour 0.086.
- [x] Run and schedule `Monitor_Forecast`: `gold_monitoring` has 32 windows for serving version 3
      (baseline backfilled for v3), status ok, one fhvhv alert on 2026-08-31 with
      `retrain_requested`; hourly schedule `ae2f96e6`.
- [ ] Wire the retraining dispatch to the challenger pipeline; the monitor already persists
      `retrain_requested` with its context (the replay is complete).
- [x] Interval calibration (#41, absorbed by #70): origin-bootstrap live since 2026-12-16; see the
      #70 item above and `docs/interval-calibration.md`.
- [x] Roll out #70: per-combination prediction intervals live since 2026-12-16 (origin bootstrap
      for serving version 3, residuals table + report, Train/Serve wiring, evaluation grouping);
      overall coverage/pinball gates pass; yellow day/week over-cover slightly and the week level
      meets its level-aware 4-block width-variation threshold — calibration tuning remains a
      follow-up.
- [x] Host the external dashboard on Render: Render Blueprint + GitHub Actions deploy
      live at <https://fabric-forecast-dashboard.onrender.com> (health `/_stcore/health`;
      D13 keeps it outside Fabric).
- [ ] Optional follow-up: add a gold stage switch so feature iteration rebuilds only
      `gold_features` from the persisted `gold_demand_hourly` instead of re-scanning silver.
- [x] `ws_analytics_dev` for the advanced-analytics data product, consuming `lh_gold` by four-part
      reference (D33); smoke and validation passed (2026-12-05).

## Open decisions

- Retraining dispatch for the `retrain_requested` fhvhv alert (2026-08-31) to the challenger
  pipeline; the monitor persists the request with its context.
- Gold feature expansion: the initial contract is D36. Holiday/UNGA-week features need a committed
  reference calendar, and a stage switch for feature-only rebuilds is a follow-up.
- Scheduler overlap behavior (the scheduler supports 1–720 min; there is no automatic
  serialization) and schedule expiry after 90 days without a login; Reflex event triggers; capacity
  suspend on `FTL`.
- Visualization: external app over the SQL analytics endpoint (decided 2026-12-07; `app/`).
- Zone flow graph: deferred (2026-12-07); it stays an exploration notebook.

Resolved decisions are recorded in [`architecture-decisions.md`](architecture-decisions.md).

## References

- Fabric CLI: https://microsoft.github.io/fabric-cli/
- fabric-cicd: https://microsoft.github.io/fabric-cicd/
- Fabric trial: https://learn.microsoft.com/fabric/fundamentals/fabric-trial
- End-to-end automation (two planes): https://learn.microsoft.com/fabric/cicd/tutorial-end-to-end-automation
