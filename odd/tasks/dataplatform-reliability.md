# Data Platform Reliability — ODD feature (#180, children #110/#104/#105/#100/#108/#103)

Objective: make dataplatform ingestion, silver, gold and maintenance resumable, quality-gated, observable and cheaper on trial capacity.

Branch: `feat/dataplatform-reliability`. Delivery: work-unit commits on this branch; PR when requested. Test runner: `uv run pytest`.

## Specs

- S1 (#110): Define the ingestion window in exactly one config place; manifest, ingest, silver and gold consume it with no divergent defaults.
- S2 (#110): Manifest generation/CI fails on non-`present` rows in the expected window unless an explicit override is used.
- S3 (#104): Remove redundant full scans in Ingest_Bronze and persist failed attempts as Delta log rows.
- S4 (#105): Gate cast-null drift, validity, unknown-zone and duplicate metrics; derive validation sample values from config.
- S5 (#100): Add a per-month Build_Silver ledger with source fingerprint, skip unchanged months and explicit reset.
- S6 (#108): Add read-only dataplatform status sections and an idempotent config/reference upload command.
- S7 (#103): Control replay/silver/gold small files and document automated OPTIMIZE/VACUUM with retention.
- S8: Runbook/AGENTS/ADR and tests stay aligned; `uv run pytest` and `uv run ruff check .` pass.

## Tasks

| ID | Specs | Route | Status | Evidence |
| --- | --- | --- | --- | --- |
| T1 | S1-S2 | inline | done | `conf/window.json` canonical; manifest/ingest/silver/gold/Validate silver consume it; manifest missing gate; tests |
| T2 | S3 | inline | done | bounded Ingest_Bronze checks; one batched audit-log write; failed rows with reason; helper tests |
| T3 | S4 | inline | done | `quality_helpers.py` config/thresholds; cast-null drift gate in Ingest; Build_Silver validity/zone gates; Validate_Silver validity/zone/duplicate gates + config sample; tests |
| T4 | S5 | inline | done | `silver_build_ledger` fingerprints/status; unchanged-month skip; changed/failed rebuild; selective `reset_months`; helper/tests |
| T5 | S6 | inline | done | status dataplatform sections (manifest/ingest/validation/replay/counts), config-driven paths, explicit Fabric failures; `upload_configs.py` + just recipe + tests |
| T6 | S7 | inline | done | replay day-partition batching + Replay_Month coalesce; Maintenance notebook OPTIMIZE/VACUUM retention 168h + numFiles/size summary; status reads summary; command/recipe/tests |
| T7 | S8 | inline | done | docs/tests/full gates; 569 passed, conventions/ruff/format/mypy clean |

## Log

L1: User request verbatim: "arrancá" after roadmap recommendation for #180 Data Platform (#110 → #104 → #105 → #100 → #108 → #103).

L2: T1 (#110) delivered: `conf/window.json` is the canonical window; manifest, ingest, Build_Silver, Validate_Silver and Build_Gold read it (notebooks from their lakehouse `_config/window.json`), duplicated `start_month`/`end_month` keys/defaults removed, and manifest replacement refuses `missing`/`error` rows unless explicit `--allow-missing`/`--allow-errors` is passed. Runbook upload steps and docs updated; window/manifest tests added.

L3: T2 (#104) delivered: Ingest_Bronze uses bounded existence/count reads, accumulates success/failure rows into one batched `bronze_ingest_log` overwrite per run with `status` and `reason`, and no longer rewrites the log per file. Pure row helpers and notebook structural tests added.

L4 (2026-12-18): live Fabric synchronization for T1/T2 on `ws_dataplatform_dev`: uploaded `conf/window.json`, `ingest.json`, `manifest.csv` to `lh_bronze/Files/_config`; `window.json`, `silver.json` to `lh_silver/Files/_config`; `window.json`, `gold.json` to `lh_gold/Files/_config`; `ls` confirmed `window.json` in all three; republished all 9 dataplatform notebooks with `scripts/deploy.py --profile dataplatform --types Notebook` (Published successfully). Operational requirement documented in runbook/Fabric item deployment/ADR: upload `window.json` before running; missing it fails fast with `FileNotFoundError`.

L5: T3 (#105) delivered: `conf/ingest.json` `quality.max_cast_null_drift=0.01`; Ingest_Bronze checks per-column cast-null drift against source non-null values. `conf/silver.json` validation block supplies sample month/service and thresholds (validity 0.95, unknown-zone 0.10, duplicate 0.001); `Build_Silver` gates validity/unknown-zone before writing and `Validate_Silver` gates validity/unknown-zone/duplicates with config-derived sample values. Pure helper and structural tests added; docs updated.

L6 (2026-12-18): live Fabric synchronization for T3 (#105) on `ws_dataplatform_dev`: uploaded updated `conf/ingest.json` to `lh_bronze/Files/_config/ingest.json` and `conf/silver.json` to `lh_silver/Files/_config/silver.json`; both `fab ls` confirm the files; republished all 9 dataplatform notebooks with `scripts/deploy.py --profile dataplatform --types Notebook` (Published successfully); PR #186 updated with the live-state docs.

L7: T4 (#100) delivered: added `conf/silver.json` ledger config (`silver_build_ledger`, `skip_unchanged`) and `reset_months`; `scripts/silver_ledger.py` pure fingerprint/skip helpers; Build_Silver reads ledger, skips unchanged `done` months with existing silver rows, records `done`/`failed` rows per `(service, year_month)` with bronze `row_count:etag` fingerprints, rebuilds changed/failed/reset months and persists the ledger once per run. Tests and runbook/ADR/AGENTS updated.

L8 (2026-12-18): live Fabric synchronization for T4 (#100) on `ws_dataplatform_dev`: uploaded updated `conf/silver.json` to `lh_silver/Files/_config/silver.json` (`ls` confirms); republished all 9 dataplatform notebooks with `scripts/deploy.py --profile dataplatform --types Notebook` (Published successfully). The next Build_Silver run creates/persists `silver_build_ledger`.

L9: T5 (#108) delivered: `conf/dataplatform.toml` adds `[dataplatform_status]` paths and `[uploads]`; `conf/analytics.toml` adds `[uploads]`; `status.py` reports manifest coverage, ingest summary/progress, silver/gold validation, replay ledger/watermark/clock plus summary/progress, and silver/gold table/file-entry counts with explicit Fabric errors; `scripts/upload_configs.py` performs idempotent `fab cp -f` uploads, exposed via `just upload-configs`; tests and docs added.

L10 (2026-12-18): live Fabric synchronization for T5 (#108): ran `scripts/upload_configs.py` for dataplatform (9 files incl. reference) and analytics (1 forecast config); `fab ls` confirmed all configs/reference present. Republished all 9 dataplatform notebooks and all 5 analytics notebooks with `scripts/deploy.py --types Notebook` (both Published). `status.py --profile dataplatform --json` confirmed live manifest/ingest/validation/replay/file-count sections; no jobs executed.

L11: T6 (#103) delivered: `Prepare_Replay` writes day-batched `slice_day` partitions with repartition; `Replay_Month` reads old and new layouts and coalesces silver/gold appends; new `fabric/dataplatform/ops/Maintenance.Notebook` runs OPTIMIZE + VACUUM RETAIN 168 HOURS (explicit >=168 floor, DRY_RUN/RUN_VACUUM), records `numFiles`/`sizeInBytes` in `_maintenance_log/summary.json`, surfaced by status; `scripts/maintenance.py` + `just maintenance`; helpers and tests added; runbook/ADR/AGENTS/docs updated. T7 docs/tests/full gates validated.

L12 (2026-12-18): live Fabric synchronization for T6/PR #190 on `ws_dataplatform_dev`/`ws_analytics_dev`: ran `bootstrap.py` (idempotent; regenerated parameter.yml incl. Maintenance), `upload_configs.py` for both profiles (9 dataplatform + 1 analytics), deployed 10 dataplatform notebooks (incl. Maintenance) and 5 analytics notebooks, and republished `Forecast_Environment` (Full mode, completed in 530.3s). Verified `status.py --profile dataplatform --json` live; optional missing `_maintenance_log/summary.json` NotFound now maps to unknown rather than failing the whole report. No Maintenance or data jobs were executed.
