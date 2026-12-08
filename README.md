# end-to-end-fabric-ml

Proof of concept: an end-to-end supervised ML system on **Microsoft Fabric**, provisioned entirely
from the CLI (anti-clickops). Everything — workspace, lakehouse, notebooks, pipelines, ML
experiments and models — is created from code, not from the portal. The Fabric trial itself is the
only one-time portal step.

## Quickstart

```powershell
uv sync --frozen --group forecast
uv run pre-commit install
uv run fab auth login
uv run fab ls
```

For the full bootstrap → deploy → bronze → silver → gold sequence, see
[`from zero to gold`](docs/runbook.md#from-zero-to-gold).

Operate without the portal: `uv run python scripts/status.py --profile analytics` for a
read-only report (or `just status analytics`), and
`uv run python scripts/destroy.py --profile dataplatform --workspace ws_dataplatform_dev`
for a guarded teardown (it prints the plan; add `--yes` to execute).

Dashboard: `uv sync --group app` and `uv run streamlit run app/streamlit_app.py` (D13; it reads the
lakehouse SQL endpoint and needs `FABRIC_SQL_SERVER` / `FABRIC_SQL_DATABASE`, with
`FABRIC_SQL_SCHEMA` defaulting to `dbo`).

### Optional: `just` wrappers

[`just`](https://github.com/casey/just) is a command runner; the repo ships a `justfile` for the
implemented operations. It is optional: each recipe wraps a `uv run python scripts/...` command.

```powershell
winget install Casey.Just   # once
just --list
just bootstrap
just deploy analytics Notebook
just deploy analytics Environment
just status analytics
just status-all
just destroy dataplatform ws_dataplatform_dev -- --yes
just versions
just test
just lint
```

`just` uses PowerShell on Windows (`set shell := ["pwsh", ...]`). `ingest`, `replay` and `drill`
are intentionally absent until their scripts exist; `tests/test_justfile.py` guards that every
wrapped script exists.

## Documentation

- [`docs/architecture-decisions.md`](docs/architecture-decisions.md) — decision record: target, hierarchy, medallion, ingestion, replay, monitoring, anti-clickops.
- [`docs/nyc-tlc-dataset-notes.md`](docs/nyc-tlc-dataset-notes.md) — measured dataset evidence: schemas, data quality, baselines, zone flow graph.
- [`docs/runbook.md`](docs/runbook.md) — current state, verified commands, gotchas, next steps.
- [`docs/fabric-item-deployment.md`](docs/fabric-item-deployment.md) — Fabric item format, publishing and parameterization.
- [`docs/fabric-versions.md`](docs/fabric-versions.md) — generated snapshot of the Fabric platform versions in use.
- [`AGENTS.md`](AGENTS.md) — conventions and hard rules for AI coding agents.
- [`SECURITY.md`](SECURITY.md) — how to report a vulnerability privately.

## Status

Foundation, the medallion and the analytics consumer boundary are in place. The project environment is up (uv project with `fab` and
`fabric-cicd` pinned); the trial workspace `ws_dataplatform_dev` exists with `bronze` / `silver` /
`gold` / `ops` folders; `scripts/bootstrap.py` idempotently provisions the workspace, the folders
and three **schema-enabled** lakehouses — `lh_bronze`, `lh_silver`, `lh_gold` (one per medallion
layer, each in its folder); and `conf/manifest.csv` pins the 360 monthly files of the critical path
(2019-02 → 2026-07, ~44.5 GiB). Bulk bronze ingestion completed on 2026-12-04: four tables
(`bronze_yellow`, `bronze_green`, `bronze_fhv`, `bronze_fhvhv`), 90 monthly partitions each
(360/360), with zero failures. Silver is built and validated on 2026-12-05:
`lh_silver.dbo.silver_trips` holds one canonical row per trip, `Validate_Silver` passed schema,
row-count, CDF and fhvhv-total checks. Gold is built and validated on 2026-12-05 for
2019-02 → 2026-07: `gold_code_lookup` / `gold_taxi_zone` dimensions, `gold_demand_hourly`
(262,816), `gold_demand_daily` (10,952) and `gold_features` (1,830,528) with the DST grid,
origin-relative lags/rolling features and the lag-7 baseline. `Validate_Gold` passed the
hourly↔silver reconciliation, total/daily coherence, DST and feature-leakage checks. A clean
zero-to-gold subset drill on an isolated workspace is recorded in
[`docs/drills/2026-12-05-gold-zero-to-gold.md`](docs/drills/2026-12-05-gold-zero-to-gold.md).
The analytics consumer workspace `ws_analytics_dev` is also provisioned: `ml/lh_analytics` reads
`ws_dataplatform_dev/lh_gold` by four-part reference without copying data, and `Analytics_Smoke` +
`Validate_Analytics` passed (4 services, 1,830,528 features, 262,816 hourly rows). Evidence:
[`docs/drills/2026-12-05-analytics-consumer.md`](docs/drills/2026-12-05-analytics-consumer.md).
Forecast packaging and training are in place: `src/fabric_forecast` builds a pure-Python
wheel, `Forecast_Environment` pins the Nixtla stack on Fabric Runtime 2.0 (Python 3.13), and the
2026-12-06 smoke/calibration runs registered a `B_postcovid`/`xgb` champion (version 4; MASE
0.4527, WAPE 0.1404/0.0886/0.0828 hour/day/week). The **full-budget run (2026-12-07)** registered
`B_postcovid`/`lgb` (version 6; MASE 0.2268, WAPE 0.0913/0.0740/0.0733) and rewrote
`forecast_calibration` (5,376 rows) after a calibration-schema fix. Fabric's managed MLflow does
not expose model aliases, so the notebook falls back to the `Production` stage; August is pending
the replay. The replay ledger and simulated slot planner are implemented in `scripts/replay.py`
(`(slice_id, service)` keys, statuses, retry and quarantine); if the full 31-day real-time window
cannot start by 2026-12-20, the remaining August slots run in one accelerated pass (D9 fallback).
Hourly serving is implemented and validated:
880 rows (840 hour + 35 day + 5 week), `forecast_watermark` issued, idempotent rerun skipped,
`lh_gold` OneLake shortcut and an hourly `Eastern Standard Time` schedule. The current Fabric
platform versions are snapshotted in [`conf/fabric-versions.json`](conf/fabric-versions.json) and
[`docs/fabric-versions.md`](docs/fabric-versions.md); regenerate with
`uv run python scripts/versions.py`.

The forecast product horizon is configured at **4 weeks (672 h, D40)**; the live v6 champion is
still the 168-hour product until the retrain runs with the new config.

An external Streamlit dashboard reads `gold_predictions` from the `lh_analytics` SQL endpoint
(hour/day/week, 85/90 bands); it runs outside Fabric (D13).

**Dataset and target are decided**: NYC TLC trip records from the official source, critical-path
ingestion 2019-02 → 2026-07 (the 2011–2019 backfill is descoped), predicting `completed_trips` per
channel × hour through a bronze → silver → gold medallion. The decision record is in
[`docs/architecture-decisions.md`](docs/architecture-decisions.md) and the dataset evidence in
[`docs/nyc-tlc-dataset-notes.md`](docs/nyc-tlc-dataset-notes.md).

Next: implement the replay pipeline (the ledger and planner are in place), produce August and
evaluate the full-budget champion once the live month exists. Monitoring/retraining (D10) and the
remaining Phase 0 checks (OneLake storage limit and 15-minute scheduler cadence) are the open
follow-ups.

## Security

Report a vulnerability privately as described in [`SECURITY.md`](SECURITY.md). The repository runs
gitleaks secret scanning (pre-commit and CI), `pip-audit` dependency auditing in CI, and Dependabot
updates for `uv` and GitHub Actions; see [`docs/runbook.md`](docs/runbook.md#quality-tooling).

## License

[MIT](LICENSE).
