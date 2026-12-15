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

## Operate

Read-only status and a guarded teardown:

```powershell
uv run python scripts/status.py --profile analytics
uv run python scripts/status.py --profile analytics --json
uv run python scripts/destroy.py --profile dataplatform --workspace ws_dataplatform_dev
```

`status` lists the workspace items, the scheduled runs and the last serving summary. `destroy`
prints the plan by default; add `--yes` to execute it (it is separate from deploy and guarded).

Dashboard: `uv sync --group app` and `uv run streamlit run app/streamlit_app.py` (it reads the
lakehouse SQL endpoint and needs `FABRIC_SQL_SERVER` / `FABRIC_SQL_DATABASE`, with
`FABRIC_SQL_SCHEMA` defaulting to `dbo`).

### Optional: `just` wrappers

[`just`](https://github.com/casey/just) is a cross-platform command runner; the repo ships a
`justfile` for the implemented operations. It is optional: each recipe wraps a
`uv run python scripts/...` command.

```powershell
winget install Casey.Just   # or brew install just / apt install just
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

This `justfile` uses PowerShell (`set shell := ["pwsh", ...]`), so the recipes target the Windows
dev environment; the underlying `uv run ...` commands are portable. `ingest`, `replay` and `drill`
are intentionally absent until their scripts exist; `tests/test_justfile.py` guards that every
wrapped script exists.

## Documentation

- [`docs/architecture-decisions.md`](docs/architecture-decisions.md) — decision record: target, hierarchy, medallion, ingestion, replay, monitoring, anti-clickops.
- [`docs/nyc-tlc-dataset-notes.md`](docs/nyc-tlc-dataset-notes.md) — measured dataset evidence: schemas, data quality, baselines, zone flow graph.
- [`docs/runbook.md`](docs/runbook.md) — current state, verified commands, gotchas, next steps.
- [`docs/process-diagram.md`](docs/process-diagram.md) — code-derived end-to-end pipeline diagrams (control plane, medallion, replay, forecast) and the remaining work to finish the PoC.
- [`docs/fabric-item-deployment.md`](docs/fabric-item-deployment.md) — Fabric item format, publishing and parameterization.
- [`docs/fabric-versions.md`](docs/fabric-versions.md) — generated snapshot of the Fabric platform versions in use.
- [`AGENTS.md`](AGENTS.md) — conventions and hard rules for AI coding agents.
- [`SECURITY.md`](SECURITY.md) — how to report a vulnerability privately.

## Status

The platform, the three-lakehouse medallion, the analytics consumer and the hourly forecast serving
are implemented and validated; the external Streamlit dashboard reads `gold_predictions` from the
SQL endpoint. The product horizon is configured at **4 weeks (672 h, D40)**; the live v6 champion
is still the 168-hour model until the retrain runs.

- **Dataset and target**: NYC TLC `completed_trips` per channel × hour, critical-path ingestion
  2019-02 → 2026-07 (the 2011–2019 backfill is descoped). Details in the
  [decision record](docs/architecture-decisions.md) and the
  [dataset notes](docs/nyc-tlc-dataset-notes.md).
- **Open**: the August evaluation, interval calibration, the live monitoring deployment, dashboard
  hosting, and the 4-week retrain. The August replay completed on 2026-12-13; the cross-month stray
  fix (#72) restores the dropped trips and makes the replay match the bulk gold. Monitoring
  (`Monitor_Forecast`, `gold_monitoring`, guarded promotion) is implemented and unit-tested; its live
  alerts and holdout validation wait for the August evaluation.
- **Current state, verified commands and gotchas**: [`docs/runbook.md`](docs/runbook.md).

## Security

Report a vulnerability privately as described in [`SECURITY.md`](SECURITY.md). The repository runs
gitleaks secret scanning (pre-commit and CI), `pip-audit` dependency auditing in CI, and Dependabot
updates for `uv` and GitHub Actions; see [`docs/runbook.md`](docs/runbook.md#quality-tooling).

## License

[MIT](LICENSE).
