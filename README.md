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
uv run python scripts/destroy_all.py            # full Render + Fabric plan; add --yes to execute
```

`status` lists the workspace items, the scheduled runs and the last serving summary. `destroy`
prints the plan by default; add `--yes` to execute it (it is separate from deploy and guarded).
`destroy_all.py` does a guarded full teardown (Render Blueprint/service first, then Fabric
`analytics` then `dataplatform`); dry-run by default; it never touches the capacity or GitHub
repo. See the runbook.

Dashboard: `uv sync --frozen --group app` and `uv run streamlit run app/streamlit_app.py` (it reads the
lakehouse SQL endpoint and needs `FABRIC_SQL_SERVER` / `FABRIC_SQL_DATABASE`, with
`FABRIC_SQL_SCHEMA` defaulting to `dbo`; set `FABRIC_GOLD_SQL_SERVER` / `FABRIC_GOLD_SQL_DATABASE`
to enable the actuals overlay and Accuracy view). The refreshed app has a compact filter toolbar,
a hero forecast chart with 85/90 bands, KPI strip, collapsible CSV table, actuals/accuracy and
monitoring views, origin comparison and shareable query parameters; see the runbook.

Hosting: the dashboard is live as a free Render Docker web service (`render.yaml`, root
`Dockerfile`) at <https://fabric-forecast-dashboard.onrender.com>, deployed from the exact `main`
commit by GitHub Actions (`.github/workflows/deploy-render.yml`). The runbook and
[`docs/render-deployment.md`](docs/render-deployment.md) document the Render account, Blueprint,
API key, service ID, readiness probe and optional dashboard access control (`DASHBOARD_USERNAME` /
`DASHBOARD_PASSWORD_HASH`). Live SQL stops when the Fabric trial expires (D26).

### Optional: `just` wrappers

[`just`](https://github.com/casey/just) is a cross-platform command runner; the repo ships a
`justfile` for the implemented operations. It is optional: each recipe wraps a
`uv run python scripts/...` command.

```powershell
winget install Casey.Just   # or brew install just / apt install just
just --list
just bootstrap
just deploy analytics Environment
just deploy analytics Notebook
just status analytics
just status-all
just upload-configs dataplatform
just maintenance dataplatform
just destroy dataplatform ws_dataplatform_dev -- --yes
just destroy-all -- --yes
just versions
just test
just lint
```

The `justfile` is portable: it uses POSIX `sh` on Linux/macOS (`set shell := ["sh", "-cu"]`) and
`pwsh` on Windows (`set windows-shell := ["pwsh", "-NoProfile", "-Command"]`). Every recipe body
stays shell-agnostic (`uv run ...`) and arguments pass through `quote()`; `tests/test_justfile.py`
and the Ubuntu `Justfile recipes` CI job guard the recipes, wrapped scripts and quoting. `ingest`
and `drill` are intentionally absent until their scripts exist; `scripts/replay.py` is a shared
ledger helper, not a CLI recipe.

## Documentation

- [`docs/architecture-decisions.md`](docs/architecture-decisions.md) — decision record: target, hierarchy, medallion, ingestion, replay, monitoring, anti-clickops.
- [`docs/nyc-tlc-dataset-notes.md`](docs/nyc-tlc-dataset-notes.md) — measured dataset evidence: schemas, data quality, baselines, zone flow graph.
- [`docs/runbook.md`](docs/runbook.md) — current state, verified commands, gotchas, next steps.
- [`docs/render-deployment.md`](docs/render-deployment.md) — end-to-end Render dashboard deployment runbook (Azure SPN, Fabric SQL hosts, Render Blueprint/secrets, GitHub Actions, troubleshooting).
- [`docs/process-diagram.md`](docs/process-diagram.md) — code-derived end-to-end pipeline diagrams (control plane, medallion, replay, forecast) and the remaining work to finish the PoC.
- [`docs/interval-calibration.md`](docs/interval-calibration.md) — origin-bootstrap prediction intervals: rolling-origin residuals, coherence and coverage/pinball report.
- [`docs/conformal-cross-temporal.md`](docs/conformal-cross-temporal.md) — design sketch of a manual cross-temporal conformal alternative (not implemented).
- [`docs/fabric-item-deployment.md`](docs/fabric-item-deployment.md) — Fabric item format, publishing and parameterization.
- [`docs/fabric-versions.md`](docs/fabric-versions.md) — generated snapshot of the Fabric platform versions in use.
- [`AGENTS.md`](AGENTS.md) — conventions and hard rules for AI coding agents.
- [`SECURITY.md`](SECURITY.md) — how to report a vulnerability privately.

## Status

The platform, the three-lakehouse medallion, the analytics consumer and the hourly forecast serving
are implemented and validated; the external Streamlit dashboard reads `gold_predictions` from the
SQL endpoint. The product horizon is **4 weeks (672 h, D40)**; the live serving emits the 672-hour
product (672 hour + 28 day + 4 week nodes) and the `Production` champion (`demand` v3) was
tuned with `raw_steps=675`.

- **Dataset and target**: NYC TLC `completed_trips` per channel × hour, critical-path ingestion
  2019-02 → 2026-07 (the 2011–2019 backfill is descoped). Details in the
  [decision record](docs/architecture-decisions.md) and the
  [dataset notes](docs/nyc-tlc-dataset-notes.md).
- **Open**: the retraining dispatch to the challenger pipeline, the optional gold feature-rebuild
  stage and interval-calibration tuning, and the trial close (D26). The dashboard is hosted on
  Render at <https://fabric-forecast-dashboard.onrender.com>. Interval calibration (#70) is live
  on the serving (`origin_bootstrap_v1`,
  2026-12-16); yellow day/week over-cover slightly, and the level-aware width-variation
  gate accepts the week level's 4 achievable `h` blocks. The August replay completed on
  2026-12-13; the cross-month stray fix (#72) restored the dropped trips and makes the
  replay match the bulk gold. The August evaluation ran on 2026-12-15 (champion retained by
  the D22 guard) and `Monitor_Forecast` is live on the hourly schedule.
- **Current state, verified commands and gotchas**: [`docs/runbook.md`](docs/runbook.md).

## Security

Report a vulnerability privately as described in [`SECURITY.md`](SECURITY.md). The repository runs
gitleaks secret scanning (pre-commit and CI), `pip-audit` dependency auditing in CI, and Dependabot
updates for `uv`, GitHub Actions and Docker. GitHub secret scanning with push protection,
Dependabot alerts and security updates are enabled, and the `main: require CI` ruleset requires
both the `Lint, type-check and test` and `Secret scan` checks (verified via API on 2026-12-18);
see [`docs/runbook.md`](docs/runbook.md#quality-tooling).

## License

[MIT](LICENSE).
