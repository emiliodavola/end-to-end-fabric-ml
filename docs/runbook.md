# Fabric ML PoC — Runbook & Session Log

> Operational record of the `end-to-end-fabric-ml` proof of concept.
> Platform: **Microsoft Fabric**. Everything is provisioned from the CLI (anti-clickops).

## Status snapshot

- **Updated**: 2026-11-30
- **Tenant**: `estudiantes.untref.edu.ar` (UNTREF student tenant)
- **Account**: student account (no Entra directory roles)
- **Capacity**: Fabric trial, SKU `FTL64` (64 CU), region South Central US, state Active
  - id: `f616ebbe-70ae-40e8-b65c-76d8a86d3216`
  - display name: `Trial-20261127T190037Z-wOCDp3Ohh0C6aWhtwhGQIA`
  - started 2026-11-27, ~56 days left as of 2026-11-30 (expires ~2027-01-25)
- **Workspace**: `fabric-ml-poc`, id `a0d89c17-b828-455b-9ecc-efd5a056129a`, licensing `Trial`
- **Lakehouse**: `lh_poc`, id `e78d1147-d8c8-49f3-be5d-7b43cd4cb468`
- **Dataset**: NYC TLC trip records (official source), history from 2011-01; critical-path bulk
  ingestion 2019-02 → 2026-07, August 2026 produced by the replay; target `completed_trips` per
  channel × hour. See `docs/architecture-decisions.md`.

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
| 2026-11-30 | Dataset: NYC TLC from 2011-01, target `completed_trips` | Monthly batches, real history, no clickops; see `docs/architecture-decisions.md`. |
| 2026-11-30 | No Terraform in the PoC | The trial capacity is not an ARM resource and the Fabric provider does not support trials; `fab`/REST cover the control plane. |
| 2026-11-30 | `fabric-cicd` for the data plane | Definitions deploy from Git without wiring the workspace to a repository. |
| 2026-11-30 | Real-time replay window: **August 2026** | 31 days, 2,976 cycles at 15 minutes; bulk ingestion stops at 2026-07, August is produced by the replay. |

## Environment layout (current)

```text
AGENTS.md           # agent conventions and hard rules
.gitignore
.gitattributes      # EOL normalization
.editorconfig       # editor defaults
.pre-commit-config.yaml
pyproject.toml      # uv project, requires-python >=3.12 (pinned to 3.12)
uv.lock             # committed lockfile
.python-version     # 3.12
.venv/              # local env (gitignored)
docs/               # documentation
  runbook.md        # this file
  nyc-tlc-dataset-notes.md      # dataset evidence: schemas, quality, baselines, graph
  architecture-decisions.md     # decision record
  fabric-item-deployment.md     # notebook .py format, fabric-cicd publishing, parameterization
```

## Setup from scratch (verified)

```powershell
# 1. Install the project environment
uv sync --frozen

# 2. Authenticate (interactive web browser; uses the Fabric account)
uv run fab auth login

# 3. Confirm the tenant/workspaces
uv run fab ls

# 4. Discover the trial capacity
uv run fab api -X get capacities --json

# 5. Point the CLI at the trial capacity
uv run fab config set default_capacity "<trial-display-name>"

# 6. Create the workspace
uv run fab mkdir "fabric-ml-poc.Workspace" --json

# 7. Create the lakehouse
uv run fab mkdir "fabric-ml-poc.Workspace/lh_poc.Lakehouse" --json

# 8. Verify
uv run fab ls "fabric-ml-poc.Workspace" --json

# 9. Install pre-commit hooks (once)
uv run pre-commit install
```

## Quality tooling

- **ruff** — lint + format: `uv run ruff check .`, `uv run ruff format .`
- **mypy** — type checking (pragmatic, non-strict): `uv run mypy .`
- **pytest** — tests: `uv run pytest`
- **pre-commit** — runs ruff + hygiene hooks and blocks commits to `main`
- Config: `pyproject.toml` (`[tool.ruff]`, `[tool.mypy]`, `[tool.pytest.ini_options]`) and `.pre-commit-config.yaml`.

## Gotchas / lessons

- **`uvx fab` is wrong.** The PyPI package is `ms-fabric-cli`; `uvx fab` resolves to an unrelated
  package with no executable. Use `uv run fab` (pinned) or `uvx --from ms-fabric-cli fab`.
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

## Verified milestones

- [x] Fabric trial active (64 CU, expires ~2027-01-25)
- [x] CLI authenticated against the tenant
- [x] Capacity discovery via REST
- [x] Workspace created on the trial capacity, from CLI
- [x] Lakehouse created inside the workspace, from CLI

## Next steps

- [x] Commit the foundation on `feat/repo-foundation` (never `main`).
- [x] Add a minimal `README.md` and the `tests/` scaffold.
- [x] Decide the dataset and target: NYC TLC, `completed_trips` per channel × hour.
- [ ] Add `.github/workflows/ci.yml` (ruff, mypy, pytest) once there is code to run.
- [ ] Branch protection on GitHub `main` — requires Pro/org or a public repo; the local guard is the pre-commit hook.
- [ ] Turn the ad-hoc `fab` commands into an idempotent `bootstrap` script.
- [ ] Add `deploy` / `status` / `destroy` wrappers (`destroy` explicit and guarded).
- [ ] Declare the Fabric runtime with an **Environment item** (libraries pinned), separate from uv.
- [ ] Reset to a clean slate: remove the current scaffold before building the pipeline.
- [ ] Build the medallion pipeline: bronze -> silver -> gold, then train (MLflow) -> register -> batch score.

## Open decisions

- Exact gold feature list.
- Trial OneLake storage limit vs the critical-path footprint (≥ 2× ~50 GB ≈ 100 GB), plus the
  optional 2011–2019 backfill.
- Scheduler minimum interval and overlap behavior (verify in Phase 0; primary 15 min, adaptive
  fallback — D9/D31); Reflex event triggers; capacity suspend on `FTL`.
- Visualization: notebooks only, or an external Python/R app.
- Whether the zone flow graph ships as a gold artifact.

Resolved decisions are recorded in [`architecture-decisions.md`](architecture-decisions.md).

## References

- Fabric CLI: https://microsoft.github.io/fabric-cli/
- fabric-cicd: https://microsoft.github.io/fabric-cicd/
- Fabric trial: https://learn.microsoft.com/fabric/fundamentals/fabric-trial
- End-to-end automation (two planes): https://learn.microsoft.com/fabric/cicd/tutorial-end-to-end-automation
