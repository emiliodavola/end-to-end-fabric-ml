# CI, Security & Release — ODD feature (#183, children #159/#158/#143)

Objective: make developer tooling portable, close CI/high-risk test gaps and gate release on CI, and record/verify the enforced GitHub security gates.

Branch: `feat/ci-security-release`. Delivery: work-unit commits on this branch; PR when requested. Test runner: `uv run pytest`.

## Specs

- S1 (#159): `justfile` works on Linux/macOS and Windows (POSIX shell + Windows shell; explicit OS-specific exceptions documented), with an Ubuntu CI validation.
- S2 (#159): `tests/test_justfile.py` verifies actual recipes/scripts and no longer asserts `scripts/replay.py` is absent; README supported platforms match.
- S3 (#158): CI tests run on Python 3.12 and 3.13 matrix; Render deploy workflow cannot run unless CI succeeded.
- S4 (#158): Cover listed high-risk gaps: deploy missing environment key, destroy malformed `exists`/failure, schedule idempotency/main, bootstrap orchestration, RenderClient token/ID validation, profile traversal, unsafe notebook identifiers; update justfile validation per S2.
- S5 (#143): Verify and document enforced GitHub security gates (secret scanning, push protection, Dependabot alerts/security updates, `Secret scan` required in the `main` ruleset) in AGENTS.md/runbook/ADR with no pending TODOs.
- S6: `AGENTS.md`, runbook, ADR, docs and this ODD document stay aligned; `uv run pytest`, conventions, ruff check/format and mypy pass.

## Tasks

| ID | Specs | Route | Status | Evidence |
| --- | --- | --- | --- | --- |
| T1 | S1-S2 | delegated | done | `justfile` uses `set shell := ["sh", "-cu"]` plus `set windows-shell := ["pwsh", "-NoProfile", "-Command"]`; `tests/test_justfile.py` verifies recipes/wrapped scripts/quoting/platform contract; CI job `justfile` dry-runs every recipe on Ubuntu with pinned `just` 1.59.0 and pinned `extractions/setup-just` SHA |
| T2 | S3-S4 | delegated | done | CI `tests` matrix on Python 3.12/3.13 (`UV_PYTHON`) while required `Lint, type-check and test` keeps its name; `deploy-render.yml` uses `workflow_run` on CI completion plus a `gate` job (success/event/branch/repository/path checks, `actions: read`) and manual-dispatch CI push-run API check; deploy checks out/deploys `needs.gate.outputs.commit`; high-risk tests added for bootstrap orchestration, destroy rm failure, RenderClient token/ID/URL quoting, profile traversal and notebook identifier ordering |
| T3 | S5-S6 | delegated | done | GitHub security gates verified read-only via `gh api`: secret scanning + push protection enabled, Dependabot alerts 204 + security updates enabled, ruleset `main: require CI` id 28824092 requires `Lint, type-check and test` and `Secret scan`; docs updated; conventions/ruff/format/mypy/pytest all green |

## Log

L1: User request verbatim: "autoricé el PR, sincronizá main local, podá las ramas locales restantes y lanzá la última epic, explorala e implementala en un subagent" (authorized implementation of #183 and children #159/#158/#143 on this branch).

L2: Previous worker launch was cancelled by a power outage before edits; `odd/tasks/ci-security-release.md` was untracked and no code edits existed. This launch implemented T1-T3. `deploy-render.yml` remains `disabled_manually`; no Fabric/Render deployment, workflow enablement, git commit/push, or mutating repository-setting API call was performed.

L3: Live read-only verification (2026-12-18) via `gh api`: `security_and_analysis.secret_scanning.status=enabled`, `secret_scanning_push_protection.status=enabled`, `dependabot_security_updates.status=enabled`; `vulnerability-alerts` HTTP 204; `automated-security-fixes` `{"enabled":true,"paused":false}`; ruleset `28824092` (`main: require CI`, enforcement `active`) requires contexts `Lint, type-check and test` and `Secret scan`; workflow `deploy-render.yml` state `disabled_manually`.

L4: Validation observed: `uv run python scripts/check_conventions.py` exit 0 (no output); `uv run ruff check .` "All checks passed!"; `uv run ruff format --check .` "139 files already formatted"; `uv run mypy scripts src tests` "Success: no issues found in 104 source files"; `uv run pytest` "619 passed, 109191 warnings in 38.90s". RED observed before implementation for justfile/platform/CI/Render-gate/profile-traversal/RenderClient-quoting tests; focused suite later 168 passed. Differential check against the HEAD archive in a temp directory showed identical stdout/stderr/exit for schedule dry-runs, CLI `--help` commands, and all justfile dry-runs (all exit 0).
