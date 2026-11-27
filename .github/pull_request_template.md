## What this changes

<!-- Two or three lines. What changed and why. Link the runbook section, issue, or Fabric docs involved. -->

Closes #

## Type

- [ ] Documentation or runbook
- [ ] Tooling, configuration, or environment
- [ ] Fabric provisioning or deployment (control plane / item plane)
- [ ] ML pipeline or model (data plane)
- [ ] Tests or CI

## Fabric impact

- [ ] This change does **not** touch any Fabric resource.
- [ ] This change creates or updates Fabric resources, and it is **idempotent** (running it twice does not break anything).
- [ ] `destroy` remains separate from `deploy` and is explicitly guarded.
- [ ] New resource names/IDs are documented in `docs/runbook.md` or in `conf/`.

## ML impact (if applicable)

- [ ] The supervised task, target, and metric are documented.
- [ ] The split respects time/group structure (no leakage).
- [ ] The Fabric **Environment item** pins the runtime libraries (not only `uv`).

## Checks

- [ ] The pull request has an assignee.
- [ ] `uv sync --frozen`
- [ ] `uv run ruff check .`
- [ ] `uv run ruff format --check .`
- [ ] `uv run mypy .`
- [ ] `uv run pytest`
- [ ] `uv run pre-commit run --all-files`
- [ ] No secrets, tokens, or connection strings in the diff.
- [ ] Commits are on a feature branch (never `main`) and are reviewable work units.
- [ ] Docs and tests updated alongside the behavior.

## Notes for the reviewer

<!-- Where should a reader look first? Any open question or known limitation? -->
