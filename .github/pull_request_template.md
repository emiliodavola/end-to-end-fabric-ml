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

## Documentation

- [ ] `docs/runbook.md` reflects the new current state, verified commands, gotchas, and next steps.
- [ ] `README.md` status is current (if the change affects user-visible state).
- [ ] `docs/architecture-decisions.md` is updated if a decision, target layout, or open item changed.
- [ ] `docs/fabric-item-deployment.md` is updated if the item format, deployment, or parameters changed.
- [ ] If the Fabric runtime, capacity, workspace runtime or Environment runtime changed, `docs/fabric-versions.md` and `conf/fabric-versions.json` are regenerated with `uv run python scripts/versions.py`.
- [ ] No stale "current state" claim remains: the docs match the code and the Fabric workspace.

## Checks

- [ ] The pull request has an assignee.
- [ ] Documentation checked for drift (AGENTS.md rule 12).
- [ ] If a script, command or recipe changed, the `justfile` is in sync (`uv run pytest tests/test_justfile.py`).
- [ ] Data-plane change: the Fabric validation notebook/job passed (result attached or linked).
- [ ] `uv sync --frozen --group forecast`
- [ ] `uv run ruff check .`
- [ ] `uv run ruff format --check .`
- [ ] `uv run mypy scripts src tests`
- [ ] `uv run pytest`
- [ ] `uv run pip-audit` covers the full installed environment (forecast and app dependency groups)
- [ ] `uv run pre-commit run --all-files` (includes gitleaks)
- [ ] No secrets, tokens, or connection strings in the diff.
- [ ] Commits are on a feature branch (never `main`) and are reviewable work units.
- [ ] Docs and tests updated alongside the behavior.

## Notes for the reviewer

<!-- Where should a reader look first? Any open question or known limitation? -->
