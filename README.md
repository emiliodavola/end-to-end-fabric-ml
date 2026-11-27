# end-to-end-fabric-ml

Proof of concept: an end-to-end supervised ML system on **Microsoft Fabric**, provisioned entirely
from the CLI (anti-clickops). Everything — workspace, lakehouse, notebooks, pipelines, ML
experiments and models — is created from code, not from the portal.

## Quickstart

```powershell
uv sync --frozen
uv run pre-commit install
uv run fab auth login
uv run fab ls
```

## Documentation

- [`docs/runbook.md`](docs/runbook.md) — current state, decisions, verified commands, gotchas, next steps.
- [`AGENTS.md`](AGENTS.md) — conventions and hard rules for AI coding agents.

## Status

Early scaffold: uv project with `fab` and `fabric-cicd` pinned; trial workspace `fabric-ml-poc` and
lakehouse `lh_poc` created from the CLI. The supervised task (classification vs regression) and the
dataset are still open.
