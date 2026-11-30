# end-to-end-fabric-ml

Proof of concept: an end-to-end supervised ML system on **Microsoft Fabric**, provisioned entirely
from the CLI (anti-clickops). Everything — workspace, lakehouse, notebooks, pipelines, ML
experiments and models — is created from code, not from the portal. The Fabric trial itself is the
only one-time portal step.

## Quickstart

```powershell
uv sync --frozen
uv run pre-commit install
uv run fab auth login
uv run fab ls
```

## Documentation

- [`docs/architecture-decisions.md`](docs/architecture-decisions.md) — decision record: target, hierarchy, medallion, ingestion, replay, monitoring, anti-clickops.
- [`docs/nyc-tlc-dataset-notes.md`](docs/nyc-tlc-dataset-notes.md) — measured dataset evidence: schemas, data quality, baselines, zone flow graph.
- [`docs/runbook.md`](docs/runbook.md) — current state, verified commands, gotchas, next steps.
- [`AGENTS.md`](AGENTS.md) — conventions and hard rules for AI coding agents.

## Status

Early scaffold. The project environment is up (uv project with `fab` and `fabric-cicd` pinned) and
the trial workspace `fabric-ml-poc` with lakehouse `lh_poc` was created from the CLI.

**Dataset and target are decided**: NYC TLC trip records from the official source, history from
2011-01, predicting `completed_trips` per channel × hour through a bronze → silver → gold
medallion. The decision record is in [`docs/architecture-decisions.md`](docs/architecture-decisions.md)
and the dataset evidence in [`docs/nyc-tlc-dataset-notes.md`](docs/nyc-tlc-dataset-notes.md).

Next: the pinned ingestion manifest, the medallion pipeline, and the training and scoring flow.
