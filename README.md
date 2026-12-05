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

For the full bootstrap → deploy → bronze → silver sequence, see
[`docs/runbook.md`](docs/runbook.md#from-zero-to-silver).

## Documentation

- [`docs/architecture-decisions.md`](docs/architecture-decisions.md) — decision record: target, hierarchy, medallion, ingestion, replay, monitoring, anti-clickops.
- [`docs/nyc-tlc-dataset-notes.md`](docs/nyc-tlc-dataset-notes.md) — measured dataset evidence: schemas, data quality, baselines, zone flow graph.
- [`docs/runbook.md`](docs/runbook.md) — current state, verified commands, gotchas, next steps.
- [`docs/fabric-item-deployment.md`](docs/fabric-item-deployment.md) — Fabric item format, publishing and parameterization.
- [`AGENTS.md`](AGENTS.md) — conventions and hard rules for AI coding agents.

## Status

Foundation and bronze are in place. The project environment is up (uv project with `fab` and
`fabric-cicd` pinned); the trial workspace `ws_dataplatform_dev` exists with `bronze` / `silver` /
`gold` / `ops` folders; `scripts/bootstrap.py` idempotently provisions the workspace, the folders
and three **schema-enabled** lakehouses — `lh_bronze`, `lh_silver`, `lh_gold` (one per medallion
layer, each in its folder); and `conf/manifest.csv` pins the 360 monthly files of the critical path
(2019-02 → 2026-07, ~44.5 GiB). Bulk bronze ingestion completed on 2026-12-04: four tables
(`bronze_yellow`, `bronze_green`, `bronze_fhv`, `bronze_fhvhv`), 90 monthly partitions each
(360/360), with zero failures. Silver is built and validated on 2026-12-05:
`lh_silver.dbo.silver_trips` holds one canonical row per trip, `Validate_Silver` passed schema,
row-count, CDF and fhvhv-total checks, and `lh_gold` is still empty.

**Dataset and target are decided**: NYC TLC trip records from the official source, history from
2011-01, predicting `completed_trips` per channel × hour through a bronze → silver → gold
medallion. The decision record is in [`docs/architecture-decisions.md`](docs/architecture-decisions.md)
and the dataset evidence in [`docs/nyc-tlc-dataset-notes.md`](docs/nyc-tlc-dataset-notes.md).

Next: build gold hourly/daily aggregates with the DST grid and origin-relative features, then the
168-hour model and the August replay. The Phase 0 checks (OneLake storage limit and 15-minute
scheduler cadence) run in parallel and gate the replay.
