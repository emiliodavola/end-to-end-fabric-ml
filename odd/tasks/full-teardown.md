# Full teardown: Render + Fabric (#93)

Objective: one guarded `scripts/destroy_all.py` command to tear down the entire forecast deployment before the Fabric trial expires: disconnect the Render Blueprint, delete the Render web service, destroy the Fabric `analytics` then `dataplatform` workspaces, and remove locally generated parameter files. Dry-run by default; `--yes` required; no capacity or GitHub changes. Branch `feat/full-teardown`. Test runner: `uv run pytest`.

## Specs

S1. `scripts/destroy_all.py` defaults to dry-run, prints the complete plan and exits `2`; only `--yes` executes. `--target all|render|fabric` (default `all`); `--render-service-name` defaults to `fabric-forecast-dashboard`.
S2. Render teardown: `RENDER_API_KEY` required for any Render target; discover the service by exact name and its Blueprint (by name or resource membership); disconnect the Blueprint first, then delete the service. Absent resources are a no-op; malformed API payloads and API/auth errors fail with exit `1` before any Fabric mutation.
S3. Fabric teardown: reuse `destroy.build_plan`/`execute` for configured profiles `analytics` then `dataplatform`, with `clean_params=True`; never touch the Fabric capacity or GitHub repository. `--target fabric` must not require `RENDER_API_KEY`; `--target render` skips Fabric.
S4. Execution report JSON records target, Render service/blueprint results and Fabric workspace reports; absent resources are idempotent no-ops; Render client is injectable for tests.
S5. Tests cover dry-run, `--yes`, discovery/matching, malformed API payload, Render API failure short-circuit before Fabric, absent resources, target filtering, execution order (blueprint → service → analytics → dataplatform), and parameter cleanup.
S6. Command surface and docs updated: `justfile` `destroy-all`, `tests/test_justfile.py`, `docs/runbook.md`, `README.md`, `AGENTS.md`; note Render `.onrender.com` slug is not reusable after deletion, Render API key scopes, and that this is not executed automatically.

## Tasks

| ID | Specs | Route | Status | Evidence |
| --- | --- | --- | --- | --- |
| T1 | S1-S3 | inline | done | `scripts/destroy_all.py` Render API client/discovery/plan/execute + Fabric destroy reuse; live read-only discovery + dry-run verified (exit 2, no mutations) |
| T2 | S5 | inline | done | `tests/test_destroy_all.py` (10 tests) + `tests/test_justfile.py` updated; 370 total tests passed |
| T3 | S6 | inline | done | `justfile` `destroy-all`, runbook/README/AGENTS/D26/render guide; ruff/format/mypy clean; intentionally not executed with `--yes` |

L2: Implemented against `main` (`bd2bcba`). Live read-only verification with the Render CLI token discovered `fabric-forecast-dashboard` service `srv-dchv7lhksfps73ak05n0` and Blueprint `exs-dchuuu4s728c738538lg`; `destroy_all.py` dry-run printed Render Blueprint disconnect → service delete → Fabric analytics → dataplatform and exited `2` without changing Render/Fabric. Full `--yes` execution was deliberately not run (user decides when to tear down before the Fabric trial freeze).

## Log

L1: User requested a script in `scripts/` to kill everything before the Fabric trial expiry, including Render. Quote: "podemos crear un script en scripts/ para matar todo (por ejemplo antes de que se termine el trial en Fabric?) matar todo implicaría también matar en render".
