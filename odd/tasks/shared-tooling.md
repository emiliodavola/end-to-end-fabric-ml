# Shared Tooling — ODD feature (#182, children #154/#160)

Objective: consolidate the Fabric CLI wrapper and duplicated shared logic (#154), then derive script paths/profiles from configuration and make Environment publishing observable (#160).

Branch: `feat/shared-tooling`. Delivery: work-unit commits on this branch; PR when requested. Test runner: `uv run pytest`.

## Specs

- S1 (#154): Make `fabric_cli` the only Fabric CLI wrapper with a configurable timeout and bounded retries for idempotent reads; standardize error types and exit codes.
- S2 (#154): Extract one month parser/helper implementation and one interval-metrics implementation (dashboard imports the library version).
- S3 (#154): Reuse the deterministic capacity selector in `versions.py`; ambiguous capacity selection is refused with a clear error matching bootstrap behavior.
- S4 (#154): Add unit tests for timeout, retry, error mapping, parser parity, and capacity ambiguity while preserving existing behavior.
- S5 (#160): Load profile/item paths and profile lists from `conf/<profile>.toml` instead of hardcoded literals.
- S6 (#160): `deploy.py --types Environment` fails clearly when no Environment folder is staged.
- S7 (#160): Long Environment publishes log start/end with elapsed time, and docs include expected duration/timeout guidance.
- S8 (#160): Tests cover config-driven paths and the empty-Environment guard; existing CLI behavior stays compatible.
- S9: `uv run pytest` and `uv run ruff check .` pass.

## Tasks

| ID | Specs | Route | Status | Evidence |
| --- | --- | --- | --- | --- |
| T1 | S1-S4 | inline | done | `fabric_cli` timeout/read retries, shared month/capacity/interval helpers; focused tests |
| T2 | S5-S8 | inline | done | config-driven schedule/status/version paths; deploy Environment guard + elapsed logs; tests |
| T3 | S9 + docs | inline | done | runbook/ADR/AGENTS/docs consistency + full gates; 540 passed, conventions/ruff/format/mypy/pre-commit/pip-audit clean |

## Log

L1: User request verbatim: "vamos arrancá con #182" (parent #182: Shared Tooling, children #154 and #160).

L2: T1 delivered: shared `fabric_cli` wrapper with timeout and bounded read retries; `month_utils`, `capacity_utils`, and `interval_metrics` reuse; capacity ambiguity refusal; tests added and green.

L3: T2 delivered: `[scheduling]` and `[status]` config drive schedule/status paths, profile discovery and Environment runtime path come from config; `deploy.py` rejects missing Environment folders and logs elapsed publish time; docs updated.

L4: Full validation green: `uv run pytest` **540 passed**, `scripts/check_conventions.py`, `ruff check`, `ruff format --check`, `mypy scripts src tests`, `pre-commit run --all-files`, and `pip-audit` (no known vulnerabilities; local `fabric-forecast` package skipped because not on PyPI).
