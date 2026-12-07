# August 15-minute replay (#35, D9/D20)

Objective: produce the August 2026 live month through the 15-minute replay (`bronze_slice` -> silver -> gold), with a persisted ledger, in-order idempotent slots and an accelerated fallback. Branch `feat/august-replay`. Delivery: work-unit commits on this branch; a PR when requested. Test runner: `uv run pytest`.

## Specs

S1. `gold_replay_ledger` exists with the D20 columns and a lease.
S2. Missing slices are processed in order; a retried tick resolves to the same slice.
S3. The 2026-07 equivalence test passes exactly in a test schema.
S4. August 2026 is produced by the replay and the serving watermark advances.
S5. The 15-minute schedule is created and documented.
S6. Accelerated fallback: the remaining August slots run in one pass and produce the same gold as the real-time mode for the same slots.
S7. The ledger key is `(slice_id, service)`; statuses are `pending|running|done|failed|missing|quarantined`; failed rows are retried up to 3 attempts and then skipped, never blocking later slices forever.
S8. A partial-month gold write does not zero-fill future hours; the finalized hour is `max(ds) - 3h` (D25).
S9. `lag_minutes` / `lag_alert` use the simulated replay clock during a replay.
S10. Each slice is written with delete + insert or MERGE on the partition key (D20).
S11. A lock/lease prevents overlapping cycles (D20/D9).
S12. The cycle is idempotent and skips when the previous one is still running (D9).

## Tasks

| ID | Spec | Route | Status | Commit / evidence |
| --- | --- | --- | --- | --- |
| T1 | S1, S2, S7, S12 | inline | done | `31cb58c`; `scripts/replay.py`, `tests/test_replay.py`; RED `ModuleNotFoundError`, GREEN 13 passed |
| T2 | S8, S10 | inline | pending | slice write into hourly gold |
| T3 | S5, S11 | inline | pending | scheduler + Phase 0 |
| T4 | S3 | inline | pending | 2026-07 equivalence |
| T5 | S6 | inline | pending | accelerated mode |
| T6 | S9 | inline | pending | simulated clock |
| T7 | S4 | inline | pending | August + watermark |
| T8 | docs | inline | pending | D9 / D20 / runbook |

## Log

L1 (2026-12-07): "segui tu orden sugerido, vamos con eso, lo que es necesario que te responda planteamelo como pregunta y presentamelo en facil". Approved fallback: run as many real-time cycles as fit; process the remaining August slots in one accelerated pass; #36 evaluates the union.

L2 (2026-12-07): Decisions: #25 closed, D13 stands; #27 keeps #36 as its only open child; #42 owns the promotion mechanism and #37 consumes it; #38 destroy lands before #39's drill; #40/#41/#43 wait until after the August holdout.

L3 (2026-12-07): T1 started. Design: pure slot and ledger helpers live in `scripts/replay.py` (same pattern as `gold_helpers.py`); the Fabric notebook mirrors them or imports them through an Environment, decided in T2.

L4 (2026-12-07): T1 delivered in `31cb58c`. `ReplayPlan`, `LedgerRow`, `ReplayStatus`, `initial_ledger`, `merge_ledger`, `next_actionable`, the `mark_*` transitions, `apply_row`, `summarize` and `window_complete`. 13 tests; `ruff check`, `ruff format --check`, `mypy scripts src tests` and the full `pytest` (181 passed) are green. D9 and D20 updated with the fallback, the ledger key, the status enum and the retry/quarantine rule.
