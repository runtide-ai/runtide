# ADR 0063: Outcome recovery re-evaluation and failed-attempt usage retention

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0047](0047-outcome-evaluation-loop.md), [ADR 0036](0036-pluggable-harness-driver-and-acp-lane-a.md), [`docs/compatibility.md`](../compatibility.md), [`docs/architecture.md`](../architecture.md)

## Context

ADR 0047 section 6 records that recovery closes any unmatched `span.outcome_evaluation_start` with a
deterministic `interrupted` end span (explanation `outcome evaluation interrupted by execution
loss`, zero usage) and settles the primary thread idle while completing the run. That path treats
execution loss (for example a restarted or lease-lost primary run during judging) as if the user
had interrupted the outcome: the outcome becomes terminally `interrupted`, the run is completed,
and no later run can resume evaluation or derive a real verdict. It also writes a zero-usage end
span and a deterministic end event id that only exists for this synthetic close-out.

Separately, model attempts discard the usage accumulated from provider events whenever the attempt
does not finish normally: a stream error or stream end without a terminal finish event, a
per-attempt timeout, an interrupt, or a lease loss all return without the `StepFinish` usage, and
the attempt settlement commits (`record_attempt_retry`, `commit_driver_failure`,
`abort_interrupted_stream`) record zero usage. Judge attempts behave the same on timeout, stream
failure, and interrupt, so the end-span usage and `usage_ledger` entry under-report work that the
provider already reported. Crash recovery cannot recover memory-only usage, which must stay zero
instead of being fabricated.

## Decision

### Outcome recovery re-evaluation

- Execution loss or lease loss during an outcome evaluation no longer writes an `interrupted` end
  span, completes the run, or settles the thread idle. Recovery instead inspects the canonical
  state events: when the newest primary-thread evaluation start has not been settled by a later end
  span, a later `user.define_outcome`, or a non-feedback `user.message`, and either the active
  outcome still matches that start's `outcome_id` and `iteration` or an explicit `user.interrupt`
  is pending, the recovered primary run re-enters the existing outcome evaluation entrypoint.
- The re-evaluation emits a new `span.outcome_evaluation_start`, immediately one
  `span.outcome_evaluation_ongoing`, runs the judge, and commits the normal `needs_revision`,
  `satisfied`, `max_iterations_reached`, or `failed` end span with its ledger entry and feedback
  semantics. Trailing orphan start spans are not closed individually; they are superseded by the
  new cycle.
- Only an explicit `user.interrupt` (including a pending broadcast interrupt observed on
  recovery) writes the terminal `interrupted` result. It closes the newest lost start with one
  `interrupted` end span, explanation `outcome evaluation interrupted by user`, zero usage (the
  lost in-flight judge usage is not recoverable), idle `end_turn`, and a cancelled run. The same
  zero-usage interrupted end is used for a live interrupt observed before any judge usage is
  reported.
- Multiple consecutive unmatched start spans for the same active cycle are resolved by one new
  evaluation cycle and at most one end span; repeated recovery passes do not re-enter a completed
  or terminal outcome because the end span settles the active outcome derivation and lease epoch
  fencing rejects stale owners. No deterministic recovery event id, new result enum value, wire
  field, public resume route, or persisted state field is added.
- Superseded outcomes emit no end span, but the aggregate projection converges at the superseding
  event instead of staying open: a non-feedback `user.message` sets every non-terminal
  `outcome_evaluations` row (`pending`, `running`, `evaluating`, `needs_revision`) to the existing
  terminal `interrupted` result with explanation `outcome evaluation superseded by newer user
  input` and `completed_at` at the event's `processed_at`; a new `user.define_outcome` does the
  same for every non-terminal row except the newly created outcome. The terminal predicate matches
  `has_open_outcome`, so later model requests no longer treat a superseded orphan as active.

### Failed and interrupted attempt usage

- The model stream owns the per-attempt timeout while holding the stream accumulator. Stream
  errors, a stream end without terminal `Finish`, the per-attempt timeout, interrupt observation,
  and lease loss all return the usage accumulated before the stop. The outer driver-step watchdog
  remains a crash fallback and still closes stale attempts at zero usage.
- Retry, terminal failure, and interrupted-attempt driver outcomes carry that usage back to the
  control plane. Each attempt is settled exactly once in its fenced commit: the attempt row,
  `span.model_request_end`, session `usage_delta`, and the usage-ledger entry record the same
  non-zero usage, and a retried step records each attempt's own share. A successful completion
  keeps the existing single-billing path unchanged. The host-local session-usage mirror advances
  with the same delta so it stays consistent with the committed delta; workspace budget checks
  read the store ledger rather than that in-memory mirror.
- Judge attempts carry accumulated usage on success, failure, and interrupt; retry attempts are
  summed into the cycle's end-span usage, synthetic ledger entry, and report. Lease loss during a
  model or judge stream cannot be written by the stale owner; the usage is surfaced on the driver
  error for diagnostics but fencing keeps all persistence under the lease. Recovery of a crashed
  in-flight attempt continues to record zero usage in memory because the process-local accumulator
  is gone.

## Consequences

- A session whose primary run loses its lease during judging reaches a real verdict on the next
  claim instead of a permanent `interrupted` outcome, and the active outcome projection settles to
  `satisfied`/`needs_revision`/terminal normally.
- `usage_ledger` and `sessions.usage` include tokens reported by failed, timed-out, and
  interrupted model attempts, so retry paths no longer under-bill; workspace budgets observe the
  same totals.
- A superseded or redefined outcome never remains `evaluating`/open in `outcome_evaluations`: its
  aggregate row converges to terminal `interrupted` at the superseding event timestamp even though
  no canonical end span is emitted.
- ADR 0047 section 6's orphan-close rule is replaced by this decision; the remaining ADR 0047
  outcome loop, evidence, rubric, feedback, and projection rules stay in force.
- The per-attempt timeout bounds provider connection and stream waits; applying a received stream
  event (preview emission/persistence) runs outside the timeout select and is bounded by host I/O
  deadlines, with the outer driver-step watchdog closing stale attempts as the crash fallback.
- Multi-chunk context-compaction summary attempts that fail before a checkpoint commits are a
  carve-out: their already-produced usage is not retained by this decision, which covers model
  and judge attempts.
- Docs updated: `docs/compatibility.md`, `docs/architecture.md`, and `docs/testing.md`. No
  migration or public wire change is required.

## Rejected alternatives

- **Keep writing an `interrupted` end on execution loss.** It permanently closes an outcome the
  user never interrupted and prevents any later evaluation from reaching a real verdict.
- **Close orphan starts with deterministic ids while also re-evaluating.** It emits synthetic end
  spans with zero usage and duplicates cycle reporting; lease epoch fencing already makes
  recovery commits idempotent, so the deterministic id mechanism is unnecessary.
- **Expose a public resume API or new outcome state.** Active outcome/iteration derivation from the
  canonical log already reconstructs the evaluation without a new wire contract.
- **Synthesize an `interrupted` end span when a newer user message or outcome supersedes an open
  outcome.** The superseded outcome must not gain a canonical span, yet leaving its aggregate row
  open would make projectors treat it as active forever; converging the projected row at the
  superseding event keeps spans honest and the aggregate terminal.
- **Bill accumulated usage from an owner that lost its lease.** Unfenced or stale-owner writes
  would let a superseded process interfere with the new owner's accounting; the crash-recovery
  path stays honestly zero.
- **Leave failed/timed-out attempts at zero usage.** Provider-reported tokens were already
  consumed; dropping them under-reports cost and budget usage and makes retries invisible in the
  ledger.
