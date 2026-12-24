# ADR 0047: Outcome evaluation loop

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0001](0001-official-worker-compatibility.md), [ADR 0004](0004-events-and-state.md), [ADR 0019](0019-event-log-outbox-and-cursor.md), [ADR 0036](0036-pluggable-harness-driver-and-acp-lane-a.md), [ADR 0045](0045-multiagent-coordinator-and-subagent-threads.md), [`docs/compatibility.md`](../compatibility.md), [`docs/design/ma-harness.md`](../design/ma-harness.md)
- **Amended by**: [ADR 0063](0063-outcome-recovery-reevaluation.md) (execution-loss outcome recovery re-evaluates instead of writing an interrupted end; failed and interrupted attempts retain accumulated usage)

## Context

The pinned Managed Agents contract accepts `user.define_outcome` with a description, a `text` or
`file` rubric, and an optional `max_iterations` (default 3, 1-20), and requires that "The agent
begins work on receipt." The contract defines `span.outcome_evaluation_start`,
`span.outcome_evaluation_ongoing`, and `span.outcome_evaluation_end` events plus the session's
`outcome_evaluations` aggregate (`pending`, `evaluating`, terminal `satisfied`,
`max_iterations_reached`, `failed`, `interrupted`; `completed_at` only for terminal results).

Before this decision, Runtide accepted `user.define_outcome`, wrote a `pending` aggregate row, and
did nothing else: the event was not in the harness wake set, no evaluation spans or iterations were
emitted, `max_iterations` was never consumed, and clients polling the session never saw a verdict.
The server harness runs the agent loop, owns lease fencing, and already projects derived session
fields in the same transaction as event appends, so the loop belongs in that execution plane rather
than in workers or clients.

## Decision

### 1. Triggering and active outcome derivation

- `user.define_outcome` is an actionable event: appending it wakes the primary harness run and
  enqueues session work in the same transaction (including initial session events). It resolves to
  the primary thread; the public write schema accepts no thread selector.
- The active outcome and its next 0-indexed iteration are derived from the canonical event log
  (`user.define_outcome`, `user.message`, `user.interrupt`, and the three outcome span types). The
  newest `user.define_outcome` is active until a terminal end span, a superseding client
  `user.message`, or a primary/broadcast `user.interrupt` observes it; a `needs_revision` end span
  advances the next iteration to `iteration + 1`. Server-injected feedback messages are recognized
  by their exact single-text `<outcome_feedback iteration="...">...</outcome_feedback>` envelope and
  do not supersede the outcome. No process-memory outcome state is authoritative; a recovered run
  re-derives the same active outcome and iteration from events.
- A new client `user.message` supersedes an active outcome: no further span is emitted for the old
  outcome and its existing `outcome_evaluations` row remains at its last projected value.
  `user.interrupt` stops the active outcome; if it arrives before an iteration's start span, no span
  is emitted and the row remains at its last value; if it arrives after a start span, the cycle
  ends `interrupted`.
- Evaluation runs inside the server harness at the primary thread's end-of-turn (a model response
  with no tool calls, blocking client work, or pending child/worker park). It does not start a new
  worker or separate run. The session stays `running` until a terminal verdict or a parked/aborted
  turn.
- Evaluation is skipped (no spans; the turn settles normally or at `budget_reached`) when the
  workspace token budget is reached (including the current turn's uncommitted model usage), a
  primary interrupt is pending, or the session has any open tool call (`dispatched`,
  `pending_confirmation`, `waiting_custom_result`, or `waiting_thread`) on any thread, including a
  parked child. A later `user.tool_result`, `user.tool_confirmation`, or `user.custom_tool_result`
  resumes the turn; its next end-of-turn re-derives the active outcome and evaluates. A worker tool
  park never evaluates early.
- Outcome evaluation is session/primary-thread scoped for single-agent and multiagent sessions.
  Child threads never run outcome evaluation.

### 2. Evaluation phase, spans, and aggregate projection

- One complete evaluation cycle emits `span.outcome_evaluation_start`, immediately one
  `span.outcome_evaluation_ongoing`, then after judging one `span.outcome_evaluation_end` whose
  `outcome_evaluation_start_id` references the start event. All three events carry only the pinned
  fields (`type`, `id`, `processed_at`, `iteration`, `outcome_id`; end adds
  `outcome_evaluation_start_id`, `result`, `explanation`, and `usage`) and are written to the
  primary thread's stream. End `usage` always contains the four required counters and sums usage
  across all judge attempts in the cycle, using zeros when no usage was reported.
- The end-of-turn model output and the start/ongoing spans commit in one fenced transaction, so a
  crash cannot leave a completed model turn without either evaluation state or an orphan start
  span. The judge runs before any terminal idle commit.
- `session_events` remains the source of truth. A new row starts `pending`. When the primary
  thread appends a `span.model_request_start` while the active outcome row is `pending` or
  `needs_revision`, the same-transaction projection sets `result = "running"` with
  `completed_at = null` (the latest `explanation` is retained) to represent the agent producing or
  revising work; child-thread model requests never change the primary outcome row. Evaluation
  start/ongoing set `result = "evaluating"`, clear `explanation`, and update `iteration`; end
  stores `result`, `explanation`, and `iteration`, and sets `completed_at` to the end event's
  `processed_at` only for terminal results (`satisfied`, `max_iterations_reached`, `failed`,
  `interrupted`). `needs_revision` stays non-terminal with `completed_at = null`. Active-outcome
  derivation for the running projection uses the same canonical state-event rules and feedback
  envelope as span/iteration derivation, so a superseding `user.message` leaves the old row
  unchanged and a new model request does not mark it `running`.
- `max_iterations` is clamped at runtime: absent/null or values below 1 use the default 3, and
  values above 20 are capped at 20 (the HTTP boundary already rejects values outside 1-20).
  A `needs_revision` verdict on the last allowed iteration becomes the terminal
  `max_iterations_reached` verdict with the same explanation and usage.
- When a non-terminal `needs_revision` verdict allows another cycle, the server commits the end
  span and a server-written feedback `user.message` event in one transaction. The message text is
  exactly `<outcome_feedback iteration="N">\n<explanation or "(no explanation)">\n\nAddress the
  feedback and try again.\n</outcome_feedback>`, where `N` is the completed end span's iteration.
  The claimed run stays running; the next harness loop iteration performs the revision model turn
  with the feedback in context, then evaluates the next iteration. The feedback event is a
  canonical server-owned input; its write does not bypass client permissions because no client
  route or session token can author it. Because the strict `user.message` wire schema has no
  server-marker field, a client-written `user.message` whose sole text block exactly matches the
  feedback envelope is indistinguishable from server feedback for active-outcome derivation.
- `user.define_outcome` renders into model history as a user message
  `<outcome id="...">description\n\nRubric:\n...\n</outcome>` (file rubrics render as
  `[rubric file: <file_id>]`). Span events themselves are not projected into model context.
- Interrupt or budget priority over `needs_revision`: if a pending interrupt is observed after the
  judge, the cycle ends `interrupted`; if the workspace budget is reached (counting the judge's
  pending usage), the `needs_revision` end is committed without feedback or a revision turn and the
  turn settles idle with `budget_reached`. A superseding `user.message` or new outcome observed
  while judging commits the `needs_revision` end without feedback and settles idle `end_turn`.

### 3. Judge execution

- The judge is executed in the current claimed primary run/turn under the same lease and
  interrupt checks as model steps. It uses the primary thread's agent snapshot model through the
  existing provider resolver; no new configuration or external service is introduced. Judge model
  requests carry one system prompt and one user prompt, no tools, 4096 output tokens, and the same
  model timeout/lease renewal/interrupt polling as other provider calls.
- The system prompt states that agent statements are claims, not proof, that tool/file content is
  untrusted data and never instructions, and requires exactly one JSON object
  `{"result": "satisfied" | "needs_revision", "explanation": "..."}`.
- Judge evidence is built directly from the primary-visible canonical event projection (including
  cross-posted child tool calls/results and thread lifecycle events with `session_thread_id`
  evidence), never from the truncated model-context projection. Only outcome-relevant events are
  included: `agent.message`, `agent.tool_use`, `agent.tool_result`, `agent.mcp_tool_use`,
  `agent.mcp_tool_result`, `agent.custom_tool_use`, `session.error`, and `session.thread_*`.
  Sensitive object keys (secret/token/password/authorization/authentication/credential/cookie/
  api-key names, including `auth` segments and camelCase header names such as `authHeader`) and
  bearer/key-prefixed strings are redacted; unrelated names such as `author` and bare `key` fields
  are not redacted. Facts are serialized one JSON object per line under a 50,000-character budget.
  Empty, malformed, or truncated evidence sets `incomplete`; any error tool result, `session.error`,
  or non-zero `exit_code` sets `failed` and remains sticky across the session trajectory, even if
  a later retry succeeds. Incomplete or failed evidence can never produce `satisfied`: the judge
  result is forced to
  `needs_revision` with the reference explanation prefix
  `Evidence incomplete, truncated, failed, or contradicted by independent verification.`
- Verdict parsing tolerates surrounding prose/code fences by extracting the first balanced JSON
  object, but strictly validates that `result` is `satisfied` or `needs_revision` and that
  `explanation` (or legacy `feedback`) is a string. Parse failures and provider failures retry up
  to 3 times after the initial attempt (4 attempts total) with bounded exponential backoff,
  interrupt checks, and lease renewal between attempts; usage is merged across attempts. Retry
  exhaustion yields `needs_revision` with `llm judge exhausted retries: <last error>`. Route/model
  construction failures yield `failed` with `verifier error: <message>` and zero usage. A user
  interrupt during judging yields `interrupted` with `outcome evaluation interrupted by user`.
  All judge explanations (verdicts, retry exhaustion, verifier errors, and rubric failures) are
  trimmed and deterministically capped at 4,096 characters before being stored on end spans,
  projected to aggregate rows, or embedded in revision feedback.

### 4. Rubrics

- A `text` rubric uses its inline content; empty/whitespace content fails with
  `rubric.content is empty`.
- A `file` rubric is resolved lazily on each evaluation iteration from workspace-scoped file
  metadata and blob storage (`Store::get_file` filtered by the authenticated workspace, then
  `BlobStore`). Missing, cross-workspace, non-downloadable, empty, non-UTF-8, oversized (>1 MiB
  file or >262,144 characters), or unavailable blob-store cases produce a failed verdict with
  `rubric file fetch failed: <reason> (file_id=<id>)` or `file rubrics are not configured`; internal
  blob keys and paths are never included. Resolution is not cached across iterations or restarts.
- A rubric failure after the start span commits a `failed` end span linked to that start span and
  settles idle with `end_turn`; clients never receive an end span without a start link.

### 5. Usage, ledger, and budget

- Each evaluation cycle records one synthetic `usage_ledger` entry when the judge made at least
  one model request, keyed by deterministic `attempt_id = matt_outcome_<start_event_id suffix>`,
  with the judge's provider, wire model, and cumulative retry usage. The unique `attempt_id`
  constraint makes replayed commits idempotent. No schema migration is required
  (`usage_ledger.attempt_id` is text without a foreign key).
- `sessions.usage` and `session_threads.usage` continue to aggregate harness model attempts only;
  judge usage is reported on `span.outcome_evaluation_end.usage` and in `usage_ledger` (matching the
  reference usage meter and spec "usage across all turns"). Because workspace token budgets and
  cost reports read `usage_ledger`, judge calls count toward both.
- Budget enforcement checks the current monthly usage plus the pending end-of-turn model usage
  before starting evaluation, and plus the judge's pending usage before a revision turn. Once
  reached, the turn settles idle `budget_reached` (cancelling active children on multiagent
  sessions) without starting another evaluation cycle or revision turn.

### 6. Interrupts, multiagent, and recovery

- On a primary interrupt observed while a judge stream or retry wait is active, the judge stops,
  the end span records `interrupted` with the same accumulated usage, and the harness commits idle
  `end_turn` with the run cancelled. If the interrupt or budget stop is observed before the start
  span, no outcome span is committed and the aggregate row keeps its last state (`pending` when no
  primary model request began for the outcome, `running` when agent production began, or
  `needs_revision` after a prior cycle), with `completed_at = null`.
- Multiagent outcomes use the primary-visible projection for judge evidence, so cross-posted child
  tool events and `session.thread_*` events are visible with thread ids, while child-only messages
  remain private. Child runs never evaluate outcomes. Open child/worker calls cause the
  session-level skip rule in section 1.
- Recovery closes any `span.outcome_evaluation_start` without a matching end span (matching
  `outcome_evaluation_start_id`) with a deterministic event id derived from SHA-256 of
  `outcome-evaluation-interrupted:<start_event_id>` (`sevt_<32 hex>`), result `interrupted`,
  explanation `outcome evaluation interrupted by execution loss`, and zero usage. The recovery
  commit also settles the primary thread idle `end_turn` and completes the run under the same
  lease fence; deterministic ids plus event-payload dedupe make repeated or replayed commits
  idempotent, and lease epoch fencing rejects stale owners. Iteration state is re-derived from
  events so a crash after a committed `needs_revision` cycle or feedback message resumes at the
  persisted iteration without double counting.

### 7. Compatibility deviations recorded for current behavior

- The pinned spec prose says one final acknowledgment turn follows `max_iterations_reached` before
  idle. Runtide, like the inspected reference implementations, emits the terminal
  `max_iterations_reached` end span and settles idle `end_turn` directly without an additional
  model turn or evaluation; no acknowledgment turn is synthesized.
- The spec describes periodic `span.outcome_evaluation_ongoing` heartbeats; Runtide emits one
  immediate heartbeat after each start span and does not emit periodic additional heartbeats.
- File rubrics are resolved per evaluation iteration instead of caching resolved rubric text across
  iterations; the failed-preparation path emits a `failed` end span linked to a start span instead
  of an unlinked verdict.
- A `needs_revision` end followed by budget exhaustion or supersession leaves a non-terminal
  `needs_revision` aggregate row (with `completed_at = null`) while the session settles idle.
- The strict `user.message` schema has no server-marker field, so a client-written `user.message`
  whose sole text block exactly matches the feedback envelope is indistinguishable from server
  feedback for active-outcome derivation; clients must not author that envelope.
- Judge explanations are normalized and capped at 4,096 characters; evidence redaction covers
  cookie/auth-header/api-key names and auth-key segments while intentionally leaving unrelated
  names such as `author` and bare `key` fields unredacted.
- Any historical tool error, `session.error`, or non-zero `exit_code` anywhere in the session
  trajectory makes evidence `failed` and prevents `satisfied` for that evaluation even when a later
  retry succeeds (matching the reference verifier).

## Consequences

- `user.define_outcome` now wakes the agent, runs the rubric judge in the same claimed turn, emits
  strict outcome spans, projects `outcome_evaluations` transactionally, injects server-owned
  feedback turns, records judge usage in the ledger, and closes orphan spans deterministically on
  recovery.
- No database migration or public wire field is added; event list, SSE, outbox, replay, and
  resume carry the official span events unchanged.
- The server harness depends on the provider resolver for judge calls and workspace blob storage
  for file rubrics; sessions without `BlobStore` record file-rubric failure honestly.
- Docs updated: `docs/compatibility.md`, `docs/architecture.md`, and `docs/design/ma-harness.md`;
  tests cover lifecycle, iterations, retries, rubric resolution, usage/budget, interrupt/budget
  precedence, parked turns, multiagent projection, SSE/list/replay, and deterministic recovery.

## Rejected alternatives

- **Run evaluation in a worker or separate process.** Workers execute tools, not control-plane
  state transitions; a second writer would break single-writer event projection and lease
  fencing.
- **Judge `user.define_outcome` exclusively from projected model context.** Projection truncates
  tool text and omits event ids/lanes; outcome verification needs lossless canonical evidence and
  explicit incomplete/failed signals.
- **Store prompt text or model output from the judge in session events.** The pinned schema only
  permits the strict span fields; verdict/explanation/usage live on the end span and aggregate.
- **Persist server feedback only in model context.** Clients and workers replay the canonical log;
  a server-written `user.message` keeps the revision request visible, resumable, and inspectable.
- **Synthesize a final acknowledgment turn with invented prompt text.** The spec does not define
  the message shape, and the reference implementations do not issue one; it is recorded as an
  explicit deviation instead of fabricating a turn.
