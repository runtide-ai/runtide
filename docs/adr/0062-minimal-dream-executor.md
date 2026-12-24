# ADR 0062: Minimal dream executor

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0001](0001-official-worker-compatibility.md), [ADR 0047](0047-outcome-evaluation-loop.md), [ADR 0055](0055-worker-result-flush-and-reclaim-fencing.md), [`docs/compatibility.md`](../compatibility.md), [`docs/architecture.md`](../architecture.md)

## Context

The pinned Dreams surface (`POST/GET /v1/dreams`, `GET /v1/dreams/{id}`,
`POST /v1/dreams/{id}/cancel`, `POST /v1/dreams/{id}/archive`) validates inputs, model
configuration, and instructions, and persists a `pending` dream with empty `outputs` and zero
`usage`. Nothing executes it: a created dream stays `pending` forever, and `running`, `completed`,
and `failed` are only accepted stored states.

Dreams are workspace-scoped server-side synthesis jobs over existing workspace resources
(`memory_store` and `sessions` inputs). The server already owns the background execution plane,
lease/fencing persistence, provider routing, model timeout/retry configuration, usage ledger, and
workspace archive transaction semantics. A separate worker protocol, sandbox, session, or model
client would add a second execution engine and a second set of durability and accounting rules
for one bounded LLM call.

## Decision

### Placement and configuration

- Dream execution runs in a background worker inside `ma-server` on the existing background
  store, using the existing `ProviderRouter`/`ModelRouteResolver` and provider-neutral
  `ModelRequest`/`ModelProviderRoute` stream path. It does not create a Managed Agents session,
  environment worker, sandbox, or a second model-call engine, and it exposes no new route or
  configuration variable.
- The worker reuses existing deployment configuration: `MA_HARNESS_LEASE_TTL_SECONDS` is the
  dream lease TTL, `MA_HARNESS_MODEL_TIMEOUT_SECONDS` is the per-attempt model timeout,
  `MA_HARNESS_MAX_MODEL_ATTEMPTS` is the per-attempt retry budget, and
  `MA_HARNESS_CONCURRENCY` bounds concurrent dream executions per scheduler tick (with a small
  fixed batch cap). The scheduler tick interval and claim batch cap are fixed server constants.
- Each tick claims runnable dreams per workspace oldest-first and processes them concurrently up to the
  concurrency bound. The worker stops claiming on shutdown; each execution stops promptly when its
  lease is lost.

### Schema, claim, and fencing

- Migration `0058_dream_executor_leases.sql` adds internal execution columns to `dreams`:
  `started_at`, `lease_owner`, `lease_expires_at`, `claim_generation` (default `0`),
  `attempt_count` (default `0`), and a partial claim index. Existing rows remain valid with zero
  generation/attempts and no lease. RLS, existing uniqueness/status/archive constraints, and the
  pinned response shape are unchanged.
- A dream is claimable when it is not archived, its workspace is not archived, and it is `pending`
  or `running` with an expired lease (`lease_expires_at IS NULL OR lease_expires_at <= now`).
  Claiming selects candidates with `FOR UPDATE SKIP LOCKED` under a workspace `FOR SHARE` guard
  (so workspace archive conflicts with claim), then atomically sets `status = 'running'`,
  `lease_owner`, `lease_expires_at = now + TTL`, increments `claim_generation` and
  `attempt_count`, and sets `started_at = COALESCE(started_at, now)`.
- A running dream whose lease expired with `attempt_count >= 3` is not claimed again; the same
  transaction marks it `failed` with error type `dream_execution_exhausted`, clears the lease, and
  appends a `dream.fail` audit record.
- Lease renewal updates only a row that is still `running` with the same `workspace_id`, `id`,
  `lease_owner`, and `claim_generation`, and whose lease has not already expired
  (`lease_expires_at > now`). Renewal returns `false` when ownership is lost.
- Completion and failure writes verify the same `workspace_id`, `id`, `status = 'running'`,
  `lease_owner`, and `claim_generation` predicate inside their transaction. A stale owner, expired
  and reclaimed claim, canceled dream, or archived-workspace cancellation fails fencing without
  writing outputs, usage, error, or audit changes and without leaving an orphan memory store,
  memory, or version.
- Canceling or archiving a workspace clears any lease fields. `cancel_dream` is idempotent for
  `canceled` and still rejects terminal dreams; a concurrent cancel that wins before completion
  fencing is never overwritten by the executor.

### Workspace archive

- `archive_workspace` runs in one transaction that also transitions every non-terminal
  (`pending` or `running`) dream in that workspace to `canceled` with `ended_at` set and lease
  fields cleared, appending one `dream.cancel` audit row per canceled dream with the archive
  actor. The workspace archive audit row is unchanged.
- Claim rejects archived workspaces, so no pending dream in an archived workspace becomes
  runnable and any in-flight execution loses fencing on its next renewal or terminal write.

### Inputs

- Execution re-reads every declared input within its owning workspace before calling the model.
  A missing memory store or session fails the dream with `dream_input_missing`; an archived
  memory store or session fails it with `dream_input_archived`. Cross-workspace identifiers are
  indistinguishable from missing identifiers by workspace-scoped lookups.
- Memory-store inputs read memories in ascending memory-id order; session inputs read
  primary-visible session events in ascending sequence order. Inputs are deterministic and
  bounded: at most 200 memories per memory store, 200 events per session, 4,000 characters per
  memory content or serialized event, and 50,000 characters of input content across the prompt.
  Content beyond a limit is truncated and marked `[truncated]`; remaining input after the total
  budget is represented by `[input truncated]`. Input content is rendered as untrusted data, not
  instructions.

### Model execution

- The dream `model` JSON (`id` and `speed`) resolves through the server `ModelRouteResolver`. The
  request has one system prompt, one user prompt built from instructions and bounded inputs, no
  tools, `max_tokens = 4096`, and no session affinity id. Text blocks and usage are collected from
  the provider-neutral stream; a stream without a terminal finish event is an attempt failure.
- Each attempt is bounded by the existing model timeout. Before each attempt, during the stream
  wait/collection, and while waiting for retry backoff, the executor checks that its lease is
  still active and renews it periodically. Losing the lease (cancel, archive, expiry and reclaim)
  stops execution immediately; the executor writes no dream result, output, or usage ledger row.
- Failed attempts retry up to the configured maximum with bounded exponential backoff (50 ms base,
  400 ms cap), and usage is accumulated from completed attempts. Route-resolution failure, timeout,
  stream failure, or retry exhaustion fails the dream with stable type `dream_model_error`. Stored
  error messages are control-character-free, whitespace-collapsed, and capped at 512 characters;
  input-source failures use fixed generic messages so internal database details are never stored
  in a dream. Unexpected database errors during execution are logged through `tracing` and leave
  the lease to expire and be reclaimed rather than recording a partial result.
- Before reading inputs or calling the model, the executor checks the workspace monthly token
  budget. A reached budget fails the dream with `dream_budget_exceeded` without invoking the
  provider.

### Outputs and usage

- Successful model output is stored as a new memory store in the same transaction that completes
  the dream. The store has a generated memory-store id, name `Dream <dream_id>`, description
  `Consolidated output of dream <dream_id>`, and metadata `{"dream_id":"<dream_id>"}`; it contains
  one memory at `/dream.md` with one `created` version whose content is the model text. Existing
  memory path and `MAX_MEMORY_CONTENT_BYTES` (102,400-byte) limits apply. The same transaction
  writes `outputs = [{"type":"memory_store","memory_store_id":"<id>"}]`, cumulative usage, status
  `completed`, `ended_at`, clears the lease and error, and appends `dream.complete` (plus the
  memory-store and memory creation audits) with actor `system:dream_executor`.
- Empty or whitespace-only output fails with `dream_output_empty`; output larger than 102,400
  bytes fails with `dream_output_too_large`. Failed dreams keep `outputs = []`, set stable
  `error = {"type": ..., "message": ...}`, set `ended_at`, record accumulated usage, clear the
  lease, and append `dream.fail`. Failed transactions leave no orphan memory store, memory, or
  version.
- Dream usage is stored on the dream in the pinned four-counter `usage` object. Model usage is
  additionally recorded through the existing usage ledger with sentinel session id
  `sys:v1/dreams` and deterministic attempt id `dream_<dream_id>_<claim_generation>`, using the
  resolved provider id and wire model, after a fenced terminal write. Ledger writes happen outside
  the dream transaction; a ledger failure is logged and never changes or overwrites the dream
  result. No ledger row is written when fencing is lost or the dream was canceled.
- `session_id` remains `null`; `started_at` and lease columns are internal and are not exposed on
  the wire.

### Stable error types

Dream execution stores one of these `DreamError.type` values with a bounded message:
`dream_input_missing`, `dream_input_archived`, `dream_budget_exceeded`, `dream_model_error`,
`dream_output_empty`, `dream_output_too_large`, `dream_execution_exhausted`, and
`dream_internal_error` (invalid stored inputs).

### Non-goals

- No UI, synthesized-memory editing flow, or client polling schedule.
- No arbitrary output targets beyond a new workspace memory store with `/dream.md`; no overwriting
  or appending to input stores.
- No trust grants, approval workflow, or new public API fields/routes.
- No cross-workspace Sessions or Dreams access, and no dream-created session.
- No tools, streaming API, structured output schema, or per-dream configuration beyond the pinned
  `inputs`/`model`/`instructions`.

## Consequences

- Created dreams now progress through `pending → running → completed|failed`, produce an
  inspectable workspace memory store, consume the token budget, and record usage and audit rows
  without changing the pinned response shape.
- Operators get bounded, restart-safe execution with at-least-once model attempts and at-most-once
  fenced terminal results; a crashed executor's dream is reclaimed until three claim attempts,
  then fails closed as `dream_execution_exhausted`.
- Archiving a workspace deterministically cancels unfinished dreams and prevents further claims or
  writes.
- The scheduler is single-process per replica but safe across replicas through database claim
  locking and generation fencing; duplicate model calls on lease expiry are possible and reflected
  in ledger attempts per claim generation.
- Dreams docs, compatibility notes, architecture schema list, and testing docs must describe the
  executor and migration.

## Rejected alternatives

- **Track dream execution in a Managed Agents session**: requires agents, environments, session
  lifecycle, and worker tool loops for a single text synthesis call, and would expose a
  `session_id`/event model not in the pinned dream contract.
- **Execute synchronously inside `POST /v1/dreams`**: couples request latency and failure to the
  model call, leaves no restart-safe lease, and cannot survive crashes or honor cancellation.
- **Add a new worker protocol or sandbox backend**: duplicates lease, fencing, and stream handling
  already owned by the server harness and provider adapter.
- **Write output to the input memory store or a caller-chosen path**: mutates user data
  destructively, needs a new wire output shape, and complicates rollback and cross-workspace
  safety.
- **Record usage only in `dreams.usage` without the ledger**: bypasses the existing monthly token
  budget and admin cost reporting.
