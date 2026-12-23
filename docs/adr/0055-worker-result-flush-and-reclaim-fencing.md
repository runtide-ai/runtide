# ADR 0055: Worker result flush on stop and reclaim replay fencing

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0001](0001-official-worker-compatibility.md), [ADR 0003](0003-tenancy-and-auth.md), [ADR 0004](0004-events-and-state.md), [ADR 0010](0010-credential-dispatch-and-idempotency.md), [ADR 0021](0021-work-queue-hot-path-fencing-and-indexes.md), [ADR 0040](0040-session-containers-and-egress-proxy.md), [ADR 0053](0053-mcp-discovery-budgets-and-deferred-tool-exposure.md), [ADR 0054](0054-mcp-discovery-transient-failure-degradation.md), [`docs/compatibility.md`](../compatibility.md), [`docs/design/ma-worker.md`](../design/ma-worker.md)
- **Amends**: [ADR 0001](0001-official-worker-compatibility.md) (worker protocol compatibility note: the poll secret gains an internal optional field and a stopped worker uses a bounded best-effort result flush; the public Work shape and session wire contract are unchanged)

## Context

Two reliability gaps can turn a transient stop or claim handover into duplicated tool side effects:

1. **Stop discards a completed result.** A worker can finish executing a tool and receive a stop
   signal (server `stopping`, lease loss, or local shutdown) before it posts `user.tool_result`.
   The previous worker returned `Continue` whenever stop was observed after execution, dropping
   the real result. The server then sees an open call without a result and its claim-generation
   recovery settles it as outcome-unknown on the next harness pass, so the model may retry a
   command whose side effects already happened.
2. **Reclaim re-executes a hanging call.** Work items can be reclaimed by a new worker, which
   rotates `claim_generation` and fences the old session token with `412`. The new worker starts
   from event sequence `0` and replays the canonical log. Any worker-dispatched `agent.tool_use`
   left open by the previous claim looks like eligible work, so the new worker executes it again
   even though the previous claim may have started it or already completed the side effect.

The server already has deterministic, idempotent tool-result event ids
(`tool_result_event_id(tool_use_id)`) and claim-generation fencing: duplicate posts of the same
result are harmless, and cross-generation open calls are closed by server recovery with
`UNKNOWN_TOOL_RESULT`. Those server contracts remain the source of truth; this ADR changes only
how the reference worker behaves around stop and replay, plus an internal hint carried in the
poll-only opaque `secret`.

## Decision

### 1. Bounded best-effort result flush after stop

When a tool execution completes before stop was observed, the worker keeps the genuine
`ToolExecution` and attempts to deliver it:

- The worker no longer skips posting because stop became true after execution. It still does not
  start a tool when stop was already set before execution.
- Stop-cancelled memory write-back never rewrites the real result into a `Memory sync failed`
  error; the original output is preserved for the flush and final memory reconciliation stays with
  lifecycle cleanup.
- `post_result_with_retry` keeps the existing retry and permanent-rejection behavior while the
  claim is active. Once stop is requested it switches to a single bounded best-effort flush with
  `STOPPED_RESULT_FLUSH_TIMEOUT = 2s`:
  - stop before the request or during retry backoff sends exactly one bounded POST;
  - stop while a POST is in flight waits for that same in-flight future up to the bounded flush
    deadline instead of cancelling it or starting an unbounded retry loop;
  - success completes the flush; a permanent rejection such as a stale-token `412`, a transient
    failure, or a timeout logs a warning and returns `Continue` without marking the stopped work
    fatal.
- The event id remains the deterministic `tool_result_event_id(call.id)`, so a duplicate delivery
  stays idempotent and a lost flush is recoverable through server claim-generation recovery.

### 2. Internal `claim_generation` hint in the poll secret

The poll response's `secret` remains an opaque base64url JSON payload to public clients. The
Runtide control plane adds an internal positive integer `claim_generation` equal to the issued
claim's `EnvironmentWorkRow.claim_generation` alongside `sessions_token`:

```json
{"sessions_token":"ma_st_...","claim_generation":2}
```

- The public `Work` object shape is unchanged: no top-level field, event type, or database schema
  is added or changed.
- The official TypeScript SDK `sessionsTokenFromSecret` helper reads only `sessions_token` and
  ignores additional JSON keys, so unmodified official workers remain compatible.
- `ma-worker` decodes the optional hint into `WorkItem.claim_generation`. Missing, non-integer,
  non-positive, or legacy fixture payloads decode to `None`; malformed secrets still fail as
  before.

### 3. Reclaimed claim suppresses unsettled replay

When initial replay completes and `WorkItem.claim_generation` is `Some(generation)` with
`generation > 1`, the worker marks every currently known unsettled call in
`SessionToolState` as started without executing it (`suppress_unsettled`). Those calls belong to
an earlier claim generation; server recovery closes them with `UNKNOWN_TOOL_RESULT`, and the
worker does not fabricate a result.

- Calls that arrive after replay completes (live events of the current claim) execute normally.
- A reconnect under the same claim does not re-run suppression, so live open calls started by the
  current claim are not suppressed.
- A server `user.tool_result` arriving in the replay or subsequent stream still settles the
  corresponding call in `SessionToolState`.
- `generation == 1` or `None` preserves the previous behavior: replayed unsettled calls are
  executed in event order. The `tip_seq == 0` initial replay path is also a no-op for suppression
  because no replayed calls exist.

### 4. Known limitations

- Non-Runtide reference workers that do not read the `claim_generation` hint keep their previous
  replay behavior and rely on their own result flushing and the server's claim-generation recovery.
- A worker crash that happens before any flush still leaves the open call to server recovery; no
  cross-worker attempt journals or new event types are introduced.
- A stale-claim rejection received by the active-claim retry path before stop is observed remains
  fatal as before; the non-fatal bounded-flush rule applies once stop has been observed.
- Sandbox-internal cancellation can still return a real error result (for example a cancelled bash
  command when stop races completion) and that result is flushed; worker tools that return no
  execution after external cancellation do not post a result. Both paths are idempotent and any
  unsettled call remains covered by server recovery.
- Server recovery, fencing predicates, and the database schema are unchanged.

## Consequences

- A tool completed just before stop is far more likely to deliver its result once, reducing
  duplicate side effects and outcome-unknown recovery noise during graceful stops and lease loss.
- Reclaimed workers avoid re-executing hanging calls from a previous claim generation; the call is
  settled as outcome-unknown and any retry requires explicit model authorization.
- Official workers and legacy Runtide control planes remain wire-compatible because the hint is
  optional and the public Work shape is untouched.
- Tests cover stop-after-execution flushing, bounded in-flight/backoff flush behavior, stale-claim
  rejection tolerance, optional secret decoding, poll secret contents, reclaim suppression,
  generation-1/`None` replay behavior, and reconnect non-suppression.

## Rejected alternatives

- **Let stop drop completed results and rely solely on server recovery.** The server can only
  record an outcome-unknown error; it cannot recover the real output, and the model may retry
  side-effecting tools.
- **Unbounded retries after stop.** A stopped or reclaimed claim's token may be fenced; retrying
  without a bound delays cleanup and holds workers on dead claims.
- **Adding a public `claim_generation` field to `Work` or a new session event.** That would change
  the pinned official wire contract for every client and require an OpenAPI/SDK compatibility
  break; the opaque secret payload is the narrowest extension point.
- **Adding a database migration or cross-claim attempt journal in the worker/server.** Existing
  claim-generation fencing and recovery already provide the authoritative settlement; this change
  only prevents the reference worker from replaying open calls blindly and preserves completed
  results on stop.
