# Worker idle-session attachment parking

> **Status: Implemented.** This note records the Phase 1 implementation of
> [ADR 0058](../adr/0058-worker-idle-session-parking.md): code layout, transaction/ordering
> choices, and test fixtures. The ADR remains the contract. It does not change the public Claude
> Managed Agents API or the Environment Worker protocol wire shapes.

## Scope

Phase 1 is worker-side execution-capacity decoupling:

- `ma-worker`: attachment manager, execution permits, logical parking, bounded actor inbox,
  stop/cleanup integration, provider-reaper observation and rehydration;
- worker configuration, metrics, operator documentation, and deterministic tests adjacent to those
  changes.

It deliberately does **not** include logical idle eviction, TTL/min-age reclamation, server-side
finalization successor, session actionable watermarks, old-call settlement changes, validated
idle-eviction stop requests, deferred model-output state, or a new worker stop field/header. Those
belong to a separate future Phase 2 ADR/design. Existing work stop, lease-expiry/reclaim, archive,
terminate, delete, and ADR 0055 result-fencing behavior remain unchanged.

No cross-worker sandbox adoption, provider pause/resume protocol, new public Session/event field,
or built-in autoscaler is included.

## 1. Worker attachment runtime

### 1.1 Module layout

Replace `run_claimed_session` and the per-slot `run_slots`/`slot_worker_id` runtime with the
attachment runtime modules below; remove the old per-slot path and its tests instead of keeping a
shim or compatibility switch:

- `ma-worker/src/worker/attachment.rs` (or `attachment/`):
  - `SessionAttachment`, `AttachmentId`, `AttachmentState`
  - claim admission/ack/heartbeat ownership
  - actor message type and bounded channel
  - transition methods and invariant assertions
- `ma-worker/src/worker/scheduler.rs`:
  - `ExecutionRequest`, FIFO permit acquisition, `ExecutionPermit` wrapper
  - queue-wait/permit-hold metrics
- `ma-worker/src/worker/execution.rs`:
  - one execution unit: admission/hydration/readmission, tool batch execution, result posting,
    memory sync
- `ma-worker/src/worker/lifecycle.rs`:
  - poll/claim/reservation loop and worker shutdown; delegates session work to the attachment
    manager
- existing `sse.rs` / `tools.rs`:
  - split stream pumping from tool execution scheduling where needed; keep protocol parsing in
    the existing client layer

### 1.2 State and message model

```text
ClaimReserved -> InitialAdmissionWaiting -> Executing(initial admission/hydration)
Executing(initial admission/hydration) -> Parked (no executable work remains)
Parked -> WaitPermit -> Executing
Any active/parked -> Stopping -> Cleaned
Stopping -> CleanupFailed -> CleanupRetry -> Stopping -> Cleaned
```

`InitialAdmissionWaiting -> Parked` is **not** a direct edge: every claimed attachment must run
its initial admission/hydration unit before parking. The admission unit runs in `Executing`; only
after it completes and finds no executable tool calls does the attachment become `Parked`.

Invariants:

- `attachments + reservations <= MA_WORKER_MAX_ATTACHMENTS`;
- `executing_units <= MA_WORKER_CONCURRENCY`;
- `initial_admission_waiting <= MA_WORKER_CONCURRENCY`, where `initial_admission_waiting` counts
  newly claimed attachments whose initial admission/hydration unit is queued and has not yet
  acquired a permit. When it acquires a permit it leaves `initial_admission_waiting` and is
  counted only in `executing_units`; the sets are disjoint. The bounds are independent: a
  long-poll may return a claim while parked tool calls have filled `executing_units`; the accepted
  claim still enters `initial_admission_waiting` and waits for a permit. Later `waiting_permit`
  attachments (including multiple parked attachments whose tool calls wait for a permit) are
  **not** in `initial_admission_waiting`; they are bounded by `MA_WORKER_MAX_ATTACHMENTS`;
- at most one active or queued execution request per attachment;
- execution state is driven only by the attachment actor;
- no permit is held in `Parked` or `WaitPermit`;
- `CleanupFailed` retains its attachment/reservation and counts in
  `attachments + reservations` until provider absence is confirmed or the bounded cleanup attempt
  cap is reached and the attachment is released best-effort;
- heartbeat and stream tasks never mutate attachment state directly.

Actor input classes:

```text
EventInbox (canonical/preview): CanonicalEvent, PreviewDelta
ControlInbox (priority, never dropped): ExecutionFinished, PermitResult,
StopRequested, LeaseLost, ArchiveOrTerminate, ProviderReaperObserved,
CleanupFinished, Shutdown, Tick
```

Use a bounded canonical-event channel and a separate/coalesced bounded preview slot; canonical
events are never dropped, and when the canonical channel is full the SSE pump stops reading and
resumes from the last canonical `seq` after reconnecting. Preview deltas may be coalesced or
dropped and never advance the canonical cursor. Keep a **separate bounded control/result inbox**
with capacity reserved for execution/permit/stop/lease/cleanup/reaper/shutdown messages; the actor
drains that class with priority and never drops it. Canonical event flood therefore cannot block
`ExecutionFinished`, `StopRequested`, or `LeaseLost`; stop/lease-loss also signals the attachment
cancellation token directly. An execution task records permit metrics and drops its permit guard
when local settlement completes, before waiting for `ExecutionFinished` delivery or any actor
response, so a full event inbox cannot extend permit holding or delay stop/lease-loss.

Long-running admission, hydration/readmission, tool execution, result posting, memory sync, and
cleanup run in separate tasks and report through the control/result channel. The actor itself only
performs short state transitions; it never awaits a long tool/cleanup/model operation inline.

### 1.3 Scheduler and permits

The worker runtime has **one poll/claim loop per worker process**. Before starting a long-poll,
the shared AttachmentManager atomically checks the poll gate
(`initial_admission_waiting < MA_WORKER_CONCURRENCY` and attachment/provider capacity has room),
reserves the attachment-capacity slot, and records the single in-flight poll; it does not reserve
an execution permit. After the poll returns, the manager handles the result in one non-awaiting
transition: an empty result, failure, or timeout releases the attachment-capacity reservation and
clears in-flight state without creating a claim or waiting entry; an accepted claim binds the
reservation, starts acknowledgement/heartbeat, and increments `initial_admission_waiting` before
any await. A single poll loop has at most one in-flight claim. The poll does not reserve an
execution permit, so parked tool calls may fill `executing_units` while a long-poll awaits; the
returned claim still increments `initial_admission_waiting` (bounded by concurrency) and queues
for a permit. The separate bounds `executing_units <= concurrency` and
`initial_admission_waiting <= concurrency` hold; the waiting count prevents greedy claiming
without holding an execution permit.

- Use a fair FIFO permit primitive with owned cancellation-safe guards; do not build a custom
  waiter queue. A dropped/panicked permit task or canceled acquisition drops its owned guard; lease
  loss/stop cancels queued acquisition and active units observe cancellation.
- Poll/claim reserves attachment capacity only; it never acquires an execution permit. Ack and
  heartbeat run in independent tasks and never wait behind execution permits.
- An execution unit captures the currently executable tool-call snapshot when it acquires its
  permit. New tool calls arriving while it runs are not folded into the unit; after settlement and
  result posting the actor releases the permit and tail-requeues a new unit if executable work
  remains. The execution task drops its owned permit guard after local settlement, before blocking
  on completion delivery.
- Every permit acquisition records wait duration; release records hold duration. Metrics use only
  low-cardinality labels.

## 2. Attachment capacity, admission, and parking

- `AttachmentManager` owns the live map, attachment-capacity reservations, provider admission
  capacity, and attachment lifecycle state across the whole worker process. It has no
  eviction/LRU/TTL state in Phase 1.
- Default attachment cap is `max(8, MA_WORKER_CONCURRENCY)` when unset and bounded by provider cap.
  An explicit cap must be at least concurrency and at most every applicable finite provider cap.
  If an unset default exceeds a finite provider cap, clamp with a warning; if clamping would fall
  below concurrency, fail startup with an actionable error. This applies to all providers exposing
  the shared `SessionLifecyclePolicy` cap, including container and Kubernetes.
- Admission flow:
  1. reserve one attachment-capacity slot before polling/claiming new work;
  2. bind the reservation to the claimed work item before acknowledgement;
  3. acknowledge and begin heartbeat immediately, independent of execution permits;
  4. enqueue initial admission/hydration as an ordinary FIFO execution unit and count it in
     `initial_admission_waiting` while queued; once it acquires a permit it leaves that set and is
     counted only in `executing_units`;
  5. admission/hydration must complete before parking; after completion the permit is released and
     the attachment becomes parked if no executable tool calls remain.
- A poll that returns empty, fails, or times out releases its attachment-capacity reservation and
  clears in-flight state without creating a claim or waiting entry.
- Before polling, stop if `attachments + reservations >= MA_WORKER_MAX_ATTACHMENTS`,
  `initial_admission_waiting >= MA_WORKER_CONCURRENCY`, or the configured finite provider capacity
  precheck reports no room. The precheck uses existing static/configured `SessionLifecyclePolicy`
  caps (no new provider API); leave work queued and do not acknowledge or abandon a claim. If a
  provider rejects sandbox creation after a claim is returned, treat it as an admission failure:
  stop/cleanup that work through the existing lifecycle and release the reservation. A claim
  returned while `executing_units` is already full is still accepted into
  `initial_admission_waiting` and waits for a permit. Execution-permit pressure does not trigger
  cleanup or eviction.
- Canceling/terminating while an initial admission is queued removes it from
  `initial_admission_waiting` immediately, cancels the queued unit, and keeps the attachment
  reservation until existing stop/cleanup confirms no sandbox/provider absence. Cancellation during
  admission/hydration stops the unit with its cancellation token and cleans any partial sandbox;
  capacity is released only after cleanup is confirmed.
- While an attachment is stopping or cleaning up and its claim is still active and not
  server-stopped, heartbeat continues. Failed force-stop requests are retried with bounded
  exponential backoff alongside cleanup until the server accepts the stop, reports
  `stopping`/`stopped`, or the lease is invalidated; heartbeat stops after stop acceptance or
  lease loss, and capacity is released after provider absence is confirmed or the bounded cleanup
  attempt cap is reached (best-effort cleanup with a warning and failure metric).
- At attachment/provider pressure, stop polling and leave work queued; never acquire a permit for a
  poll or silently abandon an acknowledged claim.
- A sandbox binding already marked missing by a reaper, or provider cleanup returning
  `NotFound`/already-absent, counts as confirmed provider absence: cleanup succeeds without entering
  `CleanupFailed` and releases attachment/reservation capacity.
- Parked attachments:
  - hold no execution permit;
  - retain the claim, heartbeat, SSE cursor/pump, and claim-bound sandbox handle if present;
  - may be `running` (model wait), `idle(end_turn)`, or `idle(requires_action)`;
  - are counted against `MA_WORKER_MAX_ATTACHMENTS` until existing stop/archive/terminate/
    lease-loss/shutdown cleanup completes;
  - enter `WaitPermit` when a tool call arrives and then one execution unit at a time after a
    permit is granted.
- A capacity reservation is not a provider admission guarantee. If a provider refuses sandbox
  admission, stop polling and leave work queued; if admission fails after a claim is returned,
  stop/clean up that work through the existing lifecycle and release the reservation.
- Same-work reclaim remains covered by existing lease expiry/reclaim and ADR 0055 fencing.
  `claim_generation > 1` replay suppression remains a same-work safeguard; Phase 1 has no
  replacement-work creation in the worker.

## 3. Provider reaper, sandbox verification, and rehydration

- Keep sandbox labels and lookup scoped to `(work_id, claim_generation)`. A parked sandbox is
  never adopted by another claim or worker.
- Change `SandboxFactory::reap_idle` from a fire-and-forget result to a report collection
  (`ReapedSandbox { work_id, claim_generation, session_id, instance_identity }`) or equivalent
  callback/stream; local/no-op providers return an empty report and all
  local/container/Kubernetes/fake implementations and tests are updated together.
- The worker forwards reports to `AttachmentManager`, which matches on both `(work_id,
  claim_generation)` and the expected sandbox instance identity. A report for an unknown/finished/
  lease-lost attachment, a stale claim generation, or a replaced instance is ignored and
  metric-counted; it never mutates another attachment. Matching reports emit
  `ProviderReaperObserved` to that attachment actor, which marks only the binding missing; the
  logical claim stays active and parked.
- Define expected instance identity per provider at admission: container ID/inspect identity,
  Kubernetes Pod UID plus server-visible generation, or local workdir instance marker/nonce. Before
  every execution unit, verify actual identity/presence against that binding; missing, replaced,
  or preflight-incomplete sandboxes trigger full re-admit+rehydrate under the same active claim.
  A handle merely existing is not proof of identity; a stale handle is never adopted.
- Hydration is idempotent and not claim-once-only: every execution unit verifies sandbox identity
  and completion of required hydration (resources, memory stores, skills, read-only mounts);
  re-admission/re-readmission reconciles desired state without duplicating mounts. A provider
  reporting an existing but partially missing sandbox is classified incomplete and rehydrated from
  scratch (or fails closed through existing provider errors), never executed partially hydrated.
- Reaper reports are an optimization, not the sole correctness mechanism. Out-of-band deletion
  (kubectl/OOM/node eviction/container crash) maps to the same full re-admit+rehydrate path.
- If a sandbox disappears or fails while a tool is already executing, do not automatically replay
  non-idempotent execution; return the existing tool failure/result semantics and rely on ADR 0055
  fencing. Only a missing/broken sandbox before the unit starts triggers full re-admit+rehydrate.

## 4. Configuration, metrics, and rollout

### 4.1 Config wiring

`ma-worker` config parsing owns:

- `MA_WORKER_CONCURRENCY` (existing; concurrent execution units per worker process, directly
  replacing the old per-slot loop count);
- `MA_WORKER_MAX_ATTACHMENTS` (default `max(8, concurrency)` when unset; validated against
  `concurrency` and finite provider caps as specified in ADR 0058 section 8).
The worker uses one shared `AttachmentManager`/global scheduler, one poll/claim loop, and the
process `worker_id`. The old `run_slots`/`slot_worker_id` runtime is replaced directly; no
worker-local legacy mode or compatibility switch is retained.

No `MA_WORKER_ATTACHMENT_IDLE_TTL_SECONDS`, `MA_WORKER_ATTACHMENT_MIN_EVICTABLE_AGE_SECONDS`, or
`MA_WORKER_EVICT_REQUIRES_ACTION` is added in Phase 1. Validation and warnings follow ADR 0058
section 8. `.env.example` and `docs/architecture.md` document these settings.

### 4.2 Semantics, metrics, and logs

- Work state `active` means acknowledged + heartbeating, not that sandbox execution started;
  example: ack followed by immediate heartbeat moves starting -> active while admission waits for a
  permit. Metrics/logs expose execution-active separately.
- Worker metrics: attachment limit; attachments by state including waiting-permit;
  execution permit limit/in-use; execution queue depth; permit wait/hold seconds; provider
  admission/reaper events; attachment cleanup failures; lease-loss count. No session/work/sandbox
  ids or secrets in labels.

### 4.3 Rollout order and verification

1. Deploy the directly replaced worker runtime (canary first); verify the shared
   manager/scheduler, one poll loop, process worker id, heartbeats, and metrics. Explicit invalid
   attachment settings and provider-cap violations fail startup immediately.
2. The server schema, public contract, and worker wire shapes do not change in Phase 1, so no
   coordinated server migration is required. Rollback is by redeploying the previous worker
   binary; no in-process legacy switch or dual runtime exists.
3. Verify:
   - worker restart with parked attachments and expired leases;
   - provider reaper/rehydration, late/unmatched reports, and out-of-band sandbox deletion;
   - existing worker stop/archive/terminate/delete and lease-loss paths.
4. Publish operator guidance covering `MAX_ATTACHMENTS` resource impact, active semantics,
   provider reaper rehydration, and Phase 1 attachment-budget limitations (no automatic idle
   eviction; archive/terminate unused Sessions or add worker capacity when capped).

## 5. Test fixture matrix

### 5.1 Worker tests

Use deterministic channels/clock injection and a fake sandbox provider:

- admission does not acquire a permit while polling; the separate bounds
  `initial_admission_waiting <= MA_WORKER_CONCURRENCY` and
  `executing_units <= MA_WORKER_CONCURRENCY` prevent greedy claim while multiple parked attachments
  may enter `waiting_permit`; an initial admission executing is counted only in `executing_units`,
  not simultaneously in waiting; with `CONCURRENCY=1`, a long-poll can overlap a parked tool call
  filling `executing_units=1` and still accept a returned claim into
  `initial_admission_waiting=1` (no sum bound);
- parked attachments do not hold permits; one permit can execute a fourth Session's tools while
  three others remain parked;
- FIFO wait/hold metrics and cancellation; new tool calls during an active unit are not merged and
  tail-requeue;
- actor backpressure/coalescing, canonical resume from `seq`, long operation off-actor execution;
- provider reaper report marks missing binding, next execution re-admits and rehydrates resources,
  memory, skills, read-only mounts under same claim; out-of-band deletion without a report is
  detected by execution-unit instance verification; all provider/fake reaper implementations are
  covered; missing mid-tool is surfaced as failure and not auto-replayed;
- full attachment cap, provider quota refusal, cleanup failure, shutdown with parked attachments;
- single poll loop/manager serialization: gate check + attachment reservation before poll; poll
  empty/failure/timeout releases reservation/in-flight state; accepted claim completion + ack
  start + initial_admission_waiting accounting are one non-awaiting transition; a returned
  claim is counted before any await even if ack/heartbeat are pending; the poll does not reserve a
  permit, may overlap `executing_units` filling to concurrency, and the accepted claim still enters
  `initial_admission_waiting` bounded by `MA_WORKER_CONCURRENCY`; no second poll starts while
  waiting is at concurrency;
- cleanup after a parked sandbox was reaped or provider returns NotFound succeeds without
  `CleanupFailed` and releases reservation/capacity;
- permit panic/lease-loss while waiting and while holding permit; permit grant vs stop race drops
  guard;
- attachment cap backpressure leaves work queued without claiming or abandoning work; no eviction
  path exists in Phase 1;
- `CONCURRENCY=1`: initial admission waiting/executing transition makes poll gate satisfiable
  (`waiting=0, executing=1`), admission always executes before park, and canceling a queued
  admission removes the waiter and releases the poll gate without leaking the reservation;
- canonical event inbox saturation does not delay/stop `StopRequested`, `LeaseLost`,
  `ExecutionFinished`, or permit guard release; control/result messages are processed with priority;
- cleanup failure enters `CleanupFailed`, retains capacity reservation/heartbeat rules, retries
  with backoff, and releases after provider absence or the bounded attempt cap; queued/mid-admission
  cancellation and stop/archive/terminate cases are covered;
- reaper report covers matched `(work_id, claim_generation, instance_identity)`, late/unmatched/
  stale-generation/lease-lost reports, local no-op empty reports, and deletion after parking or
  before execution; instance identity change vs mere handle presence is distinguished; partial
  hydration is rehydrated/fails closed; mid-tool deletion is surfaced as tool failure and not
  replayed.

### 5.2 Load/soak and config

- Config unit tests for `max(8, concurrency)`, explicit below-concurrency/above-provider-cap
  failure, unset clamp warning/failure, finite-cap provider coverage (container + Kubernetes),
  process `worker_id` claim/heartbeat ownership, and single poll-loop selection. `.env.example`,
  `docs/architecture.md`, and `CHANGELOG.md` must document the direct cutover to the new
  `MA_WORKER_CONCURRENCY` semantics and `MA_WORKER_MAX_ATTACHMENTS` resource impact when
  implemented.
- Bounded manual/CI soak with small profile (one worker, `MAX_ATTACHMENTS=8`, concurrent short tool
  batches, repeated park/resume): record RSS, file descriptors, SSE connections, queue-wait
  percentiles, heartbeat QPS. Keep thresholds in implementation test docs.

## 6. Deferred Phase 2

The following are intentionally not part of Phase 1 and require a separate ADR/design before
implementation:

- logical idle eviction and idle TTL/min-age reclamation;
- server-side finalization-successor guard and session actionable sequence watermarks;
- unconditional old-worker-dispatched call settlement and pre-claim open-call gating;
- validated idle-eviction stop extension and stop-idempotency state;
- deferred model-output/pending-dispatch state and harness transition recovery changes;
- `requires_action`/HITL eviction, cross-worker migration, provider pause/resume, and dynamic
  permits.

Phase 1 is implemented and measured before any control-plane reclamation state machine is
designed.
