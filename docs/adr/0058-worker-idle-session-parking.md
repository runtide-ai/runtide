# ADR 0058: Decouple worker execution slots from idle session attachments

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0001](0001-official-worker-compatibility.md), [ADR 0004](0004-events-and-state.md), [ADR 0021](0021-work-queue-hot-path-fencing-and-indexes.md), [ADR 0040](0040-session-containers-and-egress-proxy.md), [ADR 0043](0043-kubernetes-pod-sandbox-backend.md), [ADR 0049](0049-session-active-seconds-accounting.md), [ADR 0050](0050-persistent-bash-shell-and-restart.md), [ADR 0055](0055-worker-result-flush-and-reclaim-fencing.md)
- **Implementation design**: [docs/design/worker-idle-attachment-parking.md](../design/worker-idle-attachment-parking.md)

## Context

A Claude Managed Agents Session is long-lived. `running` and `rescheduling` mean a turn is active,
`idle` means the current turn settled and the Session may accept another user message, and
`terminated` is the permanent terminal state (`crates/ma-domain/src/session.rs:7-38`). `idle` is not
session completion: a Session may move `idle -> running` repeatedly. Archiving and deletion stop
the Session's execution work and revoke its claim tokens; termination does the same and prevents
all future transitions (`crates/ma-store/src/sessions/lifecycle.rs:377-448,555-625`).

The reference worker currently treats one claimed `environment_work` item as one long-lived
execution slot. `ma-worker` polls work, claims it, creates a claim-labelled sandbox, and runs
`run_claimed_session` until the Session is terminated, the work is stopped, or the lease is lost
(`crates/ma-worker/src/worker/lifecycle.rs:80-180,183-317`). The worker consumes the Session SSE
stream and holds the sandbox for the life of that claim. `session.status_idle` does not stop the
stream or release the concurrency slot; stream-idle timeout only reconnects
(`crates/ma-worker/src/worker/sse.rs:43-106`). `MA_WORKER_CONCURRENCY` defaults to 1
(`crates/ma-worker/src/config.rs:379`) and each process runs that many independent claim/run slots
(`crates/ma-worker/src/worker/mod.rs:186-202`).

That coupling creates a capacity failure unrelated to the public Session contract:

- every non-ended Session that has ever claimed work holds one worker concurrency slot, even while
  it is `idle`, waiting for a model response, or waiting for a human confirmation;
- an environment with three idle Sessions needs three slots; with two `concurrency=1` workers, the
  third Session remains `queued` indefinitely while its tool calls wait for a worker;
- `environment_work` is only closed by termination/archive/delete/lease loss; an idle Session can
  therefore exhaust all slots without any user error;
- the existing idle sandbox reaper only reclaims idle containers and does not release the
  Session's worker execution slot; it is not a substitute for capacity planning.

Serverized reference runtimes separate execution capacity from Session lifetime. OMA pauses an
idle sandbox after an idle timer and creates a new execution on the next turn; OpenHands stops
idle runtime containers under a TTL only when no lease/attached execution is active and marks them
resumable; codex unloads inactive threads after a delay and resumes from persisted rollout;
kimi-code reaps idle sessions after 30 minutes; goose/opencode use bounded LRU warm pools; and
pi-rust retires per-session workers after demand disappears. None makes a long-lived idle Session
permanently own a fixed worker slot, and none implements a built-in worker autoscaler; scaling
workers remains an external deployment concern.

This ADR is deliberately split into two phases so the capacity fix does not grow into a new
control-plane state machine before the worker capacity model is stable:

- **Phase 1 (this ADR and the linked design)** is worker-side attachment parking and execution
  capacity decoupling. It does not introduce logical eviction, server watermarks, a finalization
  successor, validated idle-eviction stops, or deferred model-output state.
- **Phase 2 (deferred; requires a separate ADR/design before implementation)** adds logical idle
  eviction and the server-side successor/old-call settlement guarantees that it needs. It also
  covers any harness recovery changes such as deferred model-output transitions. Those mechanisms
  are not part of the Phase 1 implementation contract.

## Decision

### 1. Separate attachments, execution units, and permits

`ma-worker` distinguishes three concepts that the old model conflated:

1. **Session attachment** — one claimed `environment_work` item held by a worker. An attachment
   owns the claim identity (`work_id`, `claim_generation`), the claim-bound sandbox handle, the
   Session SSE stream pump, heartbeat task, hydrated resources, and the per-thread
   `SessionToolState`. It is not itself a unit of concurrency capacity.
2. **Execution unit** — one non-preemptible batch of sandbox work for one attachment: admission/
   hydration, replay settlement with executable tool calls, execution and result submission for
   the currently executable tool calls, and side-effecting memory sync through local settlement.
   Model waiting, HITL waiting, SSE waiting, and waiting for a permit are not execution units.
3. **Execution permit** — a worker-local permit sized by `MA_WORKER_CONCURRENCY`. A permit is held
   only while an execution unit is actually using the sandbox runtime. It bounds global sandbox
   execution capacity, not the number of live attachments.

Different resources have different controls and must not be represented by one number:

| Resource | Control |
| --- | --- |
| Concurrent sandbox execution units | `MA_WORKER_CONCURRENCY` permits |
| Live attachments including reservations | `MA_WORKER_MAX_ATTACHMENTS` |
| Sandbox containers/Pods | provider quota and admission |
| Worker memory/disk | worker/process resource limits |
| SSE connections and heartbeat load | attachment cap and observability |

There is no logical eviction state in Phase 1. A parked attachment remains attached, heartbeated,
and claim-bound until an existing stop/archive/terminate/lease-loss path or worker shutdown releases
it. Phase 1 bounds parked attachments with `MA_WORKER_MAX_ATTACHMENTS` and provider quota rather
than reclaiming them automatically.

### 2. Attachment capacity and admission invariants

- `MA_WORKER_MAX_ATTACHMENTS` (new, positive integer; when unset, defaults to
  `max(8, MA_WORKER_CONCURRENCY)`) caps the number of live attachments held by one worker process,
  including attachments in admission, executing, parked, or waiting-behind-permit states, plus
  capacity reservations for in-flight claims. Using `max(8, concurrency)` avoids a silent capacity
  regression for deployments whose old `MA_WORKER_CONCURRENCY` was above 8; operators accepting
  more live sandboxes/SSE connections/heartbeats accept the corresponding memory/disk/Pod increase.
- Maintain the invariants:
  - `attachments + reservations <= MA_WORKER_MAX_ATTACHMENTS`;
  - `executing_units <= MA_WORKER_CONCURRENCY`;
  - `initial_admission_waiting <= MA_WORKER_CONCURRENCY`, where `initial_admission_waiting`
    counts newly claimed attachments whose initial admission/hydration unit is queued for the FIFO
    permit scheduler and has not yet acquired a permit. Once the initial admission unit acquires a
    permit it leaves `initial_admission_waiting` and is counted only in `executing_units`; the two
    sets are disjoint. A single poll/claim loop starts a poll only while
    `initial_admission_waiting < MA_WORKER_CONCURRENCY` (and attachment/provider capacity has
    room), and an accepted claim is added to `initial_admission_waiting` before any await, so one
    worker cannot greedily claim many active Sessions before another worker can claim them.
    Because a long-poll does not reserve an execution permit, `executing_units` can become full
    while the poll awaits; the returned claim still enters `initial_admission_waiting` and waits
    for a permit, so `initial_admission_waiting` and `executing_units` are bounded separately
    (their sum is not constrained). Later waiting-permit requests (for example, several parked
    attachments whose tool calls wait for a permit) are **not** part of
    `initial_admission_waiting`; they count against `MA_WORKER_MAX_ATTACHMENTS` and remain live
    attachments without a permit;
  - each attachment has at most one active or queued execution unit;
  - an attachment waiting behind a permit is counted as a live attachment, not as parked, and
    does not hold an execution permit.
- Configuration validation:
  - an explicitly configured `MA_WORKER_MAX_ATTACHMENTS` below `MA_WORKER_CONCURRENCY` fails
    startup: execution permits above the attachment cap have no useful meaning;
  - when a provider exposes a finite configured persistent-sandbox cap (for example the container
    provider's `MA_SANDBOX_CONTAINER_SESSION_MAX_CONTAINERS` and the Kubernetes provider that shares
    the same `SessionLifecyclePolicy` cap), an explicit attachment cap above that provider cap
    fails startup;
  - when `MA_WORKER_MAX_ATTACHMENTS` is unset, a computed default above the provider cap is
    clamped to the provider cap with a startup log warning, unless that clamp would make the
    effective cap smaller than `MA_WORKER_CONCURRENCY`; that inconsistency fails startup with an
    actionable error instead of silently reducing either setting;
  - Kubernetes/other providers keep their runtime admission checks authoritative.
- Admission flow:
  1. Before polling/claiming new work, the worker reserves only one attachment-capacity slot; it
     does not reserve an execution permit for polling. If attachment capacity or provider admission
     has no room, it does not poll; queued `environment_work` is the correct backpressure signal.
     If a poll returns empty, fails, or times out, the reservation and in-flight poll state are
     released without creating a claim or waiting entry. Execution-permit pressure never triggers
     a worker-side eviction or cleanup because there is no Phase 1 eviction.
  2. The capacity reservation binds to the claimed work item before acknowledgement. A claim is
     never acknowledged without a capacity reservation. The worker starts a poll only while
     `initial_admission_waiting < MA_WORKER_CONCURRENCY` and attachment/provider capacity is
     available; acknowledgement and heartbeat proceed immediately after claim and are independent
     of execution permits. A blocked long-poll or a claimed attachment waiting for admission never
     holds an execution permit.
  3. Initial admission/hydration is an ordinary execution unit entered in the same FIFO scheduler
     after acknowledgement. While it is queued for a permit it is counted in
     `initial_admission_waiting`; when it acquires a permit it leaves that set and is counted in
     `executing_units` until admission/hydration completes. Admission/hydration must complete
     before the attachment can park; if no executable tool calls remain after admission completes,
     the completed unit releases its permit and the attachment enters parked. A parked Session's
     later tool call enters the same FIFO scheduler from `waiting_permit`; it does not become a new
     initial admission and is bounded only by `MA_WORKER_MAX_ATTACHMENTS`. An idle long-poll
     therefore does not consume execution capacity, and a parked Session's tool call can obtain a
     permit even while a poll is blocked on an empty queue.
  4. When the initial admission/hydration unit completes, its permit is released and the
     attachment leaves `executing_units` (it had already left `initial_admission_waiting` when the
     permit was granted); a subsequent execution unit is scheduled one at a time for the
     attachment. Multiple parked attachments may simultaneously enter `waiting_permit` for tool
     calls; only `MA_WORKER_CONCURRENCY` of them can become executing, and every waiting attachment
     remains counted against `MA_WORKER_MAX_ATTACHMENTS`. If no executable work remains, the
     attachment transitions to parked without competing for a new attachment slot; the slot was
     already reserved at admission.
- Provider quotas remain authoritative: a capacity reservation is not a provider admission
  guarantee. Before a claim, the worker checks configured finite `SessionLifecyclePolicy` provider
  caps (or equivalent existing provider precheck; no new provider API is required) and stops
  polling if capacity is unavailable, leaving work queued. After a claim is returned, if sandbox
  admission/hydration fails or the provider rejects creation, the worker stops/cleans that work
  through the existing lifecycle and releases its reservation; it must not abandon the claim.
- The worker runs **one poll/claim loop** per process.
- Before starting a long-poll, the shared AttachmentManager atomically checks the poll gate
  (`initial_admission_waiting < MA_WORKER_CONCURRENCY` and attachment/provider capacity has room),
  reserves the attachment-capacity slot, and records the poll as the single in-flight claim. This
  transition and reservation do not reserve an execution permit.
- After the poll returns, the manager handles the result in one non-awaiting transition:
  - an empty result, failure, or timeout releases the attachment-capacity reservation and clears
    the in-flight poll state without creating a claim or waiting entry;
  - an accepted claim binds the reservation, starts acknowledgement/heartbeat, and increments
    `initial_admission_waiting` before any await.
  A single poll loop has at most one in-flight claim. During a long-poll, parked tool calls may
  fill `executing_units`; the returned claim still increments `initial_admission_waiting`
  (bounded by concurrency) and waits for a permit. No execution permit is reserved by the poll, so
  this does not block parked tool calls, and the separate `executing_units <= concurrency` and
  `initial_admission_waiting <= concurrency` bounds still hold.
- `MA_WORKER_MAX_PARKED_SESSIONS` is not introduced; a parked-only cap is insufficient because
  active or waiting attachments can later become parked and overshoot it.

### 3. Single-consumer attachment actor and serial execution

Each attachment has **one single-consumer event and execution actor**. The SSE watcher and
heartbeat task only receive frames and enqueue internal messages; they do not mutate attachment
state, enqueue tool executions, or release permits directly.

- The actor serializes state transitions for the attachment: event ingestion, tool-call
  registration, execution requests, permit acquisition/release, result settlement, stop/lease
  loss, parking, and cleanup. One single-consumer task is required; no actor framework is
  required.
- The actor has two bounded input classes: a canonical/preview event inbox whose backpressure
  applies only to the SSE watcher, and a separate control/result inbox for permit results,
  execution completion, stop/lease-loss/cancellation, cleanup completion, provider-reaper
  notifications, and shutdown. The control/result class is drained with priority, is never
  dropped, and has capacity independent of canonical-event pressure, so an event flood cannot
  block or delay control/result delivery. Stop and lease-loss also signal the attachment
  cancellation token directly; cancellation never depends on inbox delivery.
- The actor performs only state transitions and must not await long-running sandbox operations
  (admission/hydration, tool execution, cleanup) inline. Those operations run in separate tasks and
  report completion/cancellation back to the actor, so stop, interrupt, and lease-loss messages
  remain responsive while a tool is blocked.
- Both actor input classes are bounded. Non-canonical preview/model-delta frames are coalesced or
  dropped under backlog; canonical lifecycle/tool events are not dropped. If the canonical-event
  inbox fills, only the watcher applies backpressure and resumes from the canonical `seq` after
  reconnect instead of growing memory without bound; the separate control/result inbox remains
  drainable and cannot be blocked by that flood.
- Tool calls are keyed by stable canonical event id / tool-call id. Reconnects, replay overlap,
  duplicate requests, and reordering do not create a second execution for the same id.
- **Session execution lock**: the actor enforces at most one active or pending execution unit for
  one attachment. This lock is separate from the global execution permit. The actor never starts a
  second execution batch for the same attachment while one is active, queued, or awaiting result
  settlement.
- An execution permit is an owned guard acquired for a specific execution unit. Only the holder
  releases it. A panic or task cancellation drops the guard; another task must never release a
  borrowed permit. The execution task releases the permit guard when local settlement completes,
  before waiting for delivery of `ExecutionFinished` or any actor response, so a busy event inbox
  cannot extend permit holding or distort permit-hold metrics. Stop/interrupt/lease-loss messages
  cancel queued requests without waiting for a permit, and an active unit observes cancellation
  through its cancellation token.
- Claim fencing is checked before applying sandbox mutations and before publishing results or side
  effects. If the worker loses the lease or the attachment generation is superseded, the actor
  stops scheduling and drops pending execution outputs; ADR 0055 result-flush/reclaim fencing
  remains authoritative.

### 4. Permit scope and parking/resume

An execution unit snapshots the currently executable tool calls when it acquires its permit. Tool
calls that arrive while the unit is running are not folded into the active unit; after the unit
settles and posts its results, the actor releases the permit and tail-requeues a new unit when
new executable work remains. A permit covers one non-preemptible execution unit from sandbox-
operation start until its local settlement completes. It is acquired for:

- initial sandbox admission and hydration;
- replay settlement when it has executable tool calls;
- executing the currently executable tool calls;
- posting tool results and completing side-effecting memory sync for that unit.

The permit is released when all pending executable tool calls in the unit have settled and their
result/memory-sync writes are complete (or the unit is canceled/failed and cleanup is complete).
It is not held while waiting for a model response, waiting for `requires_action`/HITL input, while
the SSE stream is merely open, or while an execution request is queued for a permit.

- **Park.** When the actor has no executable tool call in its pending queue, it completes any
  required local settlement, releases its execution permit, and enters `parked`. A parked
  attachment may be `running` in the model loop, `idle(end_turn)`, or `idle(requires_action)`; it
  does not hold an execution permit.
- **Resume.** A new executable tool call enqueues one execution request for the attachment. The
  actor waits until a permit is granted and then runs one execution unit. Queued requests remain
  cancellable by stop/interrupt/terminal/lease-loss.
- The first version does not preempt an active execution unit to let another Session run and does
  not impose a generic permit-holding timeout: long bash/MCP tools are already governed by their
  tool timeouts and cancellation semantics, and forcibly timing out a permit could duplicate side
  effects. Long tools therefore block other queued units in FIFO order; this is accepted and
  measured with both queue-wait and permit-hold durations. A sticky permit grace period is
  deferred until metrics justify it.
- `requires_action` is an idle stop-reason subtype (`status=idle`,
  `stop_reason.type=requires_action`), not a Session status. In Phase 1 it simply parks without a
  permit; no worker-side or server-side eviction decision is made for any idle subtype.
- No logical eviction, validated idle-eviction stop request, or successor/old-call settlement is
  part of Phase 1. Existing archive/terminate/delete/worker-stop/lease-loss behavior remains the
  only way a parked attachment's work is stopped.

#### 4.1 Cleanup, cancellation, and capacity accounting

- The lifecycle includes `Stopping -> CleanupFailed` on cleanup error and
  `CleanupFailed -> CleanupRetry -> Stopping -> Cleaned`. `CleanupFailed` is visible, retains its
  attachment and reservation, and remains counted in `attachments + reservations` until provider
  absence is confirmed; it cannot be reused to admit new work.
- Cleanup retries use bounded exponential backoff with metrics; startup orphan reconciliation
  resumes cleanup for leftovers. While a claim is still active and not server-stopped, heartbeat
  continues; after stop/archive/terminate/lease-loss has fenced or revoked the work, heartbeat
  stops, but the local reservation remains until cleanup confirms provider absence. Capacity is
  released only after that confirmation.
- If a sandbox binding was already marked missing by a reaper, or provider cleanup reports
  `NotFound`/already-absent, that is a confirmed provider absence: cleanup succeeds immediately,
  does not enter `CleanupFailed`, and releases attachment/reservation capacity. `CleanupFailed` is
  only for ambiguous cleanup failures, so archive/terminate/stop/shutdown after a reaped sandbox
  cannot leak capacity waiting for a resource that no longer exists.
- Canceling a queued initial admission removes its waiter from `initial_admission_waiting`
  immediately (so the poll gate cannot remain blocked), cancels the queued admission unit, and
  retains the reservation until existing stop/cleanup confirms there is no sandbox or provider
  absence. Cancellation during admission/hydration stops the unit via its cancellation token,
  cleans any partially created sandbox, and follows the same reservation rule; a canceled
  admission never releases capacity before cleanup is confirmed.
- Stop/archive/terminate during any phase stops scheduling new work, cancels the unit, and routes
  cleanup through the same state machine. Per ADR 0055, stale results cannot be published after
  stop or fencing.

### 5. Provider reaper, sandbox verification, and rehydration

- Keep sandbox labels and lookup scoped to `(work_id, claim_generation)`.
- `parked` is logical: the attachment keeps the claim, stream cursor, and sandbox handle if the
  provider still has it. Provider idle reapers may remove the physical sandbox while the claim is
  still active; the logical attachment remains parked and the next execution must re-admit and
  fully rehydrate under the same active claim.
- Change `SandboxFactory::reap_idle` to return a report collection (`ReapedSandbox` entries carrying
  `work_id`, `claim_generation`, `session_id`, and provider instance identity; local/no-op
  providers return an empty report), or an equivalent callback/stream. Background maintenance
  sends reports to the shared AttachmentManager; only a report matching the live attachment's
  work id, claim generation, and expected sandbox instance identity marks that binding missing.
  Reports for an unknown/finished/lease-lost attachment, a stale generation, or a replaced sandbox
  are logged/metric-counted and ignored; they never mutate another attachment.
- Sandbox instance identity is provider-specific but must distinguish a rebuilt sandbox from a
  stale handle: container ID/inspect identity, Kubernetes Pod UID plus server-visible generation,
  and local workdir instance marker/nonce captured at admission. Before every execution unit the
  worker verifies the actual sandbox identity/presence against the binding; a missing handle,
  different identity, or broken/preflight-incomplete sandbox triggers full re-admit+rehydrate
  under the same active claim. Merely checking that an unresolved handle exists is insufficient.
- Hydration is idempotent and not claim-once-only: re-admit/readmission reconciles resources,
  memory stores, skills, and read-only mounts to the desired session state without duplicating
  mounts. Before tool execution the unit verifies both sandbox identity and completion of required
  hydration markers; a provider reporting "exists but partially missing" is treated as incomplete
  and rehydrated from scratch (or fails closed through existing provider error handling), never
  executed as a partially hydrated sandbox.
- Reaper reports are an optimization, not the sole safety mechanism. Out-of-band deletion
  (kubectl/OOM/node eviction/container crash) may happen without a reaper event. Every execution
  unit verifies sandbox instance identity/generation and presence before tool use and maps
  missing/broken handles to full re-admit+rehydrate under the same claim. A stale handle never
  causes adoption of another claim's sandbox.
- If the sandbox disappears or fails while a tool is already executing, do not automatically replay
  non-idempotent tool execution under the same or a new claim; use the existing tool failure/result
  semantics and ADR 0055 fencing. Only a missing/broken sandbox before the execution unit starts
  triggers the worker's full re-admit+rehydrate path.
- All providers exposing the shared finite `SessionLifecyclePolicy` cap are checked, including
  container and Kubernetes (not container only). Explicit attachment cap above the provider cap or
  below concurrency fails startup; an unset default above the cap is clamped with a warning unless
  clamping would fall below concurrency, which fails startup with an actionable error.

### 6. Worker layering and scheduler boundary

The worker separates responsibilities into explicit internal layers; the first implementation can
use ordinary bounded tasks/channels and a fair FIFO permit primitive rather than a scheduling
framework. Concrete runtime/library details are implementation choices and belong in the linked
design note:

1. **Attachment manager** — claim reservation, attachment actor lifecycle, heartbeat/SSE pumps,
   parking, and bounded cleanup.
2. **Execution scheduler** — a FIFO queue of execution requests and the `MA_WORKER_CONCURRENCY`
   permit pool. Use a fair FIFO permit primitive with owned cancellation-safe guards rather than a
   custom permit queue; wrap acquisition only for wait-duration metrics. The fairness unit is the
   attachment: an attachment has at most one request in flight and at most one queued execution
   unit; a completed unit that needs more work requeues at the tail. FIFO is not preemptive and can
   experience head-of-line blocking behind one long tool; this is accepted for Phase 1, measured
   with queue-wait and permit-hold durations.
3. **Execution runtime** — sandbox admission/hydration, tool execution, result submission, and
   memory sync for one granted unit.
4. **Sandbox provider** — claim-labelled local/container/Kubernetes/other sandbox implementation.

Do not continue layering attachment parking and scheduler state into `run_claimed_session`; the
attachment manager and scheduler need independent lifecycle tests and bounded metrics.

### 7. Contract boundaries and worker runtime

1. **Public Session/API contract unchanged.** No new Session status, canonical event, public field,
   OpenAPI path, or auth behavior is introduced. `idle` still means resumable turn settlement;
   `terminated` is still permanent; archive/delete still stop work and revoke tokens.
2. **Environment Worker protocol wire-compatible.** A parked attachment keeps the same work item
   and claim generation. Setting `MA_WORKER_CONCURRENCY` changes only local execution accounting;
   existing poll/ack/heartbeat/stop/result request bodies and response shapes remain unchanged.
   Phase 1 introduces no stop header/body field, no internal migration, no session watermark, and
   no harness pending-output state.
3. **Worker runtime and identity.** One shared `AttachmentManager`, one global FIFO permit
   scheduler, and one poll/claim loop per worker process own all attachments; claim/ack/heartbeat
   use the worker process `worker_id`. The existing per-slot `run_slots` runtime is replaced
   directly; no worker-local legacy switch or dual runtime is retained.
4. **Claim safety unchanged.** Sandbox labels remain `(work_id, claim_generation)`-scoped; a parked
   sandbox is never adopted by a different claim or worker. A worker that loses a lease must stop
   executing and must not publish stale results; ADR 0055 remains authoritative.
5. **Provider neutrality.** Parking is logical: the worker releases the execution permit while the
   claim-bound sandbox remains attached, subject to provider quotas and idle reclamation. No new
   provider pause/resume protocol or cross-worker sandbox transfer is introduced.
6. **No built-in autoscaler.** This phase fixes idle-session slot starvation, not active-turn burst
   scaling. Worker replica count and per-process `MA_WORKER_CONCURRENCY` remain operator/Kubernetes
   scaling controls; external HPA/KEDA or queue-depth autoscaling is out of scope.
7. **Phase 2 is separate.** Logical eviction, TTL/min-age reclamation, server finalization
   successor/actionable watermarks, old-call settlement, validated idle-eviction stop extensions,
   and deferred model-output transitions are not part of this ADR's Phase 1. They may be proposed
   in a later ADR/design only after the worker attachment runtime is implemented and measured.

### 8. Configuration, observability, and failure rules

- `MA_WORKER_CONCURRENCY` retains its existing name and default. Its meaning is directly
  "concurrent sandbox execution units per worker process", not "number of live Sessions".
- New `MA_WORKER_MAX_ATTACHMENTS` is validated in `ma-worker` configuration. The effective
  attachment default is `max(8, concurrency)`, an explicit cap must be at least `concurrency` and
  at most a finite provider cap (the shared `SessionLifecyclePolicy` finite cap applies to every
  provider exposing it, including container and Kubernetes), and an unset default above provider
  cap is clamped with a warning unless that would fall below `concurrency`. It is documented in
  `.env.example`/`docs/architecture.md` and covered by config tests when implemented.
- `.env.example`, `docs/architecture.md`, and `CHANGELOG.md` document the direct cutover to the new
  `MA_WORKER_CONCURRENCY` semantics and `MA_WORKER_MAX_ATTACHMENTS` resource impact when implemented.
- Phase 1 does not add `MA_WORKER_ATTACHMENT_IDLE_TTL_SECONDS` or
  `MA_WORKER_ATTACHMENT_MIN_EVICTABLE_AGE_SECONDS`; those belong to Phase 2's deferred
  eviction design.
- Worker metrics/logs report at least: active/queued execution permits, permit queue-wait and
  hold duration, live/parked/waiting-permit attachment counts, reservations (including poll-held
  capacity slots that do not hold a permit), provider admission/reaper events, cleanup failures,
  and lease-loss count. Do not log secrets or sandbox internals. Work `active` means the worker has
  acknowledged and is heartbeating the claim, not that sandbox execution has started;
  execution-active metrics are reported separately.
- Worker shutdown cancels queued execution requests, stops active units through their
  cancellation/cleanup path, and bounds waiting for parked cleanup; work leases remain covered by
  existing lease-expiry/reclaim and startup reconciliation.
- A panic after permit acquisition must release the permit through its owned guard. A lease loss
  while queued or active must prevent further sandbox mutation and stale result publication.
  Result-submission failure uses ADR 0055 retry/fencing semantics without duplicating side effects.

## Consequences

### Positive

- A worker with `MA_WORKER_CONCURRENCY=1` can hold many idle/resumable Sessions up to the explicit
  attachment cap and provider quota, while a new Session can still obtain an execution permit. The
  number of idle Sessions no longer determines the number of required worker processes or
  concurrency slots.
- Model calls, HITL waits, and idle Sessions stop pinning execution capacity; capacity tracks
  actual sandbox work.
- The public Claude Managed Agents API and Environment Work wire shapes remain compatible. Phase 1
  needs no server migration, no control-plane watermark, no pending model-output table, and no new
  worker stop protocol extension.
- The attachment actor, explicit permit scope, and provider-reaper rehydration path make lifecycle
  transitions and failure handling testable rather than relying on shared-mutex races.
- Existing lease fencing, result deduplication, archive/delete cleanup, and orphan reconciliation
  remain the safety net for worker crashes and restarts.

### Costs and limits

- Parked attachments still consume worker memory, sandbox disk/containers, SSE connections, and
  heartbeat traffic; `MA_WORKER_MAX_ATTACHMENTS` and provider quotas bound that cost but do not make
  it zero. Background processes in parked sandboxes can continue consuming CPU/memory without
  holding a permit. Changing `MA_WORKER_CONCURRENCY` semantics is an operational change: a worker
  now holds live sandboxes/SSE streams/heartbeats up to the effective attachment cap
  (`max(8, concurrency)` by default, clamped by provider cap), not just its execution-permit count.
  Upgrade notes and capacity review of memory/disk/Pod quotas are required; explicit attachment
  settings that are below concurrency or above a finite provider cap fail startup, while an unset
  default above the provider cap is clamped with a warning.
- Because Phase 1 has no logical eviction, parked attachments count against
  `MA_WORKER_MAX_ATTACHMENTS` until an existing stop/archive/terminate/lease-loss path closes the
  work. With the default cap of 8, eight long-waiting HITL or idle Sessions can exhaust a worker's
  attachment capacity and stop admission of new work even while execution permits are free. The
  operator response is to archive/terminate unused Sessions or add worker capacity; Phase 2 is
  where bounded idle reclamation may be added.
- Provider physical sandbox reclamation can force cold rehydration on the next tool call; runtime
  filesystem state that is not persisted by the provider/workspace volume is not guaranteed across
  such reclamation, matching the current worker-crash/reclaim semantics.
- The worker must maintain multiple attachments instead of one slot per work item, so its
  lifecycle state machine, single-consumer actor, permit queue, heartbeat supervision, and tests
  become more complex.
- FIFO execution scheduling has head-of-line blocking: one long tool can delay other queued units
  even when their work is short. Queue-wait and permit-hold metrics are required so future
  priority/aging or fairness changes are evidence-based.
- A Session that keeps producing tool calls still needs an execution permit; sustained tool-heavy
  concurrency still scales by increasing `MA_WORKER_CONCURRENCY` or worker replicas.
- A parked attachment is bound to the worker that holds its claim; if that worker's permits are
  busy while another worker is idle, the attachment is not migrated. Operators must balance claims
  across workers or scale by adding worker replicas; cross-worker attachment migration is a future
  feature.

## Testing and acceptance

Phase 1 acceptance requires deterministic actor/scheduler tests plus an integration scenario:

1. With one worker at `MA_WORKER_CONCURRENCY=1`, claim three Sessions, let them settle to idle, and
   verify all three attachments are parked without holding execution permits; a fourth Session's
   tool call executes without waiting for the three idle Sessions. No eviction is attempted.
2. `attachments + reservations <= MA_WORKER_MAX_ATTACHMENTS`,
   `executing_units <= MA_WORKER_CONCURRENCY`, and
   `initial_admission_waiting <= MA_WORKER_CONCURRENCY` hold under simultaneous claims and
   admissions. An executing initial admission is in `executing_units` and not in
   `initial_admission_waiting`. Long-poll case with `CONCURRENCY=1`: a poll starts with
   `executing_units=0`, `initial_admission_waiting=0`; while it awaits, a parked Session's tool
   call acquires the permit (`executing_units=1`); the poll returns a claim, which is counted in
   `initial_admission_waiting` before any await (`initial_admission_waiting=1`) and waits for a
   permit. The two bounds are independent, no second poll starts while waiting is at concurrency,
   and the parked tool call was not blocked by the long-poll. Multiple parked attachments may all
   enter `waiting_permit` for tool calls (up to the attachment cap) without affecting the
   initial-admission bound. Claim reserves only attachment capacity, never an execution permit.
   Admission/hydration waits in FIFO for a permit after claim, while acknowledgement/heartbeat
   proceed immediately independent of permits.
   Queued initial admissions can be canceled and leave `initial_admission_waiting` immediately
   without blocking the poll gate; permit return is observed when a canceled/mid-admission unit
   exits. Config tests cover default `max(8, concurrency)`, provider-cap clamping/failure for every
   finite-cap provider including container and Kubernetes, explicit cap below concurrency/above
   provider cap failure, and the single worker-process runtime identity/poll-loop behavior.
3. A parked Session receiving a tool call reacquires one permit and produces exactly one result;
   duplicate/replayed/out-of-order SSE frames and reconnect overlap do not duplicate execution.
   Concurrent tool calls for one attachment are serialized by the attachment actor; a second
   execution unit cannot run for the same attachment.
4. `requires_action`/HITL wait parks without a permit and remains counted against attachment
   capacity; no eviction occurs in Phase 1. Stop/interrupt cancels a queued execution request
   without waiting for a permit.
5. A permit panic is dropped and does not leak capacity; lease loss while queued or after permit
    acquisition prevents sandbox mutation/stale results; result-post failure follows ADR 0055
    without duplicate side effects. With the canonical-event inbox saturated, stop/lease-loss and
    `ExecutionFinished` are still processed promptly, the execution task releases its permit guard
    after local settlement before completion delivery, and permit metrics do not include inbox
    backpressure.
6. At `MA_WORKER_MAX_ATTACHMENTS` or provider quota pressure, the worker stops polling and leaves
   work queued; it never exceeds the cap or silently abandons a claim. Archive, termination,
   deletion, lease loss, and shutdown release parked attachments through existing lifecycle paths.
   Cleanup failure enters `CleanupFailed`, retains attachment/reservation accounting and the
   heartbeat rule until provider absence is confirmed, retries with bounded backoff, and cannot
   leak capacity; startup reconciliation resumes orphan cleanup.
7. Provider idle reaper removing a parked sandbox reports the reclaimed claim
   `(work_id, claim_generation, instance_identity)` to the shared AttachmentManager and causes the
   next tool call to re-admit and fully rehydrate (resources, memory, skills, read-only mounts)
   under the same claim; reports for an unknown/finished/lease-lost attachment, stale generation,
   or replaced instance are ignored and metric-counted, and local/no-op providers return an empty
   report. Every execution unit verifies provider-specific instance identity/presence before
   tools; out-of-band deletion without a reaper event maps to the same re-admit+rehydrate path.
   Existence of a handle alone is not identity; partial hydration is classified incomplete and
   rehydrated or fails closed, never executed. A sandbox disappearing during an already executing
   tool is surfaced as the existing tool failure/result error and is not automatically replayed;
   all provider/fake reaper implementations are covered.
8. Archive, termination, deletion, lease loss, heartbeat failure, worker shutdown with many parked
   attachments, and provider quota exhaustion preserve ADR 0040/0043/0055 safety properties: no
   stale result, no cross-claim sandbox reuse, no leaked sandbox, no unbounded shutdown wait, and
   no hang behind a permit.
9. A Session continuously producing short tool calls does not starve other attachments under
   attachment-level FIFO requeue; queue-wait and permit-hold durations are observable. A tool
   call arriving while an execution unit is running is not folded into that unit; the active unit
   settles its captured calls, drops the permit, and tail-requeues the new unit.
10. Load/soak tests cover permit starvation, attachment-cap backpressure with many parked
    attachments, worker shutdown with a full attachment cap, provider reaper/rehydration races,
    plus canonical-inbox flood with control/result delivery and cleanup-failure retention.
    Runtime tests keep one shared manager/scheduler and one poll loop using the process `worker_id`.
    Poll empty/failure/timeout results release the reserved attachment-capacity slot and clear
    in-flight poll state without claiming work. Cleanup after a parked sandbox was already reaped
    or provider returns NotFound succeeds without `CleanupFailed` and releases reservation/capacity.
11. Existing worker protocol request/response bodies, public OpenAPI/event contract, `make check`,
    and dependency hygiene gates remain green. No server schema migration, session watermark,
    pending-output state, stop header/body field, or validated eviction path is introduced by
    Phase 1. The server request/response shapes remain unchanged; no worker-local legacy runtime or
    compatibility switch is retained. Implementation acceptance proves the old per-slot path is
    gone (no `run_slots`, `slot_worker_id`, or legacy switch entry points remain in code/tests;
    verified by source search, compilation, and the new runtime tests).
12. Work state `active` is documented/tested as acknowledged+heartbeating rather than
    execution-started; metrics/logs expose the distinction and no decision relies on `active`
    meaning the sandbox is executing.

## Rejected alternatives

- **Keep one worker slot pinned to one Session until archive/terminate.** This is the current
  behavior and creates the observed unbounded idle-Session capacity exhaustion.
- **Reserve an execution permit before polling/claiming new work.** An empty long-poll would hold
  a permit while idle and starve parked Sessions' tool calls, recreating the capacity leak this
  ADR removes. Poll only reserves attachment capacity; admission/hydration waits for a permit
  after acknowledgement. Execution-permit pressure must never trigger eviction.
- **Evict parked attachments to relieve execution-permit pressure.** Eviction frees attachment
  capacity and sandbox resources but never releases an execution permit; permits are held only by
  active execution units. Phase 1 has no logical eviction at all.
- **Limit only parked attachments instead of total attachments.** Active attachments can all
  become parked later and overshoot the cap; capacity must be reserved at admission
  (`attachments + reservations <= MA_WORKER_MAX_ATTACHMENTS`), and attachments waiting behind a
  permit count as live attachments.
- **Rely only on provider-reaper reports for sandbox absence.** Out-of-band deletion (kubectl/OOM/
  node eviction/container crash) may not emit a reaper event; every execution unit must verify
  sandbox instance identity/generation/presence before tools and re-admit+rehydrate on missing or
  broken handles. Reaper reports remain an optimization notification, not the sole safety proof.
- **Use a work-row marker, session watermark, pending-output table, or validated stop protocol in
  Phase 1.** These are control-plane mechanisms for logical eviction and stopping-transition races.
  Phase 1 intentionally has no logical eviction and therefore keeps the existing server/worker
  stop lifecycle untouched; adding these mechanisms here would create a larger state machine
  without being required for the capacity fix.
- **Put a custom stop field or header into the worker protocol in Phase 1.** The pinned
  `WorkStopRequest` uses `deny_unknown_fields`; any extension is a wire-contract change. Phase 1
  does not add one.
- **Keep a worker-local legacy runtime switch or dual `run_slots` path.** During active
  development, changes default to no legacy compatibility; replace the old per-slot runtime
  directly and use deployment-level binary rollback if needed instead of maintaining two worker
  runtimes and configuration modes.
- **Use graceful `stopping` as an idle-release path.** No logical idle release exists in Phase 1;
  parked attachments retain their claim until existing stop/archive/terminate/lease-loss/shutdown.
- **Adopt/pause sandboxes across workers or add a new provider pause protocol first.** Cross-claim
  adoption is forbidden by ADR 0040; provider pause/resume can be added later behind provider
  capabilities without changing this capacity decision. Dynamic permits and resource-pressure
  eviction are likewise later optimizations.
- **Let one attachment run multiple execution batches concurrently.** This creates sandbox state
  races, duplicate tool settlement, and permit ownership ambiguity; use one actor and one active/
  pending execution unit per attachment, separate from the global permit.
- **Release a permit from a watcher/scheduler instead of the execution-unit holder.** This makes
  double-release and stale-holder bugs possible; permits are owned guards released only by the
  execution-unit holder.
- **Use FIFO with no head-of-line acknowledgement or metrics.** FIFO is acceptable for Phase 1,
  but queue-wait visibility is required; priority/preemption/aging is deferred rather than
  silently promising fairness.
- **Put a generic timeout on permit holding or grant a sticky permit grace.** A universal timeout
  can break legitimate long tools or duplicate side effects, and sticky grace trades fairness for
  latency without evidence; retain tool-specific timeouts, cancellation, and FIFO tail requeue
  until queue-wait/hold metrics justify a change.
- **Auto-archive or auto-terminate idle Sessions.** This would change the public meaning of `idle`
  and break resumability/SDK expectations; retention policy must remain explicit and product-owned.
- **Stop the work claim on every idle turn and create a new claim on the next turn.** This requires
  worker affinity, sandbox transfer, or snapshot/rehydration semantics that conflict with the
  existing claim-scoped sandbox rules and substantially enlarges the change.
- **Add a built-in worker autoscaler to ma-server/ma-worker.** No reviewed serverized reference
  implementation provides one; active-turn scaling belongs to deployment infrastructure and an
  external HPA/KEDA/queue controller. This ADR removes the idle-session capacity leak so such
  scaling tracks actual work.
