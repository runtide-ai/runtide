# ADR 0001: Official Environment Worker compatibility with a server-side agent loop

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [`docs/compatibility.md`](../compatibility.md), [`docs/roadmap.md`](../roadmap.md)
- **Amended by**: [ADR 0008](0008-auth-context-and-workspace-selection.md) (environment key issuance surface), [ADR 0055](0055-worker-result-flush-and-reclaim-fencing.md) (worker protocol compatibility note: bounded stop-time result flush and internal poll-secret `claim_generation` hint; public Work shape unchanged)

## Context

Two execution models are possible for a self-hosted Claude Managed Agents service:

1. **Worker owns the agent loop** — the control plane only stores events and queues work; a worker
   runs the model loop and tools (the model chosen by orca-agent-engine with its own WS tunnel and
   `session-runner`, and the starting point of this repository's roadmap).
2. **Server owns the agent loop** — the control plane runs the model loop and dispatches tool
   calls; an environment worker executes tools and posts results (the model used by Anthropic's
   hosted Managed Agents and by the official self-hosted environment protocol).

The official `ant beta:worker poll` CLI and the official SDK `EnvironmentWorker` belong to model 2.
They never call a model or emit `agent.message`; they claim a work item, hydrate skills and memory
stores, wait for tool calls on the session event stream, execute them locally, and post results
back. A server without an agent loop cannot drive them.

Long-term, official worker compatibility preserves the self-hosted sandbox ecosystem: unmodified
official workers, SDK helpers, and platform worker guides can target Runtide by changing the base
URL. That value is unavailable under model 1.

## Decision

Runtide implements **model 2** and exposes the official Environment Worker protocol:

1. **Server-side harness.** A `ma-harness` crate owns the agent loop inside the
   control plane: it consumes session input events, calls the configured model provider, writes
   canonical `agent.*` events, and dispatches tool calls through the session event stream. The
   server is the single writer of agent lifecycle events.
2. **Official Work API.** `ma-server` serves the official
   `/v1/environments/{environment_id}/work*` endpoints with the official state machine
   (`queued`, `starting`, `active`, `stopping`, `stopped`), long-poll with `block_ms` and
   `reclaim_older_than_ms`, lease heartbeat, ack, stop, and queue stats.
3. **Credential split.** An environment service key authenticates worker calls only on that
   environment's `/work/**` routes. Each claim returns a claim-bound `sessions_token` capability
   scoped to the claimed session's events, declared skills, attached files, attached memory stores,
   and its own work heartbeat/stop. Reclaim rotates the token; writes from a stale claim fail with
   `412 Precondition Failed`.
4. **Reference worker.** `ma-worker` implements the worker side of the same protocol: claim work,
   retrieve the claimed session, stream events, execute built-in tools through a `Sandbox` trait
   (local implementation first), hydrate skills and memory stores, and renew the lease. Both
   `ma-worker` and unmodified official workers are valid peers of the same server.
5. **Clean public shape.** `Environment.config` remains the official shape
   (`{"type": "self_hosted"}`). Provider, volume, checkpoint, output, and retention settings stay in
   deployment configuration and never enter API fields or `Environment.metadata`.
6. **Client and worker compatibility.** The client-facing `/v1` API and the worker protocol are both
   wire-compatible with Anthropic's beta surface. Every deliberate difference is recorded in
   [`docs/compatibility.md`](../compatibility.md).

Environment key issuance is an operator command on the server (the hosted Console does not exist
here). This is an operational difference, not a wire difference.

## Consequences

- Control-plane resources and the event log, SSE, and idempotency layer remain unchanged;
  the server harness is the authoritative writer of `agent.*` events.
- The worker plane implements the official work protocol rather than a custom tunnel or queue. There is no
  WebSocket tunnel and no `session-runner` component.
- Execution starts with the server-side harness and model provider abstraction, then `ma-worker` as an
  official-protocol tool executor. Acceptance includes running an official SDK `EnvironmentWorker`
  against a Runtide server end to end.
- Model provider credentials live in the server or an egress gateway, never in the sandbox. Tool
  execution stays inside the worker's sandbox boundary.
- Fencing is a hard invariant: claim rotation invalidates the previous `sessions_token` for event
  writes; a stale heartbeat returns `412`, and the worker aborts its session instead of continuing.

## Rejected alternatives

- **Worker-owned loop with a custom protocol.** Simpler control plane and support for arbitrary
  harnesses, but forfeits official worker and ecosystem compatibility and any honest claim of
  self-hosted Managed Agents sandbox compatibility.
- **Own WebSocket tunnel (orca style).** Avoids the work API but explicitly leaves eight official
  operations unimplemented; rejected because compatibility is the product goal.
- **Dual plane now (official worker plus a supervised in-sandbox harness lane, as OpenMA does).**
  Adds a second execution plane and supervisor protocol. It can be added later behind an internal
  lane without changing public API shapes; it is out of scope for the first compatible release.
