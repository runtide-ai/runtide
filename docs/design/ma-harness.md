# Design: `ma-harness` — Server-side Agent Harness

- **Status**: Accepted; implemented
- **Scope**: `ma-harness` core, model-provider boundary, native server harness, durable
  scheduling/fencing/recovery, model provider adapter (Anthropic Messages first, via
  `opencode-ai`), server integration and tests.
- **Related**: [ADR 0001](../adr/0001-official-worker-compatibility.md),
  [ADR 0004](../adr/0004-events-and-state.md),
  [ADR 0006](../adr/0006-deployment-and-sandbox-isolation.md),
  [ADR 0010](../adr/0010-credential-dispatch-and-idempotency.md),
  [`docs/roadmap.md`](../roadmap.md).

`ma-worker` (the official-protocol reference worker and sandbox execution) is a separate design
([`ma-worker.md`](ma-worker.md)).
This document fixes the boundary it implements: the worker claims an environment work item, executes
built-in tools from canonical `agent.tool_use` events, and submits results as `user.tool_result`
events. It never runs the model loop and never writes `agent.*` events.

## 1. Product contract

`ma-harness` is the deterministic execution kernel between a durable session event log and the
outside world (model providers, workers, clients). It is not a model-call wrapper and not a tool
runner.

The product promise is:

- A session is durable, observable, steerable, interruptible, and resumable.
- The server harness is the single writer of agent lifecycle and model output events.
- Model providers and execution workers are replaceable behind explicit contracts.
- Failure, cancellation, and unknown tool outcomes are represented honestly in the event log.
- The public API and worker protocol stay compatible with Anthropic Managed Agents.

The canonical object flow is:

```text
Agent (versioned config snapshot, including harness id/version)
  -> Session (append-only canonical event log)
    -> Turn (one user intent, zero or more model steps)
      -> Step (one model request + its tool batch)
        -> Tool call / tool result
          -> Environment work claim / lease (Environment Worker protocol)
```

## 2. Goals and non-goals

### Goals

- Run one deterministic native model loop per active session turn inside the control plane.
- Persist canonical session events before exposing state transitions or advancing the loop.
- Stream live previews without persisting partial text or partial tool input.
- Dispatch built-in tool calls to official Environment Workers and custom tools to clients.
- Implement `requires_action`, tool confirmation, custom tool results, interrupt, steering,
  retries, and an execution outbox with lease fencing.
- Support multiple model APIs in the future without leaking provider types into the core.
- Support multiple harness implementations in the future without allowing multiple writers or
  divergent event semantics.
- Make crash recovery and stale-owner fencing correctness properties, not best-effort cleanup.

### Initial non-goals

- `ma-worker` implementation and local sandbox tools (see [`ma-worker.md`](ma-worker.md)).
- MCP tool execution, vault credential injection, and resource mounting (see [ADR 0013](../adr/0013-mcp-and-resource-mounting.md)).
- OpenAI Agents API compatibility (deferred; requires a separate ADR).
- A public client-facing `/v1/messages` endpoint.
- Outcome evaluation (reserved event types; future work). `native@1` context compaction appends
  `agent.thread_context_compacted` checkpoints (ADR 0039).
- A public harness-selection field in the official Agent API.
- Running third-party harnesses in the sandbox as a second execution plane (future ADR; the
  internal driver boundary is designed so this lane can be added without changing session events).
- Production multi-replica routing (covered separately). The initial harness design runs in a single server process while using database-backed
  leases and fencing so multi-replica deployments can run competing schedulers without changing event semantics.

## 3. Reference survey and adopted decisions

We surveyed open-source agent harnesses (`pi`, `oh-my-pi`, `deepseek-harness`,
`opencode`, `codex`, `goose`, `OpenHands/software-agent-sdk`, `open-managed-agents`,
`orca-agent-engine`, `adk-rust` including `adk-harness` and `adk-managed`, `pi-rust`, `yoagent`,
`chidori`, and the Claude Code documentation/plugin specifications), the official agent SDKs
(`anthropics/claude-agent-sdk-python`, `anthropics/claude-agent-sdk-typescript`,
`openai/openai-agents-python`, `openai/openai-agents-js`), and the Rust provider/agent libraries
`bipa-app/agent-sdk`, `0xPlaygrounds/rig`, and `jeremychone/rust-genai`.

| Reference | Pattern worth adopting | Pattern to avoid |
| --- | --- | --- |
| **pi / omp** | Provider-neutral normalized stream protocol; steering only at safe boundaries; paired tool results even on abort; history-carried decisions; transcript replay | Persisting events from an observer after the loop advances; omp's additional speculative-execution and live-steering complexity in the core |
| **DeepSeek Harness** | Durable session events separated from live agent events; explicit turn/step lifecycle; ordered tool pipeline; model-visible content committed to the log | Cordis-style "everything is a plugin" runtime in the core; unbounded dynamic event surfaces |
| **OpenCode (TypeScript server + Rust `ai-rs` / `cli-rs`)** | Durable-vs-ephemeral event transaction in the TS server; in the Rust rewrite, `opencode-ai` provides plain-data `Message`/`Request`/`StreamEvent`, 38 providers, reasoning/native metadata, tool-input errors, `AiError` retryability, partial-JSON streaming, testing feature; `opencode-ai-replay` shows read-only SHA-256 cassettes, matcher/redactor/clock; `cli-rs` shows bounded SSE batching/reconnect/resync and revisioned change tracking | Treating the Rust `cli-rs` client store/TUI as a server harness; the OpenCode server is still TypeScript (the Rust CLI is a client of it); OpenCode's Rust AI SDK extraction is marked experimental and `opencode-ai-replay` is unpublished, so both must be wrapped/reference-only where appropriate |
| **Codex** | Single session actor owns the submission/turn loop; durable rollout written before delivery and before derived projections; cross-process writer lock | Giant orchestration modules and multiple independent event emitters requiring lock-order discipline |
| **Goose** | Pure orchestration layer separated from inference; explicit ordered step pipeline; cancellation checked before each operation | Reloading and rescanning all history every step in the hot path |
| **OpenHands SDK** | Immutable event log + rebuildable snapshot/head; explicit generation fencing; honest "execution may have happened" state | Fencing only log writes while tool side effects continue; tools receiving the whole conversation object; provider SDK types leaking into core |
| **OpenMA / Orca** | Server-owned loop and event log; durable tool dispatch; claim/lease fencing; canonical event vs live chunk split; single write path; harness/provider capability catalog | Dual state machines and shadow state; split execution owners (`separate` + `colocated` at once); raw provider-SDK types in the harness interface |
| **Claude Agent SDK (Python / TS)** | Official permission model (`PermissionResultAllow/Deny`, permission updates, `can_use_tool`); hook event lifecycle (`PreToolUse`, `PermissionRequest`, `PostToolUse`, `Stop`); system-prompt snapshot semantics; session resume/import; one-shot `query()` vs stateful `ClaudeSDKClient` | Copying the full hook/permission-rule matrix into `ma-harness`; the SDK wraps the Claude Code CLI and is not a server-side multi-provider loop |
| **OpenAI Agents SDK (Python / JS)** | `Model` / `ModelProvider` interface with explicit canonical tool-call id contract; `MultiProvider` prefix routing; `Session` history protocol; `RunResultStreaming` raw-provider-event vs semantic run-item split; `RunState` interruption/resume; normalized model retry advice/backoff; tool approval interruption | Full agent/handoff/guardrail framework in Runtide; provider-native item shapes leaking into canonical events |
| **Rust `agent-sdk` (`bipa-app`)** | Evaluated provider fallback/reference: `agent-sdk-foundation::llm` + `agent-sdk-providers` provide `LlmProvider`, streaming deltas including opaque reasoning/signature/redacted thinking/usage/error, Anthropic/OpenAI/Gemini/Vertex/Bedrock adapters, retry hints, model capabilities; persist-before-broadcast event store; single-turn and yield/resume patterns | Adopting the whole `agent-sdk` loop/store/tool runtime inside `ma-harness`; it duplicates Runtide's canonical event log, worker tool dispatch, and lease fencing |
| **`adk-rust` (`adk-anthropic` managed-agents)** | Independent Rust client and SSE parsing reference for the official Managed Agents API; examples for custom tools, files, memory, multi-agent orchestration | Using the client-side crate as the server harness runtime; bringing in the full ADK workspace for `ma-harness` |
| **ADK-Rust `adk-managed` / `adk-harness`** | One durable run per turn with lease/wait/wake; atomic event + run-state checkpoint before broadcast; historical replay + live broadcast SSE stream; parked tool calls/confirmations end a turn in `requires_action` and resume on any runtime instance; provider-neutral event mapping; explicit crash-durable vs process-local store durability | Experimental/Beta API stability (would need exact pin); its runner/tool/session stack and server-hosted shell tools do not replace Runtide's official worker protocol and existing event/token fencing |
| **Chidori** | Every external effect is a journaled host call at a safepoint; deterministic offline replay with zero LLM calls; pause/resume across processes; source/argument divergence guards; recorded-run fixtures as `$0` CI tests; run lease refuses a second concurrent driver | Embedded TypeScript/JS VM runtime and agent DSL; it is a reference for durability/testing, not a Rust library replacement for the server harness |
| **pi-rust (`yannelli/pi-rust`)** | Drop-in Rust port of pi with `pi-ai` streaming/provider layer, `pi-agent` loop, and `pi-durable` session/task runtime; parity fixtures against upstream pi | Treating the whole CLI/coding-agent stack as the server harness core; rapid release cadence makes the provider subcrate an alternative/reference rather than the primary dependency |
| **yoagent (`yologdev/yoagent`)** | Stateless free-function agent loop, 7 native wire protocols, extension gates (allow/deny/modify/redact), execution limits, history tree, `MockProvider` for offline abort/steering tests, append-only `gasp` event log | Adopting its loop/state model directly without an adapter for Runtide's canonical event schema, worker tool dispatch, and DB lease fencing |

Other Rust projects from the broader ecosystem survey (Rig framework, LangChain Rust,
AutoAgents, Swiftide, rs-graph-llm, swarms-rs, MoFA) are primarily agent/RAG/workflow
frameworks rather than durable Managed Agents server harnesses; they are not runtime
dependencies of `ma-harness`. `modelcontextprotocol/rust-sdk` (`rmcp`) is used for server-side MCP
tool execution.

### 3.1 Dependency reuse decision

Runtide should not hand-write Anthropic/OpenAI/Gemini HTTP transports or SSE parsers when a
maintained provider layer already covers them. The selected model-layer dependency is:

- **`opencode-ai`** (pin an exact version in the workspace; currently `0.1.1`; MIT; MSRV 1.88,
  compatible with the workspace's Rust 1.100).
  - Provides schema-first, provider-neutral `Message`/`Request`/`StreamEvent`/`TextResponse`/
    `FinishDetails`/`Usage`; `AssistantContentPart`/`ToolCallPart`/`ToolResultPart`/`ReasoningPart`
    with encrypted/native provider metadata; 38 provider features including Anthropic, OpenAI,
    Google, OpenAI-compatible, Bedrock, and Vertex.
  - `StreamEvent` covers text/reasoning/tool-input start/delta/end, tool input error, tool call/
    result, finish, and raw events; `AiError` exposes retryable/retry-after/partial metadata;
    `partial_json` and `ToolInputError` support malformed/incomplete tool arguments.
  - Use `Client::stream(Request)` for one model request per harness step. Do **not** use
    `Client::agent_loop` as the harness loop: in Runtide the worker executes tools and the server
    state machine owns turn/step/parking/fencing.
  - `AnthropicCompatible::new(base_url).api_key(key)` (or `Provider::builder`) supports server-side
    credentials, custom base URL, and headers; the initial provider configuration enables only `rustls-ring` + `anthropic` with
    `default-features = false`. Future providers are enabled by features or a custom provider.
  - Pin the exact version and keep a thin `ma-provider` adapter around it so upstream 0.1.x API
    churn and provider types cannot leak into the harness, store, or public event schema. Run
    `cargo deny` and the license gate before landing. Note the extra `reqwest 0.13`/`rustls-ring`
    dependency surface; do not duplicate provider stacks.
  - OpenCode's Rust AI SDK extraction is marked experimental; `agent-sdk-providers` +
    `agent-sdk-foundation` (`0.18.0`, MIT) remains the evaluated fallback/reference if a required
    protocol feature is missing. Do not link both provider stacks; adapt in `ma-provider` or
    switch dependencies cleanly.
  - `opencode-ai-replay` is `publish = false` in the monorepo; do not depend on the unpublished
    crate. Borrow its cassette/replay design (read-only SHA-256 cassettes, matcher, redactor,
    injectable clock) or use `opencode-ai`'s `testing` feature/custom fixture transport.
  - `packages/cli-rs` is a Rust client/TUI of the TypeScript OpenCode server, not a server
    harness; borrow bounded SSE batching, reconnect/resync, and revisioned change-tracking ideas
    only. Do not reuse its client store as server persistence.
  - `agent-sdk`'s full loop/tool/persistence crate is **reference only**: Runtide needs a durable
    canonical event log, worker tool dispatch, and lease fencing that the SDK's in-process loop
    does not own. `adk-rust`/`adk-anthropic` is a compatibility reference for Managed Agents
    clients and SSE parsing, not a server-harness dependency.
  - `adk-managed` is the closest existing Rust runtime to `ma-harness` (durable run per turn,
    atomic checkpoint before broadcast, parked `requires_action`, replay+live streams) but is
    explicitly Experimental and carries a different runner/tool/event model; use it as a design
    reference and selectively adopt its durable-run and checkpoint patterns, not as a core
    dependency.
  - `Chidori` is the strongest reference for deterministic record/replay and crash-safe resume
    (journaled host calls, source/argument divergence checks, CI fixtures); `ma-harness` adopts its
    replay-test discipline without adopting Chidori's embedded JS runtime.
  - `pi-rust` (`pi-ai`/`pi-agent`/`pi-durable`) and `yoagent` were evaluated as Rust-native
    provider/loop alternatives. They remain references/fallback options; `ma-harness` keeps the harness
    state machine locally because the durable canonical-event/worker-fencing contract is
    Runtide-specific.
  - If a required Anthropic/OpenAI feature is missing from `opencode-ai`, implement a small
    adapter in `ma-provider` or enable a newer pinned version; do not fork the dependency and do
    not move provider wire types into `ma-harness`.

Adopted invariants:

1. **The session event log is the sole source of truth.** Mutable session rows, pending tool
   projections, usage, and status are transactionally updated projections of committed events.
2. **A harness execution has one owner.** A database lease with an epoch fences every harness
   write. Reclaiming a session increments the epoch; the old owner emits nothing.
3. **Persist before advance and before emit.** Canonical events and state changes commit in one
   transaction; SSE/notifications fire only after commit.
4. **Live preview is not history.** `event_start` / `event_delta` frames and streaming model deltas
   are ephemeral. The final canonical event carries the complete content.
5. **Tool calls and results are always paired.** Interrupt, grant loss, and crash recovery close
   open calls with an explicit error result; an uncertain tool outcome is never silently retried.
6. **Steering only crosses a safe boundary.** It never splits a tool call from its result.
7. **Provider and harness implementations are adapters behind contracts.** Neither may write
   directly to storage or define the public wire types.
8. **Every external effect crosses a journaled boundary.** Model calls, tool dispatch, and
   client actions are recorded through canonical events, model-attempt manifests, and tool-call
   records; the harness has no hidden network or side-effect path, so recorded runs can be
   replayed offline in tests (Chidori pattern).

## 4. Crate and module boundaries

```mermaid
flowchart LR
    Client[Client / SDK] --> Server[ma-server]
    Server --> Api[ma-api]
    Server --> Store[ma-store]
    Server --> Harness[ma-harness native driver]
    Server --> HarnessCfg[ma-harness config + registry]
    Harness --> HContract[ma-harness contracts]
    Provider[ma-provider] --> HContract
    Provider --> OpenCode[opencode-ai]
    Harness --> OpenCodeSchema[opencode-ai schema]
    Server --> Provider
    Store --> HContract
    Store --> PG[(Postgres)]
    Server --> WorkerProto[Environment Worker protocol]
    Worker[official worker / ma-worker] --> WorkerProto
    WorkerProto --> Store
```

Dependency rules:

- `ma-harness`:
  - Canonical public event mapping, `HarnessDriver` contract, deterministic native state machine,
    canonical context derivation, retry policy, tool-call validation and recovery rules.
  - Uses provider-neutral schema types from `opencode-ai` (`Message`, `Request`, `StreamEvent`)
    and the provider port exposed by `ma-provider`; does not define a second provider protocol.
  - Defines storage/commit ports. It does **not** depend on `ma-store`, `ma-server`, axum,
    Postgres, or provider HTTP crates.
- `ma-provider`:
  - Thin adapter over pinned `opencode-ai`: provider registry, prefix routing, server-side
    credentials/base URL configuration, and mapping between `Request`/`StreamEvent` and Runtide's
    canonical event inputs and live previews.
  - Depends on the `ma-harness` contract and `opencode-ai`. By default it enables only `rustls-ring` +
    `anthropic` with `default-features = false`; future providers are enabled by features or a
    custom provider definition without changing `ma-harness` or the event schema.
  - Owns all provider-specific wire types and opaque replay state; none escape into public events.
- `ma-store`:
  - Implements harness commit/load/lease/tool-call persistence and transactional event append.
  - Depends on the `ma-harness` contract for canonical event and commit-port types; `ma-harness`
    never depends on `ma-store`, so there is no dependency cycle.
  - Validates harness lease epoch and worker claim fencing in the same transaction as writes.
  - Existing `environment_work` and session-token tables and APIs remain the worker lease authority.
- `ma-server`:
  - Hosts the harness scheduler task, provider registry/config, worker notification/wakeups, and
    SSE live-preview forwarding.
  - Resolves an agent version's harness id/version; defaults to `native@1` (with pluggable drivers via ADR 0036/0037).
  - Wires provider adapters and store ports into the harness.
- `ma-worker`: separate crate; official protocol worker and `Sandbox` trait. No dependency on
  model/provider types.

## 5. Multi-provider model contract

The core does not define a second model protocol. It reuses `opencode-ai`'s schema-first model
layer and single-request streaming client behind the thin `ma-provider` adapter.

### Reused model types and provider port

- `opencode_ai::schema::request::Request` is plain provider-neutral data (model, system parts,
  ordered messages, tool entries, cache policy, provider options, HTTP overrides); `Request::messages`
  builds a request from canonical `Message` values.
- `opencode_ai::schema::messages` provides `Message`, `UserContentPart`, `AssistantContentPart`,
  `TextPart`, `ReasoningPart`, `ToolCallPart`, `ToolResultPart`, `SystemPart`, and
  `CompactionPart`; parts carry encrypted/native provider metadata without making core types
  provider-specific.
- `opencode_ai::schema::events::StreamEvent` covers step start, text start/delta/end, reasoning
  start/delta/end, tool-input start/delta/end, tool-input error, tool call/result, step finish,
  finish, and raw events. `FinishEvent` carries assembled `AssistantMessage`, `Usage`, and
  `FinishDetails`; `TextResponse` is the folded single-call result.
- `opencode_ai::AiError` exposes `is_retryable()`, `retry_after()`, typed `AiErrorReason`, and
  optional `partial` content; malformed tool input is surfaced as `ToolInputError` rather than
  silently discarded.
- `ma-harness` uses one `Client::stream(Request)` call per model step. It does **not** call
  `Client::agent_loop` because tools execute in workers and the Runtide state machine owns
  turn/step/parking/fencing.
- `ma-harness` maps these values to Runtide's public session event schema and turn/step state
  machine. No `opencode-ai` type is serialized into public session event JSON or `ma-domain`.

Contract rules:

- A model call is terminal only on `StreamEvent::Finish` or a terminal `AiError`; the adapter never
  drops a stream without a terminal outcome. On mid-stream error it preserves `AiError::partial`
  for diagnostics in the attempt row, never as a committed assistant message.
- Provider-specific wire types, response ids, reasoning signatures, encrypted reasoning, and
  native metadata do not appear in public events or `ma-domain`.
- Provider replay state (reasoning parts with encrypted/native metadata and any adapter-owned
  continuation data) is persisted only in `harness_model_attempts.provider_state`. It is replayed
  only to the same provider/model when compatible. When provider or model changes, the core
  rebuilds history from canonical events and omits incompatible opaque state.
- Following the OpenAI Agents SDK `Model` contract, each canonical tool call id must identify one
  invocation for the lifetime of the run and its resume lineage and must not be reused for changed
  identity/payload. Runtide uses the canonical `sevt_...` event id as that id; adapter raw ids are
  mapped through attempt metadata, so provider id constraints do not leak into the conversation.
- Provider errors retain the adapter classification plus `AiError::is_retryable()` /
  `retry_after()`: retryable rate limit/overload/transport, non-retryable request/config error,
  and context overflow. The harness owns retry decisions and budget.

### Anthropic Messages provider (initial implementation)

- `ma-provider` builds an `AnthropicCompatible`/`Anthropic` provider from `opencode-ai` with
  server-side API key and optional base URL (`Provider::builder` +
  `AuthSource::header("x-api-key", ...)` or `AnthropicCompatible::new(base_url).api_key(key)`),
  using only `rustls-ring` + `anthropic` features (`default-features = false`). No custom
  Anthropic HTTP or SSE parser is written.
- Maps canonical event history to `Request::messages` and maps `StreamEvent` to Runtide canonical
  model output and live preview frames (`TextDelta`/`ReasoningDelta`/`ToolInputDelta`).
- Persists reasoning encrypted/native metadata only in `harness_model_attempts.provider_state`.
- Emits `agent.thinking` as the official progress event without exposing private reasoning
  content.
- Uses `AiError::retry_after()` bounded by the harness retry policy; never retries authentication,
  invalid request, or other non-retryable errors.

### Provider routing and future APIs

- Provider routing follows the OpenAI Agents SDK `MultiProvider` prefix convention:
  `provider/model` (for example `anthropic/claude-...`, later `openai/...`). A bare model id uses
  `MA_MODEL_PROVIDER` (default `anthropic`). The router lives in `ma-provider`, not in the harness
  state machine.
- The initial build compiles and registers only the `anthropic` provider. Future APIs are added by enabling the
  corresponding `opencode-ai` provider feature (OpenAI, Google, OpenAI-compatible, Bedrock,
  Vertex, etc.) or registering a custom provider definition; no public event-schema or harness
  state-machine change is required.
- The resolved provider id and wire model are recorded in `harness_model_attempts` for every
  attempt. A missing or invalid provider configuration produces a non-retryable `session.error`
  with `model_request_failed_error` and ends the turn cleanly; secrets are never logged.

## 6. Multi-harness contract

Multiple harness implementations are a first-class requirement; the base design starts with one
native server harness (`native@1`, extended by ADR 0036/0037).

### Harness identity and pinning

- An agent version carries internal fields `harness_id` and `harness_version` (stored in
  `agent_versions` and copied into the session/thread snapshot). The default is
  `("native", 1)` and exposes no new public Agent API field.
- A session pins the harness id/version at creation. Changing harness requires a new agent version
  and a new session; an active session never switches loop ownership semantics.
- The server has a `HarnessRegistry` mapping `(harness_id, harness_version)` to a
  `HarnessDriver` implementation and its capability descriptor.

### `HarnessDriver` contract

```rust
trait HarnessDriver {
    fn descriptor(&self) -> HarnessDescriptor;
    async fn run(&self, ctx: HarnessContext) -> Result<HarnessOutcome, HarnessError>;
}
```

`HarnessContext` provides only controlled ports:

- read canonical events after a cursor and session/agent snapshot;
- resolve a `ModelProvider` route from the configured model;
- append canonical events and state transitions through a `HarnessCommitter` bound to the current
  lease epoch;
- subscribe to or poll for session control events (interrupt/stop/lease loss);
- cancellation and time limits.

A driver:

- never gets a database handle, HTTP handler context, or provider wire types;
- never writes directly to `session_events`, `sessions`, or worker tables;
- never emits a public `agent.*` event without committing it through the single writer;
- must return `lease_lost` silently if its epoch is no longer current;
- must produce canonical event types, never provider-specific shapes.

`HarnessDescriptor` includes `harness_id`, `harness_version`, implementation capabilities
(`server_loop`, `worker_tool_dispatch`, `steering`, `interrupt`, `custom_tools`,
`tool_confirmation`, `subagents`, `compaction`), and supported provider ids.

### Future harness implementations

- **Server-loop harnesses** (for example a different Rust loop or a server-hosted SDK adapter)
  implement `HarnessDriver` and use the same canonical events and single writer.
- **Worker-loop/in-sandbox harnesses** (for example an adapted third-party CLI) are a future
  execution plane. They must be adapted at the server boundary so the server remains the single
  canonical writer, and model credentials/egress and sandbox isolation require a separate ADR
  before implementation. This initial design does not implement this lane.
- Capability mismatches are explicit: a session/request requiring a capability the pinned harness
  does not support is rejected or emits an explicit session error, never silently diverges.

## 7. Canonical events and turn/step state machine

### Durable versus live events

Durable, append-only `session_events` remain the truth. The harness adds or completes server-written
canonical events in accordance with the official schema:

- Inputs: `user.message`, `user.interrupt`, `user.tool_confirmation`, `user.tool_result`,
  `user.custom_tool_result`, `user.define_outcome`, `system.message`.
- Server lifecycle: `session.status_running`, `session.status_rescheduled`,
  `session.status_idle`, `session.status_terminated`, `session.error`.
- Model/tool output: `span.model_request_start`, `span.model_request_end`, `agent.message`,
  `agent.thinking`, `agent.tool_use`, `agent.custom_tool_use`, `agent.tool_result`,
  `agent.mcp_tool_use`, `agent.mcp_tool_result`.
- Multiagent thread events (ADR 0045): `session.thread_created`,
  `session.thread_status_running`, `session.thread_status_idle`,
  `session.thread_status_rescheduled`, `session.thread_status_terminated`,
  `agent.thread_message_sent`, `agent.thread_message_received` using the strict official
  envelopes (no extra fields).
- Context compaction: `agent.thread_context_compacted` checkpoints recorded by `native@1` when
  output budgeting crosses the trigger or the provider reports context overflow (ADR 0039). The
  stored payload carries internal summary/boundary fields; public list and SSE streams render only
  the official `type`, `id`, and `processed_at` envelope.
- Reserved for future phases: outcome evaluation spans.

Live preview frames are SSE-only and match the official preview schema:

- `event_start` carries `event: {id, type}` for the buffered `agent.message` or `agent.thinking`
  event it previews.
- `agent.message` previews send `event_delta` frames with `delta.type = "content_delta"` and a
  `delta.content` text fragment.
- `agent.thinking` previews are start-only; no `event_delta` frames follow. The provider's reasoning
  text stays in provider state and is never exposed on the wire.

Previews are never inserted into `session_events` and cannot be resumed as history. When the
canonical buffered event commits with the previewed event id, it carries the complete content and
closes the preview.

### Turn and step

A **step** is one model request plus the tool batch it emits. A **turn** is zero or more steps and
closes when no further model request is owed.

The native driver state machine is explicit:

```text
Idle
  -> TurnStarted (append session.status_running)
  -> PreparingModelRequest
  -> Sampling (span.model_request_start + harness_model_attempts row)
  -> PersistingModelOutput
       -> ToolBatch
            -> DispatchingTools / WaitingForToolResults
            -> WaitingForConfirmation / WaitingForCustomToolResult
            -> WaitingForChildThreads
       -> NextStep (steering consumed only here)
  -> TurnEnded (session.status_idle or session.status_terminated)
```

Rules:

- The driver re-derives current state from committed events on every acquired lease; it does not
  rely on process memory for correctness.
- A model response is persisted as canonical events in one transaction, bracketed by
  `span.model_request_start` and `span.model_request_end`. All canonical output events belonging
  to one model response are grouped by that span pair; `span.model_request_end` carries usage and
  error state.
- `agent.message` is persisted for complete visible text content; partial stream text is never
  persisted. `agent.thinking` is persisted as a progress event when a thinking block completes,
  not as reasoning content. Each tool call becomes an `agent.tool_use` or `agent.custom_tool_use`
  event.
- `session.status_running` is emitted on transition into a running turn; `session.status_idle`
  is emitted only when the turn is settled or waiting for client action. Redundant adjacent status
  events are not emitted except for the official `requires_action` remainder re-emission.
- The session row (`status`, `stop_reason`, `usage`, `revision`) is updated in the same transaction
  as the corresponding event append.

### Model context derivation

- `derive_model_context(events, snapshot)` is a pure function over committed canonical events.
- Tool results are normalized to the original model tool-call order before building the next
  provider request, regardless of worker/client completion order.
- Worker-submitted `user.tool_result` events are inputs; the canonical result for model history is
  `agent.tool_result`, materialized by the harness once a valid result is accepted.
- A pending tool call without a canonical result never enters a model request. Recovery either
  materializes the accepted result or closes the call with an explicit error before sampling.
- Steering `user.message` events accepted during a running turn are included in the next step
  only at the safe boundary after the current tool batch is settled.

## 8. Command semantics

### Input admission

- `user.message` while idle starts a new turn and enqueues environment work in the same
  transaction when no active work item exists (worker queue rule).
- `user.message` while running is a steer: it is appended and consumed before the next model
  request, after the current tool batch has settled. It does not split a tool call/result pair.
- `user.message` while idle with `stop_reason = requires_action` remains rejected with
  `400 invalid_request_error` (ADR 0004).
- `user.tool_confirmation`, `user.tool_result`, `user.custom_tool_result`, and `user.interrupt`
  are accepted in the settle-only states defined by ADR 0004.

### `requires_action`

- When a step produces blocking client work—custom tool calls or tool calls whose evaluated
  permission requires confirmation—the session appends `session.status_idle` with
  `stop_reason = {"type": "requires_action", "event_ids": [...]}` where `event_ids` are the IDs of
  the blocking `agent.tool_use`/`agent.custom_tool_use` events.
- Resolving some but not all blocking events re-emits `session.status_idle` with only the
  remaining event IDs.
- Resolving all blocking events transitions the session back to `session.status_running` and
  resumes the step pipeline.
- Auto-allowed tool calls may already be dispatched while client-blocking calls are pending;
  their results are accepted and materialized, but the next model request is not sent until all
  blocking events and all tool results for the step are settled.

### Tool confirmation and custom tools

- Permission policy is evaluated from the session's agent snapshot: toolset default plus per-tool
  config (`always_allow` or `always_ask`).
- `always_ask` emits the tool-use event with the official `evaluated_permission` value and parks
  the call in `WaitingForConfirmation`.
- `user.tool_confirmation` `allow` releases the call to the worker (or custom continuation), or
  revalidates and executes a server-side web tool under the harness lease fence (ADR 0044).
  `deny` settles the call with an `agent.tool_result` error (`is_error: true`, using
  `deny_message` or the official default deny message) and returns it to the model.
- Custom tools emit `agent.custom_tool_use` and wait for `user.custom_tool_result`; the harness
  materializes the canonical `agent.tool_result` event.
- Built-in `web_fetch` and `web_search` calls use family `web` in `harness_tool_calls`, are
  executed by the server harness with typed error results, and are never dispatched to workers.

### Multiagent coordinator threads (ADR 0045)

- `native@1` declares `subagents: true`; ACP and other drivers declaring `subagents: false` reject
  multiagent sessions fail-closed at session creation. Agent `multiagent` rosters resolve to
  versioned references at create/update; session creation snapshots full `SessionThreadAgent`
  definitions (self uses the session-effective coordinator snapshot with `multiagent` removed).
- Only a multiagent coordinator's primary thread receives the reserved server-internal
  `delegate_to_agent` tool (permission always allow, no confirmation); child snapshots cannot spawn
  and the store also rejects non-primary spawns. Input schema is `{agent_id, message}`; the catalog
  description lists roster names/descriptions. The tool is not part of builtin/custom/MCP catalogs,
  and snapshots/config updates declaring a reserved custom or MCP collision fail closed.
- A mixed-call model output commits atomically: model events, every `agent.tool_use` event,
  `harness_tool_calls` rows (family `subagent` for delegation), child `session_threads` and queued
  `harness_runs` rows, and official thread events (`session.thread_created` on primary,
  `agent.thread_message_sent` on primary, `agent.thread_message_received` on the child,
  `session.thread_status_running` on the child). Delegation quota/validation failures append no
  thread events and settle only that call with an `agent.tool_result` error. A failed commit rolls
  back all rows/events.
- Each child executes its own model/tool loop as an ordinary `harness_runs` row with
  `lease.thread_id = child_id`, its thread snapshot and thread-filtered events, against the shared
  session sandbox/resources. Child completion appends `session.thread_status_idle` (`end_turn`) on
  the child, `agent.thread_message_sent` on the child to primary, and
  `agent.thread_message_received` on primary from the child, then wakes the parent; the parent
  settlement commit writes `agent.tool_result` with the child's final text (empty placeholder or
  64 KiB truncation). Child failure emits `session.error` on the child stream only, sets idle
  `retries_exhausted`, settles the parent call as an error, and does not terminate the session.
- Wait-state priority for open calls is `waiting_confirmation` > `waiting_custom_tool` >
  `waiting_worker` > `waiting_thread`. The parent run commits the highest state and releases its
  lease; settlements re-derive the remaining open calls and only start the next model step when
  every call is terminal. Recovery resolves `waiting_thread` calls from durable child state;
  parent lease loss never cancels children.
- Thread status drives aggregate session status (`running` > `rescheduling` > `idle`, terminal
  `terminated`) and `requires_action` event-id unions. Thread `status`/`usage`/`stats` update from
  harness commits for primary and child threads; usage snapshots completed model attempts on
  idle/transition (null before first idle; stats null before first transition), primary
  `startup_seconds` records time from thread creation to the first `running` transition (children
  record `0`), and session usage aggregates all attempts. Session archive/termination terminates
  every non-terminated child thread, including idle and `requires_action` children, emitting one
  `session.thread_status_terminated` per child. Budget exhaustion terminates active child threads
  (no non-schema thread idle stop reason) and settles the parent call with a budget error.
- `user.interrupt` with `session_thread_id` targets one thread; broadcast interrupts are stored
  once on primary without `session_thread_id` and observed by active non-archived thread runs.
  Targeted primary interrupts (and primary failure/teardown) cancel only active child runs still
  unsettled from that turn, leaving already-idle children intact; targeted child interrupts
  terminate that child.
- `ma-worker` ignores `delegate_to_agent`, schedules `always_ask` per thread so one child's
  unconfirmed call never blocks another thread, echoes optional `session_thread_id` on
  `user.tool_result`, and hydrates the union of coordinator and roster custom skills (failing on
  version/directory conflicts). Unmodified official workers hydrate only top-level
  `session.agent.skills`.

### Worker tool execution and fencing

- The harness uses the existing `environment_work` claim and `sessions_token` as the worker lease. The
  harness does not create a second worker queue.
- A worker with the current claim token posts `user.tool_result` for an open `agent.tool_use`
  call. Acceptance validates, in one transaction, that:
  - the session token is current and unrevoked;
  - the token's work claim generation matches the active environment work claim;
  - the referenced tool call is open in the same workspace/session/thread and expects a built-in
    tool result;
  - the event id is not a duplicate.
- Accepted worker results are recorded as input events; the harness materializes exactly one
  canonical `agent.tool_result` per tool call. Late results from a stale claim are rejected with
  the existing worker fencing contract (`412 Precondition Failed`) and never mutate the session.
- Worker discovery is resumable through the session event stream; a worker that reconnects
  replays open tool-use events and never requires a second outbox message.

### Interrupt

- `user.interrupt` arrives through the event API and wakes an active harness owner through the
  session notification hub; the owner's interrupt hub marks the session dirty and the streaming
  loop's existing 250 ms tick performs at most one database check, with a 5-second bounded
  fallback query when notifications are healthy and direct checks when they are not.
- While a turn is running, interrupt aborts the in-flight provider stream or tool wait, closes
  every unresolved tool call with a canonical `agent.tool_result` (`is_error: true`, text
  `interrupted: the execution was lost before this tool finished; it was not re-run automatically`),
  and emits `session.status_idle` with `stop_reason = {"type": "end_turn"}`. Completed results are
  preserved.
- The official idle `requires_action` interrupt behavior is preserved: an interrupt against an
  idle `requires_action` session is accepted as a no-op and does not resolve pending event IDs.
- An interrupt against an already normal-idle session is a no-op.
- On multiagent sessions, a targeted `user.interrupt` applies only to the named thread and a
  broadcast interrupt (no `session_thread_id`) is stored once on the primary thread and observed by
  every active non-archived thread run. Cancelling a parent turn terminates only active child runs
  still unsettled from that turn and settles their delegation calls with interrupted error results;
  a child that already went idle is unaffected unless individually targeted.

### Retries and errors

- Provider errors are classified by the adapter into retryable and terminal categories. The
  native harness retries retryable failures at the same step with bounded exponential backoff and
  jitter, honoring `Retry-After` up to the policy cap. Default maximum model attempts per step is
  `3` (`MA_HARNESS_MAX_MODEL_ATTEMPTS`).
- Retryable failure emits `session.error` with the error type and `retry_status: retrying`, plus
  `session.status_rescheduled` while the retry is scheduled. The attempt row and span end event
  record the failed attempt; completed earlier steps remain durable.
- Exhausted retry budget emits `session.error` with `retry_status: exhausted` and
  `session.status_idle` with `stop_reason = {"type": "retries_exhausted"}`.
- Terminal provider/configuration failure emits `session.error` with `retry_status: terminal` and
  transitions the session to `session.status_terminated`.
- Retry attempts never duplicate already-committed canonical assistant/tool events. An unfinished
  attempt has no canonical `agent.message`/`agent.tool_use` events.

## 9. Persistence, leases, and recovery

Existing `session_events`, `sessions`, `session_threads`, `environment_work`,
`environment_work_workers`, and `session_tokens` remain the public/work authorities.

The harness adds internal tables:

### `harness_runs`

One durable run per turn and thread, following `adk-managed`'s durable-run-per-turn model. The
primary coordinator and every child thread each own an independently claimable run:

- `id` (`hrun_...`), `workspace_id`, `session_id`, `thread_id`, `turn_start_seq`
- `state`: `queued`, `running`, `waiting_confirmation`, `waiting_custom_tool`,
  `waiting_worker`, `waiting_thread`, `stopping`, terminal states `completed`, `cancelled`, `failed`
- `runnable` boolean and `wake_reason`
- `cursor_seq` (optimization/checkpoint; correctness still derives from events)
- `lease_owner`, `lease_epoch`, `lease_expires_at`
- `created_at`, `updated_at`, `completed_at`

A partial unique index allows at most one non-terminal run per
`(workspace_id, session_id, thread_id)`. A turn opens a run when actionable input arrives; when
the turn settles to idle `end_turn`, `retries_exhausted`, or `terminated`, the run becomes
terminal and the next turn creates a new run. A turn parked in `requires_action`,
`waiting_worker`, or `waiting_thread` keeps its non-terminal run so a later answer or child
completion resumes the same run on any server instance.

The row is a durable scheduler/lease record and rebuildable projection; lease fields are
ephemeral and never part of the public API.

- A session event transaction that makes work runnable (new user input, accepted tool result,
  confirmation, custom result, worker claim loss/stop, or interrupt) atomically checkpoints the
  event, run state, and runnable flag in one transaction before notifying the scheduler or
  broadcasting SSE.
- Scheduler claiming uses `FOR UPDATE SKIP LOCKED`, increments `lease_epoch`, and records the
  owner and expiry. The harness renews the lease while active; renewal checks the epoch.
- Every harness commit takes the current run lease in the same transaction and verifies owner,
  epoch, and expiry. A stale owner's commit fails with an internal fencing error and writes
  nothing.
- When waiting for worker/client action, the harness records the run state and releases active
  work; the next input transaction wakes the scheduler. This avoids holding a lease during long
  tool execution while keeping session status and history authoritative.

### `harness_model_attempts`

- `id`, `workspace_id`, `session_id`, `thread_id`, `run_id`
- `start_event_id` (the `span.model_request_start` event)
- `provider_id`, `wire_model`, `request_manifest` (canonical system/tool/model parameters and
  hashes)
- `state` (`started`, `completed`, `failed`, `aborted`)
- `provider_state` (opaque adapter-owned JSONB, never exposed in public events)
- `usage`, `error`, timestamps

### `harness_tool_calls`

A transactional projection of canonical tool-call events (rebuildable from `session_events`):

- `tool_use_id` (canonical `agent.tool_use`/`agent.custom_tool_use` event id)
- `workspace_id`, `session_id`, `thread_id`, `run_id`
- `family` (`builtin`, `custom`, `mcp`, `web`, `subagent`)
- `name`, `state` (`pending_confirmation`, `dispatched`, `waiting_custom_result`,
  `waiting_thread`, `completed`, `cancelled`, `unknown`)
- `work_id`/`claim_generation` when dispatched to a worker
- `child_thread_id` for `subagent` calls (unique while `waiting_thread`)
- `result_event_id`, timestamps

The outbox is this durable tool-call projection combined with the `environment_work` worker claim; a tool call is
never delivered through a second message queue. The event log remains authoritative, and the
projection is rebuilt during recovery if needed.

### Recovery algorithm

On acquiring a harness run lease, before any new model request:

1. **Stale model attempt**: any `harness_model_attempts` row in `started` without a committed
   terminal span end is marked `aborted`. No partial assistant output is synthesized. If the step
   has retry budget, it is retried; otherwise the normal retry-exhausted transition is emitted.
2. **Accepted worker/client result not materialized**: if an open tool call has a matching
   `user.tool_result` / `user.custom_tool_result` and no canonical `agent.tool_result`, materialize
   one canonical result in a fenced transaction.
3. **Open built-in tool call**: if the associated environment work claim is still live, remain in
   `waiting_worker`; if the work item is stopped/stopping or the claim was lost, close the call
   with an `agent.tool_result` error:
   `Tool outcome unknown: operation may have committed; another attempt requires explicit authorization.`
   A server-executed `web` call left `dispatched` without a worker work id is closed the same way;
   never auto-rerun an uncertain tool call.
4. **Pending client action**: custom tool calls and confirmations remain parked in
   `requires_action` with the remaining event IDs.
5. **Open subagent delegation**: for a `waiting_thread` call, resolve durable child state:
   child idle `end_turn` completes with the child result; child still queued/running/rescheduling or
   idle `requires_action` keeps the parent parked and ensures the child run is runnable; child
   terminated/archived/missing or idle `retries_exhausted` completes with an error. After any
   settlement, re-derive remaining open calls under the wait-state priority.
6. **Interrupt/stop request**: if a running turn was marked interrupted and the old owner lost
   its lease, the new owner finalizes the cancellation using the interrupt rules above.
7. **Orphaned running status**: if the session is marked running with no unresolved tool calls,
   no pending model attempt, and no accepted input to process, emit `session.status_idle` with
   `end_turn` so a crash cannot strand a session.

All recovery transitions are fenced by the acquired lease epoch and are idempotent.

## 10. Server integration, SSE, and configuration

- `ma-server` starts one harness dispatcher task with a `MA_HARNESS_CONCURRENCY` semaphore and a
  background maintenance task (pruning expired idempotency records in bounded batches) alongside
  the HTTP server; all stop on shutdown. Session notifications are routed by workspace into a
  shared queue; the dispatcher claims up to 32 runnable harness runs per `FOR UPDATE SKIP LOCKED`
  store batch while capacity remains, spawns one task per claimed run holding a semaphore permit,
  and releases unused permits immediately. A bounded periodic reaper wakes runs whose worker claims
  stopped, expired, or were reclaimed, and a bounded 5-second fallback poll (250 ms when
  notifications are unavailable) covers missed notifications. Each run task renews leases across
  multi-step model/tool loops and invokes the pinned harness driver.
- Session event append transactions notify the existing notification hub after commit. SSE
  subscribers receive:
  - live `event_start` / `event_delta` preview frames while a model response streams (not stored;
    local to the publishing server replica and lossy under lag);
  - canonical committed events in sequence order through a shared per-session fan-out pump with
    authoritative `session_events` replay on reconnect, lag, or sequence gaps.
- Worker tool-result submissions use the existing session event endpoint with session-token auth.
  The harness strengthens validation to require an open matching tool call and current claim generation;
  existing worker claim fencing behavior is preserved.
- Configuration additions (server-side only; added to `.env.example` when implemented):
  - `MA_MODEL_PROVIDER` (default `anthropic`)
  - `MA_ANTHROPIC_API_KEY` (optional at startup; missing credentials fail model requests cleanly;
    `ANTHROPIC_API_KEY` is a fallback when the `MA_` variable is unset)
  - `MA_ANTHROPIC_BASE_URL` (default `https://api.anthropic.com`; `ANTHROPIC_BASE_URL` is a
    fallback when the `MA_` variable is unset)
  - `MA_HARNESS_LEASE_TTL_SECONDS` (default `30`)
  - `MA_HARNESS_MAX_MODEL_ATTEMPTS` (default `3`)
  - `MA_HARNESS_MODEL_TIMEOUT_SECONDS` (default `300`)
  - `MA_HARNESS_CONCURRENCY` (default `4`)
  - `MA_MULTIAGENT_MAX_CONCURRENT_THREADS` (default `8`, `1-25`)
  - `MA_MULTIAGENT_MAX_THREADS_PER_SESSION` (default `64`, `1-1000`)
- Provider/harness credentials and provider opaque state are never written to `session_events`,
  logs, or sandbox environments.

## 11. Implementation phases

### Server-side harness (this design)

1. Add `ma-harness` contracts, event mapping over `opencode-ai` plain-data schema types, native
   state machine, retry classification, context derivation, and pure unit tests with in-memory
   provider/store doubles.
2. Add migration for `harness_runs`, `harness_model_attempts`, `harness_tool_calls`, and internal
   harness id/version columns with `native`/`1` defaults.
3. Implement `ma-store` harness ports with fenced commits, lease scheduler queries, worker-result
   validation, and recovery queries.
4. Add `ma-provider` wrapping pinned `opencode-ai` (`rustls-ring` + `anthropic`), mapping
   `Request`/`StreamEvent`/`AiError` to Runtide events and testing against a local mock SSE
   server.
5. Wire the scheduler, provider configuration, SSE previews, and harness registry into
   `ma-server`.
6. Add integration tests for the end-to-end harness acceptance flow with a mock provider and simulated official
   worker event submissions; verify restart/reclaim recovery and fencing.
7. Add deterministic replay fixtures (Chidori + `opencode-ai-replay` model): recorded provider
   streams/cassettes (using `opencode-ai`'s `testing` feature or our own read-only fixture
   transport) plus canonical event/tool-result fixtures; replay with no network or live provider
   calls and fail loudly on schema-version, request-manifest, or replay-divergence mismatch.

### Reference worker (implemented; see [`ma-worker.md`](ma-worker.md))

`ma-worker` implements the official Environment Worker protocol and the `Sandbox` trait
(development `local` and production `container` providers): claim work, hydrate files/skills/memory
stores/GitHub repositories, stream events, execute tools, renew leases, stop cleanly. It uses the
same event/worker contracts defined here.

## 12. Acceptance criteria

- A session with a mock provider runs a turn and produces canonical events in order:
  `session.status_running` -> model request span -> `agent.message` / `agent.tool_use` ->
  worker-submitted `user.tool_result` -> canonical `agent.tool_result` -> next model step ->
  `session.status_idle` (`end_turn`).
- Interrupting a running turn aborts the active model stream/tool wait, closes unresolved tool
  calls with canonical error results, and ends in idle `end_turn`. Idle `requires_action`
  interrupt is a no-op.
- A custom tool and an `always_ask` tool produce idle `requires_action` with the correct event
  IDs; partial resolution re-emits the remaining IDs; full resolution resumes running.
- Mid-run `user.message` is consumed only at the next safe boundary; tool result order is
  deterministic in the next model request.
- Retryable provider errors emit `retrying` then either recover or emit `exhausted` with idle
  `retries_exhausted`; terminal errors emit `terminal` and terminate.
- Two concurrent harness owners cannot both write for one session: lease epoch fencing rejects
  the stale owner and no stale event is appended. Stale worker claim results return `412` and do
  not alter the session.
- Crash/restart recovery finalizes aborted attempts, materializes accepted results, closes
  uncertain tool calls with the unknown-outcome error, and leaves pending client actions in
  `requires_action`.
- `ma-provider` is verified with the pinned `opencode-ai` Anthropic adapter and a second
  in-memory provider test double; no provider-specific type appears in canonical events or
  `ma-domain`.
- `HarnessRegistry` pins `native@1` by default; additional drivers can be registered and
  selected in unit tests through the internal registry without changing event schemas.
- A recorded provider/tool session fixture replays offline with zero live provider/tool calls
  and produces the identical canonical event sequence; a missing recorded response, changed
  request manifest, or schema-version mismatch fails loudly rather than falling through to live
  execution.

## 13. Risks and explicit tradeoffs

- **Event-log growth and derived projections**: the base design accepts append-only growth and uses indexed
  projections; `native@1` compacts long threads by appending `agent.thread_context_compacted`
  checkpoint events (ADR 0039), while snapshot policy remains deferred. Projections must always be
  rebuildable from events.
- **Provider switching**: opaque provider state is not portable. Canonical text/tool history is
  portable, but thinking signatures and provider continuation ids are discarded when switching
  providers or models; this is intentional and tested.
- **Worker-loop harnesses**: supporting third-party in-sandbox harnesses later requires a
  server-side adapter and security/egress decisions. The `HarnessDriver` contract and canonical
  event log keep that option open without allowing a second canonical writer.
- **Per-thread concurrency**: runs are keyed by `(session_id, thread_id)` so the primary
  coordinator and child threads execute independently. Child concurrency is bounded by
  `MA_MULTIAGENT_MAX_CONCURRENT_THREADS` and total children by
  `MA_MULTIAGENT_MAX_THREADS_PER_SESSION`; nested coordinators (depth > 1) and follow-up messages
  to idle child threads remain out of scope.
- **Retry/error vocabulary**: official error types and `retry_status` are mapped conservatively;
  unknown provider failures use `unknown_error` with an explicit retry status, never silent
  success.
