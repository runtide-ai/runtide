# Design: `ma-harness` — Server-side Agent Harness

- **Status**: Accepted; implemented
- **Scope**: `ma-harness` core, provider-neutral model and provider boundary, native server
  harness, durable scheduling/fencing/recovery, `ma-provider` adapter (Anthropic Messages first,
  over `opencode-ai` behind the ADR 0035 anti-corruption layer), server integration and tests.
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
  retries, `user.define_outcome` evaluation cycles (ADR 0047), and an execution outbox with lease
  fencing.
- Support multiple model APIs in the future without leaking provider types into the core.
- Support multiple harness implementations in the future without allowing multiple writers or
  divergent event semantics.
- Make crash recovery and stale-owner fencing correctness properties, not best-effort cleanup.

### Initial non-goals

- `ma-worker` implementation and local sandbox tools (see [`ma-worker.md`](ma-worker.md)).
- MCP tool execution, vault credential injection, and resource mounting (see [ADR 0013](../adr/0013-mcp-and-resource-mounting.md)).
- OpenAI Agents API compatibility (deferred; requires a separate ADR).
- A public client-facing `/v1/messages` endpoint.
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

Runtide does not hand-write Anthropic/OpenAI/Gemini HTTP transports or SSE parsers when a
maintained provider layer already covers them. The selected provider-layer dependency is:

- **`opencode-ai`** (pin an exact version in the workspace; currently `0.1.1`; MIT; MSRV 1.88,
  compatible with the workspace's Rust 1.100). It is confined to `ma-provider`; `ma-harness` and
  `ma-server` depend only on the provider-neutral types in `ma_harness::model` and
  `ma_harness::provider` (ADR 0035).
  - Provides schema-first protocol types and a single-request streaming client with 38 provider
    features including Anthropic, OpenAI, Google, OpenAI-compatible, Bedrock, and Vertex;
    reasoning/native provider metadata; tool-input error and retryable/retry-after error
    classification.
  - `ma-provider` wraps the pinned `opencode-ai` single-request streaming client inside
    `ModelProviderRoute::stream` and converts its events and errors into `ModelEventStream`,
    `ModelStreamEvent`, and `ProviderFailure`. It never uses an SDK-side agent loop: in Runtide the
    worker executes tools and the server state machine owns turn/step/parking/fencing.
  - `Provider::builder` with `AuthSource::header("x-api-key", ...)` and
    `opencode_ai::apis::messages()` supports server-side credentials and a custom base URL; the
    initial provider configuration enables only `rustls-ring` + `anthropic` with
    `default-features = false`. Future providers are enabled by features or a custom provider
    definition inside `ma-provider`.
  - Keep the exact pin and the thin `ma-provider` anti-corruption layer so upstream 0.1.x API churn
    and provider types cannot leak into `ma-harness`, `ma-store`, `ma-server`, or public events. Run
    `cargo deny` and the license gate before landing. Note the extra `reqwest 0.13`/`rustls-ring`
    dependency surface; do not duplicate provider stacks.
  - OpenCode's Rust AI SDK extraction is marked experimental; `agent-sdk-providers` +
    `agent-sdk-foundation` (`0.18.0`, MIT) remains the evaluated fallback/reference if a required
    protocol feature is missing. Do not link both provider stacks; adapt in `ma-provider` or
    switch dependencies cleanly.
  - `opencode-ai-replay` is unpublished and is not a dependency. Borrow its read-only fixture and
    redaction design only inside `ma-provider` tests if needed; replay fixtures do not justify
    exposing `opencode-ai` types outside the `ma-provider` ACL.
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
  - Owns the provider-neutral model types (`ma_harness::model`) and provider port
    (`ma_harness::provider`: `ModelRequest`, `ModelProviderRoute`, `ModelRouteResolver`,
    `ProviderFailure`); does not depend on `opencode-ai` or define a second provider protocol.
  - Defines storage/commit ports. It does **not** depend on `ma-store`, `ma-server`, axum,
    Postgres, `opencode-ai`, or provider HTTP crates.
- `ma-provider`:
  - Anti-corruption adapter over pinned `opencode-ai` (ADR 0035): provider registry, prefix
    routing, server-side credentials/base URL configuration, converting provider-neutral
    `ModelRequest`/`Message` values to `opencode-ai` requests, and mapping its stream events and
    errors to `ModelEventStream`/`ModelStreamEvent`/`ProviderFailure`.
  - Depends on the `ma-harness` contract and `opencode-ai`; it is the only crate that depends on
    `opencode-ai`. By default it enables only `rustls-ring` + `anthropic` with
    `default-features = false`; future providers are enabled by features or a custom provider
    definition without changing `ma-harness` or the event schema.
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

The core owns a provider-neutral model protocol in `ma_harness::model` and the provider port in
`ma_harness::provider`. `ma-provider` is the only crate that depends on `opencode-ai` and
implements the anti-corruption boundary defined by ADR 0035: it translates between the provider
port and the pinned SDK, and no `opencode-ai` type crosses into `ma-harness`, `ma-server`, or
public events.

### Provider-neutral model types and provider port

- `ma_harness::provider::ModelRequest` is plain provider-neutral data (system prompt, ordered
  messages, tool entries, optional output token cap, optional session affinity key, and
  `CacheBreakpoints`); the harness builds one request per model step from canonical events.
- `ma_harness::model` provides `Message`, `UserContentPart`, `AssistantContentPart`, `TextPart`,
  `ReasoningPart`, `ToolCallPart`, `ToolMessage`, `ToolResultPart`, `ToolResultValue`,
  `ToolDefinition`, `ToolEntry`, `ModelUsage`, `FinishReason`, `FinishDetails`, `ImagePart`,
  `DocumentPart`, and `MediaSource`; parts carry cache hints and opaque provider-native metadata
  as JSON without making core types provider-specific.
- `ma_harness::provider` defines the provider port:
  `ModelRouteResolver::resolve(&serde_json::Value)` returns
  `Result<Arc<dyn ModelProviderRoute>, ProviderFailure>`, and `ModelProviderRoute` exposes
  `provider_id()`, `route()`, `wire_model()`, and
  `async fn stream(&self, request: Arc<ModelRequest>) -> Result<ModelEventStream, ProviderFailure>`.
- `ModelEventStream` yields `Result<ModelStreamEvent, ProviderFailure>` items. `ModelStreamEvent`
  covers text/reasoning start/delta/end, completed tool calls, tool-input errors, step-finish
  usage, terminal finish, and ignored provider-specific events; `FinishEvent` carries
  `FinishDetails`, optional `ModelUsage`, optional assembled `AssistantMessage`, and optional
  native metadata. `ModelEventStream::collect_response` folds the stream into
  `CollectedModelResponse`.
- `ProviderFailure` carries a diagnostic `message`, `retryable`, optional `retry_after`, stable
  `error_type`, and `context_overflow`; malformed tool input is surfaced as
  `ModelStreamEvent::ToolInputError` with the raw arguments rather than silently discarded.
- `ma-harness` calls `ModelProviderRoute::stream(Arc<ModelRequest>)` for each model step. It never
  runs an SDK-side agent loop because tools execute in workers and the Runtide state machine owns
  turn/step/parking/fencing. No `opencode-ai` type is serialized into public session event JSON or
  `ma-domain`.

Contract rules:

- Text and reasoning blocks may carry their only content on the terminal `TextEnd`/`ReasoningEnd`
  event; the native accumulator creates the block from it, previews the final content, and keeps
  provider-native metadata in attempt replay state.
- A model call is terminal only on `ModelStreamEvent::Finish` or a terminal `ProviderFailure`; the
  adapter never drops a stream without a terminal outcome. `ModelEventStream::collect_response` and
  the native driver report a stream that ends without a finish event as a retryable
  `ProviderFailure` (`model_request_failed_error`). On mid-stream error, the failure is surfaced to
  the harness for retry/terminal handling and never committed as an assistant message.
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
- Provider errors retain the adapter classification in `ProviderFailure` (`retryable`,
  `retry_after`, `error_type`, `context_overflow`): retryable rate limit/overload/transport,
  non-retryable request/config error, and context overflow. The harness owns retry decisions and
  budget.

### Anthropic Messages provider (initial implementation)

- `ma-provider` builds the Anthropic route with the pinned `opencode-ai` `Provider::builder`
  (`AuthSource::header("x-api-key", ...)` and `opencode_ai::apis::messages()`) using a server-side
  API key and optional base URL, with only `rustls-ring` + `anthropic` features
  (`default-features = false`). No custom Anthropic HTTP or SSE parser is written; all
  `opencode-ai` usage stays inside `ma-provider`.
- Converts provider-neutral `ModelRequest`/`Message` values to `opencode-ai` request types and maps
  `opencode-ai` stream events into `ModelStreamEvent` for the harness's canonical model output and
  live preview handling.
- Maps provider-neutral `ImagePart`/`DocumentPart`/`MediaSource` and rich tool results to
  `opencode-ai` media and tool-result content parts. Document `title`/`context`/`citations` use
  Anthropic native metadata on user parts; tool-result document titles use the SDK filename while
  context and citations are emitted as explicit deterministic text annotations. Model modality
  metadata from the pinned catalog is consulted when present; unsupported media, malformed base64,
  unsupported URLs, and unresolved files degrade to explicit `[image|document omitted: ...]` text
  placeholders rather than failing silently. Media cache hints map to Anthropic cache markers on
  the media block when selected as a cache boundary.
- Propagates agent snapshot model options on the resolved route. `model.effort` (`low`, `medium`,
  `high`, `xhigh`, `max`; bare string or `{"type": level}`) lowers inside `ma-provider` through
  pinned `opencode-ai` 0.1.1 `AnthropicOptions::effort` to Messages `output_config.effort`, and
  `model.speed` (`standard` or `fast`) lowers to the Messages `speed` field with the SDK's
  `fast-mode-2026-02-01` `anthropic-beta` header. Absent or null options attach no
  `provider_options` and leave the request body/headers unchanged; malformed stored values fail
  route resolution with a non-retryable configuration error instead of being dropped. Both
  `native@1` steps (including compaction and retries) and the outcome judge use the shared
  provider resolver, so both inherit the options; ACP Lane A harnesses receive only the model id
  and do not forward effort/speed.
- Persists reasoning encrypted/native metadata only in `harness_model_attempts.provider_state`.
- Emits `agent.thinking` as the official progress event without exposing private reasoning
  content. When the extension is effectively enabled (deployment default
  `MA_THINKING_CONTENT_ENABLED` or the workspace runtime-settings override from
  `GET/PATCH /v1/runtide/runtime-settings`), readable normalized reasoning text is also emitted as
  opt-in `runtide.thinking` canonical events and previews under the per-attempt effective
  `thinking_content_max_bytes` policy snapshot (deployment default `MA_THINKING_CONTENT_MAX_BYTES`
  or workspace runtime-settings override).
- Maps `opencode-ai` errors into `ProviderFailure` and the harness retry policy bounds
  `retry_after`; it never retries authentication, invalid request, or other non-retryable errors.

### Provider routing and future APIs

- Provider routing follows the OpenAI Agents SDK `MultiProvider` prefix convention:
  `provider/model` where the prefix matches a configured profile id (for example
  `anthropic/claude-...` or a configured Anthropic-compatible profile id). A bare model id uses
  `MA_MODEL_PROVIDER` (default `anthropic`). `ma-provider`'s `ProviderRouter` implements
  `ModelRouteResolver`; the router lives in `ma-provider`, not in the harness state machine.
- `MA_MODEL_PROVIDERS_JSON` (ADR 0057, including its catalog discovery amendment) configures
  multiple Anthropic-compatible and OpenAI-compatible profiles for model catalog discovery, with an
  optional `catalog` block decoupling discovery protocol/base/key from the inference profile.
  Anthropic-protocol profiles route inference using their configured base URL and key;
  OpenAI-compatible profiles are catalog-only and fail inference with a non-retryable configuration
  failure explaining that protocol inference is not enabled. Future OpenAI-native inference is
  planned through the OpenAI Responses API inside `ma-provider` (Chat Completions-only gateways
  are a separate compatibility profile); Gemini/Bedrock/Vertex native APIs are not implemented, and
  no public event-schema or harness state-machine change is required.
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
trait HarnessDriver: Send + Sync {
    fn descriptor(&self) -> HarnessDescriptor;
    fn id(&self) -> &str;
    fn version(&self) -> i32;
    async fn execute_step(
        &self,
        host: &dyn HarnessHost,
        input: &DriverStepInput,
    ) -> Result<DriverStepOutcome, DriverError>;
    async fn shutdown(&self) {}
}
```

`HarnessHost` provides only controlled ports (drivers never receive direct database handles, KMS
keys, Vault secrets, or HTTP contexts):

- resolve a `ModelProviderRoute` from a configured model and report optional context-window
  overrides; the harness uses an override first, then the route's model `limits.context`, then
  its model-family table;
- check for a pending interrupt, renew the current harness run lease, and report the lease-renewal
  interval;
- resolve workspace-scoped media files and emit best-effort SSE preview frames;
- atomically begin model attempts, record retryable attempt failures, and commit compaction
  checkpoints bound to the current lease epoch.

`DriverStepInput` supplies the read-only step inputs: workspace/session/thread identity, the frozen
agent snapshot, committed canonical events, prior attempt replay state, discovered MCP tools, the
frozen MCP exposure plan, attached memory stores and skills, and attempt/timeout limits.
`DriverStepOutcome` reports a completed step, an interrupt before or after an attempt, or a failed
step; `DriverError` carries
`LeaseLost` when the epoch is no longer current or a host error. A driver:

- never gets a database handle, HTTP handler context, or provider wire types;
- never writes directly to `session_events`, `sessions`, or worker tables;
- never emits a public `agent.*` event outside the control plane's single writer;
- must return `DriverError::LeaseLost` when its epoch is no longer current;
- must produce canonical event types, never provider-specific shapes.

`HarnessDescriptor` includes `id`, `version`, `lane` (`HarnessLane::ServerLoop`), `description`, and
`capabilities` (`HarnessCapabilities`: `server_loop`, `worker_tool_dispatch`, `steering`,
`interrupt`, `custom_tools`, `tool_confirmation`, `mcp_tools`, `mcp_tool_exposure`, `subagents`,
`compaction`). Provider
routing and the `opencode-ai` anti-corruption layer live in `ma-provider`
([ADR 0035](../adr/0035-provider-acl-and-harness-model-types.md)).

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
- Deletion: `session.deleted` is emitted by session deletion through the `session_deleted_events`
  sentinel side table (ADR 0048), not `session_events` or `event_outbox`. Its wire payload is only
  `type`, `id`, and `processed_at`; it is not client-sendable, is merged into live session/thread
  stream reads for active subscribers, and terminates those streams after earlier buffered events.
- Session updates: `session.updated` is appended atomically by `UpdateSession` (in the same
  transaction as the row update, primary-thread association, outbox mirror, and `LISTEN/NOTIFY`)
  only when `title`, `metadata`, or agent `tools`/`mcp_servers` actually change; its payload carries
  only the changed fields (`title` including explicit `null`, non-empty full `metadata`, full
  materialized `agent` snapshot).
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
- Outcome evaluation (ADR 0047): server-written `span.outcome_evaluation_start`,
  `span.outcome_evaluation_ongoing`, and `span.outcome_evaluation_end` events on the primary thread
  use the strict pinned envelopes, and non-terminal revision cycles append a server-owned
  `user.message` feedback event with the exact
  `<outcome_feedback iteration="N">...</outcome_feedback>` text. `sessions.outcome_evaluations` is
  projected from these events in the same transaction; execution loss re-enters evaluation from a
  recovered primary run (new start/ongoing cycle and normal verdict), while an explicit pending
  `user.interrupt` closes the newest lost start as terminal `interrupted` with zero usage (ADR 0063).

Live preview frames are SSE-only and match the official preview schema:

- `event_start` carries `event: {id, type}` for the buffered `agent.message`, `agent.thinking`, or
  opt-in `runtide.thinking` event it previews.
- `agent.message` previews send `event_delta` frames with `delta.type = "content_delta"` and a
  `delta.content` text fragment.
- `agent.thinking` previews are start-only; no `event_delta` frames follow. The provider's reasoning
  text stays in provider state and is never exposed on the wire by default.
- With the extension effectively enabled (deployment default or workspace override, ADR 0059),
  readable normalized reasoning text is also
  previewed per readable block under `runtide.thinking` (`event_start` plus incremental `event_delta`
  frames with `delta.content.type = "thinking"` bounded by the effective
  `thinking_content_max_bytes` setting) and
  committed once per completed block on a successful model step; failed, retried, or interrupted
  attempts emit only ephemeral previews. Official `agent.thinking` previews remain start-only in
  every case.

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
  -> EvaluatingOutcome (active outcome, no open calls, budget/interrupt clear)
       -> Start + Ongoing spans + judge (session remains running)
       -> needs_revision: End span + feedback user.message -> NextStep
       -> terminal: End span -> TurnEnded (session.status_idle)
  -> TurnEnded (session.status_idle or session.status_terminated)
```

Rules:

- The driver re-derives current state from committed events on every acquired lease; it does not
  rely on process memory for correctness.
- A model response is persisted as canonical events in one transaction, bracketed by
  `span.model_request_start` and `span.model_request_end`. All canonical output events belonging
  to one model response are grouped by that span pair; `span.model_request_end` carries usage and
  error state. `model_usage.input_tokens` is non-cached input with cache read/write reported
  separately; context-window usage anchors sum all input components as the inclusive prompt total.
  An attempt that ends in a stream error, missing terminal finish, per-attempt timeout, interrupt,
  or lease loss carries the usage accumulated so far on its driver outcome; retry, failure, and
  interrupted-attempt commits record it once in the attempt row, `span.model_request_end`, session
  usage delta, and ledger, while crash-recovered in-flight attempts stay zero and lease-fenced
  stale owners cannot bill. The per-attempt timeout bounds provider connection and stream waits;
  applying a received event (preview emission/persistence) runs outside the timeout select and is
  bounded by host I/O deadlines, with the outer driver-step watchdog as the crash fallback.
- `agent.message` is persisted for complete visible text content; partial stream text is never
  persisted. `agent.thinking` is persisted as a progress event when a thinking block completes,
  not as reasoning content; when the opt-in extension is enabled, one server-generated
  `runtide.thinking` event per completed readable block is committed after it and before
  `agent.message`/tool-use events, without entering model context, compaction, retry state, or
  budget accounting. Each tool call becomes an `agent.tool_use` or `agent.custom_tool_use` event.
- `session.status_running` is emitted on transition into a running turn; `session.status_idle`
  is emitted only when the turn is settled or waiting for client action. Redundant adjacent status
  events are not emitted except for the official `requires_action` remainder re-emission.
- The session row (`status`, `stop_reason`, `usage`, `revision`) is updated in the same transaction
  as the corresponding event append.

### Model context derivation

- Model context derivation (`context::derive_model_context_with_resources` and
  `context::derive_model_context_with_mcp_exposure`) is a pure function over committed canonical
  events.
- `render_system` starts with the frozen agent `system` prompt and appends deterministic sections
  in order: the thread's skill catalog (`# Skills` + `<available_skills>`), then attached memory
  stores (`# Memory Stores`). Empty sections are omitted and section bytes are stable across turns
  for the same inputs so prompt caches keep their prefix. Each memory store's model-facing
  `Mount path` renders under the canonical `/workspace` logical root (API `/mnt/notes` renders as
  `/workspace/mnt/notes`; `/workspace/repo` stays `/workspace/repo`); stored session-resource JSON
  keeps the API mount path unchanged.
- `native@1` resolves the executing thread's own declared custom skills per step from the skill
  store: `latest`/absent versions resolve to the latest version alias, numeric versions match the
  worker's request formatting, and version labels or version record ids resolve normally. Built-in
  (`anthropic`) entries, malformed declarations, unresolvable skills, and conflicting duplicate
  skill ids are skipped; worker hydration is likewise custom-only and skips `type: anthropic`
  entries with a debug log carrying only the `skill_id`. Each available skill renders its name,
  XML-escaped single-line description (truncated to 1024 characters, falling back to the name),
  and the worker-aligned `skills/<sanitized-directory>/SKILL.md` location, sorted by `(name,
  location, description)`.
  `SKILL.md` bodies are not inlined. Multiagent coordinator and child threads each expose only the
  skills declared by their own thread snapshot.
- ACP prompt rendering uses the base system prompt and memory stores only; it does not receive the
  Runtide skill catalog and continues to handle skills inside the external agent.
- Canonical `text`, `image`, and `document` blocks project in original order into provider-neutral
  `UserContentPart::{Text, Image, Document}` parts with `MediaSource::{Base64, Url, File, Text}`;
  unknown/malformed stored blocks, redacted markers, and unavailable files become deterministic
  text placeholders. Media-only user messages and rich tool results receive a deterministic text
  placeholder (`(see attached image|document|content)`). The server host resolves workspace
  `file` sources per native driver step via workspace-scoped file metadata and `BlobStore` to
  inline base64 before model request assembly (no cross-step cache); missing, unreadable,
  oversized, or cross-workspace files are placeholders. URL sources are validated as HTTP(S) and
  forwarded to the provider without server-side fetching; upstream acceptance of URL media,
  especially inside tool results, is provider/API-dependent and surfaces an explicit request error
  when rejected.
- Tool results are normalized to the original model tool-call order before building the next
  provider request, regardless of worker/client completion order. Text-only results keep the
  joined-text value shape; results with image/document blocks keep ordered rich parts. Error tool
  results degrade media to deterministic text placeholders while preserving `is_error`. Projection
  truncation applies only to text parts (64 KiB); media payloads are never truncated.
- Worker-submitted `user.tool_result` events are materialized into canonical `agent.tool_result`
  events for model history once accepted, preserving rich image/document blocks in order. Client
  `user.custom_tool_result` events remain their own canonical events and are consumed directly by
  projection in original order.
- A pending tool call without a canonical result never enters a model request. Recovery either
  materializes the accepted result or closes the call with an explicit error before sampling.
- Steering `user.message` events accepted during a running turn are included in the next step
  only at the safe boundary after the current tool batch is settled.
- `user.define_outcome` renders as a user message `<outcome id="...">description\n\nRubric:\n...\n</outcome>`
  (file rubrics as `[rubric file: <file_id>]`); outcome span events are not projected. Server
  feedback arrives as a real `user.message` event and is projected like any user message.
- Budgeting charges fixed estimates for projected media (`1600` tokens per image, `2000` per
  document), not estimates derived from base64 byte size; compaction transcripts and ACP prompts
  render deterministic `[image omitted: <media_type>]`/`[document omitted: <media_type>]`
  placeholders. MCP `ContentBlock::Image` and embedded image resources become canonical image
  blocks subject to a per-result budget of 100 image blocks and 32 MiB decoded bytes, with
  over-budget images replaced by `[MCP image omitted: media limit exceeded]`; other MCP blocks
  become short text placeholders and `structured_content` keeps its empty-content JSON fallback.

### MCP tool discovery and deferred exposure (ADR 0053 Phases 1-3)

- `ma-harness` discovery uses explicit `tools/list` pagination through `rmcp::Peer::list_tools`
  instead of `list_all_tools()`, with one overall deadline covering connection initialization and
  every page (default 30s). The discovery transport enforces `max(MA_MCP_MAX_PAGE_RESPONSE_BYTES,
  2 * MA_MCP_MAX_CATALOG_BYTES)` as its JSON-response and SSE-event size cap before parsing.
- Every page is checked before its tools are accumulated against deployment limits (defaults: 64
  pages, 2048 tools, 65536-byte cursor, 256-byte tool name, 65536-byte compact input schema,
  4194304-byte per-server catalog, 8388608-byte raw page cap, 2048 description characters).
  Catalog bytes are the compact serialized bytes of tool name, sanitized/truncated description,
  and input schema.
- Descriptions remove the Unicode tag block `U+E0000`–`U+E007F` and other invisible control and
  format characters, collapse whitespace, and truncate by Unicode scalar value without splitting
  UTF-8. Tool names are never truncated or renamed; an overlong name fails discovery.
- Any violation fails closed with no partial catalog, keeps the official
  `mcp_connection_failed_error` mapping, and reports the server name, limit name, and observed
  value or cap. Discovery runs from the harness step path on cache misses; exposure is eager or
  deferred according to the frozen per-thread baseline.
- Discovery failures are classified explicitly as transient or permanent (ADR 0054). A transient
  failure (connection, transport, DNS resolution timeout/failure, initialize failure, overall
  discovery timeout, and other non-authentication network failures) degrades only that server:
  `McpRuntime::discover` returns tools from the other servers plus the degraded failures, the
  harness commits one non-terminal `session.error` per degraded server
  (`mcp_connection_failed_error`, `retry_status: {"type": "retrying"}`, `mcp_server_name`) without
  changing session/thread status, run state, lease, or child runs, and the current step continues
  with the successful servers' tools. The next step/turn re-runs discovery and restores tools when
  the server recovers. Permanent, authentication, credential, URL/SSRF, configuration, and limit
  failures still fail the whole pass and use the terminal `fail_mcp_terminal` path; when both
  classes occur in one pass, terminal wins. Failed discovery remains uncached.
- Degraded discovery never persists a new `harness_mcp_tool_state` baseline. A matching existing
  baseline for the thread fingerprint continues to apply and is filtered against the available
  catalog; with no matching baseline the step applies no deferred exposure plan and uses the
  available eager tools, so the next complete discovery can compute and freeze the baseline
  normally.
- `ma-server` caches successful sanitized discovery results per workspace, canonical server URL,
  credential binding (`vault_id`/`credential_id`), and SHA-256 token fingerprint; servers without
  a credential use an explicit anonymous identity. Cache hits skip `tools/list`; failed discovery
  is never cached. Entries expire after `MA_MCP_LIST_CACHE_TTL_SECONDS` (default 60; `0` disables
  caching) and are invalidated on authentication failure and credential refresh/rotation.
- The cache is globally bounded by `MA_MCP_LIST_CACHE_MAX_BYTES` (default 64 MiB) and
  `MA_MCP_LIST_CACHE_MAX_ENTRIES` (default 256) with LRU eviction. Entry weight is catalog bytes
  (compact `name`, `description`, `input_schema`) plus fixed per-entry and per-tool structural
  overhead; an entry larger than the byte cap is not cached. Eviction only causes rediscovery.
  The cache does not subscribe to `tools/list_changed`.
- For each thread, `harness_mcp_tool_state` freezes the exposure baseline (`mode`, per-server
  classification, bounded deferred-server summary, ordered `active_tools`, baseline fingerprint,
  revision). `session.updated` changes to agent `tools`/`mcp_servers` reset the session's rows in
  the same transaction, and a fingerprint mismatch recomputes the baseline with an empty active
  set. `agent.thread_context_compacted` clears `active_tools` for the thread in the same commit
  while keeping the frozen mode, classification, and summary.
- Effective server modes are `essential` (all enabled tools eager), `discoverable` (all enabled
  tools deferred), or `auto` (default: the aggregate of auto servers is eager only when both
  `MA_MCP_MAX_EAGER_TOOLS` and `MA_MCP_MAX_EAGER_CATALOG_BYTES` are met, otherwise every auto
  server is deferred). Per-server overrides keyed by canonical server URL are deployment-only
  configuration via `MA_MCP_SERVER_POLICIES_JSON`; no MCP fields are added to public API shapes.
- When at least one server is deferred, the model request includes the stable internal meta-tools
  `search_mcp_tools` and `select_mcp_tools` in addition to stable base tools; active deferred MCP
  tools follow in persisted activation order. `search_mcp_tools` searches the enabled in-memory
  catalog and returns bounded JSON (<= 32768 bytes) without changing state. `select_mcp_tools`
  supports `append` (1-32 names) and `replace` (0-32 names; empty releases all), preserves order,
  treats already-active names idempotently, caps active deferred tools at 32, and fails without
  changing state on invalid or over-cap requests. Successful selections persist `active_tools`
  in `harness_mcp_tool_state` in the same `HarnessCommit` transaction as the canonical
  `agent.tool_use`/`agent.tool_result` pair (`evaluated_permission: "allow"`) and a completed
  `harness_tool_calls` row with family `builtin`. Meta-tool calls are server-local and
  synchronous: no worker dispatch and no confirmation park. The names are reserved by API/harness
  collision validation and no new session event types are introduced. A reserved meta-tool call
  on a thread without a deferred exposure plan is recorded with `evaluated_permission: "deny"`
  and returns a fail-closed error result.
- Active and eager MCP tools keep the normal `agent.mcp_tool_use`/`agent.mcp_tool_result`,
  permission, confirmation, and execution behavior. A model call to a deferred MCP tool that is
  not active fails closed with `agent.mcp_tool_use` (`evaluated_permission: "deny"`) and an error
  `agent.mcp_tool_result` instructing the model to call `select_mcp_tools` first; no execution is
  dispatched. Invalid input for an inactive deferred tool follows the same fail-closed path.
- The deferred-server summary is appended to the system prompt only in deferred mode. Tool cache
  breakpoints remain at most four (system prompt, last stable-base tool, final active deferred
  tool, newest message boundary); `ma-provider` maps both tool breakpoints or degrades to the
  single final tool breakpoint.
- `native@1` advertises the `mcp_tool_exposure` capability and serves deferred exposure. Drivers
  without it (ACP and the embedded `local-runner`) stay eager-only and never receive internal
  meta-tools; exposure mode is deployment policy rather than snapshot data, so admission does not
  reject snapshots solely because the driver lacks the capability.

### MCP outcome-unknown results and retry authorization (ADR 0056)

- MCP call failures are classified at the dispatch boundary through typed errors, never by matching
  error text. URL, argument, credential, and initialization failures happen before `tools/call` and
  keep their ordinary error result (`{error_type}: {message}`); authentication failures (`401`/`403`)
  keep their existing classification and refresh behavior. Service, transport, protocol, and
  timeout failures after `tools/call` is dispatched, and interrupts or recovery of dispatched MCP
  calls without a canonical result, are outcome-unknown.
- An outcome-unknown MCP call is recorded as `agent.mcp_tool_result` with `is_error: true` and a
  single text block exactly equal to `Tool outcome unknown: operation may have committed; another
  attempt requires explicit authorization.`. Interrupt settlement keeps the interrupted error text
  for other tool families and for non-dispatched MCP calls (such as `pending_confirmation`).
- Before planning a model tool batch, the harness derives an authorization gate from the executing
  thread's canonical events (same thread filter as context projection, so events without a thread
  id apply to all threads). Each `agent.mcp_tool_use` maps its event id to
  `(mcp_server_name, raw tool name, canonical input)`; `agent.mcp_tool_result` resolves
  `mcp_tool_use_id` to that key. A result containing the exact outcome-unknown text block (or
  exact string) marks the key unknown; a known result clears the gate only when its tool-use event
  was evaluated as `allow`, or as `ask` with a matching `user.tool_confirmation` decision in the
  thread. Synthetic `deny` results (policy denial, deferred or inactive tool, invalid input) and an
  interrupted parked `ask` without a user decision leave the gate armed because the server tool
  never ran. The latest result determines the state, so a known result clears the gate and a later
  unknown result re-arms it, and a different `tool_use_id` with the same input remains gated.
- Input canonicalization sorts JSON object keys recursively while preserving array order, so
  equivalent object key order matches and array order differences do not. Matching requires the
  same server name, raw tool name, and canonical input.
- When catalog permission is `Allow` but the key is gated, the call is evaluated as `Ask`
  (`agent.mcp_tool_use` with `evaluated_permission: "ask"`) and enters the existing
  `pending_confirmation` / `blocking_ids` / `requires_action` path. Calls already evaluated as
  `Ask` or denied and all other tool families are unchanged. Confirmation `allow` runs the existing
  snapshot/binding/permission revalidation and executes once; `deny` records the normal denial
  result. Either known or explicit user-denied result from an `ask`/`allow` call clears the gate,
  while a confirmed execution that is again outcome-unknown keeps it armed. A second identical
  allowed MCP call in one model output is also escalated to `ask`.
- No canonical event type or field, public wire field, tool-call state, database schema, or
  migration is added. Because the exact outcome-unknown constant is the only signal available
  without a new event field, an upstream MCP text result exactly equal to that constant is
  conservatively treated as an unknown outcome; tests pin the constant and the gate logic.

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
- An `always_allow` MCP call whose latest result for the same `(mcp_server_name, raw tool name,
  canonical input)` in the thread's canonical history is the outcome-unknown result is evaluated as
  `ask` and uses the existing confirmation path (ADR 0056). A later known or denied result clears
  the gate; an outcome-unknown result from a confirmed retry re-arms it.
- `user.tool_confirmation` `allow` revalidates the call against the current agent snapshot before
  executing: worker-dispatched builtin calls verify the snapshot digest bound when confirmation was
  requested, the canonical tool-use event binding, family, and current permission, and fail closed
  with an error `agent.tool_result` without creating or dispatching work; legacy pending builtin
  confirmations without a bound snapshot digest also fail closed and must be re-requested. MCP calls
  verify the snapshot digest, server/tool binding, enabled state, and permission; web calls verify
  the tool name and current permission before executing under the harness lease fence (ADR 0044).
  `deny` settles the call with an `agent.tool_result` error (`is_error: true`, using
  `deny_message` or the official default deny message) and returns it to the model.
- In the embedded local runner, `AgentRunner::run`/`resume` own the snapshot for the whole driver
  call, so it cannot change between planning and confirmation through the current API. The
  post-`allow` catalog re-derivation is therefore a defensive consistency check rather than a live
  reaction to external snapshot updates; if the snapshot does differ, the confirmed call fails
  closed with an error tool result and never reaches the executor.
- Before the first driver step, the embedded local runner closes any persisted
  `span.model_request_start` without a matching `span.model_request_end` with an `is_error: true`
  end event and zero usage, so a snapshot taken mid-request cannot merge later events into that
  dangling span. It settles persisted tool calls without a canonical result:
  `AgentRunner::run`/`resume` append an `is_error: true` outcome-unknown result in
  the matching family (`agent.tool_result`, `user.custom_tool_result`, or `agent.mcp_tool_result`)
  for each `agent.tool_use`, `agent.custom_tool_use`, or `agent.mcp_tool_use` event that lacks one.
  Because the local runner has no persisted tool-start marker, this uses conservative outcome-unknown
  wording: the call may have committed and requires explicit authorization before another attempt.
  Orphaned tools are never re-executed automatically, settlement is idempotent, fully paired logs
  are unchanged, and `HarnessError::MissingToolResult` remains the fail-closed sentinel for any call
  still missing a result after settlement. A non-exhausted terminal model failure appends
  `session.error` with `retry_status: terminal` and transitions to `session.status_terminated`, after
  which `run`/`resume` fail with `RunnerError::SessionTerminated`; an exhausted retry budget appends
  `session.error` with `retry_status: exhausted` and settles idle `retries_exhausted`. An interrupt
  observed before the next attempt closes any open run with `session.status_idle` (`end_turn`).
- Custom tools emit `agent.custom_tool_use` and wait for `user.custom_tool_result`; the harness
  materializes the canonical `agent.tool_result` event.
- Built-in `web_fetch` and `web_search` calls use family `web` in `harness_tool_calls`, are
  executed by the server harness with typed error results, and are never dispatched to workers.
- The `agent_toolset_20260401` built-in tool definitions exposed to the model describe `bash` as
  a persistent shell with optional `restart: boolean` (and `command` required only for a normal
  non-restart call), matching the pinned SDK/OpenAPI input shape (ADR 0050); the bash description
  states that cwd is the workspace root and that commands use workspace-relative paths or
  `/workspace/...`, and the `read`/`write`/`edit` `file_path` and `glob`/`grep` `path` properties
  document the same accepted path forms. The server passes canonical `agent.tool_use` input
  through unchanged to the worker; shell state, Gone handling, `restart`, and path interpretation
  belong to the worker sandbox/claim.

### Multiagent `multiagent_20261001` subagent and inline threads (ADR 0045 / ADR 0072)

- `native@1` declares `subagents: true`; ACP and other drivers declaring `subagents: false` reject
  non-null `multiagent` sessions fail-closed at session creation. Agent `multiagent_20261001`
  configurations merge layer by layer and resolve `subagents.predefined_agents` to versioned
  references at create/update (legacy `coordinator`, enabled/omitted `workflows`, and enabled
  `advisor` fail closed with `400`); session creation snapshots full `SessionThreadAgent`
  definitions (self uses the session-effective primary snapshot with `multiagent` removed).
- Only a `multiagent_20261001` primary thread with `subagents` enabled receives the reserved
  server-internal orchestration tools (`list_agents`, `send_to_agent`, and—when `inline_agents` is
  enabled—`spawn_inline_agent`; permission always allow, no confirmation); `subagents: disabled`
  and child snapshots receive none of them and the store rejects non-primary dispatches.
  `list_agents` executes synchronously before delegation planning without parking the parent;
  `send_to_agent` spawns a predefined `agent_id` or resumes an existing idle, non-archived child
  `session_thread_id`; `spawn_inline_agent` spawns a `type: "inline"` child thread inheriting
  primary model, system (unless overridden), tools, MCP servers, skills, and execution identity.
  `ToolCatalog::validate_snapshot_tools` gates catalog construction and capability admission,
  rejecting duplicate toolsets, duplicate custom or config names, custom names colliding with
  built-in or reserved orchestration names, invalid custom names, and configured MCP configs whose
  raw or `{server}_{tool}` flattened name matches any reserved orchestration tool; at runtime,
  `ToolCatalog::register_mcp_tools` enforces the same reserved orchestration name rejection against
  discovered MCP tools.
  `HarnessCapabilities` separates agent-config admission (`validate_agent_snapshot` ->
  `ResolvedAgentMultiagent`), session admission (`validate_session_execution` -> `SessionMultiagent`,
  run for both primary and child runs), and child thread admission (`validate_child_thread_snapshot`
  -> `ThreadAgent` without `multiagent`).
- A mixed-call model output commits atomically: model events, every `agent.tool_use` event,
  `harness_tool_calls` rows (family `subagent` for orchestration; `completed` for `list_agents`,
  `waiting_thread` for `send_to_agent`/`spawn_inline_agent`), child `session_threads` and queued
  `harness_runs` rows (`ChildThreadDispatch::Spawn | Resume`), and official thread events
  (`session.thread_created` with `workflow_run_id: null` on spawn, `agent.thread_message_sent` on
  primary, `agent.thread_message_received` on the child, `session.thread_status_running` on the
  child). Validation/quota failures append no thread events and settle only that call with an
  `agent.tool_result` error. A failed commit rolls back all rows/events.
- Each child executes its own model/tool loop as an ordinary `harness_runs` row with
  `lease.thread_id = child_id`, its thread snapshot and thread-filtered events, against the shared
  session sandbox/resources (with host-level `web_fetch`/`web_search` domain policies layered with
  the primary agent snapshot). Child completion appends `session.thread_status_idle` (`end_turn`) on
  the child, `agent.thread_message_sent` on the child to primary, and
  `agent.thread_message_received` on primary from the child, then wakes the parent; the parent
  settlement commit reads `agent.thread_message_sent` strictly after the dispatching `agent.tool_use`
  sequence (`e.seq > call_seq`) and writes `agent.tool_result` as bounded JSON
  (`{"session_thread_id", "agent_name", "result"}`, `<= 64 KiB`). Child failure emits
  `session.error` on the child stream only, sets idle `retries_exhausted`, settles the parent call
  as an error, and does not terminate the session.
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
  record `0`), and session usage aggregates all model attempts (outcome judge usage is reported on
  end spans and in `usage_ledger` instead, ADR 0047). Session archive/termination terminates
  every non-terminated child thread, including idle and `requires_action` children, emitting one
  `session.thread_status_terminated` per child. Budget exhaustion terminates active child threads
  (no non-schema thread idle stop reason) and settles the parent call with a budget error.
- `user.interrupt` with `session_thread_id` targets one thread; broadcast interrupts are stored
  once on primary without `session_thread_id` and observed by active non-archived thread runs.
  Targeted primary interrupts (and primary failure/teardown) cancel only active child runs still
  unsettled from that turn, leaving already-idle children intact; targeted child interrupts
  terminate that child.
- `ma-worker` ignores `list_agents`, `send_to_agent`, and `spawn_inline_agent`, schedules
  `always_ask` per thread so one child's unconfirmed call never blocks another thread, echoes
  optional `session_thread_id` on `user.tool_result`, and hydrates the union of primary and
  `multiagent_20261001.subagents.predefined_agents` custom skills (failing on version/directory
  conflicts or legacy `coordinator` payloads). Unmodified official workers hydrate only top-level
  `session.agent.skills`.

### Outcome evaluation (ADR 0047)

- `user.define_outcome` is an actionable primary-thread event that wakes the harness run and
  records a `pending` aggregate row. Active outcome and next 0-indexed iteration are derived from
  canonical events (`user.define_outcome`, `user.message`, `user.interrupt`, span events); server
  feedback messages with the exact `<outcome_feedback iteration="N">...</outcome_feedback>`
  envelope do not supersede. A new client `user.message` or primary/broadcast `user.interrupt`
  before a start span supersedes the active outcome without spans; `user.interrupt` leaves the
  existing row at its last value, while a non-feedback `user.message` converges non-terminal
  aggregate rows to terminal `interrupted` (a newer `user.define_outcome` does the same except for
  its own new row).
- Evaluation runs at the primary thread's end-of-turn inside the same claimed run: the end-of-turn
  model output plus `span.outcome_evaluation_start` and one immediate
  `span.outcome_evaluation_ongoing` commit atomically, then the judge runs, then
  `span.outcome_evaluation_end` links `outcome_evaluation_start_id` with `result`, `explanation`,
  and mandatory aggregate `usage` (cumulative across judge retries, four counters, zeros when
  absent). The session stays `running`; terminal verdicts settle idle `end_turn`.
- `sessions.outcome_evaluations` rows start `pending`, become `running` when a primary model
  request starts while the active outcome is `pending`/`needs_revision` (agent producing or
  revising; child model requests are ignored and superseded rows are terminal), become
  `evaluating` on evaluation start/ongoing spans, and project the end result with `completed_at`
  only for terminal verdicts. Interrupt or budget stops before a start span leave the last
  non-terminal state (`pending`, `running`, `evaluating`, or `needs_revision`).
- `max_iterations` defaults to 3 and clamps to 20. A `needs_revision` on the last allowed cycle
  becomes terminal `max_iterations_reached`; the turn settles idle directly (no final
  acknowledgment turn, recorded as a compatibility deviation). `needs_revision` otherwise commits
  its end span plus a server-written feedback `user.message` atomically and the next loop step is
  the revision model turn.
- The judge uses the primary thread's agent snapshot model through the existing resolver, a
  claims-are-not-proof/untrusted-tool-data prompt, strict `satisfied`/`needs_revision` JSON
  validation, a fixed 4 attempts (1 initial attempt plus 3 retries, ADR 0047) with the effective
  `harness_model_timeout_seconds` per attempt and merged usage, and failure
  mapping: exhausted retries → `needs_revision`; construction/route failure → `failed`; interrupt →
  `interrupted`.
- Evidence is built from the primary-visible canonical projection (including cross-posted child
  tool/thread events with thread ids) without using truncated model-context text: event whitelist,
  recursive secret redaction (secret/token/password/authorization/authentication/credential/cookie/
  api-key keys, auth segments, and bearer/key-prefixed strings; unrelated names such as `author`
  or bare `key` fields stay visible), 50,000-character budget, and incomplete/failed flags that
  forbid `satisfied` (historical failures remain sticky across the session trajectory). Judge
  explanations are trimmed and capped at 4,096 characters on end spans, aggregates, and feedback.
  Rubrics are inline text or lazily resolved workspace-scoped files from `BlobStore` each iteration
  (1 MiB/262,144-character bounds, sanitized failure reasons).
- Judge usage is recorded in `usage_ledger` with deterministic synthetic
  `matt_outcome_<start id suffix>` attempt ids, appears on the end span, and counts toward
  workspace budgets/cost; `sessions.usage` and thread usage remain harness-model-attempt sums.
  Budget checks include pending model and judge usage and stop evaluation/revision with idle
  `budget_reached`. Evaluation is skipped while any session tool call is open (including parked
  children) and resumes after the settling event.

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
  every unresolved tool call with a canonical error result (`is_error: true`), and emits
  `session.status_idle` with `stop_reason = {"type": "end_turn"}`. A dispatched MCP call receives
  the outcome-unknown result text (ADR 0056); every other unresolved call receives
  `interrupted: the execution was lost before this tool finished; it was not re-run automatically`.
  Completed results are preserved.
- An interrupt against an idle `requires_action` session or thread wakes the parked run and
  settles it: canonical results already present are preserved, every unresolved open call is
  closed with the standard interrupted error result, dispatched work is stopped, and the session
  transitions to idle `end_turn` (a targeted child thread terminates) with a terminal cancelled
  run. A re-emitted `requires_action` status does not clear a pending interrupt, and a
  `session.status_running`/`session.thread_status_running` commit with a pending interrupt is
  rejected until cancellation settles the turn.
- An interrupt against an already normal-idle session is a no-op.
- During outcome evaluation, a primary interrupt observed while the judge stream or retry wait is
  active ends the cycle with `interrupted` and idle `end_turn`/cancelled run; an interrupt observed
  before the start span emits no outcome span. Budget exhaustion takes precedence over a
  `needs_revision` revision turn.
- On multiagent sessions, a targeted `user.interrupt` applies only to the named thread and a
  broadcast interrupt (no `session_thread_id`) is stored once on the primary thread and observed by
  every active non-archived thread run. Cancelling a parent turn terminates only active child runs
  still unsettled from that turn and settles their delegation calls with interrupted error results;
  a child that already went idle is unaffected unless individually targeted.

### Retries and errors

- Provider errors are classified by the adapter into retryable and terminal categories. The
  native harness retries retryable failures at the same step with bounded exponential backoff and
  additive jitter of at most 25% of the base delay, honoring `Retry-After` up to the policy cap
  (the complete delay never exceeds that cap). Retry sleeps are clamped to the remaining step
  budget and an insufficient remaining budget ends the step as `exhausted` without sleeping; a
  context-overflow recovery retry consumes one model attempt toward the per-step budget. Default
  maximum model attempts per step is `3` (`MA_HARNESS_MAX_MODEL_ATTEMPTS`); workspaces may
  override it (1-10) through runtime settings; the outcome judge uses a fixed 4 attempts
  independent of that setting.
- Retryable failure emits `session.error` with the error type and `retry_status: retrying`, plus
  `session.status_rescheduled` while the retry is scheduled. The attempt row and span end event
  record the failed attempt; completed earlier steps remain durable.
- Exhausted retry budget emits `session.error` with `retry_status: exhausted` and
  `session.status_idle` with `stop_reason = {"type": "retries_exhausted"}`.
- Terminal provider/configuration failure emits `session.error` with `retry_status: terminal` and
  transitions the session to `session.status_terminated`.
- Transient MCP discovery failures emit `session.error` with `mcp_connection_failed_error`,
  `retry_status: retrying`, and `mcp_server_name`, but do not reschedule or change session/thread
  status; the current step proceeds with the remaining servers and the next discovery retries the
  degraded server (ADR 0054).
- MCP call failures after `tools/call` is dispatched (timeout, transport, service, or protocol
  errors) are recorded as outcome-unknown error `agent.mcp_tool_result` events; pre-dispatch URL,
  argument, credential, and initialization failures and authentication failures keep their typed
  error results and existing session error behavior (ADR 0056).
- The outer driver-step watchdog timeout closes any started model attempt as `aborted` with an
  error `span.model_request_end` before emitting the terminal `session.error` and settling the
  session as terminated (or a child thread as idle `retries_exhausted`).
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
  owner and expiry. Unscoped claims interleave eligible runs round-robin across workspaces
  (oldest-first within each workspace, using the partial claim indexes from migration `0065`)
  so one workspace backlog cannot fill a batch; workspace-scoped claims stay oldest-first. The
  harness renews the lease while active; renewal checks the epoch.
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
2. **Lost outcome evaluation**: when the newest primary-thread `span.outcome_evaluation_start` has
   no later settling end, superseding `user.define_outcome`/non-feedback `user.message`, and the
   active outcome still matches its `outcome_id`/`iteration`, the recovered primary run re-enters
   evaluation (new start/ongoing cycle, judge, normal end and ledger) without a model turn. An
   explicit pending `user.interrupt` instead closes the newest lost start with one terminal
   `interrupted` end (user-interrupt explanation, zero usage) and settles idle/cancelled. Old
   orphan starts are superseded rather than individually ended (ADR 0063). A superseded outcome
   emits no end span, but its non-terminal `outcome_evaluations` rows converge to terminal
   `interrupted` (explanation `outcome evaluation superseded by newer user input`, `completed_at`
   at the superseding event's `processed_at`) on a non-feedback `user.message` or a new
   `user.define_outcome` (which keeps its own new row open), matching `has_open_outcome`.
3. **Accepted worker/client result not materialized**: if an open tool call has a matching
   `user.tool_result` / `user.custom_tool_result` and no canonical `agent.tool_result`, materialize
   one canonical result in a fenced transaction.
4. **Open built-in tool call**: if the associated environment work claim is still live, remain in
   `waiting_worker`; if the work item is stopped/stopping or the claim was lost, close the call
   with an `agent.tool_result` error:
   `Tool outcome unknown: operation may have committed; another attempt requires explicit authorization.`
   Server-executed `mcp` and `web` calls left `dispatched` without a worker work id are closed the
   same way; never auto-rerun an uncertain tool call.
5. **Pending client action**: custom tool calls and confirmations remain parked in
   `requires_action` with the remaining event IDs.
6. **Open subagent delegation**: for a `waiting_thread` call, resolve durable child state:
   child idle `end_turn` completes with the child result; child still queued/running/rescheduling or
   idle `requires_action` keeps the parent parked and ensures the child run is runnable; child
   terminated/archived/missing or idle `retries_exhausted` completes with an error. After any
   settlement, re-derive remaining open calls under the wait-state priority.
7. **Interrupt/stop request**: if a running turn was marked interrupted and the old owner lost
   its lease, the new owner finalizes the cancellation using the interrupt rules above.
8. **Orphaned running status**: if the session is marked running with no unresolved tool calls,
   no pending model attempt, and no accepted input to process, emit `session.status_idle` with
   `end_turn` so a crash cannot strand a session.

All recovery transitions are fenced by the acquired lease epoch and are idempotent; canonical event
dedupe plus lease-epoch fencing make replayed outcome recovery a safe no-op, and stale owners
cannot settle a lost evaluation cycle.

## 10. Server integration, SSE, and configuration

- `ma-server` starts one harness dispatcher task with a `MA_HARNESS_CONCURRENCY` semaphore and a
  background maintenance task (pruning expired idempotency records in bounded batches) alongside
  the HTTP server; all stop on shutdown. The dispatcher and every background task are supervised:
  a panic or premature exit while serving is a fatal server error naming the task that triggers
  HTTP shutdown and ordered teardown, while exits after the shutdown signal are expected. Session
  notifications are routed by workspace into a
  shared queue; the dispatcher claims up to 32 runnable harness runs per `FOR UPDATE SKIP LOCKED`
  store batch while capacity remains, spawning one task per claimed run holding a semaphore
  permit and releasing unused permits immediately. Unscoped batches interleave workspaces
  round-robin (one run per workspace per turn, oldest-first inside a workspace), while scoped
  batches remain oldest-first for that workspace. A bounded periodic reaper wakes runs whose worker claims
  stopped, expired, or were reclaimed, and a bounded 5-second fallback poll (250 ms when
  notifications are unavailable) covers missed notifications. Each run task renews leases across
  multi-step model/tool loops and invokes the pinned harness driver.
- Session event append transactions notify the existing notification hub after commit. SSE
  subscribers receive:
  - live `event_start` / `event_delta` preview frames while a model response streams (not stored;
    local to the publishing server replica and lossy under lag);
  - canonical committed events in sequence order through a shared per-session fan-out pump with
    authoritative `session_events` replay on reconnect, lag, or sequence gaps;
  - on session deletion, one canonical `session.deleted` frame (merged from
    `session_deleted_events`, visible on both session and thread views) after any earlier buffered
    events, then stream EOF; reconnect after deletion still returns `404`.
- Worker tool-result submissions use the existing session event endpoint with session-token auth.
  The harness strengthens validation to require an open matching tool call and current claim generation;
  existing worker claim fencing behavior is preserved.
- Configuration additions (server-side only; added to `.env.example` when implemented):
  - `MA_MODEL_PROVIDER` (default `anthropic`)
  - `MA_MODEL_PROVIDERS_JSON` (JSON array of provider profiles, including optional catalog
    discovery blocks; see `docs/architecture.md` and `.env.example`; when unset the legacy
    Anthropic variables below build one `anthropic` profile)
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

1. Add `ma-harness` contracts, provider-neutral `ma_harness::model` types and provider port, event
   mapping, native state machine, retry classification, context derivation, and pure unit tests
   with in-memory provider/store doubles.
2. Add migration for `harness_runs`, `harness_model_attempts`, `harness_tool_calls`, and internal
   harness id/version columns with `native`/`1` defaults.
3. Implement `ma-store` harness ports with fenced commits, lease scheduler queries, worker-result
   validation, and recovery queries.
4. Add `ma-provider` wrapping pinned `opencode-ai` (`rustls-ring` + `anthropic`) behind the
   ADR 0035 anti-corruption layer, mapping between `ma_harness::provider::ModelRequest`,
   `ma_harness::model::ModelStreamEvent`, and `ProviderFailure` on one side and `opencode-ai`
   requests/events/errors on the other, and testing against a local mock SSE server.
5. Wire the scheduler, provider configuration, SSE previews, and harness registry into
   `ma-server`.
6. Add integration tests for the end-to-end harness acceptance flow with a mock provider and simulated official
   worker event submissions; verify restart/reclaim recovery and fencing.
7. Add deterministic replay fixtures and local-runner durable replay tests: persisted event-log
   resume, canonical event/tool-result fixtures, and in-memory provider/tool doubles, with no
   network or live provider calls.

### Reference worker (implemented; see [`ma-worker.md`](ma-worker.md))

`ma-worker` implements the official Environment Worker protocol and the `Sandbox` trait
(development `local` and production `container`/Kubernetes Pod providers): claim work, hydrate
files/skills/memory stores/GitHub repositories, stream events, execute tools, renew leases, stop
cleanly. Bash runs in a persistent per-claim shell with cwd/env/background-job reuse, optional
`restart`, and Gone-until-restart semantics (ADR 0050). It uses the same event/worker contracts
defined here.

## 12. Acceptance criteria

- A session with a mock provider runs a turn and produces canonical events in order:
  `session.status_running` -> model request span -> `agent.message` / `agent.tool_use` ->
  worker-submitted `user.tool_result` -> canonical `agent.tool_result` -> next model step ->
  `session.status_idle` (`end_turn`).
- Interrupting a running turn aborts the active model stream/tool wait, closes unresolved tool
  calls with canonical error results, and ends in idle `end_turn`. Interrupting idle
  `requires_action` closes unresolved open calls and settles idle `end_turn`; normal-idle
  interrupts are no-ops.
- A custom tool and an `always_ask` tool produce idle `requires_action` with the correct event
  IDs; partial resolution re-emits the remaining IDs; full resolution resumes running.
- Mid-run `user.message` is consumed only at the next safe boundary; tool result order is
  deterministic in the next model request.
- Retryable provider errors emit `retrying` then either recover or emit `exhausted` with idle
  `retries_exhausted`; terminal errors emit `terminal` and terminate.
- A `user.define_outcome` session runs the evaluation loop in the same turn: start → immediate
  ongoing → end spans with strict fields, transactional `outcome_evaluations` projection, default
  and clamped `max_iterations`, `needs_revision` feedback/revision cycles, terminal
  `satisfied`/`max_iterations_reached`/`failed`/`interrupted`, judge retry exhaustion and
  incomplete-evidence non-satisfaction, workspace-scoped file rubrics, synthetic ledger usage and
  budget precedence, interrupt before/after start behavior, multiagent primary-visible evidence,
  SSE/list/replay fidelity, lease-lost evaluation re-entry with explicit-interrupt termination,
  and superseded-outcome projection convergence (ADR 0063). Failed, timed-out, interrupted, and
  child-aborted attempts retain provider usage once per attempt in attempts, spans, session usage,
  and ledger; multi-chunk compaction summary failures remain a carve-out.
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
  thread and child threads execute independently. Child concurrency is bounded by
  `MA_MULTIAGENT_MAX_CONCURRENT_THREADS` and total children by
  `MA_MULTIAGENT_MAX_THREADS_PER_SESSION`; nested multiagent sessions (depth > 1) remain out of
  scope while follow-up messages to non-archived idle child threads are supported via
  `send_to_agent(session_thread_id)`.
- **Retry/error vocabulary**: official error types and `retry_status` are mapped conservatively;
  unknown provider failures use `unknown_error` with an explicit retry status, never silent
  success.
