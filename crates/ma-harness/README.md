# ma-harness

Provider-neutral, event-sourced agent harness kernel: canonical session events in, provider-neutral
model requests out.

The crate owns canonical event construction, model context projection, tool permission evaluation,
retry classification, context compaction, runaway-loop guarding, and the provider port. It is not a
model-call wrapper and not a tool runner: the durable event store lives in `ma-store`, HTTP routes
and scheduling live in `ma-server`, concrete provider SDKs stay behind the port in `ma-provider`,
and tool execution lives in `ma-worker` or in the embedder's own process. Everything here is
deterministic and offline-testable: the test suite runs with no database, no network, and no provider
SDK.

Design context: `docs/design/ma-harness.md`, `docs/adr/0035-provider-acl-and-harness-model-types.md`,
`docs/adr/0036-pluggable-harness-driver-and-acp-lane-a.md`,
`docs/adr/0039-native-compaction-checkpoints-and-local-runner.md`.

## Feature flags

| Feature        | Default    | Extra dependencies                                                              | What it adds                                                                        |
| -------------- | ---------- | ------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------- |
| `mcp`          | on         | `rmcp`, `reqwest`, `url`, `ma-tls`                                              | Streamable HTTP MCP client (`mcp`): discovery, tool calls, outbound URL/SSRF checks. |
| `acp`          | on         | everything `mcp` adds, plus `agent-client-protocol-schema`, `secrecy`           | Lane A Agent Client Protocol bridge (`acp`): JSON-RPC framing, stdio/HTTP transports. |
| `local-runner` | off        | none                                                                            | Embedded `local_runner` loop: `InMemoryHost` + `AgentRunner`.                       |
| — (none)       | —          | none                                                                            | The always-compiled core below.                                                     |

`acp` enables `mcp` because its HTTP transport reuses the same outbound URL validation. The in-repo
consumers, `ma-server` and `ma-provider`, depend on the default feature set; `local-runner` is used by
the examples and tests.

## Microkernel build

The zero-heavy-dependency configuration compiles and tests without a TLS stack, an HTTP client, an
MCP client, or the ACP schema crate. A host declares it as:

```toml
[dependencies]
ma-harness = { version = "0.3.0", default-features = false, features = ["local-runner"] }
```

```sh
cargo check -p ma-harness --no-default-features --features local-runner --all-targets
cargo test  -p ma-harness --no-default-features --features local-runner --all-targets
cargo run   -p ma-harness --no-default-features --features local-runner --example pi_like_local
```

`--no-default-features` alone (no `local-runner`) also compiles: that is the projection/policy core
for hosts that bring their own loop. Both configurations are gated in CI (`.github/workflows/ci.yml`,
`clippy` and `test` jobs).

In the zero-heavy-dependency configuration the microkernel pulls no `reqwest`, `rustls`, `hyper`,
`rmcp`, `agent-client-protocol-schema`, or `secrecy`; the default feature set adds the MCP/ACP
client stack. The microkernel still links `ma-api` (wire types, identifiers, error envelope),
`ma-domain` (pure domain state machines), and `tokio` (the async runtime the driver contract is
built on).

## Modules

| Module                   | Feature       | Responsibility                                                                                     |
| ------------------------ | ------------- | -------------------------------------------------------------------------------------------------- |
| `events`                 | always        | Canonical event builders matching the Managed Agents wire schema (`user.message`, `agent.tool_use`, …). |
| `context`                | always        | Projects stored events into a provider-neutral `ModelContext`, honoring compaction checkpoints.    |
| `model`                  | always        | Provider-neutral request/message/tool/usage/streaming types — the anti-corruption boundary.         |
| `provider`               | always        | `ModelProviderRoute` / `ModelRouteResolver` port and stream-to-output extraction.                   |
| `policy`                 | always        | Tool catalog from the agent snapshot, built-in tool definitions (including `web_fetch`/`web_search`), permission evaluation. |
| `retry`                  | always        | Provider error classification and bounded retry/backoff policy with additive jitter.                |
| `budget`                 | always        | Usage-anchored output token budgeting against the model context window.                             |
| `cache`                  | always        | Deterministic prompt-cache breakpoint placement.                                                    |
| `truncation`             | always        | Bounded, UTF-8-safe truncation of projected tool results and malformed tool-input error diagnostics. |
| `compaction`             | always        | Budget trigger, safe transcript boundary, summary request, checkpoint construction.                 |
| `loop_guard`             | always        | Runaway tool-loop detection over committed events.                                                  |
| `driver`                 | always        | `HarnessDriver` / `HarnessHost` contract and step data types.                                       |
| `native`                 | always        | Built-in `native@1` server-loop driver.                                                             |
| `registry`               | always        | Harness registry keyed by `harness_id` + `harness_version`.                                         |
| `mcp_types`              | always        | Provider-neutral MCP tool descriptors shared with the core.                                         |
| `content`                | always        | Canonical content block projection into provider-neutral model content parts.                       |
| `manifest`               | always        | Deterministic request-manifest fingerprints for system prompts and exposed tool catalogs.           |
| `media`                  | always        | Shared media limits, validation helpers, and resolved workspace file media.                         |
| `outcome`                | always        | Outcome definition and evaluation helpers: active outcomes, judge evidence, and wire events.        |
| `step_commit`            | always        | Canonical step-output materialization, tool-family classification, and confirmed-call revalidation. |
| `thinking`               | always        | Optional Runtide thinking-content extension boundary.                                               |
| `mcp`                    | `mcp`         | Streamable HTTP MCP client and URL/address safety checks.                                           |
| `acp`                    | `acp`         | ACP bridge driver, stream mapper, JSON-RPC framing, transports.                                     |
| `local_runner`           | `local-runner`| In-process `InMemoryHost` and multi-step `AgentRunner`.                                             |

## Capabilities and entry points

### Event sourcing and replay

The canonical event log is the only state the loop trusts. Append with the builders in `events`
(`user_message`, `agent_tool_use`, `agent_tool_result`, `agent_message`, `status_idle`, …), wrap
persisted rows with `stored_event`, and re-project any turn with
`context::derive_model_context_with_resources` (or `…_with_mcp_exposure` when passing resolved
file media and a frozen MCP exposure plan).
`events::public_event_payload` maps a stored payload onto the public wire shape, keeping server-side
checkpoint fields internal. Crash-and-resume is a plain re-projection: see the `durable_replay`
example.

### Compaction

`compaction::compaction_pressure` reports estimated prompt tokens once the projection reaches
`COMPACTION_TRIGGER_PERCENT` (80%) of a known window; `plan_compaction` picks a complete-turn
boundary and serializes the prefix transcript, `run_compaction` performs the summarizing model
call, and `checkpoint_for` builds the checkpoint that `events::thread_context_compacted` appends as
`agent.thread_context_compacted`. Canonical events are never rewritten or deleted — compaction is
an append-only checkpoint that projection then honors. The `native@1` driver runs this path inside
`execute_step`.

### HITL (tool confirmation)

`policy::ToolCatalog::permission` evaluates each call to `allow` / `ask` / `deny` from the agent
snapshot's `permission_policy` (`always_allow`, `always_ask`); unknown or disabled tools evaluate to
`deny`. In the server, `ask` pauses the run and surfaces `requires_action`; embedded callers get the
same pause through `local_runner::ConfirmationHandler`, which returns
`ConfirmationDecision::Allow` or `ConfirmationDecision::Deny { message }`. On `Allow`, the local
runner re-derives the authoritative `ToolCatalog` from the snapshot and fails closed with an error
tool result, without invoking the executor, if the tool is disabled, unknown, or rebound. That
revalidation is a defensive consistency check: the current runner owns the snapshot for the entire
`run`/`resume` call, so the snapshot cannot change between planning and confirmation through the
current API. See the `hitl_confirmation` example.

### Loop guard

`loop_guard::evaluate` / `evaluate_for_thread` scan the trailing committed model-request rounds,
bounded by the effective hard thresholds, for consecutive identical tool calls and consecutive
all-error rounds against `LoopGuardConfig` (defaults: soft hint at 3 repeats / 5 error rounds, hard
stop at 5 / 7). A soft hit appends a corrective hint to the projected context; a hard stop ends the
step before another model attempt. `native::NativeHarnessDriver::new` takes the thresholds; the
default constructor uses the defaults above.

### Driver and host boundary

`driver::HarnessDriver::execute_step` runs exactly one model step against a `driver::HarnessHost`
(the port for event append, attempt bookkeeping, model routing, preview publication, cancellation,
and usage accounting). `HarnessCapabilities` gates what an agent snapshot may ask of a harness lane,
`native::NativeHarnessDriver` implements `native@1`, and `registry::HarnessRegistry` resolves
`harness_id`/`harness_version` to one driver. A host supplies exactly one writer per session; the
local runner composes `NativeHarnessDriver` over `local_runner::InMemoryHost`.

### MCP and ACP lanes

With `mcp`, `mcp::list_tools` / `mcp::call_tool` speak Streamable HTTP and `mcp::validate_mcp_url`,
`mcp::validate_outbound_url`, `mcp::resolve_outbound_addrs`, `mcp::is_public_ip` enforce the
outbound address policy. Discovered tools reach the always-compiled core as `mcp_types::McpDiscoveredTool`
(`local_runner::AgentRunner::with_discovered_mcp`, `context::derive_model_context_with_resources`).
With `acp`, `acp::AcpBridgeDriver` is a second `HarnessDriver` lane over `acp::AcpTransport`
(`StdioAcpTransport`, `PooledStdioAcpTransport`, `HttpAcpTransport`), with `acp::protocol` for
JSON-RPC frames and `acp::standard` for the standard ACP v1 request/response builders and parsers.
Both lanes are exercised by in-crate tests; there is no example binary for them.

### Local runner

`local_runner::AgentRunner` drives the full multi-step loop in-process: `InMemoryHost` records the
canonical events, the caller implements `ToolExecutor`, optional `ConfirmationHandler` supplies HITL,
and `run`/`resume` return `RunOutcome::{Completed, Interrupted, Failed, MaxTurnsExceeded}`.
Confirmed `always_ask` calls revalidate the tool's permission and binding against the snapshot
before the executor runs. The snapshot is owned by the driver call and immutable for the whole
`run`/`resume`, so this re-derivation is defense in depth rather than a live reaction to external
snapshot updates; if a snapshot ever differs from the planning snapshot, the call fails closed. A
`Failed` run closes any open attempt with a failed `span.model_request_end`, appends `session.error`
with `retry_status` `exhausted` or `terminal`, and settles idle with `stop_reason` `retries_exhausted`
when the retry budget was exhausted or `terminated` on a non-exhausted terminal failure; a
terminated session rejects later `run`/`resume` calls with `RunnerError::SessionTerminated`.
`Interrupted` runs close an open attempt or open run and settle idle with `end_turn`;
`MaxTurnsExceeded` settles idle with `end_turn`. Before driving, `run`/`resume` close dangling
`span.model_request_start` events from a crashed snapshot with an error end and zero usage, and
settle orphaned tool calls. This is embedded local-runner behavior only and does not change server
harness failure semantics. Tool executors run in your process with your privileges — there is no
sandbox here; isolated execution is `ma-worker`'s job. Use `with_max_turns`, `with_step_timeout`,
and `InMemoryHost::cancel_token` to bound a run.

## Examples

All three examples are gated on `local-runner` and use a scripted in-memory model route, so they run
offline with no API key or database:

| Example                              | Shows                                                                        |
| ------------------------------------ | ---------------------------------------------------------------------------- |
| `examples/pi_like_local.rs`          | One tool round trip: local `read` tool, `RunOutcome::Completed`.              |
| `examples/durable_replay.rs`         | Crash after a tool step, serialize the event log, resume without losing it.   |
| `examples/hitl_confirmation.rs`      | An `always_ask` tool call paused for an operator decision before executing.   |

```sh
cargo run -p ma-harness --no-default-features --features local-runner --example pi_like_local
cargo run -p ma-harness --no-default-features --features local-runner --example durable_replay
cargo run -p ma-harness --no-default-features --features local-runner --example hitl_confirmation
```

## Publishing status

`publish = false`. The microkernel build has no third-party heavy dependencies, but the crate cannot
be uploaded to a registry yet because its workspace dependencies are unpublished: `ma-api` and
`ma-domain` are required dependencies, `ma-tls` backs the `mcp` and `acp` features, and all three
set `publish = false` in their own manifests. Their path dependencies also carry no public
repository endpoint yet, so `repository`, `homepage`, and `documentation` stay unset rather than
pointing at a placeholder.

Before an independent release: publish the leaf crates `ma-api`, `ma-domain`, and `ma-tls`, set
`publish = true` here, add the public `repository` URL, re-run the feature-gate commands above, and
run `cargo package --list` to confirm the shipped file set. Until then the crate is consumed as a
workspace member, and `docs/versioning.md` keeps its rule that unpublished crates carry no public
API compatibility promise.
