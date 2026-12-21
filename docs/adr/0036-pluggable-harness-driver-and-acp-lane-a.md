# ADR 0036: Pluggable HarnessDriver Contract, Admin Selection API, and ACP Lane A Bridge

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0001](0001-official-worker-compatibility.md), [ADR 0004](0004-events-and-state.md), [ADR 0035](0035-provider-acl-and-harness-model-types.md)
- **Amended by**: [ADR 0037](0037-standard-zed-acp-v1-driver.md) (standard Zed ACP v1 driver over stdio and HTTP; UDS transport not adopted)

## Context

Runtide already persists `(harness_id, harness_version)` on `agent_versions`, `sessions`, and
`session_threads` and provides a marker-only `HarnessRegistry` in `ma-harness`, yet
`ma-server/src/harness/process.rs` hardcodes `native@1` and couples control-plane invariants
(leases, single-writer commits, crash recovery, budget enforcement, permission gating, worker
dispatch) with the native model-streaming loop.

Meanwhile, mature coding-agent harnesses (such as Pi, Codex, and Claude Code) evolve rapidly in
prompt engineering, context compaction, and multi-step coding strategies. Runtide needs a clean
two-track architecture:

1. Keep and continuously improve the built-in `native@1` harness for deterministic, lightweight,
   zero-external-runtime workflows.
2. Allow plugging in alternative Rust or cross-language harnesses without weakening Runtide's
   control-plane guarantees (workspace RLS, single-writer canonical event log, lease fencing,
   vault isolation, tool permission gates, and official Anthropic wire compatibility).

## Decision

### 1. Lane A first (server-side loop, worker-side tool execution)

This ADR defines **Lane A (`HarnessLane::ServerLoop`)**:

- Pluggable drivers run behind `ma-server`'s harness scheduler and perform model/reasoning step
  execution only.
- All built-in tool execution continues to flow over the official Environment Work protocol to
  external `ma-worker` sandboxes ([ADR 0001](0001-official-worker-compatibility.md)).
- Model credentials, Vault secrets, database connections, and KMS access never enter a driver
  directly; drivers interact with the control plane strictly through `HarnessHost`.
- **Lane B** (in-sandbox CLI harnesses such as running Claude Code or Codex CLI directly inside a
  sandbox container with a host-side credential-injecting LLM proxy) is explicitly out of scope and
  requires a separate superseding/extending ADR.

### 2. Executable `HarnessDriver`, controlled `HarnessHost`, and fail-closed `HarnessCapabilities`

`ma-harness::driver` defines the pluggable boundary:

- `HarnessDescriptor`: `{ id, version, lane, description, capabilities }`.
- `HarnessCapabilities`: explicit booleans for `server_loop`, `worker_tool_dispatch`, `steering`,
  `interrupt`, `custom_tools`, `tool_confirmation`, `mcp_tools`, `subagents`, and `compaction`.
- `HarnessCapabilities::validate_agent_snapshot(&Value)` enforces fail-closed admission: if an
  agent configures `always_ask` tool confirmation, custom tools, or active MCP toolsets that a
  driver does not declare support for, both Admin harness binding and session execution reject it
  explicitly rather than silently ignoring policy.
- `HarnessHost`: controlled port implemented by `ma-server` exposing only lease-fenced operations
  (`resolve_model`, `check_interrupt`, `renew_lease`, `lease_renew_interval`, `emit_preview`,
  `begin_attempt`, `record_attempt_retry`). Drivers never receive `Store`, `sqlx`, `Kms`, or HTTP
  context.
- `HarnessDriver`: async trait with `descriptor(&self) -> HarnessDescriptor` and
  `execute_step(&self, host: &dyn HarnessHost, input: &DriverStepInput) -> Result<DriverStepOutcome, DriverError>`.
- `NativeHarnessDriver` (`native@1`) lives in `ma-harness::native` as the default built-in
  implementation registered in `HarnessRegistry`.
- `HarnessRuntime` in `ma-server` resolves `(session.harness_id, session.harness_version)` from its
  `HarnessRegistry`, runs shared crash recovery, open tool settlement, and monthly token-budget
  checks, invokes `driver.execute_step`, and applies single-writer commits, tool permission checks
  (`allow`/`ask`/`deny`), and Worker/MCP tool dispatch.

### 3. Harness selection strictly via Runtide Admin API (zero intrusion on `/v1/agents`)

Official Anthropic `/v1/agents` and `/v1/sessions` request/response shapes remain unchanged:

- Migration `0023_workspace_default_harness.sql` adds `default_harness_id` (default `'native'`)
  and `default_harness_version` (default `1`) to `workspaces`.
- Newly created agents inherit the workspace's default `(harness_id, harness_version)`.
- Updating an agent via `POST /v1/agents/{agent_id}` preserves the previous version's
  `(harness_id, harness_version)`.
- Three workspace-admin routes manage harness selection under `/v1/runtide/admin`:
  - `GET /v1/runtide/admin/harnesses` — lists registered harness descriptors and capabilities.
  - `GET / PUT /v1/runtide/admin/workspaces/harness` — reads or updates the workspace default
    harness (validated against `HarnessRegistry`).
  - `GET / PUT /v1/runtide/admin/agents/{agent_id}/harness` — reads or updates an agent's pinned
    harness by appending a new immutable `agent_version` (validated against `HarnessRegistry` and
    `HarnessCapabilities::validate_agent_snapshot`). Existing sessions keep their pinned harness.

### 4. Reserved cross-language bridge: ACP (Agent Client Protocol / JSON-RPC 2.0)

To avoid embedding Node.js or Python runtimes inside `ma-server`, cross-language Lane A drivers
(such as Pi, Codex ACP adapters, or Claude Code ACP adapters) will plug in via an `AcpBridgeDriver`
implementing `HarnessDriver` over **ACP (JSON-RPC 2.0 over stdio/UDS/HTTP)**:

- `AcpBridgeDriver` maps `DriverStepInput` (canonical history, system prompt, and tool catalog) to
  ACP turn messages, streams ACP text/thinking deltas through `HarnessHost::emit_preview`, and maps
  ACP tool-call requests back into `DriverStepOutcome::Completed` so Runtide's control plane still
  performs permission gating, budget checks, and Worker/MCP dispatch.
- Process lifecycle isolation, timeout enforcement, and ACP transport wiring will land in the
  follow-up bridge PR on top of the `HarnessDriver` contract established here.

## Consequences

- **Easier**: Adding a new Rust harness driver or an ACP external bridge requires only implementing
  `HarnessDriver` and registering it in `HarnessRegistry` — with zero edits to `ma-store`,
  `HarnessRuntime` lease/recovery logic, or Anthropic wire handlers.
- **Safer**: External drivers cannot bypass RLS, single-writer event ordering, monthly token
  budgets, Vault isolation, or `always_ask` confirmation policies.
- **Harder**: Adding a new workspace-level default requires migration `0023` and keeping
  `HarnessRegistry` synchronized between the HTTP server (`AppState`) and background scheduler
  (`HarnessRuntime`).
- **Out of scope**: Implementing the concrete `AcpBridgeDriver` process transport, Lane B
  in-sandbox CLI runners, and Prompt Caching / context compaction inside `native@1` (tracked as
  follow-up steps on top of this contract).

## Rejected alternatives

- **Add `harness_id` directly to `POST /v1/agents`**: Breaks official Anthropic wire-contract
  compatibility (AGENTS.md Rule 2).
- **Pass `Store` or `AppState` to `HarnessDriver`**: Breaks single-writer invariants and lets
  third-party drivers bypass RLS, fencing, or permission gates.
- **Jump directly to Lane B (CLI inside container)**: Requires credential-injecting LLM proxy and
  superseding ADR 0001 before the core pluggable driver boundary is proven.
