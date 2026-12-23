# ADR 0054: MCP discovery transient-failure degradation

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0013](0013-mcp-and-resource-mounting.md), [ADR 0030](0030-mcp-oauth-refresh-and-live-validation.md), [ADR 0053](0053-mcp-discovery-budgets-and-deferred-tool-exposure.md), [`docs/compatibility.md`](../compatibility.md), [`docs/design/ma-harness.md`](../design/ma-harness.md)
- **Amends**: [ADR 0053](0053-mcp-discovery-budgets-and-deferred-tool-exposure.md) (MCP discovery remains bounded and fail-closed for permanent, authentication, configuration, and limit failures, but transient connection failures now degrade only the affected server instead of terminating the session)

## Implementation note

Implemented: `McpError::is_discovery_transient()` classifies discovery failures,
`McpRuntime::discover` isolates transient failures per server, the server harness emits a
non-terminal `session.error` (`retry_status: "retrying"`, `mcp_connection_failed_error`,
`mcp_server_name`) and continues the current step, and incomplete discovery never freezes a new
`harness_mcp_tool_state` baseline.

## Context

ADR 0053 made MCP discovery bounded and fail-closed and routed every discovery error through
`fail_mcp_terminal`: a timeout, refused connection, reset, or transient 5xx/429 response while
connecting to one MCP server emits a terminal `session.error` and terminates the primary session
(or ends the child thread as `retries_exhausted`). A single briefly unavailable server therefore
ends the whole session even when other MCP servers are healthy and no configuration, credential,
or security policy is violated.

The official Managed Agents error model already supports non-terminal MCP failures:
`session.error` with `mcp_connection_failed_error` and `retry_status.type = "retrying"` is a
valid event shape in the closed event union, and `mcp_connection_failed_error` /
`mcp_authentication_failed_error` are the only MCP session error types. No new event type or wire
field is required.

Reference implementations converge on per-server isolation: an MCP server that fails to connect
or initialize contributes no tools for that step, while healthy servers, the session, and the
model loop continue; authentication, configuration, policy, and limit violations remain hard
failures. Session-level termination only adds availability loss for transient network faults.

The existing `McpError` type carried only `McpErrorKind::{Authentication, Connection}`. Policy
rejections, discovery limits, timeouts, and transport failures all shared `McpErrorKind::Connection`,
so callers could not distinguish a retryable network fault from a permanent rejection without
re-parsing message text.

## Decision

### 1. Explicit discovery failure classification

`ma-harness` keeps the public `McpErrorKind` and `McpError` fields unchanged and adds a private
classification exposed by `McpError::is_discovery_transient()`. Discovery failures are classified
at their construction site, not by matching message prefixes:

| Class | Failures |
| --- | --- |
| Transient (`is_discovery_transient() == true`) | Connection, transport, DNS resolution timeout/failure, TCP/TLS/initialize failure, overall discovery deadline timeout, and other non-authentication network failures including transient 5xx/429/408 and connection resets surfaced through the MCP client |
| Permanent (`is_discovery_transient() == false`) | `validate_outbound_url` URL/scheme/credential/SSRF/non-global policy rejections, `McpErrorKind::Authentication`, OAuth definitive refresh rejection (`RefreshOutcome::Failed`), `MA_MCP_*` discovery limits (`exceeded MA_MCP_*` and page-response cap), tool metadata serialization failure, missing/invalid server URL, missing MCP runtime, multiple matching vault credentials, and credential resolution failures |

Transient errors retain the official `mcp_connection_failed_error` type; authentication errors
retain `mcp_authentication_failed_error`.

### 2. Per-server isolation in discovery

`McpRuntime::discover` returns a batch containing both the tools discovered from successful
servers and the list of transiently degraded-server failures. Each active server is processed
independently:

- a transient failure is collected into `degraded` and discovery continues with the next server;
- a permanent, authentication, configuration, credential, or limit failure still fails the whole
  discovery pass and takes precedence over any collected transient failures (terminal wins);
- successful servers are inserted into the discovery cache as before; failed results are never
  cached;
- lease fencing, credential matching, OAuth refresh/retry, cache invalidation, and discovery limits
  are unchanged.

OAuth refresh outcomes follow the same classification: `RefreshOutcome::Failed` remains a
terminal authentication failure, `RefreshOutcome::NotFound` and credential resolution errors are
terminal connection failures, while `RefreshOutcome::ConnectError` and
`RefreshOutcome::Conflict` are transient connection failures.

### 3. Session degradation instead of termination

When discovery returns degraded servers, the server harness commits one canonical `session.error`
per degraded server through `HarnessRuntime::commit`, with:

- `error.type = "mcp_connection_failed_error"`;
- `error.retry_status.type = "retrying"`;
- `error.mcp_server_name` set to the degraded server name;
- an operator-safe `error.message` without credentials.

The commit contains only events: it does not change session/thread status, does not update the
run, does not release the lease, does not terminate or idle the session, does not cancel
children, and does not schedule a reschedule. The current step continues immediately using the
tools from successful servers; the degraded server contributes no tools for that step. The next
step or turn re-runs discovery, so the server's tools reappear automatically when the transient
failure clears. No session event type or wire shape is added.

If a permanent failure and a transient failure coexist in one pass, the terminal `fail_mcp_terminal`
path runs unchanged: the transient failures are not reported separately and the session terminates
(or the child thread ends as `retries_exhausted`).

### 4. Incomplete discovery never freezes an exposure baseline

When degraded servers are present and a matching `harness_mcp_tool_state` row already exists for
the thread's snapshot/policy fingerprint, that frozen baseline continues to be used and is
filtered against the available catalog as usual. Meta-tool selection executed during a degraded
step applies only to that step and does not persist a replacement `active_tools` list over the
stored baseline, so a temporarily missing server cannot permanently drop its active deferred
tools. When no matching row exists, the step does not persist a new baseline: the incomplete
catalog must not freeze server classification, deferred summary, or active tools. That step
exposes the available eager tools without deferred exposure, and the next complete discovery
computes and stores the baseline normally. A stale row whose fingerprint does not match is
treated the same as no matching row and is not reused.

### 5. Permanent fail-closed behavior remains

Authentication failures, OAuth definitive refresh rejections, URL/SSRF/credential policy
rejections, multiple matching credentials, invalid credential URLs, discovery limit violations,
and configuration failures remain terminal with `retry_status = "terminal"` and the existing
session/child termination semantics.

## Consequences

- A transient outage of one MCP server no longer terminates the session or hides healthy servers'
  tools. The session remains idle/running, the failure is observable as a retrying
  `session.error` scoped to the server name, and recovery requires no user action once the server
  responds again.
- Permanent configuration, authentication, policy, and limit errors still fail closed and still
  emit terminal errors; security and resource bounds are unchanged.
- The discovery cache, lease fencing, credential refresh/retry, and OAuth single-flight behavior
  are unchanged.
- No database migration, public wire field, environment variable, or session event type is added.
- Incomplete discovery can delay creation of the deferred exposure baseline; the affected step
  uses eager available tools and `harness_mcp_tool_state` is created after a complete discovery.
- Each degraded discovery step emits one `session.error` per failed server; clients observe
  repeated retrying MCP errors while a server stays unavailable.

## Rejected alternatives

- **Keep terminating the session on every discovery failure.** Rejected: it turns a brief network
  or server restart into session termination even when healthy MCP servers remain usable.
- **Treat every discovery failure as transient.** Rejected: authentication failures, SSRF/URL
  policy rejections, invalid credentials, and discovery limit violations must fail closed and
  must not be silently retried as if they were network hiccups.
- **Silently omit failed servers' tools without emitting `session.error`.** Rejected: clients and
  operators lose observability, and silent missing tools conflict with fail-closed error reporting.
- **Add a new session event type or retry-status value.** Rejected: the official session event
  union is closed; existing `mcp_connection_failed_error` with `retry_status: "retrying"` and
  `mcp_server_name` expresses the degradation without changing the wire contract.
- **Persist a negative cache or cross-step retry backoff.** Rejected for this change: it requires
  new policy/configuration and state, and the existing per-step discovery path already retries
  failed servers naturally on the next discovery attempt.
- **Freeze a new exposure baseline from the partial catalog.** Rejected: it would persist an
  incomplete server classification, deferred summary, and active-tool view; recovery would leave
  the thread pinned to the degraded baseline until a snapshot/policy reset.

## Known limitations

- There is no persistent backoff or negative cache for degraded servers: each discovery attempt
  retries every active server, so an unchanged failing server can add its discovery timeout to
  each step and emit a repeated `session.error`.
- Recovery happens on the next discovery step/turn; there is no in-step re-discovery loop after a
  transient failure.
- Transient classification is based on the MCP client error boundary rather than a full HTTP
  status taxonomy; non-authentication connection/transport failures are treated as transient.
- Degraded servers are neither terminated nor disabled; an operator must still disable a
  permanently broken server through the agent/session configuration.
