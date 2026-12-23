# ADR 0056: MCP outcome-unknown results and same-input retry authorization

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0013](0013-mcp-and-resource-mounting.md), [ADR 0030](0030-mcp-oauth-refresh-and-live-validation.md), [ADR 0053](0053-mcp-discovery-budgets-and-deferred-tool-exposure.md), [ADR 0054](0054-mcp-discovery-transient-failure-degradation.md), [ADR 0055](0055-worker-result-flush-and-reclaim-fencing.md), [`docs/compatibility.md`](../compatibility.md), [`docs/design/ma-harness.md`](../design/ma-harness.md)
- **Amends**: [ADR 0013](0013-mcp-and-resource-mounting.md) (MCP call failures after dispatch are recorded as outcome-unknown tool results, and a same-input retry of a tool with an unknown latest outcome requires explicit confirmation; transport, events, storage, and authentication behavior are unchanged)

## Context

The server harness executes MCP tool calls directly. A call can fail after `tools/call` has been
sent because of a timeout, connection drop, JSON-RPC/service error, malformed response, interrupt,
or lease loss. Those failures cannot prove the MCP server did not execute the tool, yet they used
to surface to the model as ordinary `mcp_connection_failed_error: ...` tool errors. An
`always_allow` toolset then let the model call the same side-effecting tool with the same input
again immediately, without explicit authorization.

The harness already has outcome-unknown semantics for worker-dispatched builtin calls
(`UNKNOWN_TOOL_RESULT`, ADR 0055), orphaned local-runner calls, and recovery of dispatched calls
without a canonical result. It also already has the `pending_confirmation` / `blocking_ids` /
`requires_action` flow and `user.tool_confirmation`. No new canonical event type, event field,
public wire field, or database migration is needed to close the MCP gap.

## Decision

### 1. Classify MCP call failures at the dispatch boundary

`McpError` carries a private `outcome_unknown` flag exposed through
`McpError::is_outcome_unknown()`:

- URL validation, argument validation, credential resolution/refresh, and connection
  initialization failures happen before `tools/call` is dispatched and remain ordinary errors with
  `outcome_unknown = false`.
- Authentication failures (`401`/`403` and other authorization-required errors) keep their existing
  classification and refresh behavior with `outcome_unknown = false`.
- Service/transport/protocol errors returned by `client.call_tool` (including transport failures
  where delivery cannot be proven), and the tool-call timeout, happen after dispatch is attempted
  and set `outcome_unknown = true`.

`McpRuntimeFailure` propagates the flag (`from_mcp` inherits it; discovery and locally synthesized
failures set it to `false`). When the flag is true, the server harness writes an error
`agent.mcp_tool_result` whose single text block is exactly `UNKNOWN_TOOL_RESULT` and
`is_error: true`. Pre-dispatch failures keep the existing `{error_type}: {message}` result text.
Classification is never derived from error-message matching.

### 2. Interrupted dispatched MCP calls are outcome-unknown

When interrupt settlement closes an unresolved open call, a `family = "mcp"` call in state
`dispatched` receives `UNKNOWN_TOOL_RESULT` because the in-flight MCP request may have committed.
Other families and states keep `INTERRUPTED_RESULT`. Worker-dispatched builtin/custom confirmation
semantics are unchanged. A dispatched MCP call left without a canonical result (for example after
lease loss) is likewise closed by recovery with `UNKNOWN_TOOL_RESULT`.

### 3. Event-derived same-input authorization gate

The harness derives a retry gate from the executing thread's canonical events using the same thread
filter as context projection (events with `thread_id = null` apply to every thread):

- Each `agent.mcp_tool_use` maps its event id to the key
  `(mcp_server_name, raw tool name, canonical input)`.
- Each `agent.mcp_tool_result` resolves `mcp_tool_use_id` to that key.
- A result whose content is an exact `UNKNOWN_TOOL_RESULT` text block (or the exact string form)
  marks the key unknown. A later known result clears the gate only when its `agent.mcp_tool_use`
  was evaluated as `allow`, or as `ask` with a matching `user.tool_confirmation` decision in the
  thread. Synthetic `deny`-evaluated results (policy denial, deferred/inactive tool, invalid
  input) and an interrupted parked `ask` without a user decision did not execute the server tool
  and do not clear the gate. The latest result for the key determines the state: a known result
  clears the gate, and a later unknown result re-arms it.
- Input canonicalization sorts JSON object keys recursively and preserves array order. Object key
  order does not affect matching; array order, values, server name, and raw tool name do.
- The comparison is exact against `UNKNOWN_TOOL_RESULT`; substring or pattern matching is not used.
- A different `tool_use_id` with the same server, raw tool name, and canonical input is still
  gated: a new id is not consent.

### 4. Enforce through existing confirmation semantics

While planning MCP tool calls for a new model output, the harness computes the gate from the current
thread history:

- An MCP call whose catalog permission is `Allow` and whose key is gated is evaluated as `Ask`:
  `agent.mcp_tool_use` records `evaluated_permission: "ask"`, and the call enters the existing
  `pending_confirmation` path with `blocking_ids` and `requires_action`.
- Calls already evaluated as `Ask` or denied remain unchanged; other tool families are unaffected.
- If one model output contains two identical MCP calls with an `Allow` evaluation, only the first
  is dispatched; the second is escalated to `Ask` and parks through the same confirmation flow.
- A confirmed `allow` goes through the existing snapshot/binding/permission revalidation path and
  executes once. Its canonical result is then either known (clearing the gate) or unknown (keeping
  the gate armed for another same-input retry). A `deny` settles with the normal denial result,
  which is a known result and clears the gate.

### 5. Compatibility and scope

No canonical event type or field, public OpenAPI/SDK field, tool-call state, database schema, or
migration is added or changed. The gate is derived from events already persisted by the harness and
does not change discovery, OAuth refresh, worker tool execution, or the execution model.

### 6. Known limitations

- `UNKNOWN_TOOL_RESULT` text is the only signal available without adding an event field. An
  upstream MCP server that returns a text block exactly equal to that constant is conservatively
  treated as an unknown outcome and requires confirmation on a same-input retry. Tests pin the
  constant so wording drift cannot silently disable the gate.
- Matching covers only identical canonical input; a retry with different input, a different raw
  tool name, or a different server is not gated by this rule.
- Input equality follows JSON value semantics as serialized by `serde_json`; numeric spellings
  such as `1` and `1.0` are distinct.
- The gate is thread-scoped and derived from the harness's loaded history for the session; context
  compaction checkpoints do not delete canonical events, so the gate remains effective across
  compaction.
- The gate escalates policy `Allow` to `Ask`; it does not itself reject a call or cancel an
  already-dispatched call.
- The gate is rebuilt from thread history for each model output; duplicate identical calls in one
  batch are handled by the collector's in-batch allow-key tracking rather than by history.
- Events without `evaluated_permission` are conservatively treated as non-clearing.

## Consequences

- Post-dispatch MCP failures and interrupts are reported honestly as outcome-unknown, preventing
  silent duplicate side effects through an immediate same-input retry.
- Existing confirmation UX, `requires_action`, recovery, and revalidation contracts are reused;
  there is no new state machine or wire surface to maintain.
- Unit and integration tests cover dispatch-boundary classification (including authentication
  staying ordinary), interrupted MCP versus other-family results, gate derivation (same input,
  key-order equivalence, array-order sensitivity, new ids, latest-result clearing, thread scope),
  escalation to `Ask`, unchanged `Ask`/denied calls, and the confirm-then-execute-once flow.

## Rejected alternatives

- **Add an event field or new event type to mark unknown outcomes.** Rejected because the canonical
  event schema is a wire contract and the existing constant text plus event-derived state suffices.
- **Add a database column or migration for retry state.** Rejected because the canonical event log
  is authoritative and the gate is cheaply derivable from thread history.
- **Match error-message substrings to detect unknown outcomes.** Rejected because wording is not a
  contract; classification is carried on typed errors.
- **Key the gate by `tool_use_id` or globally by tool name.** Key-by-id would miss a retyped call,
  and key-only-by-tool would unnecessarily confirm unrelated inputs or servers.
- **Emit a special error type text instead of `UNKNOWN_TOOL_RESULT`.** Rejected because recovery,
  interruption, and local-runner settlement already converge on the same constant, and tests and
  clients should observe one identical outcome-unknown representation.
- **Leaving `Ask`/`Deny` policy rewrites in the toolset snapshot.** Rejected because confirmation
  must be a per-call event-derived decision; mutating the snapshot would persist stale authorization
  beyond the unknown result.
