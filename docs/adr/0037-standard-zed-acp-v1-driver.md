# ADR 0037: Standard Zed ACP v1 Client Driver

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0001](0001-official-worker-compatibility.md), [ADR 0036](0036-pluggable-harness-driver-and-acp-lane-a.md), [ADR 0035](0035-provider-acl-and-harness-model-types.md)

## Context

ADR 0036 established the Lane A `HarnessDriver` boundary and an initial ACP bridge prototype over a
custom single-step `session/step` JSON-RPC method. That prototype could not directly drive standard
Zed ACP v1 agents such as `claude-code-acp`, `codex-acp`, `opencode acp`, or
`gemini --experimental-acp`, which use `initialize`, `session/new`, `session/prompt`,
`session/update`, `session/request_permission`, and `session/cancel`.

Standard ACP agents own their internal tool loop. They do not delegate built-in tool execution to
Runtide's Environment Work protocol, so advertising `worker_tool_dispatch` or accepting agents that
require Runtide-managed tools would silently break control-plane policy expectations.

## Decision

1. **Protocol boundary**: `ma-harness::acp` implements a bidirectional JSON-RPC 2.0 ACP v1 client
   using the official pure-type `agent-client-protocol-schema` crate (confined to `ma-harness`).
   The protocol sequence is `initialize` (integer `protocolVersion: 1`, no client fs/terminal
   capabilities) → `session/new` (`cwd`, `mcpServers: []`) → `session/prompt` (`sessionId`,
   `ContentBlock::Text` prompt). `session/update` notifications stream `agent_message_chunk` /
   `agent_thought_chunk` content, record tool-call diagnostics, and ignore forward-compatible
   updates such as `plan` or unknown variants. `PromptResponse.stopReason` maps to provider-neutral
   finish reasons, with unknown stop reasons mapped to `FinishReason::Other` rather than failing.
2. **Stateless replay**: each step deterministically renders the system instructions, memory-store
   context, and canonical event history into prompt text blocks because a fresh ACP process (or
   replica) may handle each step.
3. **Bidirectional permissions and reverse requests**: while a prompt is in flight, the transport
   services agent-to-client requests immediately. `session/request_permission` is answered with
   the standard `RequestPermissionResponse` selected by `AcpPermissionMode` (default `Deny`
   fail-closed; optional `AllowOnce`), choosing a matching reject/allow option or returning
   `cancelled`. Any other reverse request, such as `fs/*` or `terminal/*`, receives JSON-RPC error
   `-32601` immediately so the agent never hangs.
4. **Cancellation**: cancellation sends the standard `session/cancel` notification with camelCase
   `sessionId`. Normal completion closes the transport without sending cancellation.
5. **Honest capabilities and security**: `AcpBridgeConfig::default_capabilities()` advertises
   `server_loop: true`, `interrupt: true`, and `worker_tool_dispatch`, `custom_tools`,
   `tool_confirmation`, `mcp_tools`, `subagents`, `steering`, and `compaction` all `false`. ADR 0036
   admission rules therefore fail closed for agents requiring worker tools or confirmation.
   `cwd` is required and must be absolute (especially in production); stdio still uses
   `env_clear()`, explicit/allowlisted environment, `kill_on_drop`, bounded 4 MiB frames, redacted
   stderr, and production opt-in (`MA_ACP_ALLOW_STDIO_IN_PRODUCTION=true` plus absolute command).
   HTTP continues to enforce HTTPS/SSRF validation in production and redacted bearer tokens.

## Consequences

- Standard upstream ACP agents can be configured via `MA_ACP_HARNESSES_JSON` without protocol
  shims, while their internally executed tools are not re-dispatched to `ma-worker`.
- Agents requiring Runtide-managed built-in/custom/MCP tools remain on `native@1` or another
  explicitly capable harness; ACP agents must manage their own workspace commands/files.
- Future ACP schema additions remain forward-compatible through ignored updates and unknown stop
  reasons; newly supported capabilities can be opted in explicitly in later ADRs.

## Rejected alternatives

- **Keep the custom `session/step` protocol**: incompatible with real upstream ACP agents and
  duplicates an evolving external specification.
- **Advertise `worker_tool_dispatch: true` for ACP**: tools would be executed twice (inside the
  agent and by `ma-worker`) or silently ignored, violating fail-closed capability semantics.
- **Auto-approve `session/request_permission`**: violates least privilege; default remains
  fail-closed `Deny` and operators must explicitly select `AllowOnce`.
