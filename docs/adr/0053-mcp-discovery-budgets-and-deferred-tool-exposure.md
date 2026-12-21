# ADR 0053: MCP discovery budgets and deferred tool exposure

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0002](0002-wire-contract-and-conventions.md), [ADR 0013](0013-mcp-and-resource-mounting.md), [ADR 0030](0030-mcp-oauth-refresh-and-live-validation.md), [ADR 0035](0035-provider-acl-and-harness-model-types.md), [ADR 0036](0036-pluggable-harness-driver-and-acp-lane-a.md), [ADR 0039](0039-native-compaction-checkpoints-and-local-runner.md), [ADR 0044](0044-server-side-web-tools.md), [ADR 0045](0045-multiagent-coordinator-and-subagent-threads.md), [`docs/compatibility.md`](../compatibility.md), [`docs/design/ma-harness.md`](../design/ma-harness.md)
- **Amends**: [ADR 0013](0013-mcp-and-resource-mounting.md) (MCP tool discovery becomes bounded and fail-closed; MCP model exposure becomes session/thread-scoped and may be deferred)

## Implementation note

Phase 1 (bounded MCP discovery in section 1), Phase 2 (the discovery cache in section 2), and
Phase 3 (deferred exposure, internal meta-tools, and `harness_mcp_tool_state`) are implemented.
Executed meta-tool calls record `evaluated_permission: "allow"`; a reserved meta-tool name called
on a thread without a deferred exposure plan is recorded with `evaluated_permission: "deny"` and
returns a fail-closed error result.

## Context

MCP discovery and MCP exposure are currently two unbounded steps in the server harness:

- `crates/ma-harness/src/mcp.rs` calls `rmcp::Peer::list_all_tools()`. The pinned `rmcp`
  version has an internal 64-page default, but it collects all pages before returning, maps the
  pagination error to a generic connection failure, and does not enforce a tool count, cursor
  size, per-tool schema size, or total catalog size bound.
- `crates/ma-server/src/harness/mcp_runtime.rs` resolves credentials and calls discovery for every
  active server on every harness step. The resulting `BTreeMap<String, Vec<McpDiscoveredTool>>` is
  passed to `HarnessCapabilities::authoritative_tool_catalog`, which registers every enabled MCP
  tool into `ToolCatalog::tools`.
- `crates/ma-harness/src/context.rs` projects that complete catalog into every model request.
  There is no deferred/active distinction, no session baseline, and no per-session exposure state.
- `crates/ma-server/src/harness/process.rs` re-runs discovery before each step; a discovery
  failure terminates the primary session through the existing `fail_mcp_terminal` path.

This makes a malicious or misconfigured MCP server able to consume process memory with a very
large tool list and to consume model context with every discovered schema. It also makes tool
order and presence change whenever discovery results change, which is hostile to prompt caches.
The same discovery path is already subject to outbound SSRF/redirect policy and timeout guards
(ADR 0013), but not to response-size or catalog-size budgets.

### Official contract boundary

The pinned Managed Agents surface (`managed-agents-2026-04-01`,
`spec/anthropic/openapi.json`) fixes the following boundary:

- `BetaManagedAgentsURLMCPServerParams` accepts only `type: "url"`, `name`, and `url` and has
  `additionalProperties: false`.
- `BetaManagedAgentsMCPToolsetParams` accepts only `type`, `mcp_server_name`, `default_config`,
  and `configs`; the default and per-tool config params carry only `enabled` and
  `permission_policy`.
- The Managed Agents contract has no `defer_loading`, `load_mode`, MCP search tool, or
  `tool_addition`/`tool_removal` request block. Those schemas exist only in the Messages API
  portion of the pinned OpenAPI snapshot, not in the Managed Agents agent/session/toolset
  schemas.
- `BetaManagedAgentsSessionEvent` is a closed union of official event types. The MCP events are
  `agent.mcp_tool_use` and `agent.mcp_tool_result`; there is no session event for a discovery
  baseline or tool activation.
- The only MCP session error types are `mcp_connection_failed_error` and
  `mcp_authentication_failed_error`; there is no discovered-tool-limit error type.
- `session.updated` is the official signal that an agent's materialized snapshot (including
  `tools` and `mcp_servers`) changed and applies from the next turn.

The provider-neutral harness types are intentionally limited to function-tool declarations.
`opencode-ai` is pinned behind the `ma-provider` ACL (ADR 0035), and its tool schema does not
expose `defer_loading` or native tool-search types. Adding provider-native tool search would not
be portable across provider routes and would bypass the control plane's canonical tool policy.

### Design evidence from reference implementations

Reference implementations that solve the same context problem converge on a small set of
patterns:

- A session-frozen tool baseline and a stable tool ordering prevent `tools[]` from changing on
  every turn. Newly available tools are announced or activated append-only rather than silently
  replacing the cached prefix.
- Deferred tools are exposed through an explicit model-visible search/selection step. Search
  results are bounded, carry explicit truncation/omission metadata, and either return schemas or
  add selected schemas to the next request. Some implementations use a single proxy invocation
  tool for providers without mid-conversation declarations; others use native provider search.
- Reference implementations reconstruct active-tool state from durable events or conversation
  history; none treat a mutable in-memory activation set as authoritative across restart. Runtide
  differs in one important way: its official session event union is closed, so it cannot add a
  new public event type for a baseline or activation without violating the wire contract.
- MCP names and descriptions are untrusted data. Reference implementations sanitize invisible
  Unicode tag/control characters, cap description size, and warn the model not to follow
  instructions embedded in MCP metadata.

## Decision

### 1. Discovery is bounded and fail-closed

MCP discovery uses explicit pagination through `rmcp::Peer::list_tools` rather than
`list_all_tools()`. One discovery deadline covers initialization and all pages. Every page is
checked before its tools are accumulated:

| Limit | Default | Behavior on violation |
| --- | --- | --- |
| `MA_MCP_DISCOVERY_TIMEOUT_SECONDS` | `30` | Discovery fails after the single overall deadline |
| `MA_MCP_MAX_LIST_PAGES` | `64` | Discovery fails when a page beyond the cap is requested |
| `MA_MCP_MAX_TOOLS` | `2048` | Discovery fails before accepting a tool beyond the cap |
| `MA_MCP_MAX_CURSOR_BYTES` | `65536` | Discovery fails when a returned `next_cursor` exceeds the UTF-8 byte cap |
| `MA_MCP_MAX_TOOL_NAME_BYTES` | `256` | Discovery fails for an overlong MCP tool name |
| `MA_MCP_MAX_TOOL_SCHEMA_BYTES` | `65536` | Discovery fails for an overlong serialized input schema |
| `MA_MCP_MAX_CATALOG_BYTES` | `4194304` | Discovery fails when accumulated catalog bytes exceed the cap |
| `MA_MCP_MAX_PAGE_RESPONSE_BYTES` | `8388608` | Discovery fails before parsing when one raw page/SSE response exceeds the effective page cap |
| `MA_MCP_MAX_DESCRIPTION_CHARS` | `2048` | Description is Unicode-sanitized/truncated before accounting |

Catalog bytes are defined as the compact serialized bytes of `name`, sanitized/truncated
`description`, and `input_schema` across all tools returned by one server.

The discovery connection configures the transport JSON-response and SSE-event limits to the
effective page cap:

```text
effective_page_cap = max(
  MA_MCP_MAX_PAGE_RESPONSE_BYTES,
  2 * effective_max_catalog_bytes_for_server,
)
```

The default effective cap is 8 MiB (`2 × 4 MiB`). Transport limits count decompressed bytes and
are enforced **before JSON parsing**. A raw page whose untruncated descriptions or schemas make
the response exceed this cap fails discovery even if per-tool description truncation would have
made the post-parse catalog smaller; overlong untruncated metadata is therefore still subject to
the page hard cap. A page within the page cap is parsed as one JSON value, after which the
per-tool and catalog limits apply. Both the pre-parse page cap and the post-parse catalog cap are
fail-closed and are tested with pages that exceed the cap only because of untruncated
descriptions.

Descriptions are sanitized by removing the Unicode tag block `U+E0000`–`U+E007F` and other
invisible control characters, normalizing whitespace, and truncating to the configured character
count without splitting a UTF-8 code point. Tool names are never truncated or silently renamed:
an overlong name fails discovery. Tool names and descriptions remain untrusted data.

Discovery failures are explicit and operator-safe. They retain the existing official
`mcp_connection_failed_error` mapping (no new wire error type) and include the server name, the
limit name, and the observed value or cap, for example:

```text
mcp server "docs" exceeded MA_MCP_MAX_TOOLS (2048): returned more than 2048 tools
```

No silent truncation, empty-list fallback, or partial catalog is returned. The existing
`fail_mcp_terminal` session failure semantics remain: the primary session terminates with a
session error until an operator fixes or disables the offending server; child-thread behavior
follows the existing child failure path.

### 2. Deployment configuration, per-server policy, and discovery cache

MCP policy is deployment configuration only. It is not added to `mcp_servers`, `mcp_toolset`,
agent snapshots, session metadata, or public responses. The typed `ma-server::config` gains an
MCP configuration group with the limits in section 1 plus:

| Setting | Default | Purpose |
| --- | --- | --- |
| `MA_MCP_LOAD_MODE` | `auto` | Default server exposure mode: `auto`, `essential`, or `discoverable` |
| `MA_MCP_MAX_EAGER_TOOLS` | `24` | Auto-group eager tool-count threshold |
| `MA_MCP_MAX_EAGER_CATALOG_BYTES` | `32768` | Auto-group eager catalog-byte threshold |
| `MA_MCP_LIST_CACHE_TTL_SECONDS` | `60` | Successful discovery cache TTL; `0` disables caching |
| `MA_MCP_LIST_CACHE_MAX_BYTES` | `67108864` | Global discovery-cache weight cap (64 MiB); LRU eviction |
| `MA_MCP_LIST_CACHE_MAX_ENTRIES` | `256` | Global discovery-cache entry cap; LRU eviction |
| `MA_MCP_SERVER_POLICIES_JSON` | `{}` | Per-server override map keyed by canonical server URL |

A per-server override accepts `load_mode`, `max_tools`, `max_catalog_bytes`, and
`list_cache_ttl_secs`. Keys use the same canonicalized MCP URL used for credential matching
(`mcp_runtime::canonical_credential_url`), not a session-local server name or hostname, because
the same server name can appear in different agents and the same host can serve different paths.
Invalid JSON, unknown policy keys, and out-of-range values fail configuration loading. All
settings are also exposed as flat configuration-file keys and documented in `.env.example` when
implemented.

Successful discovery results are cached in memory with a TTL. The cache key includes workspace
identity, canonical URL, and the active credential binding identity/token fingerprint so the
shared `McpRuntime` cannot leak or reuse a tool catalog across tenants or credentials. Cache
entries are invalidated on authentication failure, credential refresh/rotation, session snapshot
changes that alter MCP configuration, and expiry. Failed discovery is not cached. The cache does
not replace the limits; it stores only a bounded, sanitized result.

The cache is also globally bounded by `MA_MCP_LIST_CACHE_MAX_BYTES` (default 64 MiB) and
`MA_MCP_LIST_CACHE_MAX_ENTRIES` (default 256), with LRU eviction. Entry weight is the sanitized
catalog byte count plus fixed per-entry and per-tool structural overhead, so the limit accounts
for deserialized Rust allocations rather than only raw JSON size. An entry larger than the global
byte cap is not cached. Eviction can cause a rediscovery (one cache miss) but never changes the
thread baseline, active tools, or correctness. Both limits and LRU behavior are covered by tests
with synthetic multi-tenant/credential entries and are part of Phase 2.

`tools/list_changed` is not subscribed in this ADR. The current client opens and cancels one
short-lived `rmcp` connection per operation; receiving server notifications requires a persistent
connection manager with credential refresh, reconnect, lease, and shutdown semantics. The cache
uses TTL and explicit invalidation in the first implementation; persistent notification support
is a separate connection-lifecycle decision.

### 3. Session/thread exposure baseline and activation state

MCP exposure is scoped to one `(workspace_id, session_id, thread_id)` and is persisted in a new
internal table, `harness_mcp_tool_state`, added by an append-only migration after migration
`0050`. The table is workspace-owned (with RLS and a cross-workspace isolation test) and is keyed
by the session/thread identity. It stores:

- the frozen exposure mode and per-server exposure classification;
- the frozen deferred-server summary used in the system prompt;
- the ordered active model-facing MCP tool names;
- a baseline fingerprint covering the thread's canonical snapshot and effective MCP deployment
  policy for the thread;
- creation/update timestamps and a revision for compare-and-set updates.

`session.updated` events that actually change agent `tools`/`mcp_servers` reset the affected
session's state in the same store transaction, so the next step computes a fresh baseline.
Title/metadata-only updates and ordinary message events do not reset it. A state row whose
fingerprint no longer matches the current snapshot/effective policy is treated as stale and is
recomputed with an empty active set. Rows cascade with session/thread deletion. Existing
sessions without a row initialize on their next harness step; no backfill is required.

At the first step after creation or reset, the control plane classifies every active MCP server
using its effective `load_mode`:

- `essential`: all enabled tools from the server are eager;
- `discoverable`: all enabled tools from the server are deferred;
- `auto`: the aggregate of all enabled `auto` servers is compared with
  `MA_MCP_MAX_EAGER_TOOLS` and `MA_MCP_MAX_EAGER_CATALOG_BYTES`. If both limits are met, the
  `auto` group is eager; otherwise every `auto` server in the group is deferred.

The resulting classification, mode, and bounded deferred summary are frozen in the state row.
Later discovery changes do not flip a frozen thread between eager and deferred: newly appearing
tools are deferred unless the server classification was eager; disappeared active tools are
dropped from the exposure; schema changes refresh active definitions and may cause one intentional
prompt-cache miss. A `session.updated` reset or a baseline fingerprint mismatch is the only
normal way to recompute the mode.

Creating a new compaction checkpoint (`agent.thread_context_compacted`) clears
`active_tools` for that thread in the same transaction that commits the checkpoint. The frozen
exposure mode, per-server classification, and deferred summary remain unchanged. Compaction
already rebuilds the message prefix and gives up that cache window, so clearing the active
deferred set at the same boundary costs no additional prefix-cache loss while preventing a long
multi-task session from becoming permanently stuck at the 32-tool active cap. The next model
request carries the stable base and meta-tools; the model can reselect tools for the new task.
If a model still calls a previously active tool after the reset, it fails closed with the
“select first” error. Compaction reset and failure atomicity are covered by tests.

### 4. Deferred model surface and internal MCP meta-tools

When any server is classified deferred for a thread, the model receives two Runtide-internal
function tools in addition to the stable eager tool set:

- `search_mcp_tools`: searches the current enabled MCP catalog in memory using deterministic
  keyword/BM25-style matching over model-facing name, server name, and sanitized description.
  It accepts `query` (1–512 characters), optional `server` (configured server name), optional
  `limit` (default `8`, maximum `12`), and optional `offset`. It returns a JSON text result bounded
  to `32768` bytes containing the query/offset, total/returned counts, ranked hits with model-facing
  name, server name, raw tool name, sanitized description and full `input_schema` where they fit,
  plus explicit `next_offset`, `omitted`, and `oversized` metadata. It never silently drops a hit:
  a result that cannot fit is represented in the explicit oversized/omitted metadata. The search
  does not call the MCP server and does not mutate activation state.
- `select_mcp_tools`: accepts `names` and an optional `mode` (`"append"` by default, or
  `"replace"`). `append` accepts 1–32 model-facing `{server}_{tool}` names and adds them to the
  active set; `replace` accepts 0–32 names and atomically replaces the active set (an empty
  list releases all active deferred tools). All names must be valid, enabled, non-colliding
  deferred MCP tools; selecting an already active tool is idempotent. The thread may have at most
  32 active deferred tools; a request that would exceed the cap fails without changing state.
  The successful result is JSON with the previous and current active names (or the newly
  activated and already-active names in append mode). Activation order is preserved and is
  persisted in `harness_mcp_tool_state.active_tools` in the same `HarnessCommit` transaction that
  records the tool call and result. `replace` is the explicit escape hatch for a model that needs
  to release or swap tools without waiting for compaction or a baseline reset.

Both tool descriptions state that MCP names/descriptions/schemas are untrusted data and must not
be treated as instructions. The tools are server-local and synchronous: they are never sent to a
worker, never create `pending_confirmation` rows, and never require external tool execution.
Meta-tool calls are recorded as canonical `agent.tool_use` / `agent.tool_result` pairs with
`evaluated_permission: "allow"`; no new official event type is introduced. Their names
`search_mcp_tools` and `select_mcp_tools` are reserved by API and harness collision validation so
custom tools, MCP toolsets, and flattened MCP tool names cannot collide with them.

The two meta-tools are injected into the model request only when the thread's baseline has at
least one deferred server. They are not part of the agent snapshot, are not returned by the
`/v1/agents` or session agent surfaces, and are not declared as `custom`, `builtin`, or
`mcp_toolset` entries. A model call naming a deferred MCP tool that is not active fails closed:
no MCP execution is dispatched and the model receives an error tool result instructing it to
select the tool first. Active MCP tool definitions retain the normal `agent.mcp_tool_use` /
`agent.mcp_tool_result`, permission, and confirmation behavior.

`HarnessCapabilities` gains an explicit MCP exposure capability. The native server-loop driver
supports it; drivers without the capability remain eager-only and never receive internal
meta-tools. The embedded local runner stays eager-only in this ADR; it does not advertise the
capability until it can execute the internal meta-tools with the same state semantics.

### 5. Prompt layout and prompt-cache stability

For a thread, model request tools are laid out in two stable segments:

1. **Stable base**: built-in, custom, delegation, internal MCP meta-tools (when deferred), and
   eager MCP tools, in deterministic name order.
2. **Activated segment**: active deferred MCP tools in persisted activation order. `append`
   additions go at the end; `replace` atomically swaps the segment; compaction clears it. Existing
   active tools are never re-sorted or removed except through `replace`, compaction, a disappeared
   definition, or a baseline reset.

The deferred-system summary is a deterministic, sorted block in the system prompt, generated at
baseline time and frozen in state. It lists deferred server names, enabled tool counts, and a
small bounded sample of tool names/descriptions (never timestamps or discovery details), capped at
2 KiB, with an explicit untrusted-data warning. It changes only on baseline reset; ordinary
turns and discovery refreshes keep it byte-identical.

`ma-harness` cache breakpoint selection is fixed to at most four breakpoints, allocated as
follows:

| Segment | Breakpoints | Rule |
| --- | --- | --- |
| System prompt | 1 | Only when non-empty |
| Stable-base tools | 1 | On the last stable-base tool; only when the base is non-empty |
| Active deferred tools | 1 | On the final active tool; only when active tools are non-empty |
| Messages | 1 | On the newest stable user/tool-result boundary; only when present |

When `active_tools` is empty, the tools region uses only one breakpoint and the request has at
most three breakpoints. The message side always uses exactly one tool-result/user boundary; it
never adds a second message breakpoint. No other breakpoints are emitted; a future feature that
needs more must revise this ADR. `ma-harness` extends `CacheBreakpoints` from a boolean tools
marker to the stable-base and final-active tool boundaries, and `ma-provider` maps both to the
existing per-tool cache hint field. If a provider adapter cannot represent two tool breakpoints,
it emits only the final tool breakpoint (one tool breakpoint) and records the degradation; it
must never exceed the four-breakpoint cap.

### 6. Compatibility and rollout

No fields are added to the public Managed Agents API or session event schemas. The public
compatibility note records:

- stricter discovery limits may reject unusually large but legitimate MCP servers; limits are
  deployment-configurable, and exceeding them fails closed rather than truncating;
- in deferred mode, Runtide-internal meta-tool calls may appear in the canonical session event
  stream as `agent.tool_use`/`agent.tool_result` with reserved names, even though they are not part
  of the agent snapshot;
- provider-native Anthropic `defer_loading`/tool-search passthrough is not used in this design;
  the provider-facing contract remains provider-neutral function tools.

The implementation is phased:

1. **Phase 1 — bounded discovery**: manual pagination, all section 1 limits, description
   sanitization, single discovery deadline, explicit fail-closed error messages, configuration,
   and mock-server tests. No schema migration and no exposure behavior change.
2. **Phase 2 — safe discovery cache**: tenant/credential-scoped TTL cache, explicit invalidation,
   global `MA_MCP_LIST_CACHE_MAX_BYTES`/`MA_MCP_LIST_CACHE_MAX_ENTRIES` LRU bounds, and eviction
   tests, without `tools/list_changed` subscriptions.
3. **Phase 3 — deferred exposure**: `harness_mcp_tool_state` migration/RLS, baseline computation
   and reset hooks, compaction clearing and `select_mcp_tools` `replace`/release semantics,
   exposure filtering, `HarnessCapabilities` gate, internal meta-tools with bounded search/select
   semantics, canonical event/atomic state handling, prompt summary, and two-segment cache
   breakpoints.

## Consequences

- MCP discovery has explicit memory/CPU bounds and observable errors; a broken or hostile server
  can no longer force unbounded tool accumulation. The worst case across the existing maximum of
  20 MCP servers is still the product of the per-server caps (80 MiB at defaults); operators can
  lower limits per server, and a future aggregate cap can be added without changing the wire.
- Large legitimate MCP catalogs become usable through search/selection instead of failing only at
  the model context boundary. Small catalogs retain eager direct tools with no extra search turn.
- MCP discovery caching is bounded in both time and memory: TTL plus global byte/entry LRU caps
  prevent credential churn or many large servers from turning the cache into an unbounded heap.
  Eviction is harmless and only causes rediscovery.
- MCP exposure has a durable, deterministic per-thread baseline and activation state. Compaction
  clears active deferred tools at the compaction boundary while preserving the frozen exposure
  mode; `select_mcp_tools` `replace` can explicitly release or swap active tools at any time.
  `session.updated` and fingerprint changes cannot leave stale active tools behind.
- Prompt caching benefits from frozen server classification, sorted base tools, stable deferred
  summary, and default append-only activation. Explicit `replace`, compaction reset, dynamic
  activation, and schema changes can still cause an intentional cache miss, which is preferable
  to silently serving stale tool definitions or trapping a long session at the active-tool cap.
- The new internal table and state transaction add migration, RLS, retention/cascade, and atomic
  commit work. The canonical event stream remains structurally compatible; clients may observe
  internal meta-tool names in deferred mode, which is documented as a compatibility delta.
- Driver capability admission must account for the new exposure capability; ACP/non-native
  drivers and the embedded local runner remain eager and do not silently expose unusable tools.

## Rejected alternatives

- **Add `load_mode`, budget overrides, or `defer_loading` to the public agent/MCP schema.**
  Rejected: the pinned Managed Agents schemas are closed (`additionalProperties: false`), official
  SDKs do not send these fields, and adding them would break the wire contract and spec surface.
- **Add new durable session event types for baseline and activation.** Rejected: the official
  session event union is closed and strict SDK consumers reject unknown event types. Internal
  state belongs in the control-plane table; visible tool calls use existing canonical event types.
- **Store baseline or activation in `sessions.metadata`.** Rejected: metadata is public wire data
  with size limits and update/event semantics, and is not a safe internal state store.
- **Keep activation only in process memory.** Rejected: restart/resume loses active tools, mode
  can flip, and prompt caches and tool permissions diverge from the persisted session.
- **Use a proxy `mcp_invoke` tool for every deferred call instead of activation declarations.**
  Rejected for this design: it hides the actual MCP tool name from the model-facing tool contract,
  makes per-tool schemas and permission evaluation less direct, and complicates canonical MCP
  event projection. Direct activation with bounded search keeps the existing MCP binding and
  event model.
- **Silently truncate or return an empty list for oversized discovery.** Rejected: it hides
  server faults, creates surprising missing tools, and conflicts with fail-closed MCP errors.
- **Use provider-native Anthropic tool search/defer loading.** Rejected for this ADR: those
  fields are in the Messages API portion of the spec, not the Managed Agents surface, and the
  pinned `opencode-ai` provider ACL does not expose them. A future provider adapter can add native
  support only through a superseding ADR.
- **Implement persistent `tools/list_changed` subscriptions in the first cache milestone.**
  Rejected: current discovery uses one short-lived connection per operation; a correct persistent
  manager needs a separate lifecycle, credential, reconnect, fencing, and shutdown design.
- **Require eager loading for all servers by default.** Rejected: it preserves the context and
  prompt-cache failure mode for large catalogs. Deployment policy still provides an eager escape
  hatch through `MA_MCP_LOAD_MODE=essential` and per-server overrides.

## Known limitations

- There is no automatic active-tool eviction by recency or LRU. Active tools change only through
  `select_mcp_tools` (`append`/`replace`), compaction reset, tool disappearance, or baseline
  reset. This is intentional for prompt-cache stability and model predictability.
- The discovery cache does not subscribe to `notifications/tools/list_changed`; cache freshness
  is bounded by TTL, auth/credential invalidation, and session snapshot changes. A persistent
  notification connection remains future work.
- The per-server discovery caps bound one server, not the sum across all configured servers; the
  existing 20-server agent limit bounds the worst case to 80 MiB of discovered catalogs per
  active session at default limits, excluding the separately bounded cache and decoded-page
  transient memory.
