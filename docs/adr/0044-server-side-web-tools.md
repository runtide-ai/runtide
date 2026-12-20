# ADR 0044: Server-side built-in web tools (`web_fetch` and `web_search`)

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0001](0001-official-worker-compatibility.md), [ADR 0006](0006-deployment-and-sandbox-isolation.md), [ADR 0018](0018-region-deployment-and-sandbox-boundary.md), [ADR 0031](0031-security-hardening-for-1.0.md), [ADR 0040](0040-session-containers-and-egress-proxy.md), [compatibility](../compatibility.md)

## Context

The pinned Managed Agents surface (`managed-agents-2026-04-01`) includes eight built-in
`agent_toolset_20260401` tools: `bash`, `read`, `write`, `edit`, `glob`, `grep`, `web_fetch`,
and `web_search`. The first six are executed by Environment Work workers inside a session sandbox,
but the last two are server-side capabilities: official Managed Agents executes web fetching and
searching outside the agent sandbox, and `ma-worker` sandboxes run with `none` egress by default
(ADR 0040). Dispatching web tools to a worker would either fail in an isolated sandbox or require
opening sandbox network egress and exposing control-plane outbound policy to untrusted tool code.

The server harness must execute these tools without breaking ADR 0001's server-owned agent loop,
the existing `agent.tool_use`/`agent.tool_result` canonical event contract, `always_ask`
confirmation, `always_allow` auto-execution, fail-closed denial, `harness_tool_calls` lease
fencing/recovery, or the worker protocol. The tools perform model-controlled outbound HTTP, so
they also create a server-side SSRF and resource-exhaustion surface that must be bounded and
separate from the model-provider credential path.

## Decision

### 1. Execution placement and tool-call family

- `ma-server`'s server harness executes `web_fetch` and `web_search` in-process through a
  controlled `WebRuntime` (`crates/ma-server/src/harness/web_runtime.rs`), not through the
  provider-native server-tool passthrough and never through `ma-worker`/sandbox tool dispatch.
- The tools are part of `agent_toolset_20260401`; the catalog enables them by default and honors
  `default_config` (`enabled`, `always_allow`/`always_ask`) and per-tool `configs` overrides.
  Disabled or unknown tools evaluate to `deny` and produce an `agent.tool_result` error.
- Web calls use canonical `agent.tool_use` / `agent.tool_result` events and are recorded in
  `harness_tool_calls` with family `web` (migration `0047_harness_web_tool_family.sql`).
  `work_id` is always `NULL`; worker `user.tool_result` validation still requires family
  `builtin`, so a worker can never settle a web call. Workers ignore `agent.tool_use` events
  whose names are not worker-executable sandbox tools, including `web_fetch` and `web_search`.
- `always_allow` calls commit a `dispatched` `web` projection before the HTTP request and then
  execute under the harness lease/interrupt fencing loop. `always_ask` calls park as
  `pending_confirmation` and surface `requires_action`; a later `user.tool_confirmation` allow
  revalidates the current agent snapshot (tool still enabled) and executes the call; deny settles
  the call with the caller's deny message. Lease loss during a web call leaves the call
  `dispatched`; recovery closes it with the standard unknown-outcome error and never auto-retries
  it. Interrupt closes open web calls with the standard interrupted result.

### 2. `web_fetch` outbound policy

- Input schema is `{ "url": string }` (URL length at most 2048 characters). Only `http` and
  `https` URLs without embedded credentials are accepted; fragments are stripped before
  connecting.
- Before every request hop (including redirects), the host is resolved once with a bounded
  timeout, all addresses are classified with `ma_domain::net::is_global_ip`, and the client is
  pinned to the checked addresses (`resolve_to_addrs`) so DNS rebinding cannot bypass the check.
  In the `production` deployment profile, any non-global address (loopback, private, link-local,
  metadata, multicast, documentation, benchmarking, transition, and reserved ranges) is rejected
  unless the hostname is in `MA_WEB_ALLOWED_HOSTS`.
- Redirects are never auto-followed; each `3xx` `Location` is joined and revalidated through the
  same URL/address policy up to `MA_WEB_FETCH_MAX_REDIRECTS` (default 3, maximum 10). The entire
  operation, including redirects and body reads, is bounded by `MA_WEB_TIMEOUT_SECONDS` (default
  30).
- Responses must have a text-like content type (`text/*`, JSON, XML, XHTML, RSS/Atom, JavaScript,
  or SVG); binary types are rejected with `unsupported_content_type`. Bodies are read in chunks
  and truncated at `MA_WEB_FETCH_MAX_BYTES` (default 1 MiB) with explicit `Truncated` metadata.
  Result text includes final URL, HTTP status, content type, truncation flag, and body, bounded
  further by the existing 64 KiB model-projection truncation.
- HTTP 429 maps to `too_many_requests`; other non-2xx statuses, DNS/connect/TLS/timeout failures,
  redirect loops, and transport errors map to `url_not_accessible`; policy denials map to
  `url_not_allowed`; malformed input maps to `invalid_tool_input`; overlong URLs map to
  `url_too_long`.

### 3. `web_search` backend

- Input schema is `{ "query": string }` (at most 1024 characters). Results are returned as
  canonical `search_result` content blocks (`source`, `title`, `content`, `citations.enabled =
  false`) capped at five results; an empty result set returns a non-error text block.
- The backend is configured through typed configuration only:
  `MA_WEB_SEARCH_ENDPOINT` (Tavily-compatible JSON endpoint; production requires `https`,
  outbound SSRF/DNS pinning applies) and optional `MA_WEB_SEARCH_API_KEY` (sent as
  `Authorization: Bearer`, stored as a secret, never logged or emitted in events).
- Requests are `POST` JSON `{ "query": ..., "max_results": 5 }`; the response must be JSON with a
  `results` array of `{ "title", "url", "content"|"snippet"|"description" }` entries. Non-2xx
  backend responses, invalid JSON, missing/malformed result sets, timeouts, and response bodies
  over 1 MiB fail closed with typed errors (`unavailable`, `too_many_requests`,
  `request_too_large`, `query_too_long`, `invalid_tool_input`).
- When `MA_WEB_SEARCH_ENDPOINT` is unset, `web_search` is still advertised when enabled by the
  toolset but every call fails closed with `web_search_error: unavailable: web search backend is
  not configured`; it never fabricates results.

### 4. Error and event semantics

- Failed web tool calls produce `agent.tool_result` with `is_error: true` and one text block
  formatted `web_fetch_error: <error_code>: <message>` or
  `web_search_error: <error_code>: <message>`, using the official `WebFetchToolResultErrorCode`
  and `WebSearchToolResultErrorCode` spellings. Errors contain no credentials or upstream
  response bodies.
- Tool definitions sent to the model match the official tool names/descriptions with the strict
  object input schemas above. Managed Agents usage events have no web-request counters in the
  pinned schema; no synthetic usage fields are added.

### 5. Configuration

New typed server configuration (also available as flat `runtide.toml` keys and Helm values):

| Env var | Default | Purpose |
| --- | --- | --- |
| `MA_WEB_ALLOWED_HOSTS` | empty | Comma-separated hostnames allowed to resolve non-global in production for fetch/search |
| `MA_WEB_TIMEOUT_SECONDS` | `30` | Per-operation timeout for fetch/search |
| `MA_WEB_FETCH_MAX_BYTES` | `1048576` | Maximum bytes read from one fetch response |
| `MA_WEB_FETCH_MAX_REDIRECTS` | `3` | Maximum redirects followed by one fetch (0-10) |
| `MA_WEB_SEARCH_ENDPOINT` | unset | Tavily-compatible search endpoint; `https` in production |
| `MA_WEB_SEARCH_API_KEY` | unset | Optional bearer key for the search endpoint (secret) |

## Consequences

- `web_fetch` and `web_search` work end to end on the server harness with canonical events,
  confirmations, fenced commits, and crash recovery; `ma-worker` remains isolated and unchanged
  for network egress.
- `harness_tool_calls` has a fourth family (`web`), enforced by migration `0047`; worker result
  fencing continues to reject non-`builtin` families.
- Operators gain explicit control over server-side outbound hosts, timeouts, response size,
  redirects, and the search backend; without a configured search endpoint the tool fails closed.
- The server process now performs model-directed outbound HTTP(S). Production network policy must
  allow egress only to intended search/target hosts; `MA_WEB_ALLOWED_HOSTS` is an explicit
  deployment override for private destinations and should stay empty or narrow.
- No provider-native web server tool declarations are sent; provider compatibility remains driven
  by the provider-neutral function-tool catalog.

## Rejected alternatives

- **Provider-native server-tool passthrough (`web_search_2026...` / `web_fetch_2026...`)**:
  would operate outside Runtide's configured search backend, SSRF allowlist, and canonical
  `agent.tool_use`/`agent.tool_result` event contract, and would not produce an auditable policy
  decision per call.
- **Executing web tools in `ma-worker` sandboxes**: violates default-deny sandbox egress, lets
  model-generated code reach the network, and cannot share server-side allowlists and search
  credentials without weakening sandbox isolation.
- **Fabricating empty/fake results when no search backend is configured**: hides misconfiguration
  and violates the fail-closed tool contract; a typed `unavailable` error is returned instead.
- **Auto-following redirects with the HTTP client**: would bypass per-hop address validation and
  allow redirect-based SSRF; manual bounded redirects are used instead.
