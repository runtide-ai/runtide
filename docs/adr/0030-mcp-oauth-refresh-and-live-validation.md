# ADR 0030: MCP OAuth refresh and live credential validation

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Implementation note**: When a refresh response omits `expires_in`, rotation retains a still-future stored `expires_at` and clears an expired one; the decision body above is retained as accepted history.
- **Related**: [ADR 0003](0003-tenancy-and-auth.md), [ADR 0005](0005-storage-secrets-and-migrations.md), [ADR 0013](0013-mcp-and-resource-mounting.md), [ADR 0015](0015-key-management-and-envelope-format.md)
- **Amends**: [ADR 0013](0013-mcp-and-resource-mounting.md) (implements the OAuth refresh and live validation deferred in the initial MCP rollout; post-clone sandbox `git push`/`fetch` remains deferred)

## Context

ADR 0013 deferred automatic OAuth refresh and live `mcp_oauth_validate` probing. The credential
schema already stores encrypted `refresh` metadata, but runtime resolution skipped expired OAuth
credentials, validation returned `status: "unknown"` without probing, and concurrent refreshes could
consume rotating refresh tokens or overwrite a user's update. 1.0 requires live validation and
refreshable OAuth credentials without exposing secrets or allowing SSRF via user-controlled token
endpoints.

## Decision

1. **Refresh lease storage.** Migration `0018_mcp_oauth_refresh_lease.sql` adds
   `oauth_refresh_lease_owner` and `oauth_refresh_lease_expires_at` to `credentials`. Refresh
   tokens and client secrets stay inside the AES-GCM encrypted secret under the existing
   workspace DEK/AAD; `auth_public.refresh` exposes only the non-secret projection
   (`token_endpoint`, `client_id`, optional `scope`/`resource`, and `token_endpoint_auth.type`).
2. **Single-flight refresh with fenced CAS.** One server OAuth service performs refresh exchanges:
   it claims an owner-fenced database lease (30 second TTL with heartbeat), returns an already
   rotated winner without a second token call, and commits the rotated access token, optional
   rotated refresh token, and expiry with `FOR UPDATE` plus a secret-byte compare-and-swap before
   returning or retrying. A failed CAS or lost lease returns conflict and does not dispatch a token
   that may have consumed a rotating refresh token. Manual credential updates return `409` while a
   live lease protects secret or refresh configuration; replacing or clearing the refresh token
   supersedes the lease. Commit writes an audit row without secret values.
3. **Egress safety and scrubbing.** Both the MCP server URL and OAuth token endpoint use the shared
   outbound URL guard: HTTP/HTTPS only, no credentials or fragments, HTTPS required in production,
   private/loopback/link-local/CGNAT/ULA and mapped IPv6 ranges blocked unless host-allowlisted,
   DNS resolved and pinned, redirects disabled, and bounded timeout (10 seconds maximum). Captured
   validation bodies are bounded/truncated at 2048 characters and scrubbed for access token,
   refresh token, client secret, Basic credentials, and raw/URL/Base64/JSON encodings; successful
   token exchange bodies are always redacted.
4. **Runtime refresh.** MCP runtime resolution keeps expired `mcp_oauth` matches instead of
   silently dropping them. It refreshes proactively when `expires_at <= now + 60s`, and reactively
   refreshes once when MCP `initialize`/connect fails with 401/403 and refresh configuration
   exists, then retries the connection once with the same timeout. A 403 from a tool call is a
   permission decision, not a refresh trigger. Refresh failures map definitive OAuth rejections to
   `mcp_authentication_failed_error` and transient/transport failures to
   `mcp_connection_failed_error`; uncertain tool calls are never replayed.
5. **Live validation is probe-first.** `POST .../mcp_oauth_validate` requires credential-rotate
   permission, returns `404` for unknown/archived credentials, `400` for non-`mcp_oauth`, and
   otherwise sends a JSON-RPC `initialize` probe to the MCP URL. A 2xx probe returns
   `status: "valid"` with `mcp_probe: null` and `refresh: null` without calling the token endpoint.
   A 401/403 probe attempts refresh when configured: missing refresh yields `no_refresh_token` and
   `invalid`; definitive failure yields `invalid`; transport/5xx/429 yields `unknown`; success
   re-probes once with the rotated token. Probe transport failure, 429/5xx, redirect, or unexpected
   status yields `status: "unknown"` with a scrubbed `mcp_probe` capture. Diagnostic outcomes return
   HTTP 200 with `Cache-Control: no-store`; auth, resource, store, and concurrent-rotation errors
   keep HTTP error envelopes.
6. **Deferred scope.** GitHub `git push`/`fetch` credentials after clone remain unsupported.
   Interactive browser OAuth authorization flows remain out of scope; credentials are created or
   updated through the API with refresh metadata.

## Consequences

- MCP tool calls with expired OAuth access tokens refresh and persist rotated tokens before use;
  concurrent sessions and validation probes share one token exchange per credential.
- Rotating refresh-token providers are protected by lease fencing and CAS; a concurrent manual
  update surfaces as `409` rather than silently losing one writer's token.
- Validation produces observable probe/refresh diagnostics without returning tokens or following
  redirects, and production deployments cannot reach private token endpoints unless allowlisted.
- `docs/compatibility.md` and `docs/roadmap.md` no longer describe refresh or live validation as deferred.

## Rejected alternatives

- **Refresh-first validation (Orca pattern).** Rejected for validation: the pinned OpenAPI text and
  OpenManagedAgents probe first and refresh only after a 401/403, avoiding needless token rotation.
- **Optimistic per-process single-flight only.** Rejected: multiple server replicas and concurrent
  sessions would race on rotating refresh tokens. A database lease plus CAS fences writers.
- **Persist rotated tokens after probing/returning.** Rejected: providers may invalidate the old
  refresh token immediately; persistence must succeed before the new token is used or returned.
- **Unvalidated token endpoints.** Rejected: user-controlled endpoints could target internal
  networks or cloud metadata. The same pinned egress guard as MCP calls applies to refresh and
  probe requests.
- **Storing rotated tokens in plaintext or returning validation captures unredacted.** Rejected:
  violates the vault secret boundary and risks token leakage in logs or responses.
