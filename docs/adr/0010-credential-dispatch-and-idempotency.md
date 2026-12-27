# ADR 0010: Credential dispatch, token formats, idempotency claim protocol, and phase gates

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0002](0002-wire-contract-and-conventions.md), [ADR 0003](0003-tenancy-and-auth.md), [ADR 0007](0007-compatibility-acceptance-and-release.md), [ADR 0008](0008-auth-context-and-workspace-selection.md), [ADR 0009](0009-provisioning-and-clarifications.md)
- **Amends**: [ADR 0002](0002-wire-contract-and-conventions.md) (Bearer credential rule), [ADR 0007](0007-compatibility-acceptance-and-release.md) (gate staging), [ADR 0008](0008-auth-context-and-workspace-selection.md) (extractor ownership and identity types), [ADR 0009](0009-provisioning-and-clarifications.md) (workspace admin scope and workspace-key extractor scope)
- **Amended by**: [ADR 0013](0013-mcp-and-resource-mounting.md) (adds the session-token-only worker git-credential route to the route-to-extractor matrix), [ADR 0016](0016-tenancy-identity-and-isolation.md) (principals and RBAC roles), [ADR 0023](0023-oidc-jwt-verification-backed-by-jsonwebtoken.md) (OIDC JWT authentication lane), [ADR 0060](0060-workspace-membership-and-workspace-lifecycle.md) (user-level workspace and invitation routes, human OIDC auth lane, and context)
- **Implementation note**: The historical `RequireWorkspaceApiKey`, `RequireEnvironmentKey`, and `RequireSessionToken` extractor names have evolved into credential-prefix and route-family dispatch in `crates/ma-server/src/middleware/auth.rs`; the decision body is retained as accepted history. The claim protocol now uses short lock-pool transactions that record a leased in-progress row in the existing `idempotency_keys` columns (`status_code = 0`, JSON token body) and renews it while the handler runs, rather than holding the advisory-lock transaction across the handler; replay, conflict, 24-hour expiry, and `5xx` retry semantics are unchanged.

## Context

Contract review identified that the initial control-plane milestone was assigned three extractors before the worker credential
schema and token formats existed; that the dependency rule forbade `ma-store` from using the
mandated typed `WorkspaceId`; that auth dispatch for routes reachable by both workspace keys and
session tokens was undefined; that idempotency concurrency had no claim protocol; and that a
workspace-bound admin key cannot manage other workspaces. It also found smaller wording conflicts
around Bearer credentials, logging, and planned-contract sections.

## Decision

### Credential formats

| Credential | Format | Storage | Transport |
|---|---|---|---|
| Workspace API key | `ma_key_<43 base64url chars>` | SHA-256 hash + lookup prefix; ID prefix `key` | `x-api-key` or `Authorization: Bearer ma_key_...` |
| Environment service key | `ma_env_<43 base64url chars>` | SHA-256 hash; ID prefix `envkey` | Bearer only; only on that environment's `/work/**` routes |
| Session token | `ma_st_<43 base64url chars>` | Row in `session_tokens` (`id` prefix `stok`, `workspace_id`, `session_id`, `work_id`, SHA-256 `token_hash`, `revoked_at`); reclaim revokes the old row and inserts a new one | Bearer only; delivered as `sessions_token` inside the work secret |

Status classification for session tokens:

- unknown or malformed token → `401 authentication_error`;
- a row exists with `revoked_at` set (superseded) or whose work claim is no longer active →
  `412 conflict_error` on that row's own session;
- a valid token used on a different session path, in the same or another workspace →
  `404 not_found_error` (workspace/session isolation wins over conflict reporting).

### Identity types and route-to-extractor matrix

`ma-domain::identity` defines:

- `WorkspaceId`;
- `Principal::{ApiKey { id }, EnvironmentKey { id }, SessionClaim { work_id }}`;
- `Scope::{WorkspaceRead, WorkspaceWrite, WorkspaceAdmin, EnvironmentWork, SessionClaimed}`;
- `Binding::{Workspace, Environment { environment_id }, Session { session_id, work_id }}`;
- `AuthContext { workspace_id, principal, scopes, binding }`.

`ma-store` may depend on `ma-domain` for these pure identity/domain types; `ma-api` and
`ma-domain` remain leaves with no workspace dependencies.

Credential dispatch is determined by route family, never by handler code:

| Route family | Accepted credential | Extractor |
|---|---|---|
| `/v1/environments/{environment_id}/work` list/poll/stats/ack, `/{work_id}/heartbeat`, `/{work_id}/stop` | environment service key; `heartbeat` and `stop` also accept a session token bound to that `work_id` | `RequireEnvironmentKey`; session-token overlay on heartbeat/stop |
| `/v1/environments/{environment_id}/work/{work_id}` (GET/POST) | workspace API key only | `RequireWorkspaceApiKey`; environment key and session token are rejected |
| Worker-reachable session routes: `GET /v1/sessions/{id}`, session/thread event list and stream, event send, file metadata/content read, skill version list/content, declared memory store access | workspace API key **or** session token bound to that session | Bearer dispatch by prefix: `ma_key_` → workspace extractor, `ma_st_` → session extractor; `x-api-key` accepts only workspace keys |
| All other `/v1/**` client routes | workspace API key only | `RequireWorkspaceApiKey` |
| `/v1/runtide/admin/**` | workspace API key with `WorkspaceAdmin` scope | `RequireWorkspaceApiKey` |

The `anthropic-workspace-id` header, when present, must equal the credential's bound workspace;
otherwise `404 not_found_error`.

### Workspace administration scope

A workspace-bound `WorkspaceAdmin` key manages only its own workspace: API-key create/revoke,
environment-key lifecycle, workspace read/update (name), and audit visibility. Workspace creation
and cross-workspace operations are operator-only through the bootstrap CLI
(`ma-server bootstrap`); no HTTP route creates or traverses workspaces in v1.

### Idempotency claim protocol

- Request hash: SHA-256 over the HTTP method, the request path, the query pairs sorted by key,
  and the raw request body bytes. Credential-issuance routes reject `Idempotency-Key` so
  plaintext API/environment keys are never persisted in `idempotency_keys`.
- Concurrency: before executing a keyed write, acquire a Postgres session advisory lock keyed by
  `(workspace_id, Idempotency-Key, method, path)` on a connection from a **separate lock pool**
  (`LockPool`, configured independently of the handler pool by
  `MA_IDEMPOTENCY_LOCK_CONNECTIONS`, default 4; wait timeout bounded). The handler always runs on
  the main `Store` pool, so lock holders never starve the connections the handler needs. Under the
  lock, re-read the stored row:
  - a live row (`expires_at > now()`): matching request hash replays the stored status and body;
    a different hash returns `409 conflict_error`;
  - an absent or expired row: execute the handler, then upsert the status (< 500 only) and body
    with a 24-hour expiry, replacing an expired row; `5xx` responses are not stored.
- Concurrent retries serialize on the advisory lock; no in-flight marker row is needed. A crash
  after the handler commits but before the stored response is written may re-execute the handler
  on retry, so mutating handlers keep their storage-level idempotency guarantees.
- Expired rows are ignored, replaced on next use, and pruned by a background job.

### Gate staging and compatibility CI

- **Control-plane foundation**: `WorkspaceId`/identity types, `RequireWorkspaceApiKey`, workspace/API-key bootstrap and
  hashing. Tier 1 official client SDK gates (Python, TypeScript, Go, Java) land with the control-plane routes.
- **Worker protocol**: `RequireEnvironmentKey`, `RequireSessionToken`, environment-key and API-key admin
  routes. Official worker matrix gates (Python/TS/Go `EnvironmentWorker`, `ant` CLI) land with the work queue.
- From the phase that introduces a surface, its compatibility gates are required on every PR and
  release; the ADR 0007 cadence applies to implemented surfaces.
- ADR 0002's original "Bearer for non-client credentials" wording is superseded by the transport
  rules above (ADR 0002 now states the same rule): workspace API keys may be sent via `x-api-key`
  or Bearer `ma_key_...`; environment and session tokens are Bearer-only.

## Consequences

- Control-plane routes are executable without inventing worker schemas prematurely: only the workspace key extractor is built first.
- `ma-store` can use `WorkspaceId` and store pure domain types without duplication.
- Shared worker/client routes have one unambiguous dispatch rule.
- The idempotency table schema (`status_code`, `response_body` non-null) supports the advisory-lock
  protocol without a pending-state migration.
- Roadmap and testing docs place compatibility CI jobs in the phase that introduces each surface.

## Rejected alternatives

- **Pending idempotency rows with a status 0 marker.** Requires widening the schema and a stale
  pending cleanup policy; advisory lock serialization is simpler for the same correctness.
- **HTTP workspace creation with a platform-admin key.** Adds an instance-level auth plane outside
  the single-workspace credential model; bootstrap CLI covers first-run provisioning.
- **Path-sniffing for session tokens only.** Leaves client and worker routes ambiguous on shared
  session endpoints; prefix-based Bearer dispatch is explicit.
