# Design: Identity and workspace authentication contract

- **Status**: Accepted design. The backend route-family, credential, header, idempotency,
  rate-limit, RLS, error, and archived-Workspace endpoint/scheduling contract described here is
  implemented. The companion session contract remains planned; this document does not claim it.
- **Scope**: Backend HTTP surface under `/v1/**` plus non-`/v1` probes and metrics.
- **Related**: [ADR 0008](../adr/0008-auth-context-and-workspace-selection.md),
  [ADR 0010](../adr/0010-credential-dispatch-and-idempotency.md),
  [ADR 0016](../adr/0016-tenancy-identity-and-isolation.md),
  [ADR 0023](../adr/0023-oidc-jwt-verification-backed-by-jsonwebtoken.md),
  [ADR 0034](../adr/0034-pgbouncer-transaction-pooling-and-rls.md),
  [ADR 0060](../adr/0060-workspace-membership-and-workspace-lifecycle.md),
  [identity/workspace membership design](identity-workspace-membership.md),
  [`docs/admin-api.md`](../admin-api.md),
  [`docs/compatibility.md`](../compatibility.md),
  `crates/ma-http/src/middleware/auth.rs`.

## 1. Request pipeline order

For `/v1/**` routes the request pipeline fixes this order:

1. Pre-authentication limiter: per-TCP-peer-IP token bucket and global concurrent-authentication
   budget. It runs before credential extraction and remains unchanged. Probes and `/metrics` are
   outside this pipeline.
2. Header validation (`validate_headers` in `crates/ma-http/src/middleware/auth.rs`):
   `anthropic-beta` and, when present, `anthropic-version`. Invalid headers return
   `400 invalid_request_error` before credential extraction.
3. Route-family credential dispatch and authentication in `middleware/auth.rs`: credential shape
   and prefix checks, `x-api-key`/Bearer extraction, OIDC verification, environment or session
   token lookup, or workspace API key lookup.
4. Workspace selection, membership resolution, and archive gate for workspace-selected routes;
   for user-level routes, OIDC verification, global-user resolution, and the per-user limit.
5. Existing workspace rate limit for workspace-selected routes; body cap; `Idempotency-Key`
   parsing and route-specific rejection; RBAC; idempotency replay/conflict handling; handler.

Credentials are dispatched by route family and credential prefix, never by handler code.

## 2. Route-family matrix

| # | Route family | Routes | Accepted credential and dispatch class | Workspace selection | Header contract | Idempotency and rate limit |
|---|---|---|---|---|---|---|
| 1 | Probes and metrics | `GET /healthz`, `GET /readyz`, `GET /metrics` | None for probes; `/metrics` optionally requires `Authorization: Bearer <MA_METRICS_TOKEN>` when the token is configured | None | No `anthropic-beta` or `anthropic-version`; no credential dispatch | No idempotency; no `/v1` pre-auth bucket |
| 2 | Official pinned `/v1/**` workspace-selected routes | Agents, sessions, environments, files, skills, memory stores, vaults, tunnels, dreams, deployments, user profiles, models, complete, and other pinned client routes | Workspace API key (`ma_key_`) or human OIDC (workspace-selected lane). Worker-reachable session routes additionally accept a claim-bound session token per row 4 | Required for human OIDC; fixed for workspace API keys | Route-specific `anthropic-beta` as in §4; `anthropic-version` validated when present | Existing workspace-scoped `Idempotency-Key` protocol; workspace rate limit |
| 3 | Environment work routes | `/v1/environments/{environment_id}/work` list/poll/stats/ack, `/{work_id}/heartbeat`, `/{work_id}/stop`, `/{work_id}` GET/POST | Environment key (`ma_env_`, Bearer only) on list/poll/stats/ack/heartbeat/stop; claim-bound session token on ack/heartbeat/stop bound to that environment and work id; workspace API key or human OIDC only on work retrieve/update (`/{work_id}` GET/POST) | Environment key and session token are path/binding scoped; workspace API key fixed; human OIDC workspace-selected | Managed Agents beta required; `anthropic-version` validated when present | Existing idempotency and route rate limits; environment/session credentials do not enter the workspace API key lane |
| 4 | Session-token worker, event, and resource routes | `GET /v1/sessions/{id}`; session/thread event list, stream, and event append; `GET /v1/sessions/{id}/threads*`; attached files metadata/content; declared skills list/content; attached memory stores and versions; own ack/heartbeat/stop from row 3 | Workspace API key or human OIDC (workspace-selected lane) on the route family; claim-bound session token only on routes allowed by `authorize_session_token` (same session, tool-result event appends, declared file/skill/memory access) | Required for human OIDC; fixed for workspace API key; session token bound to session/work claim | Managed Agents beta required; `anthropic-version` validated when present | Existing idempotency semantics per route; workspace or session route rate limits |
| 5 | Worker-only Git credential extension | `POST /v1/runtide/session-resources/{resource_id}/git-credential` | Claim-bound session token (`ma_st_`, Bearer only); workspace API key, environment key, and OIDC are rejected | Session token's work/session/workspace binding only | **Exempt** from `anthropic-beta` and `anthropic-version` | Secret-issuance path: `Idempotency-Key` rejected by the existing message-only `400 invalid_request_error` envelope |
| 6 | Existing admin routes | `/v1/runtide/admin/**` (workspace, keys, audit log, principals/roles, limits, model prices, usage, harnesses, environment work visibility) | Human OIDC (workspace-selected lane) or workspace API key carrying `WorkspaceAdmin`; existing RBAC/`AssignOwner` matrix in `docs/admin-api.md`. Environment and session tokens rejected | Current Workspace is implicit; human OIDC selection resolved from §5; workspace API key fixed to its Workspace | **Exempt** from `anthropic-beta` and `anthropic-version` | Existing admin workspace-scoped `Idempotency-Key` protocol; existing secret-issuance routes reject `Idempotency-Key` with their current message-only envelope; workspace rate limit |
| 7 | Existing non-admin Runtide extension routes | `GET/PATCH /v1/runtide/runtime-settings` and future non-admin extension routes | Workspace-selected lane: human OIDC or workspace API key; environment and session tokens rejected unless a route explicitly states otherwise | Required for human OIDC; fixed for workspace API key | Non-admin `/v1/runtide/**` requires `anthropic-beta` containing `managed-agents-2026-04-01`; `anthropic-version` validated when present | Existing workspace-scoped idempotency for keyed writes; workspace rate limit |
| 8 | User-level routes | `GET/POST /v1/runtide/workspaces`, `POST /v1/runtide/invitations/lookup`, `POST /v1/runtide/invitations/accept` | Verified human OIDC only. Workspace API keys and other non-human credentials return `403 permission_error` with `details.error_code = "human_identity_required"` | **None**: no selector, no default workspace claim, no fabricated Workspace id; accept/create derive Workspace id on the server (§5) | Requires `anthropic-beta` containing `managed-agents-2026-04-01`; `anthropic-version` validated when present | `Idempotency-Key` rejected with `400 invalid_request_error` and `details.error_code = "idempotency_not_supported"`; pre-auth limit plus per-global-user bucket (§8) |
| 9 | Context | `GET /v1/runtide/context` | Human OIDC without or with Workspace selection, or workspace API key. Environment and session tokens return `403 permission_error` with `details.error_code = "context_credential_required"` | Optional for human OIDC; fixed for workspace API key | Requires `anthropic-beta` containing `managed-agents-2026-04-01`; `anthropic-version` validated when present | No mutating idempotency; OIDC without a selected Workspace uses the user-level lane and per-user bucket; workspace-selected OIDC and workspace API key use the workspace rate limit |
| 10 | Admin member and invitation routes | `/v1/runtide/admin/members`, `/v1/runtide/admin/members/{principal_id}`, `/v1/runtide/admin/invitations`, `/v1/runtide/admin/invitations/{invitation_id}` | Human OIDC (workspace-selected lane) or workspace API key with `WorkspaceAdmin`; current Workspace and owner/admin role rules per membership design §5.2-§5.4. Environment and session tokens rejected | Current Workspace implicit; human OIDC selection resolved from §5; workspace API key fixed to its Workspace | **Exempt** from `anthropic-beta` and `anthropic-version` | Existing admin protocol, except `POST /v1/runtide/admin/invitations` is secret issuance and rejects `Idempotency-Key` with `400 invalid_request_error` and `details.error_code = "idempotency_not_supported"`; workspace rate limit |

Pinned `/v1/**` JSON/OpenAPI wire shapes and Environment Worker wire shapes do not change. Human
OIDC authentication/selection semantics on existing routes change as defined in ADR 0060 and the
membership design; those compatibility changes are recorded in `docs/compatibility.md`.

## 3. Credential and context representation

Current credential prefixes remain `ma_key_` (workspace API key), `ma_env_` (environment key), and
`ma_st_` (session token). Workspace API keys may use `x-api-key` or
`Authorization: Bearer ma_key_...`; environment and session tokens are Bearer-only. Missing or
malformed credentials return `401 authentication_error`.

Two authentication lanes are explicit:

- **Workspace-selected lane** keeps the existing `AuthContext` shape with a mandatory
  `workspace_id`, `principal`, `scopes`, and `binding`. `AuthContext.workspace_id` must not become
  optional. Workspace API keys, environment keys, session tokens, and workspace-selected human
  OIDC requests use this lane. For human OIDC, `auth_source` is `oidc`; for workspace API keys it is
  `workspace_api_key`. There is no `oidc_session` value.
- **User-level lane** must use a sibling context (for example `UserAuthContext`) carrying the
  verified identity and resolved global `user_id` with `auth_source = "oidc"`, and no
  `workspace_id` field. It must not fabricate a Workspace id, set a Workspace binding, or enter
  handlers that require `AuthContext.workspace_id`. It covers the user-level routes and
  OIDC `GET /v1/runtide/context` with no selected Workspace.

Logical extractor classes are fixed even though they are implemented by prefix and route-family
dispatch in `middleware/auth.rs`:

| Class | Behavior |
|---|---|
| `RequireHumanIdentity` | Accept a verified OIDC bearer only, resolve or create the global user and identity mapping, and reject all non-human credentials with `human_identity_required` |
| `WorkspaceSelected` | Resolve a Workspace from credential binding or human OIDC selection, verify active membership, apply the archive gate, and produce `AuthContext` |
| `RequireWorkspaceApiKey` | Workspace API key only (`ma_key_`), fixed workspace, `anthropic-workspace-id` assertion |
| `RequireEnvironmentKey` | Environment key only (`ma_env_`), Bearer only, path environment match |
| `RequireSessionToken` | Claim-bound session token (`ma_st_`) only on worker-reachable routes; own session/work semantics |
| `RequireContextCredential` | OIDC human or workspace API key only; otherwise `context_credential_required` |

OIDC verification and global-user resolution follow the membership design §3.1: issuer/subject
normalization, stored identity mapping, deterministic `usr_...` derivation only on first creation,
no silent merge, and no Workspace, membership, or viewer principal created on first login. OIDC
`roles` claims never grant Workspace roles; `principal_roles` remains authoritative.

## 4. Header contract

### 4.1 `anthropic-beta` and `anthropic-version`

The existing route-specific beta rules remain:

| Route path (after `/v1`) | `anthropic-beta` rule |
|---|---|
| `/tunnels` and `/tunnels/**` | Must include `mcp-tunnels-2026-06-22` |
| `/dreams` and `/dreams/**` | Must include `dreaming-2026-04-21` or `managed-agents-2026-04-01` |
| `/memory_stores` and `/memory_stores/**` | Must include `managed-agents-2026-04-01` or `agent-memory-2026-07-22` |
| `/files/**`, `/skills/**`, `/models/**`, `/user_profiles/**`, `/complete` | Optional |
| All other `/v1/**` routes, including non-admin `/v1/runtide/**` | Must include `managed-agents-2026-04-01` |

The `/v1/runtide/admin/**` prefix and the worker-only
`POST /v1/runtide/session-resources/{resource_id}/git-credential` route are exempt from both
`anthropic-beta` and `anthropic-version` validation. The exemption does not relax credential or
route authorization.

Non-admin `/v1/runtide/**` routes, including the user-level routes and
`GET /v1/runtide/context`, require `anthropic-beta` to contain `managed-agents-2026-04-01`
(comma-separated values and repeated headers are accepted as today). `anthropic-version` is
validated only when the header is present; supported values are `2023-06-01` and `2026-10-21`.
Invalid beta/version returns `400 invalid_request_error` with no `details.error_code`, matching the
current envelope.

Header validation runs before credential extraction, so a missing required beta or unsupported
version is reported before `401`/`403` authentication errors on validated routes.

### 4.2 Workspace selector and assertion headers

- `x-runtide-workspace-id` is the Runtide selector header and is recognized only for human OIDC
  workspace-selected requests. It is non-authorizing input: the server verifies the authenticated
  user's active membership on every request. It is not used on user-level routes and never
  overrides a workspace-bound credential's fixed Workspace (workspace API key, environment key, or
  session token).
- A selector overrides a configured OIDC default workspace claim. When no selector is present, a
  configured OIDC workspace claim may supply the default. Missing selection yields
  `400 workspace_selection_required`; unknown, removed, or non-member selection yields
  `403 workspace_not_accessible`; archived selection yields `403 workspace_archived` only after
  active membership is established.
- `anthropic-workspace-id` is **never** a selector. For human OIDC requests it is an assertion
  that must equal the final selected Workspace; a mismatch returns
  `403 permission_error` with `details.error_code = "workspace_not_accessible"`, and the header
  never creates a selection when none exists (`workspace_selection_required`). For workspace-bound
  credentials it keeps its existing fixed-binding behavior: mismatch returns
  `404 not_found_error` with no `details.error_code`.
- Invitation lookup and accept use the token-bound Workspace as authority and do not use either
  header as a selector. Context and workspace list/create are explicitly read-only or
  global-user user-level routes as described in §2.

## 5. Workspace derivation and RLS

- The server derives every Workspace id used for database access. Workspace-selected requests
  derive it from credential binding or the validated human OIDC selection; user-level writes derive
  it from the locked invitation row (accept) or from the new Workspace row created in the same
  transaction (create). A client-supplied Workspace id is never trusted as an authorization result.
- All Workspace-owned reads and writes set `app.workspace_id` through the existing scoped context
  (`begin_scoped_tx(workspace_id)` / `with_workspace_context`) with transaction-local
  `set_config(..., true)`. Production code must not set the GUC directly from request headers.
- `x-runtide-workspace-id` and `anthropic-workspace-id` never set or alter the RLS GUC. For
  user-level routes the global-identity resolution and global-user queries run without a Workspace
  context; every Workspace-owned effect (membership, role, invitation state, Workspace row,
  audit) runs inside a server-derived scoped transaction.
- Cross-Workspace resource lookup remains `404 not_found_error`. Global `users` and
  `user_identities` remain inaccessible to direct application SQL; identity resolution and
  member-list projection use narrow security-definer functions with a fixed search path and
  `REVOKE PUBLIC`. The `workspaces` table remains without FORCE RLS and gains only
  `archived_at`, as fixed by ADR 0060.
- All membership, role, removal, archive, invitation, and new-work/session/turn mutations use the
  fixed lock order `workspaces -> invitations -> memberships -> principals` and re-read
  `workspaces.archived_at` under the locked Workspace row.

## 6. Error contract

Every error uses the shared envelope
`{"type":"error","error":{"type":...,"message":...}}`. The new and changed routes add the fixed
`details.error_code` values below. Rows marked “none” use the existing envelope without
`details.error_code`; no new code is invented.

| HTTP | `error.type` | `details.error_code` | Condition |
|---|---|---|---|
| 400 | `invalid_request_error` | `workspace_selection_required` | Human OIDC on a workspace-selected route has no selector and no usable default claim; `anthropic-workspace-id` does not create a selection |
| 403 | `permission_error` | `workspace_not_accessible` | Human OIDC selected an unknown/non-member/removed Workspace, or `anthropic-workspace-id` differs from the final human OIDC selection; membership is checked before archive disclosure |
| 403 | `permission_error` | `workspace_archived` | Active human member or workspace API key accesses an archived Workspace on normal data/admin routes (including invitation admin create/list/revoke and workspace API key context); checked after membership/credential validation |
| 403 | `permission_error` | `human_identity_required` | Workspace API key, environment key, or session token used on a user-level route |
| 403 | `permission_error` | `context_credential_required` | Environment key or session token used on `GET /v1/runtide/context` |
| 400 | `invalid_request_error` | `idempotency_not_supported` | `Idempotency-Key` on a user-level route or on `POST /v1/runtide/admin/invitations` secret issuance |
| 409 | `conflict_error` | `workspace_name_conflict` | `POST /v1/runtide/workspaces` name already exists; response does not reveal the holder |
| 409 | `conflict_error` | `invitation_unavailable` | Unknown/invalid, expired, revoked, used, or inviter-ineligible invitation token on lookup/accept |
| 409 | `conflict_error` | `workspace_archived` | Invitation accept of an otherwise valid token whose Workspace is archived; expired/revoked/used take precedence |
| 400 | `invalid_request_error` | `human_principal_via_invitation_required` | `POST /v1/runtide/admin/principals` requests `kind=user` |
| 409 | `conflict_error` | `use_member_removal` | Low-level `DELETE /v1/runtide/admin/principals/{id}` targets a mapped human principal or a principal with a linked membership |
| 409 | `conflict_error` | `owner_role_immutable` | Human owner role grant/revoke or removal attempted |
| 409 | `conflict_error` | `owner_invitation_not_allowed` | `role=owner` invitation creation after an active human owner exists |
| 409 | `conflict_error` | `owner_bootstrap_required` | Non-owner invitation creation while the Workspace has zero active human owners |
| 429 | `rate_limit_error` | `user_rate_limited` | User-level route exceeds the per-global-user bucket; response includes `Retry-After` |
| 403 | `permission_error` | none (existing envelope) | Workspace-bound credential fails scope/role checks; `anthropic-workspace-id` mismatch for workspace-bound credentials remains `404 not_found_error` |
| 400 | `invalid_request_error` | none (existing envelope) | Missing/invalid `anthropic-beta`, unsupported `anthropic-version`, malformed `Idempotency-Key`, unknown JSON field, or invalid request value |
| 401 | `authentication_error` | none (existing envelope) | Missing, malformed, or invalid credential |
| 404 | `not_found_error` | none (existing envelope) | Cross-Workspace resource lookup, unknown route, or workspace-bound `anthropic-workspace-id` mismatch |
| 409 | `conflict_error` | none or existing `heartbeat_precondition_failed` | Existing idempotency conflict or worker lease/session precondition |

Invitation lookup returns `workspace_archived`, `inviter_ineligible`, and `already_member` as 200
state values, not as errors. Non-member archived selection always yields
`workspace_not_accessible`, never `workspace_archived`. `GET /v1/runtide/workspaces` and active
human `GET /v1/runtide/context` are the read-only archive visibility exceptions; workspace API key
context returns `403 workspace_archived`.

## 7. Idempotency

The existing workspace-scoped `Idempotency-Key` protocol is unchanged for workspace-selected and
admin routes that allow it. The header grammar is unchanged: trimmed 1-255 characters from
`A-Z`, `a-z`, `0-9`, and `-._~:`; an empty/whitespace header is ignored; malformed values return
the existing message-only `400 invalid_request_error`.

- User-level routes reject any non-empty parsed `Idempotency-Key` with
  `400 invalid_request_error` and `details.error_code = "idempotency_not_supported"`, before body
  processing or handler execution. Idempotency replay state is not written.
- `POST /v1/runtide/admin/invitations` is secret issuance and rejects `Idempotency-Key` with the
  same error code so a one-time invitation token can never enter replay state.
- Existing secret-issuance routes (`POST /v1/runtide/admin/api_keys`,
  `POST /v1/runtide/admin/environments/{id}/keys`,
  `POST /v1/runtide/admin/principals/{id}/api_keys`, worker Git credential, tunnel token
  reveal/rotate, and user-profile enrollment URL) keep their existing message-only rejection
  envelope; adding structured details to those pinned routes would be a compatibility change.
- Workspace creation is protected by the unique Workspace-name constraint
  (`workspace_name_conflict`), and invitation acceptance by atomic single-use token state, not by
  replaying responses.

## 8. Rate limiting

- The existing pre-authentication per-TCP-peer-IP bucket and global concurrent-authentication
  budget remain before credential extraction for all `/v1/**` routes. Probes and `/metrics` are
  exempt.
- After successful OIDC verification and global-user resolution, user-level routes consume from a
  per-replica in-memory token bucket keyed by the opaque global `user_id` (never email or display
  name). Fixed settings: capacity 120 requests, continuous refill of 2 tokens per second
  (120 requests/minute), maximum 4096 tracked users, and bounded deterministic eviction identical
  to `PreAuthLimiter`: first drop fully refilled idle buckets, then evict the least-depleted
  bucket with the oldest update as tie-breaker.
- Exhaustion returns `429 rate_limit_error` with `details.error_code = "user_rate_limited"` and a
  `Retry-After` header of at least one second. Limits are enforced per server replica; no new
  global or unscoped database table is introduced.
- OIDC `GET /v1/runtide/context` with no selected Workspace uses this user-level bucket;
  workspace-selected routes, including workspace API key context and workspace-selected OIDC
  context, keep the existing workspace rate limit. Pre-auth limiting still precedes both.

## 9. Archived Workspace and in-flight work

The archived-Workspace lifecycle, access gate, and worker/scheduler behavior are fixed by ADR 0060
and membership design §5.2/§6. `POST /v1/runtide/admin/workspaces/archive` is the owner-only
archive endpoint (current Workspace implicit, owner-only `AssignOwner` in middleware and handler);
it sets `archived_at`, writes a `workspace.archive` audit record, returns the `workspace`
projection, and rejects a repeated archive with `403 workspace_archived` without another state
transition. There is no unarchive or delete endpoint.

- After archive commit, new human and workspace-API-key data/admin requests return
  `403 workspace_archived` after membership/credential checks. Member, invitation, and archive
  admin routes are not exempt. Invitation accept returns `409 workspace_archived` for a valid token;
  lookup reports state `workspace_archived`; expired/revoked/used take precedence.
- `GET /v1/runtide/workspaces` and active human `GET /v1/runtide/context` remain readable with
  archive state; workspace API key context returns `403 workspace_archived`.
- Environment-key `poll` returns the existing empty response: HTTP `200` with JSON `null`, never
  `204`. `ack`, `heartbeat`, `stop`, and existing-work lookup remain available for already-issued
  claims until terminal state or lease expiry. Session-token SSE/event/tool-result routes remain
  available for already-claimed in-flight work while new sessions, turns, and work are denied.
- The locking invariants hold: new work/session/turn creation transactions lock the Workspace row
  and re-read `archived_at`; archive and membership/invitation mutations use the canonical lock
  order; in-flight settlement, reaper, outbox/SSE delivery, audit, retention/cleanup, and
  archived-Workspace data retention/export continue. New sessions, user turns, new work, retries,
  harness claims, and scheduled deployment runs are denied or skipped for archived Workspaces.

## 10. Implementation alignment

The implemented backend contract is additive without changing existing pinned `/v1/**` wire shapes:

- The user-level lane, `GET /v1/runtide/context`, and the user-level and admin routes are
  implemented as new route families and handlers; `AuthContext.workspace_id` remains mandatory.
- Route-family header behavior is covered by the middleware contract tests in
  `crates/ma-http/src/middleware/tests/route_contract.rs`; header validation behavior on existing
  routes is unchanged.
- `docs/admin-api.md`, `docs/compatibility.md`, route-extractor matrices, and migration/deployment
  preflight docs describe the implemented behavior.
