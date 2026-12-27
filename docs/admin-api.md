# Runtide Admin API

This document is the normative contract for the Runtide self-hosted admin REST API. It covers the
canonical routes under `/v1/runtide/admin`, their authentication and workspace rules, request and
response shapes, query whitelists, idempotency behavior, CLI mappings, and the aliases
that have been removed.

## Scope

The Admin API manages one workspace at a time:

- workspace metadata (read, rename, and owner-only archive);
- workspace API keys (list, create, revoke);
- environment service keys (list, create, revoke);
- audit-log queries;
- principals, principal roles, principal-scoped API keys, and non-human principal disablement;
- human members and invitations for the current workspace;
- workspace operational limits;
- per-workspace model prices;
- token usage and cost reports;
- harness discovery and harness bindings for the workspace and agents;
- read-only visibility into environment work queues.

It does not manage organizations, users across workspaces, provider credentials, or hosted Console
state. There is no hosted Console.

## Deployment isolation profile administration

The deployment isolation profile (`MA_ISOLATION_PROFILE`: `workspace_shared`, `owner_scoped`, or
`owner_scoped_strict`) is deployment startup configuration, not a Workspace setting. There is no
admin API route, PATCH field, or Workspace runtime setting that can read, raise, or lower it.
Operators change it through deployment configuration and a roll restart; the server compares the
configured value with the deployment-global `deployment_isolation_profile` marker at startup.
Normal tightening advances the marker automatically and requires no flag. Lowering the marker to a
weaker profile is a deliberate operator action that requires the explicit global
`--allow-isolation-profile-relaxation` serve flag; the marker records `previous_profile`,
`relaxed_at`, and `recorded_at` and startup emits a structured operational log with the
previous/new profile and reason. Relaxation is not written to the workspace-scoped `audit_log`
because startup has no workspace id, and it cannot be triggered through the API. A restored
backup/PITR marker is database fact and follows the same startup comparison.

The `doctor` command prints the effective isolation profile, `config check` prints its value and
source, and `GET /v1/runtide/context` capabilities include `isolation_profile`,
`isolation_read_path_enforced` (`true`), `sees_others_resources` (`true` for
`workspace_shared`, `false` for `owner_scoped` and `owner_scoped_strict`; audited admin
override/break-glass access remains possible and is reported separately), and `sharing`
(see [Resource sharing, transfer, and claim](#resource-sharing-transfer-and-claim)). Owner-scoped
authorization covers the five privacy resource families:
`/v1/sessions/**` (including events, SSE open/replay, threads, thread streams, and session
resources), `/v1/files/**` (metadata, content download, and delete), `/v1/memory_stores/**`
(stores, memories, and memory versions), `/v1/dreams/**` (list, get, cancel, and archive), and
`/v1/deployments/**` plus `/v1/deployment_runs/**` (list/get of runs inherit the parent
deployment's visibility predicate). Worker environment-key, session-token, claim, and other raw
store background paths keep their capability and claim semantics in every profile; the Dream
executor and deployment scheduler apply the ownership and re-check rules below. In the
owner-scoped profiles, invisible and cross-Workspace reads return the existing
`404 not_found_error`; a visible resource that lacks the requested Workspace-role or grant action
returns `403 permission_error`. Ownership, grants, admin override, and break-glass never raise the
caller's Workspace RBAC role.
Resource sharing, transfer, and claim run on the literal `/v1/runtide/**` routes documented in
[Resource sharing, transfer, and claim](#resource-sharing-transfer-and-claim). Pinned `/v1/**`
wire shapes remain unchanged.

- **Dream creation and execution re-check.** `POST /v1/dreams` validates the caller's `view`
  action on every referenced input memory store and session under the current profile and facts
  before persisting the Dream. Invisible or cross-Workspace inputs return `404 not_found_error`
  and create no Dream row or execution work; a visible input lacking the required action returns
  `403 permission_error`; a visible archived memory store keeps its existing `400
  invalid_request_error` rejection after visibility is settled. After the Dream executor claims a
  lease and before reading any input content, building the prompt, or calling the model, it
  re-evaluates authorization for the Dream's recorded `created_by_principal_id`: a human creator
  must still be an active Workspace member with `principals.disabled_at IS NULL` and `view` on
  every input; a service-account creator must not be disabled and must have `view` on every input;
  a Dream with a null creator is allowed only when every input resource is owner-null. A failed
  re-check marks the Dream `failed` with error type `dream_authorization_failed`, zero usage, no
  output, and an `authorization_revoked` denial audit in the same lease/claim-generation fenced
  transaction, without reading inputs or calling the model. Once the re-check passes, an
  in-flight job completes under normal lease and cancellation rules. Dream executor ticks skip
  claims—and an already claimed lease abandons without reading inputs or writing a result—while
  the process isolation guard cannot confirm the database marker matches the local profile;
  Dreams stay pending or running and are processed once a matching marker is observed again.
- **Derived resource ownership.** A completed Dream's output memory store inherits the Dream's
  current owner pair and `created_by_principal_id`; a deployment run session inherits the
  deployment's owner pair and `created_by_principal_id` rather than the scheduler or triggering
  actor. Owner-null parents produce owner-null outputs. The Dream executor, deployment scheduler,
  and workers never become resource owners.
- **Session mounts, attachment isolation, and artifact ownership.** `POST /v1/sessions` resource
  entries and `POST /v1/sessions/{id}/resources` validate the caller's action on each file or
  memory-store target inside the mutation transaction before any row is written: a file read-only
  mount and a `read_only` memory-store mount require `view`, while a `read_write` memory-store
  mount (including the existing default when `access` is omitted) requires `use`. Invisible or
  cross-Workspace targets return `404 not_found_error`, visible targets lacking the action return
  `403 permission_error`, and rejected requests create no session or resource row. GitHub
  repository resources have no target privacy ACL. Deployment resource configuration validates
  the same target actions on create and full resource replacement, while run sessions inherit the
  deployment owner. A grant, admin override, or break-glass allow on a mount target writes the
  existing structured target audit row (`file.view`, `memory_store.view`, `memory_store.use`) in
  the mutation transaction; owner self and owner-null access are not audited, and session allow
  audit is unchanged. In owner-scoped profiles a shared session never shares its attachments and
  every session resource list, point read, and `resources` array embedded in session responses
  requires the caller's independent `view` on each attached file or memory store: hidden
  attachments are filtered (pagination applies to the filtered set), point reads return
  `404 not_found_error`, and GitHub repository attachments follow session visibility. Target
  grants take effect immediately and session grants never cascade. Files and memory stores created
  through a session or worker context inherit the session's owner pair and recorded creator
  (`Store::session_artifact_attribution`); workers, the Dream executor, and schedulers never
  become owners, and owner-null sessions produce owner-null artifacts. The pinned wire exposes no
  session-token or worker route to create files or memory stores (session tokens keep their
  existing read attached files and read/write mounted memory-store allowlist), so this helper is
  the store-layer guarantee for artifact creation under session context while interactive uploads
  and store creation remain principal-attributed. Writing into an existing
  shared memory store with `use` keeps that store's owner pair and creator unchanged. Worker
  `ma_env_` queue routing and `ma_st_` session-token allowlists, claim-generation fencing, and
  claim-bound raw hydration keep their existing semantics in all three profiles, including full
  attachment hydration. Accepted boundaries: already-open SSE streams are not proactively
  terminated on grant revocation or member removal (revocation applies to the next request,
  reconnect, and list/get); there is no session-scoped output artifact route; sharing a session
  never cascades grants to attached resources; background execution re-checks use the recorded
  principal without key-level provenance; and existing session attachments remain claim-bound
  for worker hydration until removed. Default `workspace_shared` behavior and wire output are
  unchanged.
Protected human and Workspace API-key `/v1/**`
admin requests fail closed
with `503 api_error` and `error.details.error_code = "isolation_profile_stale"` or
`"isolation_profile_unavailable"` when the runtime heartbeat cannot confirm a matching marker;
admin clients should treat these as retryable-after-restart/unavailable conditions, not permission
errors. See [`upgrade.md`](upgrade.md) for the two-step rollout and [`compatibility.md`](compatibility.md)
for the error codes.

### Break-glass requests

In `owner_scoped_strict`, administrators do not get implicit visibility into other members' owned
resources. They may request access with both headers:

- `x-runtide-break-glass: true`
- `x-runtide-break-glass-reason: <trimmed non-empty reason, at most 256 bytes>`

Both headers must be valid to construct a break-glass context. Missing, empty, whitespace-only,
oversized, or malformed headers are ignored without a `400` and without leaking resource
existence: the administrator is treated as an ordinary member (an invisible resource returns
`404 not_found_error`, while ownership and explicit grants still work normally). Break-glass never
raises the caller's Workspace RBAC role. Every allowed or visibly denied break-glass access writes
a structured authorization audit row with `isolation_action = break_glass`, `reason = break_glass`,
and the trimmed header reason in `details.break_glass_reason`. In `owner_scoped`, administrators
do not need headers; an implicit override is audited with `isolation_action = owner_view` and
`reason = admin_override`.

### Authorization audit for resource reads

Structured authorization audit rows cover user-facing authorization paths for sessions, files,
memory stores/memories/versions, dreams, deployments, and deployment runs in tenant-scoped
requests:

- Owner self-access, normal owner-null Workspace access, and invisible-resource `404` probes write
  no authorization audit row.
- Allowed admin override (`owner_view` / `admin_override`), break-glass (`break_glass` /
  `break_glass`), and non-owner grant access (`owner_view` / `grant`) write `allow` rows for point
  reads and writes. Action names are `<resource_type>.<action>` such as `session.view`,
  `session.use`, `session.edit`, `session.delete`, `file.view`, `file.delete`,
  `memory_store.view`, `memory_store.use`, `memory_store.edit`, `memory_store.delete`,
  `dream.view`, `dream.use`, `dream.edit`, `deployment.view`, `deployment.use`, and
  `deployment.edit`. Memory subresource operations authorize and audit against their parent
  memory store; deployment run reads authorize and audit against the parent deployment and its
  `deployment_id`.
- Explicit denials on visible resources write a `deny` row with `isolation_action = access_denied`
  and the visibility path in `reason` (`owner`, `grant`, `admin_override`, or `break_glass`).
- Dream creation checks each input memory store and session through the same point
  authorization, emitting the normal grant/override/break-glass `allow` or visible `deny` rows and
  no row for owner self-access or normal owner-null inputs. A failed Dream executor creator
  re-check writes one `dream.use` `deny` row with `reason = authorization_revoked`,
  `execution_identity = dream_executor`, `isolation_action = access_denied`, actor
  `system:dream_executor`, the recorded creator as principal/subject when present, and `details`
  naming the denial cause and the denied input reference (never input content) in the same fenced
  terminal transaction that marks the Dream `failed` with zero usage.
- List requests that use admin override, break-glass, or grant-backed rows write exactly one
  `<resource_type>.list` `allow` row per request with `resource_id = null` and filter context in
  `details` (for example `operation`, limit, and list filters); grant list rows are emitted only
  when a returned page row is backed by an active applicable grant. Deployment-run lists audit as
  the parent deployment with `details.operation = "deployment_run_list"`.
- Rows populate `principal_id`, `user_id` for human actors, `subject_type`/`subject_id` for the
  resource owner (or the acting primary subject for list rows), `reason`, `isolation_action`,
  `outcome` (`allow`/`deny`), and the correlated request id from the HTTP request.
- Archiving or deleting a session, deleting a file, archiving or deleting a memory store,
  archiving a dream, and archiving a deployment revoke active grants in the same transaction that
  performs the mutation.
- Grant creation and replacement write `grant.created`, grant revocation writes `grant.revoked`,
  ownership transfer writes `owner.transferred`, and a claim writes `owner.claimed`. Each row is
  created in the same transaction as the mutation, uses `isolation_action` equal to the action name,
  `outcome = allow`, and `reason` `owner`, `grant`, `admin_override`, or `break_glass`;
  `subject_type`/`subject_id` name the affected grantee or the new owner. `grant.revoked` rows from
  member removal and principal disablement use `reason = authorization_revoked` and record
  `details.revocation_reason` (`owner_removed` or `grantee_removed`). Rejected grant and ownership
  mutations write no audit row, and a visible share/claim denial writes an
  `access_denied` `deny` row like any other visible refusal.

### Resource sharing, transfer, and claim

Share management, ownership transfer, and claim are Runtide extension routes under
`/v1/runtide/**`; no pinned `/v1/**` route, body, event, or SSE shape changes. The five privacy
resource families each get their own literal prefix (`sessions`, `files`, `memory_stores`, `dreams`,
`deployments`); `{resource}` below is one of those literals.

| Method and path | Body | Success response |
| --- | --- | --- |
| `GET /v1/runtide/{resource}/{id}/shares` | — | share view |
| `PUT /v1/runtide/{resource}/{id}/shares` | grant body | active grant view |
| `DELETE /v1/runtide/{resource}/{id}/shares/{grant_id}` | — | `204 No Content` |
| `POST /v1/runtide/{resource}/{id}/transfer` | `{"target_principal_id": "<id>"}` | owner view |
| `POST /v1/runtide/{resource}/{id}/claim` | `{}` | owner view |

Bodies and responses use `deny_unknown_fields` on every request:

- Grant body: `{"grantee_type": "principal"|"workspace_members", "grantee_id": "<principal id or the
  workspace id>", "role_ref": "builtin:viewer"|"builtin:operator"|"builtin:editor"|"builtin:manager",
  "expires_at": <RFC 3339 string|null>}`. `workspace_members` grantees accept only
  `builtin:viewer`/`builtin:operator` and their `grantee_id` must be the Workspace id.
  `expires_at` must be a future RFC 3339 instant; `null` or omission means no expiry.
- Active grant view: `{"id", "grantee_type", "grantee_id", "role_ref", "created_at", "expires_at"}`.
- Share view: `{"resource_type", "resource_id", "owner": {"subject_type","subject_id"}|null,
  "capabilities": {"view","use","edit","delete","share","transfer","claim"}, "grants": [active grant
  view, ...]}`. Grants are listed oldest first; revoked and expired grants are omitted. `use` and
  `edit` are always `false` for files.
- Owner view: `{"resource_type", "resource_id", "owner": {"subject_type","subject_id"}}`.

Behavior:

- `PUT` is idempotent for the same grantee, role, and expiry (the existing grant is returned with no
  new row and no audit). Changing the role revokes the current row and inserts a new one in one
  transaction. Re-granting after revocation always mints a new grant id. Active grants are capped at
  64 per resource and 256 per grantee per Workspace; both counts are checked before insert.
- `DELETE` is idempotent and keeps the first `revoked_at`/`revoked_by_principal_id`; an unknown or
  foreign `grant_id` returns `404 not_found_error`.
- `transfer` changes only the owner pair; `created_by_principal_id` and grants are untouched. The
  target must be an active `user` or `service_account` principal in the same Workspace.
- `claim` applies only to an owner-null resource and is allowed for the recorded active creator (an
  active human member or an active service principal) or a Workspace owner/admin.
- Grant management and transfer require the `share` action on an owned resource: the owner, a grantee
  whose role grants `share`, or an audited admin override (`owner_scoped`) / break-glass
  (`owner_scoped_strict`). On an owner-null resource the share view falls back to ordinary resource
  visibility so eligible callers can read `capabilities.claim`; grants cannot be created there.
- `GET /v1/runtide/context` capabilities include
  `"sharing": {"resource_types": ["session","file","memory_store","dream","deployment"],
  "grantee_types": ["principal","workspace_members"], "roles": ["builtin:viewer",
  "builtin:operator","builtin:editor","builtin:manager"], "workspace_members_grants": <bool>,
  "max_active_grants_per_resource": 64, "max_active_grants_per_grantee": 256}`.
  `workspace_members_grants` is `false` in `owner_scoped_strict`, where `workspace_members` grants on
  owned resources are refused.
- Errors: invisible and cross-Workspace resources return `404 not_found_error`; a visible resource
  whose caller lacks `share` returns `403 permission_error` with
  `details.error_code = "resource_not_shared"`, and an ordinary-member claim returns
  `claim_not_allowed`; `400 invalid_request_error` carries `invalid_grantee`, `invalid_role_ref`,
  `invalid_expires_at`, `grant_limit_exceeded`, `workspace_members_grant_forbidden`, or
  `invalid_transfer_target`; `409 conflict_error` carries `resource_not_owned` (share, revoke, or
  transfer on an owner-null resource) or `resource_already_owned` (claim on an owned or orphaned
  resource). Archived-Workspace and Workspace-role refusals keep their existing envelopes and
  priority.

Member removal and principal disablement revoke, in the same transaction, the active grants on every
privacy resource owned by that principal plus the active grants it holds as grantee, in the
`workspaces -> invitations -> memberships -> principals -> resource rows -> resource_grants` lock
order. The owned resources keep their original owner pair and become orphaned: ordinary members keep
getting `404 not_found_error`, administrators can view, archive, delete, or transfer them through the
audited override/break-glass path, and they are never claimable. Re-inviting a member never restores
ownership of an orphaned resource.

Archiving a session, memory store, dream, or deployment and deleting a file revokes the resource's
active grants in the same transaction, and every sharing route on a deleted resource returns
`404 not_found_error`. Archived resources keep their existing sharing behavior: there is no dedicated
error code for them, `GET shares` still reports the post-revocation grant list (normally empty) and
capabilities to a caller with the `share` action, a later `PUT` can record a grant that stays
invisible to Workspace reads because archived resources are excluded from the list and point-read
paths, and `DELETE`, `transfer`, and `claim` behave as on any other owned resource. Revoking an
already revoked grant stays idempotent and keeps the first revocation metadata.

Environment keys and claim-bound session tokens are capability credentials and cannot use any
sharing, transfer, or claim route: they receive `403 permission_error` with no resource-specific
detail, whether or not the target resource exists. The message depends on how the rejected
capability credential is presented: an `x-api-key` credential receives `credential is not allowed
on this route`, a Bearer environment key receives `environment key cannot access this route`, and
a Bearer session token receives `session token cannot access this route`.

Grant revocation or member removal applies to the next HTTP request, SSE reconnect or newly built
stream, and list/get results. An already open authenticated SSE stream is not proactively closed
by grant revocation or member removal in this release; existing session delete/archive stream
termination semantics remain unchanged.

### Session effective tools

`GET /v1/runtide/sessions/{session_id}/effective-tools` is a Runtide extension route under
`/v1/runtide/**`; no pinned `/v1/**` route, body, event, or SSE shape changes. It follows the
standard `/v1` authentication and `anthropic-beta: managed-agents-2026-04-01` rules, requires
`workspace_read` plus `ResourceRead`, and rejects environment keys and claim-bound session tokens.
Session visibility uses the same owner-scoped policy as `GET /v1/sessions/{session_id}`: unknown,
cross-Workspace, and invisible sessions return `404 not_found_error`.

The response lists the effective built-in and custom tools from the session's pinned agent
snapshot, the MCP server names declared by that snapshot, and a summary of the newest model
attempt:

```json
{
  "type": "session_effective_tools",
  "session_id": "sesn_...",
  "tools": [
    {"name": "bash", "kind": "builtin"},
    {"name": "my_custom", "kind": "custom"}
  ],
  "mcp_servers": ["search"],
  "latest_manifest": {
    "provider_id": "anthropic",
    "wire_model": "claude-sonnet-4-6",
    "message_count": 1,
    "tool_count": 8,
    "tools_sha256": "<sha256>",
    "system_sha256": "<sha256>",
    "state": "completed",
    "started_at": "2026-01-02T03:04:05.678Z"
  }
}
```

- `tools` contains only enabled built-in (`agent_toolset_20260401`), multiagent orchestration
  (`list_agents`, `send_to_agent`, and—when `inline_agents` is enabled—`spawn_inline_agent`), and
  `custom` tools, sorted by name, with `kind` `builtin` or `custom`. Disabled tools and permission
  policies are not exposed, and active multiagent orchestration tools classify as `builtin`. MCP
  tools are discovered at runtime and appear only through `latest_manifest.tool_count`.
- `mcp_servers` is the deduplicated, name-sorted list of MCP servers declared in the snapshot's
  `mcp_servers`.
- `latest_manifest` is `null` when the session has no `harness_model_attempts` row. Otherwise it is
  the newest row ordered by `started_at` then `id` descending, mapped to `provider_id`,
  `wire_model`, `message_count`, `tool_count`, `tools_sha256`, `system_sha256`, `state`, and
  `started_at` (RFC 3339 UTC milliseconds). The four manifest fields come from the stored request
  manifest and are `null` when absent. Provider state, usage, and error details are never returned.

## Authentication and workspace scope

All routes live under the `/v1/runtide/admin` prefix. Requests authenticate with a workspace
credential that carries the `workspace_admin` scope:

- a workspace API key (`ma_key_...`) sent as `x-api-key` or `Authorization: Bearer ma_key_...`;
- an OIDC bearer token whose active Workspace membership links a Workspace principal carrying the
  workspace admin role.

The authenticated credential fixes the current workspace. The workspace is implicit in the route
and body; there is no `{workspace_id}` path parameter or `workspace_id` request body field. For
human OIDC requests the active Workspace is selected by the non-authorizing
`x-runtide-workspace-id` header or, when absent, the verified OIDC workspace claim default; the
server verifies active membership on every request. Missing selection returns
`400 invalid_request_error` with `details.error_code = "workspace_selection_required"`, and an
unknown, non-member, removed, or disabled membership returns `403 permission_error` with
`details.error_code = "workspace_not_accessible"`. For OIDC, `anthropic-workspace-id` is only an
assertion that must equal the selected Workspace; mismatch returns `403 permission_error` with
`details.error_code = "workspace_not_accessible"` and never creates a selection. Workspace API
keys keep their fixed binding and `404 not_found_error` on header mismatch. OIDC role claims never
grant Workspace roles; `principal_roles` for the active membership principal is authoritative.
Resource identifiers in paths
(`environment_id`, `agent_id`, `key_id`, `principal_id`) are looked up inside the current workspace;
a resource owned by another workspace is indistinguishable from a missing resource and returns
`404 not_found_error`.

Credential and role checks happen before the handler:

| Route family | Required scope | Required role permission |
| --- | --- | --- |
| `GET /v1/runtide/admin/audit_log` | `workspace_admin` | `AuditRead` (`admin` or `owner`) |
| `/v1/runtide/admin/principals*` | `workspace_admin` | `PrincipalManage` for list/create/disable/principal API keys and role list; `RoleManage` for role grant/revoke; `AssignOwner` to grant or revoke `owner`, create an owner principal, mint an owner key, revoke an owner-principal key, or disable an owner |
| `/v1/runtide/admin/members*` | `workspace_admin` | `WorkspaceAdmin` for list; `PrincipalManage` plus the owner/admin role matrix for removal |
| `/v1/runtide/admin/invitations*` | `workspace_admin` | `WorkspaceAdmin`; invitation creation/revocation follows the owner/admin matrix |
| `POST /v1/runtide/admin/workspaces/archive` | `workspace_admin` | `AssignOwner` (owner only; repeated archive is denied by the archived gate) |
| everything else under `/v1/runtide/admin` | `workspace_admin` | `WorkspaceAdmin` (`admin` or `owner`) |

Missing or malformed credentials return `401 authentication_error`. Valid credentials without the
`workspace_admin` scope or without the required role permission return `403 permission_error`.
Environment service keys, claim-bound session tokens, and other non-admin credentials are rejected
on admin routes.

## JSON and error envelope

Request and response bodies are JSON (`application/json`) unless a body is explicitly optional/empty
as noted below. Request bodies reject unknown fields with `400 invalid_request_error` wherever a
typed body is defined. Admin responses include `Cache-Control: no-store` and `Pragma: no-cache`.
The configured body cap (`MA_MAX_BODY_BYTES`, default 10 MiB) returns `413 request_too_large`.

Every successful admin operation returns `200 OK` with a JSON body; create, revoke, and delete
operations also return the affected JSON representation rather than `201` or an empty `204`.
Timestamps are RFC 3339 UTC strings. Every non-2xx response uses the shared error envelope:

```json
{
  "type": "error",
  "error": {
    "type": "invalid_request_error",
    "message": "human-readable explanation"
  }
}
```

| Status | `error.type` | Meaning |
| --- | --- | --- |
| 400 | `invalid_request_error` | Malformed JSON, unknown field, invalid/unknown query parameter, invalid body value, or unsupported `Idempotency-Key` |
| 401 | `authentication_error` | Missing or invalid credential |
| 403 | `permission_error` | Credential or role lacks permission, including owner-only operations |
| 404 | `not_found_error` | Unknown route, removed alias, or resource not in the current workspace |
| 405 | `invalid_request_error` | Known route reached with a removed/unsupported method |
| 409 | `conflict_error` | State conflict, such as removing the last workspace owner or duplicate identity mapping |
| 413 | `request_too_large` | Body exceeds the configured cap |
| 429 | `rate_limit_error` | Workspace rate limit exceeded |
| 500 | `api_error` | Unexpected server failure |
| 503 | `api_error` | Dependency unavailable |

Identity, membership, invitation, and workspace errors may include a stable
`error.details.error_code` alongside the standard envelope. The admin API returns
`workspace_archived` (archived current workspace on all admin routes, including workspace
read/rename/archive, member, and invitation routes; repeated archive returns it without another
state transition), `workspace_selection_required` (human OIDC with no
Workspace selector or default claim), `workspace_not_accessible` (human OIDC selection is unknown,
non-member, removed, disabled, or mismatches the `anthropic-workspace-id` assertion),
`idempotency_not_supported` (invitation creation),
`human_principal_via_invitation_required` (`POST /principals` with `kind=user`),
`use_member_removal` (`DELETE /principals/{id}` for a mapped human or linked membership),
`owner_role_immutable` (human owner role/membership change), `owner_invitation_not_allowed`
(owner invitation once a human owner exists), and `owner_bootstrap_required` (non-owner invitation
while zero active human owners exist). Membership is checked before archive-state disclosure.

## Naming and method conventions

- Route path segments and JSON field names use `snake_case`.
- `POST` creates a resource (collection route or nested resource creation route).
- `PATCH` partially updates the workspace singleton (`PATCH /workspaces`).
- `PUT` fully replaces a singleton (`PUT /limits`) or upserts an identified item
  (`PUT /model_prices/{provider_id}/{model}`, harness bindings).
- `DELETE` deletes, revokes, or disables a resource. Revocation and disablement are soft state
  changes exposed through the returned record (`revoked_at`, `disabled_at`).

## Canonical endpoints

All paths below are relative to `/v1/runtide/admin`.

| Method and path | Body | Query | Success response |
| --- | --- | --- | --- |
| `GET /workspaces` | — | none | `workspace` |
| `PATCH /workspaces` | `{"name": "<string>"}` | none | `workspace` |
| `POST /workspaces/archive` | — | none | `workspace` (with `archived_at` set) |
| `GET /api_keys` | — | none | `{"data": [api_key, ...]}` |
| `POST /api_keys` | optional create-key body | none | issued `api_key` (includes plaintext `key` once) |
| `DELETE /api_keys/{key_id}` | — | none | revoked `api_key` |
| `GET /environments/{environment_id}/keys` | — | none | `{"data": [environment_key, ...]}` |
| `POST /environments/{environment_id}/keys` | optional `{}` | none | issued `environment_key` (includes plaintext `key` once) |
| `DELETE /environments/{environment_id}/keys/{key_id}` | — | none | revoked `environment_key` |
| `GET /audit_log` | — | audit whitelist | `{"data": [audit_log_entry, ...], "has_more": bool, "next_page": string\|null}` |
| `GET /principals` | — | optional `kind` | `{"data": [principal, ...]}` |
| `POST /principals` | optional principal create body | none | `principal` |
| `DELETE /principals/{principal_id}` | — | none | disabled `principal` |
| `GET /principals/{principal_id}/roles` | — | none | `{"data": [principal_role, ...]}` |
| `POST /principals/{principal_id}/roles` | `{"role": "<role>"}` | none | `principal_role` |
| `DELETE /principals/{principal_id}/roles/{role}` | — | none | revoked `principal_role` |
| `POST /principals/{principal_id}/api_keys` | optional create-key body | none | issued `api_key` |
| `GET /members` | — | none | `{"data": [workspace_member, ...]}` |
| `DELETE /members/{principal_id}` | — | none | removed `workspace_member` |
| `GET /invitations` | — | none | `{"data": [invitation, ...]}` |
| `POST /invitations` | `{"role": "owner"\|"admin"\|"developer"}` | none | issued `invitation` summary (includes plaintext `token` once) |
| `DELETE /invitations/{invitation_id}` | — | none | revoked `invitation` |
| `GET /limits` | — | none | `workspace_limits` |
| `PUT /limits` | limits replace body | none | `workspace_limits` |
| `GET /model_prices` | — | none | `{"data": [model_price, ...]}` |
| `GET /model_prices/{provider_id}/{model}` | — | none | `model_price` |
| `PUT /model_prices/{provider_id}/{model}` | price body (four fields only) | none | `model_price` |
| `DELETE /model_prices/{provider_id}/{model}` | — | none | `{"type": "model_price_deleted", "provider_id": ..., "model": ...}` |
| `GET /usage` | — | `from`, `to` | `usage_report` |
| `GET /harnesses` | — | none | `{"data": [harness descriptor, ...]}` |
| `GET /workspaces/harness` | — | none | `workspace_harness` |
| `PUT /workspaces/harness` | `{"harness_id": ..., "harness_version": ...}` | none | `workspace_harness` |
| `GET /agents/{agent_id}/harness` | — | none | `agent_harness` |
| `PUT /agents/{agent_id}/harness` | `{"harness_id": ..., "harness_version": ...}` | none | `agent_harness` |
| `GET /environments/{environment_id}/work` | — | work-list whitelist | `{"data": [work, ...], "next_page": string\|null}` |
| `GET /environments/{environment_id}/work/stats` | — | none | `work_queue_stats` |

### Request bodies

#### `PATCH /workspaces`

```json
{"name": "renamed-workspace"}
```

`name` is required; unknown fields are rejected.

#### `POST /workspaces/archive`

No request body is required; clients send an empty body. This owner-only route archives the current
Workspace implicitly: it sets `archived_at` when unset, writes a `workspace.archive` audit record,
and returns the existing `workspace` projection with the new `archived_at`. Repeating the archive
request (including with a different or missing body) returns `403 permission_error` with
`details.error_code = "workspace_archived"` and does not rewrite `archived_at` or append another
audit record. Admin, developer, viewer, and non-owner workspace roles are rejected with
`403 permission_error`. There is no unarchive or delete endpoint; archived data and audit history
remain retained for operator export or backup/PITR restore.

#### `POST /api_keys` and `POST /principals/{principal_id}/api_keys`

The body is optional (an empty body means `{}`).

```json
{
  "name": "ci-runner",
  "scopes": ["workspace_read", "workspace_write"],
  "admin": false
}
```

- `name` is informational.
- `scopes` defaults to `["workspace_read", "workspace_write"]`; duplicates are removed. Unknown
  scopes, an empty list, and the worker-only scopes `session_claimed`/`environment_work` return
  `400 invalid_request_error`.
- `admin: true` adds `workspace_admin` only when `scopes` is omitted.
- Principal-scoped keys must not exceed the owning principal's role. Owner-principal keys, and
  creating an owner principal, additionally require the owner-only `AssignOwner` permission.
  Revoking a key bound to an owner principal also requires `AssignOwner`; an admin without it
  receives `403 permission_error`.
- The issued response contains the plaintext `key` once; list and revoke responses only expose
  `key_prefix`.

#### `POST /environments/{environment_id}/keys`

The body is optional; an empty body or `{}` is accepted. Unknown fields are rejected. The
environment must exist in the current workspace.

#### `POST /principals`

The body is optional (an empty body means `{}`).

```json
{
  "kind": "service_account",
  "display_name": "Alice Example",
  "role": "developer"
}
```

- `kind` is `service_account` or `system`. When omitted it defaults to `service_account`.
  `kind=user` is rejected with `400 invalid_request_error` and
  `details.error_code = "human_principal_via_invitation_required"`; human principals enter only
  through Workspace creation or invitation acceptance.
- `display_name` must be 1–255 characters after trimming.
- `role` is `owner`, `admin`, `developer`, or `viewer`; assigning `owner` requires `AssignOwner`.
- `service_account` and `system` principals must not carry `identity_provider` or
  `external_subject`; a non-empty mapping returns `400 invalid_request_error`.

#### `POST /principals/{principal_id}/roles`

```json
{"role": "admin"}
```

`role` must be one of `owner`, `admin`, `developer`, or `viewer`; unknown fields and unknown roles
return `400 invalid_request_error`. Granting or revoking `owner` requires `AssignOwner`. Human
owner role grants/revokes are rejected with `409 conflict_error` and
`details.error_code = "owner_role_immutable"`. Only an owner may change a non-owner human
principal's roles; an admin receives `403 permission_error`. Service-account/system principal role
rules are unchanged.

#### `PUT /limits`

The body is optional (an empty body means `{}`).

```json
{
  "requests_per_minute": 120,
  "monthly_token_budget": 1000000,
  "max_active_sessions": 10,
  "max_active_workers": 8
}
```

`PUT` is a full-row replacement: every field omitted from the body, or explicitly `null`, is stored
as `null` (unlimited/unset). Values, when present, must be zero or greater. Unknown fields are
rejected. Returning the record reports the stored values and `updated_at`. `max_active_workers` is
the per-Workspace cap on simultaneously active auto-launched Environment workers (distinct
Environments whose current worker launch is `requested`, `provisioning`, or `online`); `null` uses
the deployment default from `MA_WORKER_LAUNCH_MAX_ACTIVE_PER_WORKSPACE` and `0` rejects every new
running transition.

#### `PUT /model_prices/{provider_id}/{model}`

The path identifies the item; the body may contain only the four price fields:

```json
{
  "input_micros_per_million": 1000000,
  "output_micros_per_million": 2000000,
  "cache_read_micros_per_million": 100000,
  "cache_creation_micros_per_million": 1250000
}
```

The path provides `provider_id` and `model`. Omitted price fields default to `0`; all values must be
zero or greater (`400 invalid_request_error` on negative values). Unknown fields are rejected, so a
body containing `provider_id` or `model` is a path/body identity conflict and returns
`400 invalid_request_error`. Repeating the request replaces the item's four rates.

#### `PUT /workspaces/harness` and `PUT /agents/{agent_id}/harness`

```json
{"harness_id": "native", "harness_version": 1}
```

`harness_id` is required; `harness_version` defaults to `1` and must be positive. The `(id, version)`
pair must resolve in the registered harness registry; unknown harnesses/versions return
`400 invalid_request_error`. Agent binding also validates the agent snapshot against the driver's
capabilities. Unknown fields are rejected.

#### `GET /environments/{environment_id}/work` and work stats

Read-only admin views over the current workspace's environment work queue. `GET .../work` accepts
only `limit`, `page` (opaque cursor), and `beta` (accepted and ignored). `limit` is an optional
integer from 1 to 1000 (default 20); values above 1000 are clamped to 1000 rather than rejected,
while `0`, negative values, and non-integers return `400 invalid_request_error`. Unknown parameters
and invalid `page` cursors also return `400 invalid_request_error`. The list never includes worker
secrets and does not expose poll/ack/heartbeat/stop mutations. The environment must belong to the
current workspace (`404 not_found_error` otherwise).

### Query whitelists

Unknown query parameters return `400 invalid_request_error` unless explicitly noted below.

#### `GET /audit_log` (existing whitelist preserved)

| Parameter | Behavior |
| --- | --- |
| `limit` | Integer 1–100, default 20; larger values clamp to 100; `0`, negative, or non-integer values return 400 |
| `page`, `cursor` | Opaque pagination cursor from `next_page`; invalid cursors return 400 |
| `workspace_id`, `workspace` | Must equal the current workspace or return `404 not_found_error` |
| `action`, `resource_type`, `resource_id`, `actor`, `outcome` | Non-empty string filters; empty values return 400 |
| `from`, `created_at[gte]`, `created_after` | Inclusive RFC 3339 lower bound |
| `created_at[gt]` | Exclusive RFC 3339 lower bound |
| `to`, `created_at[lte]`, `created_before` | Inclusive RFC 3339 upper bound |
| `created_at[lt]` | Exclusive RFC 3339 upper bound |
| `beta` | Accepted and ignored |

`from` later than `to` returns `400 invalid_request_error`. Results are ordered newest-first and
scoped to the current workspace.

#### `GET /principals`

| Parameter | Behavior |
| --- | --- |
| `kind` | Optional; must be `user`, `service_account`, or `system`; omitted returns all kinds |

Unknown parameters, invalid `kind` values, and repeated `kind` parameters return
`400 invalid_request_error`.

#### `GET /usage`

| Parameter | Behavior |
| --- | --- |
| `from` | Optional RFC 3339 start timestamp |
| `to` | Optional RFC 3339 end timestamp; when both are present, `from` must be earlier than `to` |

Unknown parameters, repeated `from`/`to`, invalid timestamps, or `from >= to` return
`400 invalid_request_error`.

### Response shapes

All shapes may include the listed `type` discriminator.

#### Workspace

```json
{
  "type": "workspace",
  "id": "ws_...",
  "name": "acme",
  "created_at": "2026-01-01T00:00:00Z",
  "archived_at": null
}
```

Response IDs use prefixed opaque identifiers: Workspace `ws_...`, principal `prin_...`, API key
`key_...`, environment key `envkey_...`, and invitation `invt_...`. The current Workspace id is
never accepted as a path or body field on admin routes.

#### API keys

List and revoke rows:

```json
{
  "type": "api_key",
  "id": "key_...",
  "key_prefix": "ma_key_abc...",
  "scopes": ["workspace_read", "workspace_write"],
  "principal_id": "prin_...",
  "created_at": "2026-01-01T00:00:00Z",
  "revoked_at": null
}
```

`principal_id` is present when the key is attached to a principal. Issued keys additionally include
`workspace_id`, `key` (plaintext, returned once), and omit `created_at`/`revoked_at`.

#### Environment keys

List and revoke rows:

```json
{
  "type": "environment_key",
  "id": "envkey_...",
  "workspace_id": "ws_...",
  "environment_id": "env_...",
  "key_prefix": "ma_env_abc...",
  "scopes": ["environment_work"],
  "created_at": "2026-01-01T00:00:00Z",
  "revoked_at": null
}
```

Issued keys additionally include the plaintext `key` once and omit `created_at`/`revoked_at`.
Deleting a key sets `revoked_at` (already-revoked keys keep their original timestamp).
`launch_request_id` is not part of the environment-key response: launch attribution stays internal
to the launch/credential tables and `worker-status` projection. Launcher credentials
(`ma_lau_...`) are deployment configuration, not Workspace resources, and are not issued, listed,
rotated, or revoked by this API; configure them through `MA_WORKER_LAUNCH_CREDENTIAL_FILE` on the
server (or the development-only inline source) and the launcher's plaintext credential file, and
rotate by updating configuration and rolling the processes.

#### Principals and roles

```json
{
  "type": "principal",
  "id": "prin_...",
  "organization_id": "org_...",
  "workspace_id": "ws_...",
  "kind": "user",
  "display_name": "Alice Example",
  "identity_provider": "https://issuer.example",
  "external_subject": "alice",
  "disabled_at": null,
  "created_at": "2026-01-01T00:00:00Z",
  "roles": ["developer"]
}
```

```json
{
  "type": "principal_role",
  "principal_id": "prin_...",
  "workspace_id": "ws_...",
  "role": "admin",
  "created_at": "2026-01-01T00:00:00Z"
}
```

`DELETE /principals/{principal_id}` is an irreversible disable for non-human principals:
`disabled_at` is set, the principal's credentials stop authenticating, and the disabled principal
is returned. A mapped human principal or a principal with a linked membership is rejected with
`409 conflict_error` and `details.error_code = "use_member_removal"`; callers use
`DELETE /members/{principal_id}`. Disabling a service/system owner requires `AssignOwner` and a
remaining active human owner; disabling the last remaining owner returns `409 conflict_error`.
Removing the last enabled service/system owner role follows the same owner-retention rule.

#### `GET /members` and `DELETE /members/{principal_id}`

`GET /members` lists active human memberships (`removed_at IS NULL`) for the current Workspace:

```json
{
  "type": "workspace_member",
  "user_id": "usr_...",
  "principal_id": "prin_...",
  "display_name": "Alice Example",
  "email": null,
  "roles": ["developer"],
  "status": "active",
  "created_at": "2026-01-01T00:00:00Z",
  "joined_at": "2026-01-01T00:00:00Z"
}
```

Service-account and system principals are excluded. Owners may remove admin/developer/viewer
members; admins may remove developer members only; developer/viewer credentials receive
`403 permission_error`. Human owners are immutable and removal returns `409 conflict_error` with
`details.error_code = "owner_role_immutable"`. Removal disables the human principal, sets
`removed_at` on the membership, revokes principal-bound Workspace API keys, and invalidates pending
invitations created by that member; shared Workspace API keys remain valid until revoked by an
operator. The removed response carries `type`, `user_id`, `principal_id`, `roles`,
`"status": "removed"`, and `removed_at`; it omits `display_name`, `email`, `created_at`, and
`joined_at`.

#### `GET /invitations`, `POST /invitations`, and `DELETE /invitations/{invitation_id}`

`GET /invitations` lists unaccepted/unrevoked invitations visible in the current Workspace with
computed `status` (`pending` or `expired`) and never returns token material:

```json
{
  "type": "invitation",
  "id": "invt_...",
  "workspace_id": "ws_...",
  "role": "developer",
  "created_by_display_name": "Workspace service principal",
  "expires_at": "2026-01-08T00:00:00Z",
  "created_at": "2026-01-01T00:00:00Z",
  "status": "pending",
  "revoked_at": null
}
```

`POST /invitations` accepts `{"role": "owner"|"admin"|"developer"}` and returns an invitation
summary containing `type`, `id`, `workspace_id`, `role`, `expires_at`, `created_at`, and the
one-time plaintext `token` (`Cache-Control: no-store`); only the token's SHA-256 hash is stored, it
expires after 7 days, and it is single-use. The `created_by_display_name`, `status`, and
`revoked_at` fields appear on list and revoke responses, not on creation. An owner may invite
admin/developer once an active human owner exists; an admin may invite developer only; while zero
active human owners exist only owner
bootstrap invitations are allowed (`owner_bootstrap_required` for non-owner creation), and once a
human owner exists owner invitations return `owner_invitation_not_allowed`. Invitation creation is
secret issuance and rejects `Idempotency-Key` with
`details.error_code = "idempotency_not_supported"`.

`DELETE /invitations/{invitation_id}` revokes a pending invitation (owner: owner/admin/developer;
admin: developer only) and returns the revoked summary. Archived Workspaces reject all current
Workspace admin routes, including workspace read/rename/archive, member, and invitation routes, with
`403 permission_error` and `details.error_code = "workspace_archived"` after active credential and
membership validation.

#### Limits

```json
{
  "type": "workspace_limits",
  "workspace_id": "ws_...",
  "requests_per_minute": null,
  "monthly_token_budget": null,
  "max_active_sessions": null,
  "max_active_workers": null,
  "updated_at": null
}
```

`updated_at` is `null` until the workspace has stored limits.

#### Model prices

```json
{
  "type": "model_price",
  "provider_id": "anthropic",
  "model": "claude-sonnet-4-6",
  "input_micros_per_million": 1000000,
  "output_micros_per_million": 2000000,
  "cache_read_micros_per_million": 100000,
  "cache_creation_micros_per_million": 1250000,
  "updated_at": "2026-01-01T00:00:00Z"
}
```

`DELETE` returns `{"type": "model_price_deleted", "provider_id": ..., "model": ...}` and returns
`404 not_found_error` when the item does not exist. Prices are scoped to the current workspace.

#### Usage report

```json
{
  "type": "usage_report",
  "workspace_id": "ws_...",
  "from": "2026-01-01T00:00:00Z",
  "to": "2026-02-01T00:00:00Z",
  "totals": {
    "requests": 1,
    "input_tokens": 10,
    "output_tokens": 5,
    "cache_read_input_tokens": 2,
    "cache_creation_input_tokens": 3,
    "total_tokens": 20,
    "cost_micros": 24
  },
  "by_model": [
    {
      "provider_id": "mock",
      "model": "mock-model",
      "requests": 1,
      "input_tokens": 10,
      "output_tokens": 5,
      "cache_read_input_tokens": 2,
      "cache_creation_input_tokens": 3,
      "total_tokens": 20,
      "cost_micros": 24
    }
  ],
  "by_session": [
    {
      "session_id": "ses_...",
      "requests": 1,
      "input_tokens": 10,
      "output_tokens": 5,
      "cache_read_input_tokens": 2,
      "cache_creation_input_tokens": 3,
      "total_tokens": 20,
      "cost_micros": 24
    }
  ],
  "by_day": [
    {
      "date": "2026-01-01",
      "requests": 1,
      "input_tokens": 10,
      "output_tokens": 5,
      "cache_read_input_tokens": 2,
      "cache_creation_input_tokens": 3,
      "total_tokens": 20,
      "cost_micros": 24
    }
  ]
}
```

`by_session` returns at most the 100 highest-cost sessions in the window, ordered by `cost_micros`
descending then `session_id` ascending. `totals`, `by_model`, and `by_day` are not truncated and
aggregate every ledger row in the window. The legacy completion sentinel session
(`sys:v1/complete`) appears as its own `by_session` row.

#### Harnesses

`GET /harnesses` returns `{"data": [descriptor, ...]}` from the registered harness registry.
Bindings return:

```json
{
  "type": "workspace_harness",
  "workspace_id": "ws_...",
  "harness_id": "native",
  "harness_version": 1
}
```

```json
{
  "type": "agent_harness",
  "agent_id": "agent_...",
  "agent_version": 1,
  "harness_id": "native",
  "harness_version": 1
}
```

#### Environment work (admin read-only)

Work list items use the public work projection with `secret: null`, including `type: "work"`,
`id`, `environment_id`, `state`, `data` (`{"type", "id"}`), `metadata`, timestamps, and `stop`
details. Stats return:

```json
{
  "type": "work_queue_stats",
  "depth": 0,
  "pending": 0,
  "oldest_queued_at": null,
  "workers_polling": null
}
```

`workers_polling` is `null` when no worker has registered for the environment; otherwise it is the
active poller count.

#### Audit log entries

```json
{
  "type": "audit_log_entry",
  "id": 42,
  "workspace_id": "ws_...",
  "actor": "api_key:key_...",
  "action": "agent.create",
  "resource_type": "agent",
  "resource_id": "agent_...",
  "outcome": "success",
  "request_id": "req_...",
  "details": null,
  "principal_id": null,
  "user_id": null,
  "subject_type": null,
  "subject_id": null,
  "execution_identity": null,
  "isolation_action": null,
  "reason": null,
  "created_at": "2026-01-01T00:00:00Z"
}
```

Legacy audit rows retain `outcome` `success`/`failure` and null structured columns. The store
provides `AuthorizationAudit` plus `append_authorization_audit` / `append_authorization_audit_tx`
helpers that write structured rows using `outcome` `allow`/`deny` and populate `principal_id`,
`user_id`, `subject_type`, `subject_id`, `execution_identity` (`worker`, `dream_executor`, or
`scheduler`), `isolation_action` (for example `owner_view`, `break_glass`, `grant.created`,
`grant.revoked`, `owner.transferred`, `owner.claimed`), and `reason` (`owner`, `grant`,
`admin_override`, `break_glass`, or `authorization_revoked`). Runtime authorization paths emit
structured allow/deny rows for the owner-scoped privacy resource paths (sessions, files, memory
stores/memories/versions, dreams, deployments, and deployment runs; see "Authorization audit for
resource reads" above) while other resource write paths continue to write legacy
`success`/`failure` rows. `details` remains supplementary and is never the sole store of
authorization facts. Deployment profile relaxation is recorded in marker metadata and operational
logs, not in this audit log.

## Idempotency-Key

Admin write requests (`POST`, `PUT`, `PATCH`, `DELETE`) support `Idempotency-Key`. Keys are trimmed
and must be 1–255 characters from `A-Z`, `a-z`, `0-9`, and `-._~:`; an empty or whitespace-only
header is ignored, and an invalid key returns `400 invalid_request_error`.

- A repeated key with the same method, path, query, and body hash replays the stored response for
  24 hours.
- Reusing a key with a different request payload returns `409 conflict_error`.
- Idempotency storage is workspace-scoped, and replay still requires the caller to be authorized
  for the admin route.
- Credential issuance routes (`POST /api_keys`, `POST /environments/{environment_id}/keys`, and
  `POST /principals/{principal_id}/api_keys`) reject `Idempotency-Key` with
  `400 invalid_request_error` because secret material is issued once and must not be stored for
  replay. `POST /invitations` likewise rejects `Idempotency-Key` and includes
  `details.error_code = "idempotency_not_supported"` because it is a Runtide extension route.

## CLI mapping

`ma-server api-key`, `ma-server env-key`, and `ma-server workspace` (also available as
`ma-server admin <api-key|env-key|workspace>`) are clients of the canonical Admin API. They read
only `MA_BASE_URL`/`MA_API_KEY` or explicit `--base-url`/`--api-key` flags (no model-provider
`ANTHROPIC_*` fallback), disable redirects, and accept plaintext `http` only for loopback hosts.

| CLI command | Canonical request |
| --- | --- |
| `api-key create [--admin] [--read-only] [--scopes a,b]` | `POST /v1/runtide/admin/api_keys` with `{"scopes": [...]}` computed from the flags |
| `api-key revoke --key-id <id>` | `DELETE /v1/runtide/admin/api_keys/{key_id}` |
| `env-key create --environment-id <id>` | `POST /v1/runtide/admin/environments/{environment_id}/keys` with `{}` |
| `env-key revoke --environment-id <id> --key-id <id>` | `DELETE /v1/runtide/admin/environments/{environment_id}/keys/{key_id}` |
| `workspace get` | `GET /v1/runtide/admin/workspaces` |
| `workspace update-name --name <name>` | `PATCH /v1/runtide/admin/workspaces` with `{"name": ...}` |

`--workspace-id` on these commands is a client-side assertion only. The CLI first calls
`GET /v1/runtide/admin/workspaces`, compares the returned `id` with the flag value, and exits with
an error on a mismatch. The flag is never placed in a request path.

## Removed aliases

The following aliases are no longer registered. There is no compatibility period. A removed path
with no remaining route returns `404 not_found_error`; a method removed from a path that still
serves other methods returns `405 invalid_request_error`.

| Removed method and path | Canonical replacement | Removed response |
| --- | --- | --- |
| `GET /v1/runtide/admin/workspaces/{workspace_id}` | `GET /v1/runtide/admin/workspaces` | 404 |
| `POST /v1/runtide/admin/workspaces/{workspace_id}` | `PATCH /v1/runtide/admin/workspaces` | 404 |
| `PATCH /v1/runtide/admin/workspaces/{workspace_id}` | `PATCH /v1/runtide/admin/workspaces` | 404 |
| `GET/POST /v1/runtide/admin/workspaces/{workspace_id}/api-keys` | `GET/POST /v1/runtide/admin/api_keys` | 404 |
| `DELETE /v1/runtide/admin/workspaces/{workspace_id}/api-keys/{key_id}` | `DELETE /v1/runtide/admin/api_keys/{key_id}` | 404 |
| `GET /v1/runtide/admin/workspaces/{workspace_id}/audit_log` | `GET /v1/runtide/admin/audit_log` | 404 |
| `GET/POST /v1/runtide/admin/workspaces/{workspace_id}/principals` | `GET/POST /v1/runtide/admin/principals` | 404 |
| `DELETE/POST /v1/runtide/admin/workspaces/{workspace_id}/principals/{principal_id}` and `.../disable` | `DELETE /v1/runtide/admin/principals/{principal_id}` | 404 |
| `GET/POST /v1/runtide/admin/workspaces/{workspace_id}/principals/{principal_id}/roles` | `GET/POST /v1/runtide/admin/principals/{principal_id}/roles` | 404 |
| `DELETE/POST .../workspaces/{workspace_id}/principals/{principal_id}/roles/{role}` and `.../revoke` | `DELETE /v1/runtide/admin/principals/{principal_id}/roles/{role}` | 404 |
| `GET/PUT/PATCH /v1/runtide/admin/workspaces/{workspace_id}/limits` | `GET/PUT /v1/runtide/admin/limits` | 404 |
| `POST /v1/runtide/admin/workspaces` | `PATCH /v1/runtide/admin/workspaces` | 405 |
| `PATCH /v1/runtide/admin/limits` | `PUT /v1/runtide/admin/limits` | 405 |
| `POST /v1/runtide/admin/api_keys/{key_id}/revoke` | `DELETE /v1/runtide/admin/api_keys/{key_id}` | 404 |
| `POST /v1/runtide/admin/environments/{environment_id}/keys/{key_id}/revoke` | `DELETE /v1/runtide/admin/environments/{environment_id}/keys/{key_id}` | 404 |
| `POST /v1/runtide/admin/principals/{principal_id}/disable` | `DELETE /v1/runtide/admin/principals/{principal_id}` | 404 |
| `POST /v1/runtide/admin/principals/{principal_id}/roles/{role}/revoke` | `DELETE /v1/runtide/admin/principals/{principal_id}/roles/{role}` | 404 |
| `GET/POST /v1/runtide/admin/service_accounts` | `GET /v1/runtide/admin/principals?kind=service_account` and `POST /v1/runtide/admin/principals` (omit `kind`) | 404 |
| `GET /v1/runtide/admin/usage/cost` | `GET /v1/runtide/admin/usage` | 404 |
| `POST/PUT /v1/runtide/admin/model_prices` | `PUT /v1/runtide/admin/model_prices/{provider_id}/{model}` | 405 |
