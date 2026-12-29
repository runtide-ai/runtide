# Admin API authorization reference

This page is part of the [Runtide Admin API](../admin-api.md) contract. It covers deployment
isolation profile administration, break-glass requests, authorization audit for resource reads,
resource sharing/transfer/claim, and session effective tools.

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
override/break-glass access remains possible and is reported separately), `sharing`
(see [Resource sharing, transfer, and claim](#resource-sharing-transfer-and-claim)), and
`extensions` (the extension-tier overview, currently `tunnels` with `tier`, `enabled`, and
`data_plane`). Owner-scoped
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
errors. See [`upgrade.md`](../upgrade.md) for the two-step rollout and [`compatibility.md`](../compatibility.md)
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
