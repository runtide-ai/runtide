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
| `/v1/runtide/admin/principals*` | `workspace_admin` | `PrincipalManage` for list/create/disable/principal API keys; `RoleManage` for role list/grant/revoke; `AssignOwner` to grant or revoke `owner`, create an owner principal, mint an owner key, or disable an owner |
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
| `POST /invitations` | `{"role": "owner"\|"admin"\|"developer"}` | none | issued `invitation` (includes plaintext `token` once) |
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
  "max_active_sessions": 10
}
```

`PUT` is a full-row replacement: every field omitted from the body, or explicitly `null`, is stored
as `null` (unlimited/unset). Values, when present, must be zero or greater. Unknown fields are
rejected. Returning the record reports the stored values and `updated_at`.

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
operator. The removed response carries the same fields with `"status": "removed"` and `"removed_at"`.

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

`POST /invitations` accepts `{"role": "owner"|"admin"|"developer"}` and returns the invitation plus
one-time plaintext `token` (`Cache-Control: no-store`); only its SHA-256 hash is stored, it expires
after 7 days, and it is single-use. An owner may invite admin/developer once an active human owner
exists; an admin may invite developer only; while zero active human owners exist only owner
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

The legacy completion sentinel session (`sys:v1/complete`) appears as its own `by_session` row.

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
  "created_at": "2026-01-01T00:00:00Z"
}
```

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
