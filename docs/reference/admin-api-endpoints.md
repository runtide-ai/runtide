# Admin API endpoint reference

This page is part of the [Runtide Admin API](../admin-api.md) contract. It covers canonical admin
endpoints, request bodies, query whitelists, and response shapes.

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
running transition. `requests_per_minute: 0` blocks every non-admin Workspace API request in each
rate window; `/v1/runtide/admin/**` routes are exempt from the workspace request-rate limit, so
`GET/PUT /limits` stays reachable to restore a positive value or `null` (pre-authentication
throttling and admin RBAC still apply).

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
resource reads" in the [authorization reference](admin-api-authorization.md)) while other resource
write paths continue to write legacy
`success`/`failure` rows. `details` remains supplementary and is never the sole store of
authorization facts. Deployment profile relaxation is recorded in marker metadata and operational
logs, not in this audit log.
