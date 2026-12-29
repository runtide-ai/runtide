# Runtide Admin API

This document is the normative contract for the Runtide self-hosted admin REST API. It covers the
API's scope, authentication and workspace rules, JSON/error envelope, naming and method
conventions, idempotency behavior, CLI mappings, and the aliases that have been removed. The
[authorization reference](reference/admin-api-authorization.md) covers deployment isolation
profiles, break-glass, authorization audit, resource sharing/transfer/claim, and session effective
tools; the [endpoint reference](reference/admin-api-endpoints.md) covers canonical endpoints,
request bodies, query whitelists, and response shapes.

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

## Reference pages

- [Admin API authorization reference](reference/admin-api-authorization.md): deployment isolation
  profile administration, break-glass requests, authorization audit for resource reads, resource
  sharing/transfer/claim, and session effective tools.
- [Admin API endpoint reference](reference/admin-api-endpoints.md): canonical endpoints, request
  bodies, query whitelists, and response shapes.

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
| 429 | `rate_limit_error` | Workspace rate limit exceeded on non-admin Workspace routes |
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

## Idempotency-Key

Admin write requests (`POST`, `PUT`, `PATCH`, `DELETE`) support `Idempotency-Key`. Keys are trimmed
and must be 1–255 characters from `A-Z`, `a-z`, `0-9`, and `-._~:`; an empty or whitespace-only
header is ignored, and an invalid key returns `400 invalid_request_error`.

- A repeated key with the same method, path, query, and body hash replays the stored response for
  24 hours. Empty `204 No Content` responses are stored and replayed with an empty body.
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
