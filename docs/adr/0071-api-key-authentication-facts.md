# ADR 0071: API-key authentication facts for same-request authorization

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0005](0005-storage-secrets-and-migrations.md), [ADR 0008](0008-auth-context-and-workspace-selection.md), [ADR 0014](0014-pre-1.0-release-policy.md), [ADR 0016](0016-tenancy-identity-and-isolation.md), [ADR 0034](0034-pgbouncer-transaction-pooling-and-rls.md), [ADR 0060](0060-workspace-membership-and-workspace-lifecycle.md), [ADR 0064](0064-runtime-authorization-core.md), [ADR 0065](0065-isolation-profiles-and-authorization-audit.md), [ADR 0066](0066-resource-sharing-transfer-claim-and-execution-authorization.md), [`docs/architecture.md`](../architecture.md), [`docs/design/authorization-core.md`](../design/authorization-core.md), [`docs/design/identity-workspace-membership.md`](../design/identity-workspace-membership.md)

## Context

Every authenticated human or Workspace API-key request builds a request subject context at
request entry: the primary principal, the `workspace_members` effective subject for active human
members, the Workspace role, credential scopes, and optional break-glass context.

OIDC authentication already validates the enabled `kind = "user"` principal and its active
Workspace membership in the same request, and request authorization reuses those facts with the
deterministic global user id. The Workspace API-key path did not have equivalent facts: the
pre-context security-definer lookup `runtide_authenticate_api_key(bytea)`
(migration `0014`) returned only the key id, Workspace id, scopes, bound principal id, and highest
Workspace role. Request authorization then issued a second workspace-scoped query against
`principals` and `workspace_memberships` to resolve the principal kind, membership removal state,
human activity, and canonical unbound principal id. Every privacy API-key request therefore spent
two database lookups on authentication and request-entry authorization before handler work.

`runtide_authenticate_api_key(bytea)` is already a `SECURITY DEFINER` pre-context helper owned by
the migration role with a fixed `search_path` and executor grants limited to the migration owner
and, when present, `runtide_app`. It returns only non-secret routing and principal metadata.

## Decision

Migration `0066_authenticate_api_key_identity.sql` replaces `runtide_authenticate_api_key(bytea)`
with a function that keeps its parameter type, volatility, `SECURITY DEFINER` owner, fixed
`search_path = public, pg_temp`, and executor grants, and returns the existing five output columns
first followed by:

- `workspace_archived` — whether the key's Workspace has `archived_at`;
- `principal_kind` — the bound principal's stored `principals.kind`;
- `principal_user_id` — the linked `workspace_memberships.user_id`, when present;
- `membership_removed_at` — the linked `workspace_memberships.removed_at`, when present;
- `principal_workspace_matched` — whether the bound principal's `workspace_id` equals the key's
  Workspace.

The function continues to exclude revoked keys, disabled principals, and keys whose principal
belongs to a different Workspace. PostgreSQL cannot change a function's return type in place, so
the append-only migration drops and recreates the function; an old binary selecting the original
five columns keeps working because the columns are appended in order.

`ma-store` decodes the row into one typed `ApiKeyAuthentication` value containing the
`AuthContext`, the Workspace archive flag, and `ApiKeySubjectFacts`. The authentication middleware
carries that value through a typed same-request `AuthenticatedRequest` and hands the API-key
subject facts to request-entry authorization; it no longer queries `principals` or
`workspace_memberships` for API-key request authorization.

Authorization validates the authenticated facts with the prior observable contract:

- a principal whose `workspace_id` is missing or differs from the key's Workspace is rejected with
  `403 permission_error` message `credential principal is no longer active`;
- a `kind = "user"` principal whose membership row is missing or whose `removed_at` is set is
  rejected with `403 permission_error` message `workspace membership is not active`;
- a disabled principal or revoked key never authenticates and returns `401 authentication_error`;
- an archived Workspace still fails with `403 permission_error` and
  `details.error_code = "workspace_archived"` before request authorization runs;
- role and scope checks, cross-Workspace `404` masking, grant evaluation, audit, and RLS behavior
  are unchanged.

The facts are derived only from the authenticated key lookup, stay confined to the same request,
and are never placed in headers, responses, logs, or global state. Admin and capability routes
continue to skip privacy subject construction. The OIDC, environment-key, and session-token paths
are unchanged.

## Consequences

- API-key authentication and request-entry authorization share one pre-context query per
  request. No authorization decision is cached, so key revocation, member removal, principal
  disablement, role changes, grant revocation, and Workspace archival take effect on the next
  request. An in-flight request observes one statement snapshot for both authentication and
  principal facts instead of two separate reads.
- Adding a new authorization fact for Workspace API keys extends the authentication function,
  row decode, and `ApiKeySubjectFacts` together rather than reintroducing a second lookup.
- The Workspace API key function keeps the same security attributes and executor grants; no new
  table, column, RLS policy, or direct application-role privilege is introduced.
- Out of scope: changing the OIDC lane, caching authentication or authorization facts, changing
  error/audit/RLS/wire semantics, moving facts into `AuthContext` or request headers, and removing
  the `GET /v1/runtide/context` principal/Workspace projection query (which builds the context
  response body rather than request authorization facts).

## Rejected alternatives

- **Keep the second workspace-scoped lookup.** It preserves the status quo but adds a round trip
  to every API-key privacy request for facts the pre-context authentication lookup already reads.
- **Cache authentication or authorization facts with a TTL.** A cache would delay revocation,
  member removal, disablement, archive, and role updates and would introduce cross-request state
  and invalidation races. The existing contract requires the next request to observe them.
- **Extend `AuthContext` or pass facts through headers/extensions from outside middleware.**
  `AuthContext` is a serialized domain boundary, and request headers are caller-controlled; facts
  must stay a request-local server type produced by authentication.
- **Denormalize role/membership/archive facts onto `api_keys`.** That duplicates mutable state
  from `principal_roles`, `workspace_memberships`, and `workspaces` and creates drift across
  member removal, role changes, and archive transactions.
- **Create a new function name or change the parameter type.** It would require a compatibility
  path for existing callers and grants; appending output columns to the existing signature keeps
  the old binary's projection working while eliminating the second query.
