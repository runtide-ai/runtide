# ADR 0016: Organization, principal, RBAC, and PostgreSQL RLS

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0003](0003-tenancy-and-auth.md), [ADR 0008](0008-auth-context-and-workspace-selection.md), [ADR 0010](0010-credential-dispatch-and-idempotency.md)
- **Amended by**: [ADR 0023](0023-oidc-jwt-verification-backed-by-jsonwebtoken.md) (OIDC JWT verification implemented; SAML/SSO remains deferred), [ADR 0034](0034-pgbouncer-transaction-pooling-and-rls.md) (PgBouncer transaction-pooler mode with `statement_cache_capacity(0)`, transaction-local `set_config(..., true)` via `begin_scoped_tx`/`scoped_conn`, and dedicated `MA_DATABASE_LISTEN_URL`), [ADR 0060](0060-workspace-membership-and-workspace-lifecycle.md) (global users, workspace memberships, invitations, and owner invariants; Organization remains internal)

## Context

Runtide currently has workspace-scoped resources and three capability credential families:
workspace API keys (`ma_key_...`), environment keys (`ma_env_...`), and claim-bound session tokens
(`ma_st_...`). `api_keys.principal_id` is reserved but principal/role tables, organization
hierarchy, and database-level RLS are not implemented. Retrofitting identity ownership and
physical tenant enforcement after resources/audit logs accumulate is expensive.

## Decision

### Tenancy model

- The hierarchy is **Organization → Workspace → Principal → Resource**.
- Workspaces remain the resource isolation boundary and public Managed Agents resources remain
  workspace-scoped. Existing prefixed text IDs (for example `ws_...`) are retained; no migration
  to UUID IDs is performed.
- An organization may own one or more workspaces. Existing deployments get a default organization
  and an organization owner during an additive migration.
- Primary deployment keeps a shared PostgreSQL database with `workspace_id` on every
  workspace-owned table. Per-tenant databases/schemas are not implemented in v1; routing fields
  (`storage_mode`, `home_region`, `storage_region`) are reserved for a future migration path.

### PostgreSQL RLS

- Production schema enables and forces RLS on every workspace-owned table.
- The application database role is not a table owner/superuser and cannot bypass RLS. Each
  request/transaction sets `app.workspace_id` with `set_config(..., true)`; pooled connections never
  retain a previous tenant context.
- Queries still explicitly filter by `workspace_id`. Background/maintenance and admin cross-tenant
  operations use a separate, narrowly authorized database role.
- RLS policies are tested with two workspaces across reads, writes, joins, and background jobs.

### Principals and authorization

- Add a `principals` table with `kind` in `user`, `service_account`, and `system`; API keys reference
  a principal and never act as a user identity by themselves. Existing workspace keys migrate to a
  synthetic per-workspace service principal without invalidating key hashes.
- Keep the existing `ma_key_`, `ma_env_`, and `ma_st_` credential prefixes and wire behavior for
  compatibility. A future key prefix/version may be introduced additively, but existing keys remain
  valid until revoked.
- Define RBAC roles **Owner**, **Admin**, **Developer**, and **Viewer**, with resource/action
  permissions (for example `agent:read`, `session:interrupt`, `credential:rotate`). Existing API-key
  scopes remain coarse capability limits and cannot exceed the principal's role.
- `credential:read` grants only redacted metadata; it never grants plaintext secret access.
- OIDC/SAML/SSO is additive and deferred. Principal records reserve `identity_provider` and
  `external_subject` mapping fields; authorization checks use internal principal/role IDs, not
  provider-specific claims.
- Environment keys and session tokens remain special capability credentials bound to an
  environment/session; they are not converted into user principals.

## Consequences

- Existing API keys keep working; migration backfills principals/roles and adds organization
  ownership before enforcements are turned on.
- RLS requires database role setup, transaction-local context, and separate background roles;
  application-only workspace filtering is no longer the sole isolation boundary.
- RBAC enforcement touches middleware, admin routes, audit actor references, and resource
  ownership. OIDC provider selection remains replaceable.
- Per-tenant physical database isolation remains out of scope until a workspace-to-cluster routing
  and migration design is approved.

## Rejected alternatives

- **Per-tenant database immediately.** Operational, migration, and connection-management cost is
  too high for the current deployment scope.
- **Treating API keys as user identities.** Prevents multiple keys per user/service account,
  clean revocation, attribution, and later SSO.
- **Changing `ma_key_...` to a new live/test prefix.** Breaks existing clients, fixtures, and
  compatibility contracts without a versioned migration.
- **Adding UUID columns and rewriting all IDs.** No security or functional benefit; breaks existing
  public identifiers.
