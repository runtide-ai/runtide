# ADR 0003: Tenancy, credentials, and capabilities

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0001](0001-official-worker-compatibility.md), [ADR 0002](0002-wire-contract-and-conventions.md)
- **Amended by**: [ADR 0008](0008-auth-context-and-workspace-selection.md) (scope definitions, extractors, session-token appends, management surface), [ADR 0010](0010-credential-dispatch-and-idempotency.md) (credential formats, identity types, route matrix), [ADR 0016](0016-tenancy-identity-and-isolation.md) (organization hierarchy, principals, RBAC, RLS)

## Context

The service targets production multi-workspace deployments. Tenancy and credential scoping are
schema- and middleware-level decisions: retrofitting workspace isolation or a capability model later
requires rewriting every query and authorization path. The self-hosted worker protocol also
requires a strict split between the environment key, the per-claim session token, and workspace API
keys.

## Decision

### Workspaces

- Every workspace-owned table carries a non-null `workspace_id`; every query filters by the
  authenticated workspace. Cross-workspace access returns `404 not_found_error` (no existence
  leak). A single-workspace deployment is simply a deployment with one workspace.
- Workspace IDs are prefixed opaque IDs; internal code uses a typed `WorkspaceId`, never a bare
  string.

### Credentials

| Credential | Form | Scope | Storage |
|---|---|---|---|
| Workspace API key | `ma_key_...`, sent as `x-api-key` (or Bearer) | One workspace; resource permissions | SHA-256 hash, lookup prefix, never plaintext |
| Environment service key | `ma_env_...`, sent as Bearer | Exactly one environment, only its `/work/**` routes | SHA-256 hash; revocable; rotation creates a new key |
| Session token (`sessions_token`) | Claim-bound bearer delivered in the work secret | Claimed session only: retrieve session; list/stream/send events; read declared skills; read attached files; access attached memory stores per declared access mode; work heartbeat/stop | Signed/hashed claim binding, rotated on every reclaim |

- Environment service keys cannot call session, agent, or resource APIs. Session tokens cannot list
  or upload files, read another session or resource, or use model/MCP credentials.
- Claim rotation invalidates the previous session token for event writes immediately; the stale
  owner receives `412 Precondition Failed` and must abort.
- All credentials are compared in constant time, never logged, and are shown in plaintext only at
  issuance.
- Environment keys are issued through the management surface (an authenticated admin API under an
  extension path plus a server CLI command) and audited. They never enter the public
  Managed Agents wire shapes.
- Audit records capture actor, workspace, action, resource, outcome, and request ID for credential
  lifecycle and administrative changes.

### Futures

OIDC/SSO login, RBAC roles, service accounts, and quotas are additive. Schemas reserve principal
identity and workspace fields now; the authorization layer is a single middleware that later fans
out to role checks.

## Consequences

- Every new table, query, and route must prove workspace isolation with a test.
- Middleware authenticates one principal and produces one `AuthContext { workspace_id, principal,
  scopes }`; handlers never parse credentials themselves.
- Worker routes live behind a separate extractor enforcing environment scope; session-scoped routes
  accept the session token only for the claimed session.

## Rejected alternatives

- **Single-workspace schema with later migration.** Cheapest now, most expensive later; rejected
  for a multi-workspace product.
- **Reusing workspace API keys for workers.** A compromised worker would gain full workspace
  access; the environment and session capability layers isolate blast radius.
- **Storing plaintext tokens.** Not acceptable for production deployments.
