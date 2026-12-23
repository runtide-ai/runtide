# ADR 0008: Auth context, workspace selection, management surface, and migration runner

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0002](0002-wire-contract-and-conventions.md), [ADR 0003](0003-tenancy-and-auth.md), [ADR 0004](0004-events-and-state.md), [ADR 0005](0005-storage-secrets-and-migrations.md), [ADR 0001](0001-official-worker-compatibility.md)
- **Amended by**: [ADR 0009](0009-provisioning-and-clarifications.md) (workspace and API-key provisioning ownership), [ADR 0010](0010-credential-dispatch-and-idempotency.md) (identity types, route matrix, extractor ownership), [ADR 0060](0060-workspace-membership-and-workspace-lifecycle.md) (human OIDC identity, multi-workspace selection, user-level routes, and context)
- **Implementation note**: The historical `RequireWorkspaceApiKey`, `RequireEnvironmentKey`, and `RequireSessionToken` extractor names have evolved into credential-prefix and route-family dispatch in `crates/ma-server/src/middleware/auth.rs`; the decision body is retained as accepted history.

## Context

Initial control-plane implementation exposed four contract gaps in the accepted ADRs:

1. ADR 0002 allowed `anthropic-workspace-id` to select among workspaces for a multi-workspace
   credential, but ADR 0003 defines every initial credential as single-workspace, and the error
   for a mismatched or unknown header was unspecified.
2. ADR 0003 named `AuthContext { workspace_id, principal, scopes }` without defining scope values,
   extractor boundaries, or where the types live; its session-token entry said "send events"
   while ADR 0004 restricts worker appends to tool-result events.
3. ADR 0001 called environment key issuance "an operator command", while ADR 0003 and the roadmap
   required an authenticated admin API plus a CLI, without naming the path prefix or auth scope.
4. ADR 0005 requires migrations to run as a separate pre-rollout step with a startup schema-version
   check, while the scaffold's `ma-server` always migrated at startup and `/readyz` only checked
   connectivity.

## Decision

### Workspace selection

- Every initial credential is bound to exactly one workspace. `anthropic-workspace-id` is
  optional; when present it must equal the credential's bound workspace. An unknown workspace or a
  mismatch returns `404 not_found_error` (no existence leak). Multi-workspace credentials are a
  future additive capability; they do not change this rule until a new ADR defines grants.

### Auth context and extractors

- Identity types live in `ma-domain::identity` as plain data (no I/O): `WorkspaceId`, `Principal`,
  `Scope`, and `AuthContext { workspace_id, principal, scopes }`.
- Scope values are an enum: `WorkspaceRead`, `WorkspaceWrite`, `WorkspaceAdmin`, `EnvironmentWork`,
  `SessionClaimed`. Bindings are attached to the context: environment keys carry `environment_id`;
  session tokens carry `session_id` and `work_id`.
- Credentials map to scopes as follows: a workspace API key has `WorkspaceRead` and
  `WorkspaceWrite` by default, and `WorkspaceAdmin` only when issued as an admin key; an
  environment service key has only `EnvironmentWork` for its environment; a session token has
  only `SessionClaimed` for its session and work item.
- `ma-server::auth` owns three extractors and no handler parses credentials directly:
  1. `RequireWorkspaceApiKey` for `/v1/**` client routes — `x-api-key` or Bearer `ma_key_...`.
  2. `RequireEnvironmentKey` for `/v1/environments/{environment_id}/work/**` — Bearer `ma_env_...`
     bound to the path's environment.
  3. `RequireSessionToken` for session-scoped routes reached by workers — claim-bound token from
     the work secret.
- **Correction to ADR 0003:** a session token may append only `user.tool_result` and
  `user.custom_tool_result` events for the claimed session (matching ADR 0004). It may list and
  stream events, read declared skills and attached files, and access attached memory stores per
  their declared access mode. It cannot append assistant or lifecycle events.

### Management extension surface

- Runtide-only management routes live under `/v1/runtide/admin/**` and are authenticated with a
  `WorkspaceAdmin` workspace API key. They never change the shape of official `/v1` routes.
- Environment service keys are managed at
  `POST /v1/runtide/admin/environments/{environment_id}/keys` (returns the key ID and plaintext
  once) and `DELETE /v1/runtide/admin/environments/{environment_id}/keys/{key_id}` (revoke).
  Rotation is create-then-revoke. Each action appends an audit record.
- The server CLI command is a client of this admin API (not direct database access), so API and
  CLI share one code path and one authorization model.

### Migration runner

- `ma-server migrate` connects, applies pending migrations, and exits. Production rollouts run it
  before starting serving instances.
- The serving process never migrates unless `MA_AUTO_MIGRATE=true` (default `false`; development
  convenience only, documented in `.env.example`).
- `/readyz` requires a successful database ping and a schema at least as new as the latest known
  migration; otherwise it returns `503 api_error` and the server is not routed traffic.
- Idempotency records are workspace-scoped (`workspace_id, key, method, path` primary key) via
  migration `0002`, satisfying ADR 0005's workspace-ownership rule.

## Consequences

- ADR 0001's issuance wording is clarified: the CLI wraps the authenticated admin extension API.
- ADR 0003's session-token wording is narrowed to tool-result appends by this ADR.
- ADR 0005's local auto-migration exception is implemented as `MA_AUTO_MIGRATE=true`, default off.
- The control-plane foundation implements the identity types and `RequireWorkspaceApiKey`; the worker protocol milestone implements
  `RequireEnvironmentKey`, `RequireSessionToken`, the admin extension routes, and the CLI wrapper
  for environment service keys (see ADR 0010 for the route-to-extractor matrix).
