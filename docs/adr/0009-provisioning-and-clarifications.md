# ADR 0009: Provisioning, sandbox admission, and SSE resume contract

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0003](0003-tenancy-and-auth.md), [ADR 0004](0004-events-and-state.md), [ADR 0006](0006-deployment-and-sandbox-isolation.md), [ADR 0007](0007-compatibility-acceptance-and-release.md), [ADR 0008](0008-auth-context-and-workspace-selection.md)
- **Amends**: [ADR 0006](0006-deployment-and-sandbox-isolation.md) (strict sandbox admission), [ADR 0008](0008-auth-context-and-workspace-selection.md) (provisioning ownership)
- **Amended by**: [ADR 0010](0010-credential-dispatch-and-idempotency.md) (credential formats, extractor ownership, workspace admin scope, idempotency claim protocol), [ADR 0014](0014-pre-1.0-release-policy.md) (Tier 2 SDK release gate deferred before 1.0), [ADR 0032](0032-tier2-compatibility-and-upstream-drift.md) (Tier 2 SDK release gate implemented; scheduled upstream drift implemented as a weekly/manual workflow), [ADR 0060](0060-workspace-membership-and-workspace-lifecycle.md) (bootstrap canonical owner topology and HTTP workspace lifecycle)
- **Implementation note**: The historical `RequireWorkspaceApiKey`, `RequireEnvironmentKey`, and `RequireSessionToken` extractor names have evolved into credential-prefix and route-family dispatch in `crates/ma-server/src/middleware/auth.rs`; the decision body is retained as accepted history.

## Context

Design review identified no defined way to provision the first workspace and workspace API
key, yet every `/v1/**` route and every admin route depends on one. It also found: ADR 0006 allowed
a warning override for the local sandbox while AGENTS/roadmap refused it; ADR 0004 pointed at
`docs/compatibility.md` for the SSE resume extension that document did not describe; and the
roadmap ran the official worker matrix only before releases while ADR 0007 required it on every PR
and release.

## Decision

### Workspace and API-key provisioning

- The control-plane schema adds two tables:
  - `workspaces(id text primary key, name text not null unique, created_at timestamptz not null)`.
  - `api_keys(id text primary key, workspace_id text not null references workspaces(id),
    principal_id text null, key_prefix text not null, key_hash bytea not null, scopes text[] not
    null, created_at timestamptz not null, revoked_at timestamptz null)`. `principal_id` is reserved
    for future OIDC/RBAC principals. `key_prefix` is a short lookup fragment; verification hashes
    the presented key with SHA-256 and compares in constant time.
- Key format: `ma_key_` followed by 43 base64url characters (256 random bits). Default scope set is
  `WorkspaceRead` + `WorkspaceWrite`; `--admin` adds `WorkspaceAdmin`. Plaintext is printed once at
  issuance and never stored or logged.
- Bootstrap path: `ma-server bootstrap --workspace-name <name> [--admin]` connects to Postgres
  directly, requires the schema to be at the latest migration (`ma-server migrate` runs first),
  creates the workspace if absent, issues one key, prints the plaintext key once to stdout, and
  writes an audit record. This direct-database command is the root-of-trust provisioning path;
  there is no prior admin credential to call an API with.
- Ongoing lifecycle management: `/v1/runtide/admin/api_keys` (create/revoke),
  `/v1/runtide/admin/workspaces` (read/update the authenticated workspace), and the
  environment-key routes from ADR 0008, authenticated with a `WorkspaceAdmin` key; CLI wrappers
  for these routes call the HTTP API. Workspace creation and cross-workspace operations remain
  operator-only through the bootstrap CLI (see ADR 0010). Bootstrap remains the way to obtain
  the first admin key.
- Test fixtures use a shared `ma-store` provisioning helper (which wraps the same hashing and
  table writes), never ad-hoc SQL inserts. The control-plane foundation owns the schema, hashing/verification, bootstrap
  command, identity types, and `RequireWorkspaceApiKey`; the worker protocol milestone owns `RequireEnvironmentKey`,
  `RequireSessionToken`, and the admin extension routes (ADR 0010).

### Sandbox admission (supersedes ADR 0006's override)

- Production refuses the local subprocess sandbox with no override. The local sandbox is allowed
  only when the worker deployment profile is explicitly `development`
  (`MA_DEPLOYMENT_PROFILE=development`); the profile defaults to `production`, which refuses
  `MA_SANDBOX_PROVIDER=local` at admission.

### SSE resume extension

- The session event stream implements the resume extension on session and thread event streams: `?replay=1` replays the
  persisted log from the beginning before tailing, and `Last-Event-ID: <seq>` replays events with
  `seq` greater than the header value. Without either, the default behavior is unchanged: only
  events emitted after the stream opens. The extension is documented in
  `docs/compatibility.md` under the planned contract before implementation.

### Acceptance cadence

- Official worker acceptance (Python/TypeScript/Go `EnvironmentWorker` and `ant` CLI) joins the
  Tier 1 client SDKs as a required gate on every PR and every release, matching ADR 0007. Tier 2
  SDKs (C#, Ruby, PHP) remain release gates.

### Test environment reads

- Production code reads `std::env::var` only in typed config modules. Database tests may read their
  required test variables (`MA_DATABASE_URL`, `DATABASE_URL`) with a file-level
  `clippy::disallowed_methods` allow.

## Consequences

- Initial control-plane acceptance can obtain a workspace and API key without undocumented database surgery.
- Local sandbox use in production has one unambiguous answer: refused.
- The SSE resume extension has a recorded contract before session streaming begins.
- Worker compatibility and roadmap cadence match.

## Rejected alternatives

- **Creating workspaces only through admin HTTP routes.** Infinite regress: no admin key exists on
  a fresh database.
- **Bootstrap by manually inserting rows.** Duplicates hashing rules and bypasses audit.
- **A warning override for the local sandbox.** A warning is too easy to miss for an isolation
  boundary; explicit development profile is required.
