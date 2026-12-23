# ADR 0060: Workspace identity, membership, invitations, and lifecycle

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0003](0003-tenancy-and-auth.md), [ADR 0008](0008-auth-context-and-workspace-selection.md), [ADR 0009](0009-provisioning-and-clarifications.md), [ADR 0010](0010-credential-dispatch-and-idempotency.md), [ADR 0016](0016-tenancy-identity-and-isolation.md), [ADR 0023](0023-oidc-jwt-verification-backed-by-jsonwebtoken.md), [ADR 0034](0034-pgbouncer-transaction-pooling-and-rls.md), [identity/workspace membership design](../design/identity-workspace-membership.md), [identity/workspace auth contract](../design/identity-workspace-auth-contract.md)
- **Amends**: [ADR 0008](0008-auth-context-and-workspace-selection.md) (human OIDC multi-workspace selection, user-level auth lane, context), [ADR 0009](0009-provisioning-and-clarifications.md) (bootstrap owner topology and HTTP workspace lifecycle), [ADR 0010](0010-credential-dispatch-and-idempotency.md) (workspace creation and user-level routes), [ADR 0016](0016-tenancy-identity-and-isolation.md) (global users, memberships, invitations, human RBAC), [ADR 0023](0023-oidc-jwt-verification-backed-by-jsonwebtoken.md) (issuer normalization and claim scope), [ADR 0034](0034-pgbouncer-transaction-pooling-and-rls.md) (global identity functions and retired JIT helper)
- **Amended by**: none

## Context

Runtide already owns:

- `organizations`, `workspaces`, `principals`, `principal_roles`, workspace and environment API
  keys, and OIDC JWT verification backed by `jsonwebtoken`;
- Workspace-scoped RLS and credential families for workspace API keys, environment service keys,
  and claim-bound session tokens;
- a bootstrap command that creates a workspace, a canonical workspace service principal, and a
  workspace API key;
- an Admin API that manages the current workspace.

However, human collaboration is not closed:

- the current OIDC path provisions a `kind=user` workspace principal as a viewer on first login,
  which silently couples a person to one workspace and creates access without an explicit
  invitation or membership;
- there is no global user/identity model, workspace membership, invitation, multi-workspace
  switching contract, or `GET /v1/runtide/context`;
- workspace creation exists only through the operator bootstrap CLI; the Admin API can only read
  and rename the current workspace;
- principals are workspace-scoped, so the same OIDC subject cannot cleanly belong to multiple
  workspaces with independent membership history and role changes;
- the first human owner path and the owner invariant are not defined;
- archiving a workspace and serving existing in-flight claims have no defined contract.

The identity/workspace membership design at [`docs/design/identity-workspace-membership.md`](../design/identity-workspace-membership.md)
converges the backend identity and workspace-membership model. This ADR freezes the decisions
that affect authentication, authorization, schema/migrations, concurrency, and compatibility.
Implementation-level fixtures, table recipes, and test cases remain in the linked design.

## Decision

### 1. Tenancy and identity hierarchy

- **Workspace remains the only enforced tenant isolation boundary in this phase.** Every
  workspace-owned resource table other than the `workspaces` root carries `workspace_id` and
  RLS; the `workspaces` root gains `archived_at` only and is not given FORCE RLS by this decision.
  Organization stays an internal grouping field; this decision does not add Organization management
  endpoints or make Organization a second auth boundary.
- Add global `users` and `user_identities` models:
  - `user_identities` maps verified `(issuer, subject)` to one global `user_id`;
  - a global user is not by itself authorized to access any Workspace;
  - a human access grant is an active row in `workspace_memberships`, which links
    `workspace_id`, `user_id`, the current `kind=user` `principal_id`, and
    `created_at`/`joined_at`/`removed_at`.
- Roles remain stored only in `principal_roles`. `workspace_memberships` has no role column.
  Human roles are associated with the membership's active human principal; service-account and
  system principals do not require memberships.
- A human `principal` has `kind=user` and an OIDC identity mapping; its active membership links
  it to the global user and Workspace. Removal disables that principal and deactivates the
  membership; re-invitation reactivates the membership row and creates a new active human
  principal while keeping the old principal disabled for audit.
- `service_account` and `system` principals remain machine/system identities. They never become
  human members and are not counted as human owners.
- OIDC email/display metadata is display-only; identity keys and authorization never use email.

### 2. OIDC human authentication and authorization lanes

- A verified OIDC bearer resolves through `user_identities` to a global user. First login creates
  only the global user and identity mapping; it does **not** create a Workspace, membership, or
  viewer principal.
- Issuer and subject use one documented ASCII-safe normalization (reject ASCII control characters,
  trim ASCII space, strip trailing `/` from issuer, reject empty) at config load, verification,
  admin creation, and migration backfill. The derived user id is `usr_` plus the first 32 lowercase
  hex characters of SHA-256 over the UTF-8 bytes
  `"runtide/user/v1" + 0x00 + issuer + 0x00 + subject`; runtime resolution always reads the stored
  identity mapping and must fail rather than silently merge a derived-id collision or an orphan
  user row.
- Two route lanes are explicit:
  1. **User-level lane** (no Workspace selection required): verified OIDC human identity for
     Workspace list/create and invitation lookup/accept. Workspace API keys and other non-human
     credentials are rejected with `403 human_identity_required`. No Workspace id is fabricated
     for these routes.
  2. **Workspace-selected lane**: human OIDC requests must resolve one active accessible
     Workspace/membership; workspace-bound credentials keep their existing single-workspace
     binding.
- A client-supplied Workspace selector is non-authorizing input. For human OIDC, the selector
  transport is the Runtide extension header `x-runtide-workspace-id` (the concrete transport
  for a client session is outside this backend ADR); a selector overrides an OIDC default
  workspace claim, and a configured OIDC workspace claim may supply the default when no selector
  is present. The existing `anthropic-workspace-id` header is **never a selector**; for human
  OIDC it is only an assertion that must equal the final selected Workspace. The server
  validates the selection against the authenticated user's active membership on every request.
  Missing selection yields `400 workspace_selection_required`; unknown/non-member selection
  yields `403 workspace_not_accessible`; archived selection yields `403 workspace_archived`
  after the membership/credential check. A human OIDC `anthropic-workspace-id` mismatch returns
  `403 workspace_not_accessible`; workspace-bound API keys retain their existing mismatch rule
  (`404 not_found_error`).
- `auth_source` is exactly `oidc` for OIDC human requests or `workspace_api_key` for Workspace
  API keys; there is no `oidc_session` value in this phase. Environment and session tokens are denied
  at `/v1/runtide/context` with `403 context_credential_required`.
- OIDC roles claims do not grant workspace roles. `principal_roles` is the only role source.
- User-level routes and secret-issuance invitation creation
  (`POST /v1/runtide/admin/invitations`) reject `Idempotency-Key` with
  `details.error_code = "idempotency_not_supported"`; user-level routes are rate-limited per
  global `user_id` with a bounded per-replica in-memory bucket (429 with `Retry-After`).
  Pre-auth/IP limiting remains. Non-admin `/v1/runtide/**` routes (including user-level and
  runtime-extension routes) require the Managed Agents beta header and keep existing
  `anthropic-version` validation when present; `/v1/runtide/admin/**` and the existing worker-only
  `POST /v1/runtide/session-resources/{resource_id}/git-credential` route keep their existing
  header contracts.
- Runtime OIDC JIT provisioning is retired: `runtide_oidc_principal(...)` is dropped, its
  application EXECUTE is revoked, and resolution uses the new non-provisioning security-definer
  function. Coordinated migration/server cutover is required and mixed-version JIT behavior is
  explicitly unsupported.

### 3. Workspace roles, owners, and bootstrap

- Existing roles remain `owner`, `admin`, `developer`, and `viewer`; `principal_roles` remains
  authoritative. Product labeling may alias `developer` as member, but the wire/value stays
  `developer`.
- Human owner membership/role is immutable in this phase: an active human owner cannot be removed,
  disabled, or demoted, and human owner role grant/revoke is rejected
  (`owner_role_immutable`). Owner transfer and self-leave are deferred.
- The owner guard counts only active human owners: an active `workspace_memberships` row joined to
  an active `kind=user` principal and an `owner` role. Service/system owner principals never
  satisfy this invariant. A legacy/migrated Workspace may temporarily have active human members
  and zero human owners (old JIT viewers); this zero-owner state is allowed and recoverable via the
  first-human-owner bootstrap invitation. Once an active human owner exists, it cannot be reduced
  to zero.
- `ma-server bootstrap` and `POST /v1/runtide/workspaces` create the same canonical Workspace
  service principal, with deterministic id `prin_` + md5(`workspace:<workspace_id>`) and the
  owner role. `bootstrap --admin` makes the API key issued by that bootstrap invocation
  additionally carry the `WorkspaceAdmin` scope; non-admin bootstrap issues a read/write key.
  Re-running `bootstrap --admin` is the operator path to obtain an admin key for a legacy
  non-admin bootstrap Workspace before first-human-owner setup. Existing legacy non-`--admin`
  bootstrap Workspaces are upgraded by migration/preflight to an owner canonical service
  principal; missing/colliding/disabled/abnormal canonical principals fail preflight with an
  operator report rather than being silently created.
- Invitations:
  - are link tokens (at least 256 bits of randomness), stored only as SHA-256 hashes, expire
    after 7 days, are single-use, and can be revoked; no email delivery is required;
  - lookup is non-consuming and returns only safe Workspace/role/state metadata;
  - accept atomically consumes the token, creates/reactivates membership and a human principal,
    and applies the invited role only when the user is not already an active member; an
    already-active member accepting a normal invite gets the current membership without a role
    upgrade;
  - the exception is the zero-human-owner `owner` bootstrap invitation, which promotes an
    already-active legacy human principal to owner;
  - while zero active human owners exist, only `owner` invitations are valid
    (`owner_bootstrap_required` for non-owner creation); once a human owner exists,
    `role=owner` invitation creation is rejected (`owner_invitation_not_allowed`);
  - `admin` can invite/remove `developer` only; `owner` can invite `admin`/`developer` once a
    human owner exists and can remove `admin`/`developer`/`viewer`; `viewer` is assigned through
    post-join role management rather than invitations; developer/viewer cannot manage members;
  - human principal creation through `POST /principals(kind=user)` and disabling a mapped human
    principal through the low-level principal route are rejected in favor of invitation/member
    removal paths.

### 4. Workspace lifecycle and current context

- User-level API:
  - `GET /v1/runtide/workspaces` lists the caller's active memberships (including archived
    Workspaces, with archive state);
  - `POST /v1/runtide/workspaces` creates a Workspace, its canonical owner service principal, a
    human owner principal, and an active membership in one transaction; names remain globally
    unique and conflicts return `workspace_name_conflict` without leaking the holder;
  - `GET /v1/runtide/context` returns the current Workspace/principal/roles/auth source or a
    documented no-selection/workspace-API-key shape.
- Workspace Admin API:
  - current Workspace read/rename remain;
  - `POST /v1/runtide/admin/workspaces/archive` is owner-only and sets `archived_at`;
  - member/invitation management routes operate on the current Workspace.
- After archive commit:
  - new human/Workspace-API-key data and admin requests return `403 workspace_archived`;
  - list and context are read-only exceptions for active human members; archive state is
    visible; Workspace API key context returns `403 workspace_archived`;
  - existing claimed work settles under lease fencing: environment-key poll returns the existing
    empty response (HTTP `200`, JSON `null`, never `204`), ack/heartbeat/stop and session-token
    SSE/event/tool-result routes remain available for already-claimed work, while new
    sessions/turns/work and new-work schedulers are denied;
  - new work/session/turn creation transactions for an active Workspace use a Workspace-row lock
    that conflicts with archive and re-read `archived_at` under that lock; archive/list/context
    and in-flight cleanup/outbox/audit/retention behavior is as defined in the linked design.
- No Workspace deletion or unarchive is introduced.

### 5. Schema, RLS, security, and migration

- Add `users`, `user_identities`, `workspace_memberships`, `workspace_invitations`, and
  `workspaces.archived_at` as expand migrations from `0054+`; add the composite unique/FK needed
  to bind membership/invitation principals to the same Workspace.
- New Workspace-owned tables use `ENABLE/FORCE ROW LEVEL SECURITY` with `app.workspace_id`,
  conditional `runtide_app` DML grants, and cross-Workspace 404 behavior. The existing
  `workspaces` table (which has no `workspace_id` column) is **not** given FORCE RLS by this decision; it
  gains only `archived_at`, and existing bootstrap/background/retention queries remain covered by
  regression tests.
- Global user/identity tables are not workspace-owned. Direct application SQL has no DML on them;
  access is through narrow security-definer functions (fixed search path, revoked PUBLIC execute,
  only verified inputs) and member-list projections that assert the current `app.workspace_id`
  GUC. Migrations conditionally revoke/grant for `runtide_app` when that role exists and document
  the owner/superuser deployment caveat. Global identity first-login writes have no Workspace
  context and are excluded from `audit_log` (no synthetic Workspace id); Workspace-owned effects
  are audited normally.
- DB checks enforce human identity mapping shape:
  `((kind = 'user') = (identity_provider IS NOT NULL AND external_subject IS NOT NULL))` plus
  paired-nonnull identity columns. Mapped non-user principals and partial mappings fail migration;
  unmapped legacy `kind=user` principals normalize to `service_account`.
- Backfill is deterministic: normalize identity keys, deduplicate by `(issuer, subject)`, derive
  user ids with the shared Rust/SQL byte fixture, create memberships preserving disabled state,
  preserve roles/keys/audit/resource ownership, and backfill canonical service principal owner
  status for legacy non-`--admin` bootstrap Workspaces. Missing/ambiguous collisions fail loudly
  and roll back; preflight compares legacy issuer sets with configured OIDC issuer(s).
- All membership/role/removal/archive/invitation mutations and new work/session/turn creation
  use the fixed Workspace-row lock order (`workspaces -> invitations -> memberships -> principals`)
  and re-read `archived_at`; invitation accept and member/role changes serialize without deadlock.
  The old OIDC JIT helper is dropped and revoked; stable error codes and state precedence are
  fixed in design §5.5.
- No changes are made to existing pinned `/v1/**` JSON/OpenAPI wire shapes or Environment Worker
  wire shapes; new Runtide-owned `/v1/runtide/**` routes are additive. The intentional OIDC
  auth/selection semantics and archived-Workspace worker behavior are recorded in
  `docs/compatibility.md` and the relevant ADR amendments; `docs/admin-api.md`, route-extractor
  matrices, production validation scripts/docs, and identity tests that currently reference or
  grant `runtide_oidc_principal` EXECUTE are updated in the same change.

### 6. Explicit scope boundaries

- This phase does not implement: Organization lifecycle/management, SAML/SCIM/IdP group federation,
  email-delivered invitations, self-service member leave, owner transfer/succession, a
  membership-period history table, multi-issuer OIDC or jti revocation, or per-resource ACLs.
- The backend accepts OIDC bearer credentials and treats a client-supplied Workspace selector as
  non-authorizing input; the client-side session/cookie transport and its CSRF/Origin/PKCE
  controls are outside this backend ADR and require the companion client security decision before
  implementation.
- Implementation requires acceptance of this ADR (the auth-context/Workspace-selection
  decision) and the metadata amendments to ADR 0008/0009/0010/0016/0023/0034; no mixed-version
  JIT window is supported.

## Consequences

- A person can sign in with OIDC, create or accept an invitation to Workspaces, switch between
  active memberships, and be audited as a human principal without sharing a workspace API key.
- Workspace isolation remains the enforced tenant boundary, while Organization stays reserved for
  a later open-source lifecycle phase.
- The store/auth/admin surface changes materially: every human role/principal write must carry
  `ActorAuthority`, owner guards must use active human membership joins, and the old OIDC JIT
  provisioning path must be removed.
- Migration and rollout are a coordinated security-sensitive change: global identity tables,
  RLS/security-definer privileges, canonical service principal backfill, and JIT function removal
  require preflight and explicit upgrade ordering.
- No changes are made to existing pinned wire fields; new Runtide-owned routes are additive. The
  intentional behavior changes are the OIDC auth/selection errors, user-level Runtide routes,
  invitation/member admin routes, archive status/gates, and the documented archived poll/worker
  behavior.

## Rejected alternatives

- **Keep current OIDC first-login viewer provisioning.** It grants implicit one-workspace access
  without invitation/membership and prevents clean multi-workspace membership and audit models.
- **Auto-create a personal Workspace on first login.** It creates orphan tenants and conflicts
  with an explicit team/membership lifecycle; invitation/workspace creation remains explicit.
- **Put roles on `workspace_memberships`.** It duplicates `principal_roles`, creates two role
  sources, and breaks existing principal/API-key authorization and owner guards.
- **Treat Organization as the auth/tenant boundary or add Organization management.** It
  expands this decision into a separate platform-admin plane and conflicts with Workspace-first isolation;
  Organization lifecycle remains a later open-source phase.
- **Allow owner transfer/self-leave in this phase.** It requires additional succession/ownership
  invariants and recovery semantics; this phase keeps human owner immutable and defers transfer.
- **Use workspace API keys as human login credentials.** API keys are bound to one Workspace and
  cannot represent a person, multi-workspace membership, or invitation acceptance.
- **Keep silent identity merging or auto-create missing canonical principals.** Both hide
  migration/data-integrity defects and weaken owner bootstrap; they fail loudly with operator
  reports/rollback instead.
- **Allow mixed-version OIDC JIT operation during rollout.** An old server can recreate an
  unwanted viewer principal after migration; the cutover is coordinated and the old function is
  removed.
