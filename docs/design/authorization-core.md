# Design: Runtime authorization core

- **Status**: Accepted design; implementation detail for ADR 0064, ADR 0065, and ADR 0066. This
  document is the single source of truth for schema/DDL, domain interfaces, SQL compilation,
  grant-lifecycle transaction recipes, lock order, literal extension routes, the test matrix, and
  operational details. The ADRs own the decisions, invariants, non-goals, acceptance criteria, and
  rejected alternatives; this document implements them and does not redefine them.
- **Scope**: Built-in authorization core for the five privacy resource types (`session`, `file`,
  `memory_store`, `dream`, `deployment`), attribution-only configuration resources, deployment
  isolation profile and marker, structured authorization audit, `/v1/runtide/**` ownership API,
  and worker/Dream execution authorization.
- **Out of scope (this design)**: organization productization, identity federation (SSO/SCIM), custom
  roles, ABAC/conditions, approvals, external policy engines, compliance/WORM/SIEM reporting, UI,
  and a second authentication or tenant plane. Those layers extend the interfaces below in a
  commercial provider and must not fork the SQL filtering path.
- **Related**: [ADR 0005](../adr/0005-storage-secrets-and-migrations.md),
  [ADR 0014](../adr/0014-pre-1.0-release-policy.md),
  [ADR 0016](../adr/0016-tenancy-identity-and-isolation.md),
  [ADR 0034](../adr/0034-pgbouncer-transaction-pooling-and-rls.md),
  [ADR 0048](../adr/0048-session-deleted-event-and-stream-termination.md),
  [ADR 0060](../adr/0060-workspace-membership-and-workspace-lifecycle.md),
  [ADR 0062](../adr/0062-minimal-dream-executor.md),
  [ADR 0064](../adr/0064-runtime-authorization-core.md),
  [ADR 0065](../adr/0065-isolation-profiles-and-authorization-audit.md),
  [ADR 0066](../adr/0066-resource-sharing-transfer-claim-and-execution-authorization.md),
  [`docs/architecture.md`](../architecture.md),
  [`docs/compatibility.md`](../compatibility.md),
  [`docs/upgrade.md`](../upgrade.md),
  [Identity, Workspace, membership, and invitations](identity-workspace-membership.md).

## 1. Domain model and interfaces

All types live in `ma-domain` unless noted. The types are deliberately typed rather than fixed to
principals, `read`/`write` permissions, or resource-specific predicates.

```rust
pub struct Subject {
    pub subject_type: SubjectType,
    pub subject_id: String,
}

pub enum SubjectType {
    Principal,
    WorkspaceMembers,
}

pub enum ResourceType {
    Session,
    File,
    MemoryStore,
    Dream,
    Deployment,
}

pub enum Action {
    View,
    Use,
    Edit,
    Delete,
    Share,
    Claim,
}

pub struct ResourceDescriptor {
    pub workspace_id: String,
    pub resource_type: ResourceType,
    pub resource_id: String,
    pub owner: Option<Subject>,
}

pub struct ResourceGrant {
    pub id: String,
    pub workspace_id: String,
    pub resource_type: ResourceType,
    pub resource_id: String,
    pub grantee: Subject,
    pub role_ref: String,
    pub created_by_principal_id: String,
    pub created_at: String,
    pub expires_at: Option<String>,
    pub revoked_at: Option<String>,
    pub revoked_by_principal_id: Option<String>,
}

pub struct SubjectContext {
    pub workspace_id: String,
    /// Direct request subject. The initial primary subject is always `principal`.
    pub primary: Subject,
    /// [primary, Subject::WorkspaceMembers(workspace_id)] only for an authenticated active human
    /// Workspace member (`principals.kind = 'user'`); service_account principals and
    /// anonymous/unauthenticated requests omit the member subject. Future group subjects append here.
    pub effective_subjects: Vec<Subject>,
    pub workspace_role: Role,
    pub scopes: ScopeSet,
    pub break_glass: Option<BreakGlassContext>,
}

pub struct AuthorizationContext {
    pub credential: CredentialKind, // human OIDC/BFF, human-bound key, service key, admin key
    pub request_id: Option<String>,
}

pub struct AuthorizationRequest {
    pub subject: SubjectContext,
    pub resource: ResourceDescriptor,
    pub action: Action,
    pub context: AuthorizationContext,
}

/// Facts preloaded by the store or authorization service before calling `decide`.
pub struct AuthorizationFacts {
    pub profile: IsolationProfile,
    pub workspace_archived: bool,
    /// Grants for (workspace_id, resource_type, resource_id) matching effective_subjects;
    /// policy ignores revoked or expired rows.
    pub matching_grants: Vec<ResourceGrant>,
    /// Recorded `created_by_principal_id` and whether that creator is an active human Workspace
    /// member or active (not disabled) service principal; used only by the claim rule.
    pub recorded_creator: Option<CreatorFacts>,
    /// Evaluation instant (RFC 3339) used to compare grant expiry.
    pub now: String,
}

pub struct CreatorFacts {
    pub principal_id: String,
    pub active: bool,
}

pub enum AuthorizationDecision {
    Allow,
    Deny,
    NotFound,
}

pub enum AccessScope {
    All,
    None,
    Match(ScopePredicate),
    /// Controlled extension for an external commercial policy engine only; requires a pushdown
    /// candidate scope plus candidate-size and timeout bounds. The built-in provider never returns
    /// it.
    PostFilter { candidate_scope: Box<AccessScope> },
}

pub enum ScopePredicate {
    OwnerIs(Subject),
    OwnerIsNull,
    HasGrant {
        subjects: Vec<Subject>,
        allowed_roles: Vec<String>,
    },
    Or(Vec<ScopePredicate>),
    And(Vec<ScopePredicate>),
}

pub trait PolicyProvider: Send + Sync {
    /// Pure function, no I/O: point decisions for get/patch/delete/execute/share/claim.
    fn decide(
        &self,
        request: &AuthorizationRequest,
        facts: &AuthorizationFacts,
    ) -> AuthorizationDecision;

    /// Shared list/get scope compilation; never loads all grants into memory.
    fn list_scope(
        &self,
        subject: &SubjectContext,
        resource_type: ResourceType,
        action: Action,
    ) -> AccessScope;
}
```

- `AuthorizationFacts` is loaded by the caller with the profile, the locked or re-read archive
  state, grants for the resource and `effective_subjects`, the recorded creator facts needed by the
  claim rule, and the evaluation instant used for grant expiry. `decide` performs no query and no
  filesystem/KMS/model work.
- `BuiltinPolicyProvider` is configured with the deployment `IsolationProfile` so `list_scope`,
  which has no facts parameter, compiles the matching pushdown scope; `AuthorizationFacts.profile`
  carries the same profile for `decide`. `list_scope` returns `None` for `claim` because claim
  eligibility depends on per-resource recorded creator facts and is a point decision.
- `RoleRegistry` in `ma-domain` maps `role_ref` to an action set and provides
  `roles_granting(resource_type, action) -> Vec<String>`. Built-in roles are `builtin:viewer`
  (`view`), `builtin:operator` (`view`, `use`), `builtin:editor` (`view`, `use`, `edit`), and
  `builtin:manager` (all five resource actions; `claim` is not a resource-role action). Actions a
  resource type does not support are absent for that type. `list_scope` places the resolved
  `allowed_roles` into `ScopePredicate::HasGrant`; the SQL compiler does not know whether a role is
  built-in or commercial.
- Every authenticated request entry (pinned `/v1/**` and `/v1/runtide/**`) builds `SubjectContext`
  from the authenticated credential.
  Workspace membership and principal activity are validated at request entry: OIDC authentication
  validates active membership in the same request and request authorization reuses those facts
  with the deterministic global user id, while Workspace API-key authentication returns the key
  context, archived state, bound principal id and kind, and human membership activity in its
  single pre-context security-definer lookup and request authorization reuses those same-request
  facts without another query. Hot-path resource queries do not join `principals` or
  `workspace_memberships`.
- Unsupported resource actions (for example `use` or `edit` on a file) are denied and compile to
  `AccessScope::None`; a resource owner still never exceeds its Workspace RBAC role.
- `AuthorizationDecision` may later gain reason, policy id, obligations, or expiry fields; the core
  implements only `Allow`, `Deny`, and `NotFound`.
- `IsolationProfile`, `BreakGlassContext`, and `ScopeSet` are defined alongside the identity types;
  `IsolationProfile` is carried in `AuthorizationFacts` and provider configuration, while
  break-glass state lives in `SubjectContext`. `Claim` is a point action and never a resource-role
  action.

## 2. Schema and migrations

All statements are append-only and expand-only (ADR 0005). New columns are nullable, no ownership
is backfilled, and old binaries ignore every new column and table. Migrations are applied by the
migration role; runtime roles never receive DDL privileges.

### 2.1 Privacy resource attribution

The five privacy tables (`sessions`, `files`, `memory_stores`, `dreams`, `deployments`) each gain:

```sql
ALTER TABLE sessions
  ADD COLUMN owner_subject_type text,
  ADD COLUMN owner_subject_id   text,
  ADD COLUMN created_by_principal_id text,
  ADD CONSTRAINT sessions_owner_pair_chk
    CHECK ((owner_subject_type IS NULL) = (owner_subject_id IS NULL)),
  ADD CONSTRAINT sessions_owner_type_chk
    CHECK (owner_subject_type IS NULL OR owner_subject_type IN ('principal'));
-- files, memory_stores, dreams, deployments use identical columns and checks.

CREATE INDEX sessions_owner_list_idx ON sessions
  (workspace_id, owner_subject_type, owner_subject_id, created_at DESC, id DESC)
  WHERE owner_subject_type IS NOT NULL;
-- files, memory_stores, dreams, deployments get their own *_owner_list_idx.
```

- `owner_subject_type` is `NULL` or the canonical value `principal`; aliases such as `user`,
  `human_user`, or `service_account` are never stored. `owner_subject_id` is the Workspace
  principal id. There is no foreign key to `principals`: historical and service-attributed rows may
  have no principal row to point at, and orphaned owners must survive principal removal.
- `created_by_principal_id` records the initial creator (or the recorded initiating principal for
  background-created artifacts) independently of ownership and does not change on transfer. It has
  no hard foreign key for the same historical reasons.
- The owner list index matches the existing `(workspace_id, created_at DESC, id DESC)` pagination
  order so filtered lists and pagination stay index-backed.
- `deployment_isolation_profile`, `resource_grants`, and the `audit_log` columns are defined in
  §2.3–§2.5 and in ADR 0065/0066.

### 2.2 Attribution-only configuration resources

`agents`, `environments`, `skills`, `vaults`, `tunnels`, and `user_profiles` gain only
`created_by_principal_id text` (nullable, no foreign key). They remain Workspace-shared under
existing RBAC, are never owner-scoped, and never carry resource grants. Membership, API keys,
environment keys, invitations, runtime settings, and audit remain administrative surfaces. User
profiles are end-customer labels and never authorization subjects or owners.

### 2.3 `resource_grants`

`resource_grants` is a Workspace-owned table with forced RLS keyed on `app.workspace_id`, following
the migration `0014` owned-table pattern.

```sql
CREATE TABLE resource_grants (
  id                      text PRIMARY KEY,           -- ma-api prefixed grant id
  workspace_id            text NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
  resource_type           text NOT NULL CHECK (resource_type IN
                            ('session','file','memory_store','dream','deployment')),
  resource_id             text NOT NULL,
  grantee_type            text NOT NULL CHECK (grantee_type IN
                            ('principal','workspace_members')),
  grantee_id              text NOT NULL,
  role_ref                text NOT NULL,
  created_by_principal_id text NOT NULL,
  created_at              timestamptz NOT NULL DEFAULT now(),
  expires_at              timestamptz,
  revoked_at              timestamptz,
  revoked_by_principal_id text,
  CONSTRAINT resource_grants_ws_members_role_chk
    CHECK (grantee_type <> 'workspace_members'
           OR role_ref IN ('builtin:viewer','builtin:operator'))
);

CREATE UNIQUE INDEX resource_grants_active_uniq ON resource_grants
  (workspace_id, resource_type, resource_id, grantee_type, grantee_id)
  WHERE revoked_at IS NULL;

CREATE INDEX resource_grants_lookup_idx ON resource_grants
  (workspace_id, resource_type, resource_id, grantee_type, grantee_id)
  WHERE revoked_at IS NULL;

CREATE INDEX resource_grants_grantee_idx ON resource_grants
  (workspace_id, grantee_type, grantee_id)
  WHERE revoked_at IS NULL;
```

- `id` is a surrogate primary key so a revoked grant keeps its history while a later grant to the
  same subject creates a new row.
- `resource_id` is polymorphic and has no cross-table foreign key. Creation validates the resource
  exists in the same Workspace and that the caller holds the required authority (ADR 0064).
  Resource deletion or archival revokes active grants in the same transaction.
- `grantee_id` is never null. `workspace_members` grants use the Workspace id as `grantee_id`.
- Future subject types (`group`, `service_principal`, `organization`) extend the `grantee_type`
  check by append migration without rebuilding resource tables.

### 2.4 `deployment_isolation_profile`

```sql
CREATE TABLE deployment_isolation_profile (
  id               smallint PRIMARY KEY CHECK (id = 1),
  profile          text NOT NULL CHECK (profile IN
                     ('workspace_shared','owner_scoped','owner_scoped_strict')),
  previous_profile text CHECK (previous_profile IS NULL OR previous_profile IN
                     ('workspace_shared','owner_scoped','owner_scoped_strict')),
  recorded_at      timestamptz NOT NULL DEFAULT now(),
  relaxed_at       timestamptz
);
```

- The table is deployment-global, has no `workspace_id`, is not part of the RLS owned-table array,
  and has no RLS policy. It is owned by the migration role.
- Startup marker changes store the prior profile in `previous_profile` and update `recorded_at`; a
  relaxation also sets `relaxed_at = now()` and emits a structured operational log containing the
  previous/new profile and signed reason. Relaxation is not written to workspace-scoped
  `audit_log` because startup has no workspace id.
- `REVOKE ALL ON TABLE deployment_isolation_profile FROM PUBLIC`; grant only
  `SELECT, INSERT, UPDATE` to `runtide_app` and `runtide_bg` when those roles exist (same
  conditional pattern as existing migrations). No `DELETE` and no DDL privileges are granted to
  runtime roles; the migration role owns DDL.
- Runtime startup marker initialization/tightening, heartbeat reads, and background heartbeat
  reads use the application and background connection roles respectively; no runtime path uses the
  migration role.

### 2.5 Structured `audit_log` columns

`audit_log.details jsonb` already exists and is retained for generic detail payloads; structured
authorization fields live in nullable typed columns so they can be indexed, queried, and enforced
without parsing JSON:

```sql
ALTER TABLE audit_log
  ADD COLUMN principal_id      text,
  ADD COLUMN user_id           text,
  ADD COLUMN subject_type      text,
  ADD COLUMN subject_id        text,
  ADD COLUMN execution_identity text, -- 'worker' | 'dream_executor' | 'scheduler' | NULL
  ADD COLUMN reason            text,   -- 'owner' | 'grant' | 'admin_override' | 'break_glass' | 'authorization_revoked'
  ADD COLUMN isolation_action  text;   -- see §9.3
```

- `outcome` is the existing column; authorization audit writes `allow` or `deny`, while legacy rows
  keep `success`/`failure`. Readers accept both value sets.
- `details` may carry supplementary context (for example grant metadata) but never replaces the
  structured columns. Deployment profile relaxation is not stored in `audit_log`; see §2.4. See
  ADR 0065 rejected alternatives.
- Legacy rows remain readable with null structured columns; no backfill.

## 3. Owner attribution

Owner attribution follows ADR 0064. The implementation decision table is:

| Creating principal (`principals.kind`) | Preconditions | Stored `owner_subject_type` / `owner_subject_id` | Resulting visibility |
|---|---|---|---|
| `user` (human principal, including an API key bound to that principal) | Active Workspace membership at request entry | `principal`, that principal id | Owner-scoped in owner-scoped profiles |
| `service_account` (per-key minted principal or canonical Workspace service principal) | Principal not disabled at request entry | Both `NULL` | Workspace-visible under RBAC |
| `system` or background execution | Internal background role; never a user subject | Both `NULL` | Workspace-visible under RBAC |

- Current credential facts: `create_api_key` mints a new `principals` row with
  `kind = 'service_account'` for an ordinary key and records it in `api_keys.principal_id`;
  historical `api_keys.principal_id IS NULL` rows were backfilled to the canonical Workspace
  service principal (migration 0013). There is no unbound or "shared" key credential without a
  principal in the system, and no such concept is introduced.
- `created_by_principal_id` records the authenticated primary principal regardless of whether the
  owner pair is null: a human principal owns and is credited, a service/system principal is
  credited while the owner pair stays null.
- A Workspace API key bound to a human principal inherits that human's ownership and grants: a
  resource created through it is owned by the human principal, and reads use the human principal's
  `SubjectContext`.
- Any `service_account`-authenticated request (per-key minted or canonical) creates owner-null
  resources; those resources are workspace-visible under RBAC for the resource type. Service
  accounts never receive the synthetic `workspace_members` subject in `effective_subjects`; that
  subject is added only for active human members (`principals.kind = 'user'`). Two different
  service keys and BFF automation using a service key see each other's owner-null resources. A
  service principal sees another subject's owned resources only through an explicit grant to that
  principal or an audited admin/break-glass path; it may also claim an owner-null resource under
  the Claim rule and then see it as owner.
- Human-bound keys of different humans do not see each other's owned resources unless granted.
  Automation that must act as a human uses the human principal's credential; automation that acts
  as a service uses a service-principal key and owner-null resources or explicit grants.
- Configuration resources (`agents`, environments, skills, vaults, tunnels, user profiles) always
  remain Workspace-shared under RBAC and only record `created_by_principal_id`.
- Historical resources with `owner_subject_type IS NULL` and `owner_subject_id IS NULL` remain
  workspace-visible and are never guessed or backfilled. Claim is the explicit path to ownership
  (ADR 0066).
- Background execution identity (`worker`, `dream_executor`, `scheduler`) is recorded in audit and
  never becomes an owner. Artifact inheritance is fixed in ADR 0066 and §6.4.

## 4. Policy evaluation and SQL compilation

### 4.1 Decision order

The built-in provider implements the decision order in ADR 0064. In implementation form:

1. A cross-Workspace resource or non-member access is `NotFound` (RLS and explicit Workspace
   predicates still apply).
2. The archived-Workspace gate applies first, with existing error semantics.
3. If the caller's Workspace role cannot perform the operation, the result is `Deny` (403).
   Ownership, grants, admin override, and break-glass never raise the Workspace RBAC role.
4. Ownership-management actions are evaluated the same way in every profile:
   - `Action::Claim` is valid only on an owner-null resource. It is allowed for the recorded
     creator when that principal is an active human member or an active (not disabled) service
     principal, or for a Workspace owner/admin with `manage_workspace`; other ordinary members are
     denied; an owned or orphaned resource cannot be claimed. Claim writes `owner.claimed` audit
     in the same transaction.
   - Grant management and transfer require the `share` action on an owned resource: the owner, a
     grantee whose role grants `share`, or an audited admin override/break-glass path. A visible
     caller without `share` receives `403 resource_not_shared`; an invisible caller receives 404.
   - Share, revoke, and transfer are rejected on owner-null resources until claimed (owner-null
     resources are not shareable).
5. Under `workspace_shared`, all remaining actions return the existing RBAC result; owner and grant
   data do not change decisions.
6. An owner-null resource is workspace-visible under existing RBAC for its resource type and is
   not shareable.
7. The owner has every action its Workspace role permits.
8. A matching unrevoked, unexpired grant whose `role_ref` grants the action through
   `effective_subjects` allows the action. Under `owner_scoped_strict`, `workspace_members` grants
   are ignored for owned resources.
9. Workspace owner/admin visibility follows ADR 0065: `owner_scoped` uses an implicit audited
   override with reason `admin_override`; `owner_scoped_strict` requires an explicit break-glass
   context and non-empty reason and is audited with reason `break_glass`.
10. Otherwise a caller with no visibility path receives `NotFound` (404); a caller that can see the
    resource but lacks the requested action receives `Deny` (403).

The `claim` decision is reachable through the single policy provider; handlers do not add a
creator special case.

### 4.2 Built-in predicates

For an owner-scoped profile and an ordinary resource action on a privacy resource, `list_scope`
returns `Match(...)` composed from:

- viewer is an authenticated active Workspace member:
  `Or([OwnerIsNull, OwnerIs(primary), HasGrant { subjects: effective_subjects, allowed_roles }])`;
- in `owner_scoped_strict`, for an owned resource the `HasGrant` subject set excludes
  `WorkspaceMembers`;
- under `workspace_shared`, `AccessScope::All` for a permitted Workspace role;
- a caller denied by role receives `AccessScope::None`.

`decide` and `list_scope` must agree: for generated profiles, subjects, ownership, grants, expiry,
revocation, and `workspace_members` state, `decide == Allow` if and only if the compiled scope
matches the resource. `PostFilter` is never returned by the built-in provider and is tested only at
the controlled external-provider boundary.

### 4.3 SQL compiler

`ma-store` owns the only `AccessScope` to query-builder compiler. All owner-scoped list queries and
point reads call it. Handlers and stores must not hand-write a parallel permission predicate.

```sql
-- Compiled from AccessScope::Match; $subjects is a parameterized (grantee_type, grantee_id) set.
-- Postgres/sqlx cannot bind a tuple array as one parameter: use
-- unnest($grantee_types::text[], $grantee_ids::text[]) or QueryBuilder::push_tuples.
(
  s.owner_subject_type IS NULL
  OR (s.owner_subject_type = $owner_type AND s.owner_subject_id = $owner_id)
  OR EXISTS (
       SELECT 1
       FROM resource_grants g
       WHERE g.workspace_id = s.workspace_id
         AND g.resource_type = 'session'
         AND g.resource_id = s.id
         AND g.revoked_at IS NULL
         AND (g.expires_at IS NULL OR g.expires_at > now())
         AND (g.grantee_type, g.grantee_id)
             IN (SELECT * FROM unnest($grantee_types::text[], $grantee_ids::text[]))
         AND g.role_ref = ANY($allowed_roles)
     )
)
```

- Every identifier and value is bound through the query builder; there is no string interpolation.
- `workspace_shared` and owner-null visibility are represented by `All`/`OwnerIsNull` predicate
  forms, not by removing the predicate in one caller.
- List queries apply the compiled predicate to `(workspace_id, created_at DESC, id DESC)`
  pagination; the existing `limit + 1` page logic computes `has_more`/`next_page` on the filtered
  set. Cursor semantics do not change.
- Point reads append `AND id = $resource_id` to the same compiled predicate, so an unmatched read is
  a natural 404.
- In `owner_scoped_strict`, the `HasGrant` subject list for owned resources omits
  `(workspace_members, workspace_id)`; legacy `workspace_members` rows remain in storage but never
  match.
- Bypass reads reuse the parent or resource predicate: session events, SSE open/replay, threads,
  thread events/streams, session resource lists, file metadata/content, memory stores/memories/
  versions, dream outputs, deployment runs, and run-derived session ids. Blob content has exactly
  two paths: the user-facing file-content read (file predicate) and worker hydration (claim-bound
  session token, unchanged).
- Query plans are checked in regression tests with `EXPLAIN`: filtered list pagination must use the
  owner list index and `resource_grants_lookup_idx`/`resource_grants_active_uniq`; member removal
  batch revocation uses `resource_grants_grantee_idx`.
- Authorization decisions are never cached. The marker heartbeat observation is readiness-gating
  state, not a permission cache.

## 5. Grant lifecycle, limits, and lock order

### 5.1 Grant lifecycle transactions

- A grant targets exactly one privacy resource in the caller's Workspace and one typed grantee.
  Creation validates the resource exists in the Workspace, the resource is owned, the grantee is an
  active subject in the Workspace (human member or active service principal for `principal`;
  Workspace id for `workspace_members`), and `role_ref` is registered by `RoleRegistry` for the
  resource type. Target, role, expiry, and limit violations are rejected before mutation with no
  side effects.
- Active means `revoked_at IS NULL` and (`expires_at IS NULL OR expires_at > now()`). Expired rows
  are ignored by policy and listing.
- Single active role per subject and resource is enforced by `resource_grants_active_uniq`. The
  partial unique index includes expired-but-unrevoked rows, so before inserting a new grant for the
  same grantee the transaction must first set `revoked_at = now()` on any existing unrevoked row
  (including an expired one).
- Changing a grantee's role is one transaction: lock the resource row, lock the active grant row
  for the grantee, set the old row's `revoked_at`/`revoked_by_principal_id` (or update in place
  only if the historical row is maintained with the new role; the chosen implementation revokes
  and inserts so history is preserved), insert the new row, and write `grant.revoked` plus
  `grant.created` audit as applicable. Selecting the new role by grantee is idempotent.
- `PUT /shares` with the same grantee, role, and expiry as the current active grant is idempotent:
  it returns the existing grant and writes no duplicate row or audit. A change of role follows the
  role-change transaction above.
- Revocation sets `revoked_at` and `revoked_by_principal_id` on the active row and writes
  `grant.revoked` audit in the same transaction. Repeating revocation of an already revoked grant is
  idempotent with respect to active state; the first revocation metadata is preserved.
- Re-granting after revocation always inserts a new row with a new grant id.
- Under `owner_scoped_strict`, creating a `workspace_members` grant on an owned resource is rejected
  before mutation; legacy rows are ignored by policy (§4.3).
- Resource deletion or archival revokes all active grants on the resource in the same transaction.
  Retention/cleanup tests assert no dangling active grants.

### 5.2 Share explosion limits

- `MAX_ACTIVE_GRANTS_PER_RESOURCE = 64`: active grants on one resource, counting distinct active
  grantees including `workspace_members`.
- `MAX_ACTIVE_GRANTS_PER_GRANTEE = 256`: active grants held by one grantee in a Workspace.
- The constants live in `ma-domain` (no new environment variable is required). Creating a grant
  that would exceed either limit is rejected with `400 invalid_request_error` and
  `error.details.error_code = "grant_limit_exceeded"` before insert. The per-resource count and
  insert happen under the resource row lock; the per-grantee count and insert are serialized for
  the Workspace by the `workspaces` row lock in §5.3, so concurrent creations across different
  resources cannot exceed the per-grantee limit.

### 5.3 Lock order

Membership and invitation mutations already use the canonical order
`workspaces -> invitations -> memberships -> principals`. Authorization mutations append resource
and grant rows and follow one total order:

`workspaces -> invitations -> memberships -> principals -> resource rows -> resource_grants`

- All ownership, grant, member-removal, resource-archive/delete, and transfer mutations first lock
  the `workspaces` row `FOR UPDATE`. Invitations/memberships/principals are locked only when the
  operation touches them, in the stated position and, when several rows are involved, in ascending
  id order.
- Resource rows are locked next, ordered by `(resource_type, resource_id)` ascending, then
  `resource_grants` rows ordered by `id` ascending; new grant inserts occur after the resource row
  lock.
- Member removal follows the prefix (`workspaces`, pending invitations, membership, principal) and
  then, in the resource order, locates and locks privacy rows owned by the removed principal across
  `sessions`, `files`, `memory_stores`, `dreams`, and `deployments` (ordered by
  `(resource_type, resource_id)` ascending) before revoking their active grants; because
  `resource_grants` has no owner column, this enumeration of the five privacy tables is required.
  Grants held by the removed principal as grantee are revoked under the same transaction using
  `resource_grants_grantee_idx`. Revoking grants on the removed principal's owned resources is an
  explicit strong-privacy policy: active collaborators lose shared access until an administrator
  transfers ownership.
- Grant create/change/revoke locks the Workspace, then the resource row, then existing grant rows,
  then inserts or updates.
- Transfer locks the Workspace, validates and locks involved principals in ascending id, locks the
  resource row, and does not rewrite grants; it updates the owner pair and writes
  `owner.transferred` audit.
- Resource delete/archive locks the Workspace, locks the resource row, and revokes its active
  grants before the delete/archive completes.
- Dream executor failure writes audit in the fenced terminal transaction (ADR 0062) and does not
  mutate grants; its lease/generation locking is unchanged.

The concurrency matrix in §8 exercises these orders: member removal versus grant read/create,
grant create versus resource delete, transfer versus event write, concurrent grants at the limit,
role change versus revoke, and expired re-grant versus revoke.

## 6. Execution authorization, artifacts, and revocation scope

### 6.1 Dream creation and executor re-check

- Creation validates `view` on every input session and memory store before persisting the Dream.
  If a future request field names an output memory store, creation validates `use` on that store.
  Invisible inputs return 404 and create no Dream or execution work; visible inputs lacking the
  required action return 403.
- After the Dream executor claims its lease (ADR 0062) and before reading any input content or
  calling the model provider, it re-evaluates authorization for the Dream's recorded creator:

| Recorded creator | Re-check condition |
|---|---|
| Human principal (`kind = 'user'`) | Still an active Workspace member (membership active and principal not disabled) and still has `view` on every input under the current profile and facts |
| Service principal (`kind = 'service_account'`, per-key or canonical) | `principals.disabled_at IS NULL` and still has `view` on every input under the current profile and facts |
| `created_by_principal_id` is `NULL` (historical Dream) | Allowed only when every input resource is owner-null; any owned input fails the re-check |

- Key revocation affects future requests; revoking an API key does not disable its minted service
  principal and does not retract resource sharing that the principal already created. Key-level
  provenance for background re-checks is deferred; the recorded creator is the principal.
- When the re-check fails, the executor does not read input sessions or memories, does not create
  outputs, and does not bill usage. It marks the Dream `failed` and writes structured audit
  (`outcome = deny`, `reason = authorization_revoked`, `execution_identity = dream_executor`) in the
  same fenced terminal transaction. Lease fencing and failure semantics from ADR 0062 remain in
  force.
- Once the re-check passes and model inference begins, the job completes under normal lease and
  cancellation rules; there is no per-token revocation inside a single model call.

### 6.2 Mounts, attachments, and artifact ownership

- Creating a session or attaching a resource validates the caller's action on the target: a file
  read-only mount requires `view`; a memory-store read-only mount requires `view`; a writable
  memory-store mount requires `use`. Invisible targets return 404 and visible targets lacking the
  action return 403.
- A shared session never shares its attached files or memory stores; each independently owned
  child resource needs its own grant.
- Files and memory stores created by a session or its worker inherit the session's owner pair. A
  deployment run session inherits the deployment's owner. A Dream's new output memory store
  inherits the Dream's owner. Writing into an existing shared memory store keeps that store's owner.
  Workers, Dream executors, and schedulers never become owners.

### 6.3 SSE and revocation granularity

- Revoking a grant or removing a member takes effect for new HTTP requests, for reconnecting or
  rebuilt SSE streams, and for list/get results immediately (the next request observes it because
  decisions are uncached and grants are revoked transactionally).
- An SSE stream that is already open and authenticated is not proactively terminated by a grant
  revocation or member removal in the initial implementation. The residual risk is accepted and
  documented: "immediate" revocation is request-granularity. Existing session delete/archive stream
  termination (ADR 0048) remains unchanged and still terminates streams through the existing
  interrupt/fence channel without a new SSE event.
- Proactive real-time revocation for open streams requires a separate ADR.

### 6.4 Bypass paths

SSE open/replay (including `Last-Event-ID`), events, threads and thread events/streams, session
resource lists, file metadata and content, memory versions, Dream outputs, deployment runs, and
run-derived session ids all reuse the parent or resource predicate. No handler or worker path
performs an unchecked read.

## 7. Isolation profile, marker, and heartbeat

### 7.1 Configuration and startup

- `MA_ISOLATION_PROFILE` is parsed and validated with server configuration before serving:
  `workspace_shared` (rank 0, default), `owner_scoped` (rank 1), `owner_scoped_strict` (rank 2). An
  unset value resolves to `workspace_shared`; an invalid value fails startup. All three values are
  valid in every deployment profile.
- On startup the marker row is read and compared with the local profile:
  - marker absent: insert the local profile;
  - local rank greater than marker: atomically advance under a row lock or conditional update so
    concurrent starters cannot regress it;
  - local rank equal: continue;
  - local rank lower: refuse startup unless `--allow-isolation-profile-relaxation` is present.
    Relaxation updates marker `previous_profile`/`relaxed_at` and emits a structured operational
    log with the previous/new profile and signed replacement reason; it is not written to
    workspace-scoped `audit_log` (startup has no workspace id) and cannot be triggered from any
    runtime API.
- A restored backup/PITR marker is database fact and follows the same startup comparison.
- Runtime writes never use the migration role; startup marker insert/advance and heartbeat reads use
  the application connection role, and background heartbeat uses the background role, with the
  privileges in §2.4.

### 7.2 Runtime heartbeat and fail-closed gating

Each `ma-server` instance runs a lightweight background heartbeat that reads the single-row marker
every few seconds and keeps the latest observation for readiness and request gating. No distributed
coordinator, consensus service, or external lock is added. A confirmed `local_profile < db_marker`
observation fails closed immediately. A single transient marker or heartbeat read failure retains
the last successful matching observation only within a bounded grace window; the instance becomes
unavailable when two consecutive reads fail or 15 seconds elapse without a successful marker read,
whichever comes first.

Runtime outcomes:

| Observation | `/readyz` | `isolation_profile_matches_db_marker` | Protected human/Workspace-key requests |
|---|---|---|---|
| Last read succeeded and local rank equals marker | healthy | 1 | normal |
| Local rank lower than marker | 503 | 0 | `503 isolation_profile_stale` |
| Two consecutive marker/heartbeat read failures or 15s without a successful read (whichever first) | 503 | 0 | `503 isolation_profile_unavailable` |
| Marker state inconsistent with startup (marker weaker than local, e.g. external DB change) | 503 | 0 | `503 isolation_profile_unavailable` with operational log |

- The guard never fails open: a read failure is unknown state. It is tolerated only within the
  bounded grace window above; after two consecutive failures or 15 seconds without a successful
  read, readiness returns 503, the match metric is 0, and protected requests return
  `503 isolation_profile_unavailable` until a successful read confirms a match. A marker state
  inconsistent with startup (marker weaker than local) is a confirmed observation and fails
  immediately with `503 isolation_profile_unavailable` and an operational log entry.
- Protected set: human user-facing and Workspace API key `/v1/**` business and admin requests,
  including new SSE connection opens. Both failures use the existing error envelope with
  `error.details.error_code` set to `isolation_profile_stale` or
  `isolation_profile_unavailable`.
- Exempt from the stale/unavailable guard: worker/data-plane routes authenticated with the
  `ma_env_` environment key work-queue allowlist and `ma_st_` session-token allowlist, and the
  public enrollment routes `GET /user-profiles/enrollment/{token}` and
  `POST /user-profiles/enrollment/{token}/complete`. Operational `/healthz`, `/readyz`, and
  `/metrics` remain available for diagnostics. The exempt surface is not a user data plane: worker
  and session-token requests remain capability- and claim-bound, and enrollment remains token-bound.
  Worker and enrollment requests do not receive the additional stale/unavailable guard error, but
  database unavailability still fails under their own failure semantics. Worker and session-token
  protocol behavior is unchanged in all three profiles.
- `/healthz` stays minimal and does not disclose the profile. `/readyz` and metrics expose the
  effective profile and the match metric. The process remains alive for diagnostics rather than
  being killed.
- After the instance restarts with a profile matching the marker, the heartbeat reports a match,
  readiness recovers, and protected requests resume.
- The two-step upgrade runbook in `docs/upgrade.md`: (1) roll out the marker-aware binary at the
  current profile and wait for all serving replicas; (2) advance `MA_ISOLATION_PROFILE` and roll
  restart. Lagging replicas drain and fail closed until restarted. Mixing a binary that does not
  enforce the marker heartbeat with a stricter marker is forbidden.

## 8. Extended API and literal routes

All sharing, ownership, and capability extensions live under `/v1/runtide/**`; no pinned `/v1/**`
route gains fields, query parameters, events, or SSE changes. The five stored `resource_type`
values map to five literal route prefixes:

| Stored `resource_type` | Literal route prefix |
|---|---|
| `session` | `/v1/runtide/sessions` |
| `file` | `/v1/runtide/files` |
| `memory_store` | `/v1/runtide/memory_stores` |
| `dream` | `/v1/runtide/dreams` |
| `deployment` | `/v1/runtide/deployments` |

Literal routes (no resource-type wildcard in the route table):

| `resource_type` | List shares | Put share | Revoke share | Transfer | Claim |
|---|---|---|---|---|---|
| `session` | `GET /v1/runtide/sessions/{id}/shares` | `PUT /v1/runtide/sessions/{id}/shares` | `DELETE /v1/runtide/sessions/{id}/shares/{grant_id}` | `POST /v1/runtide/sessions/{id}/transfer` | `POST /v1/runtide/sessions/{id}/claim` |
| `file` | `GET /v1/runtide/files/{id}/shares` | `PUT /v1/runtide/files/{id}/shares` | `DELETE /v1/runtide/files/{id}/shares/{grant_id}` | `POST /v1/runtide/files/{id}/transfer` | `POST /v1/runtide/files/{id}/claim` |
| `memory_store` | `GET /v1/runtide/memory_stores/{id}/shares` | `PUT /v1/runtide/memory_stores/{id}/shares` | `DELETE /v1/runtide/memory_stores/{id}/shares/{grant_id}` | `POST /v1/runtide/memory_stores/{id}/transfer` | `POST /v1/runtide/memory_stores/{id}/claim` |
| `dream` | `GET /v1/runtide/dreams/{id}/shares` | `PUT /v1/runtide/dreams/{id}/shares` | `DELETE /v1/runtide/dreams/{id}/shares/{grant_id}` | `POST /v1/runtide/dreams/{id}/transfer` | `POST /v1/runtide/dreams/{id}/claim` |
| `deployment` | `GET /v1/runtide/deployments/{id}/shares` | `PUT /v1/runtide/deployments/{id}/shares` | `DELETE /v1/runtide/deployments/{id}/shares/{grant_id}` | `POST /v1/runtide/deployments/{id}/transfer` | `POST /v1/runtide/deployments/{id}/claim` |

Capability route:

- `GET /v1/runtide/context` adds to `capabilities`: `isolation_profile` (string),
  `sees_others_resources` (bool; profile-level default visibility for ordinary members: true in
  `workspace_shared`, false in owner-scoped profiles — audited admin override/break-glass remains
  possible and is reported separately), and `sharing`:
  `{"resource_types":["session","file","memory_store","dream","deployment"],"grantee_types":["principal","workspace_members"],"roles":["builtin:viewer","builtin:operator","builtin:editor","builtin:manager"],"workspace_members_grants":bool,"max_active_grants_per_resource":64,"max_active_grants_per_grantee":256}`.
  `workspace_members_grants` is false in `owner_scoped_strict` for owned resources.

Request and response contracts:

- `PUT /v1/runtide/{literal-resource}/{id}/shares` body:
  `{"grantee_type":"principal"|"workspace_members","grantee_id":"<id>","role_ref":"builtin:...","expires_at":<RFC 3339 string|null>}`.
  Idempotent for an identical active grant; a role change revokes/replaces the active row in one
  transaction; returns the active grant view (`id`, `grantee_type`, `grantee_id`, `role_ref`,
  `created_at`, `expires_at`).
- `GET /v1/runtide/{literal-resource}/{id}/shares` returns
  `{"resource_type":"<singular>","resource_id":"<id>","owner":<{"subject_type","subject_id"}|null>,"capabilities":{"view":bool,"use":bool,"edit":bool,"delete":bool,"share":bool,"transfer":bool,"claim":bool},"grants":[...active grants...]}`.
  Revoked and expired grants are not listed; history remains in storage and audit.
- `DELETE .../shares/{grant_id}` returns `204 No Content`; repeating it on an already revoked grant
  is idempotent and preserves first revocation metadata; an unknown/cross-Workspace grant id
  returns 404 or the invisible-resource 404.
- `POST .../transfer` body: `{"target_principal_id":"<id>"}`. The target must be an active
  principal in the same Workspace whose `principals.kind` is `user` or `service_account` and whose
  `disabled_at` is null; synthetic `workspace_members` and disabled/removed principals are
  rejected. Transfer changes only the owner pair and writes `owner.transferred` audit in the same
  transaction.
- `POST .../claim` body is empty (`{}`). It claims an owner-null resource under the ADR 0064 rule
  and writes `owner.claimed` audit in the same transaction. An owned/orphaned resource returns
  `409 conflict_error` with `error.details.error_code = "resource_already_owned"`.

Validation and error codes (new codes are registered in `docs/compatibility.md` when implemented):

| Condition | Status / envelope | `error.details.error_code` |
|---|---|---|
| Invisible resource, cross-Workspace, non-member | `404 not_found_error` | existing/omitted |
| Visible resource lacking required action/share | `403 permission_error` | `resource_not_shared` for share/transfer; `claim_not_allowed` for ordinary-member claim |
| Malformed body, unknown grantee/role, invalid expiry | `400 invalid_request_error` | `invalid_grantee`, `invalid_role_ref`, `invalid_expires_at` |
| Share explosion limit exceeded | `400 invalid_request_error` | `grant_limit_exceeded` |
| `workspace_members` grant on owned resource in strict | `400 invalid_request_error` | `workspace_members_grant_forbidden` |
| Share/transfer/revoke on owner-null resource | `409 conflict_error` | `resource_not_owned` |
| Claim on owned or orphaned resource | `409 conflict_error` | `resource_already_owned` |
| Inactive or invalid transfer target | `400 invalid_request_error` | `invalid_transfer_target` |
| Stale / unknown marker state | `503` existing envelope | `isolation_profile_stale` / `isolation_profile_unavailable` |

Existing `workspace_archived` and role errors keep their envelopes. Invisible resources never leak
existence through a distinct validation error; validate body shape before exposing state only where
no existence signal is produced.

## 9. Authorization audit

### 9.1 Mandatory events

Audit is mandatory and written in the same transaction as the mutation for:

- admin overrides (`isolation_action = owner_view`, reason `admin_override`) and break-glass access
  (`isolation_action = break_glass`, reason `break_glass`);
- grant creation, role change, revocation (`grant.created`, `grant.revoked`);
- ownership transfer and claim (`owner.transferred`, `owner.claimed`);
- Confused Deputy rejections and Dream asynchronous re-check denials
  (`reason = authorization_revoked`, `execution_identity = dream_executor`);
- allowed non-owner access paths (grant-based, admin override, break-glass) and explicit deny or
  revocation refusals on visible resources.

Ordinary owner self-reads and owner-null normal workspace access are not high-frequency audited.
Invisible-resource 404 probes are not audited as authorization rows. Member-removal grant
revocations write audit in the removal transaction. Dream async denial audit is written in the
fenced terminal transaction that marks the Dream `failed` (ADR 0062).

### 9.2 Field population

- `principal_id`: acting Workspace principal; `user_id`: global user for human identities;
  `subject_type`/`subject_id`: affected subject (owner, grantee, or evaluated creator).
- `execution_identity`: `worker`, `dream_executor`, or `scheduler` for background execution; null
  for human/service API requests.
- `outcome` uses existing values: `allow` or `deny` for authorization events; legacy rows keep
  `success`/`failure`.
- `reason`: `owner`, `grant`, `admin_override`, `break_glass`, or `authorization_revoked`.
- `details` may add context (e.g., grant metadata) but is never the sole store of authorization
  fields. Deployment profile relaxation is not written to `audit_log`.

### 9.3 Isolation action values

`owner_view`, `break_glass`, `grant.created`, `grant.revoked`, `owner.transferred`,
`owner.claimed`. New action values are additive strings; readers tolerate unknown values.
Deployment profile relaxation is not an `isolation_action`; it is marker metadata plus a
structured operational log.

## 10. Test matrix

| Area | Required coverage |
|---|---|
| Default and wire compatibility | `workspace_shared` suite, cross-Workspace RLS tests, official SDK/worker smokes, `spec-check`, zero pinned schema/wire diff |
| Authorization matrix | Subjects (owner, same-Workspace non-owner member, each built-in role grantee, `workspace_members` grantee, admin in `owner_scoped` implicit override, admin in `owner_scoped_strict` without/with break-glass, cross-Workspace, removed member with old credential, environment key, session token) × five resource types × actions × three profiles; assert list sets and status codes; invisible = 404, visible insufficient = 403; `workspace_shared` matches current behavior |
| Policy consistency property | For generated profile/subject/ownership/grant/expiry/revocation/`workspace_members` states, `decide == Allow` iff `list_scope` matches; `PostFilter` only at the controlled external-provider boundary |
| Bypass negatives | SSE open and `Last-Event-ID` replay, events, threads/thread events/stream, session resources, file metadata/content, memory versions, dream outputs, deployment runs/run-derived session ids, git-credential route, enrollment enumeration |
| Confused Deputy | Dream input validation; session mount validation; artifact ownership inheritance; shared session does not share attachments; writing an existing shared store keeps its owner |
| Dream async re-check | Human creator removed, service principal disabled, grant revoked before lease claim, historical creator-null with all owner-null vs any owned; prove no input reads/outputs/billing, `failed` state, `authorization_revoked` audit in the fenced terminal transaction; in-flight job after passing re-check completes |
| Member removal and orphans | Same transaction revokes grants and bound credentials; owned resources stay orphaned with original owner; ordinary members 404; admin override/break-glass audited; transfer/archive/delete; re-invite creates a new principal id and does not heal orphaned resources |
| Worker invariance | Environment-key queue routes, session-token allowlist routes, claim-generation fencing identical in all profiles; worker/session artifacts inherit session owner |
| Extension route contract | Every literal route in §8 exists; `PUT` role change and identical-repeat idempotency; `DELETE` idempotency; capabilities fields on context and share view; body validation and status/error codes; error codes registered in `docs/compatibility.md` |
| Schema and migrations | Expand-only migration on data-bearing fixtures; owner pair/type checks; no null grantees; single active role; expired re-grant; revocation history; delete/archive grant cleanup; share limits; member-removal/no-dangling-grants; downgrade regression (old binary against new schema and default profile) |
| SQL plan regression | Split predicate shapes: owner-only and grant-only list/pagination use `*_owner_list_idx` and `resource_grants_lookup_idx`/`resource_grants_active_uniq`; the combined `OwnerIsNull OR OwnerIs OR HasGrant` shape may use BitmapOr/sort but must not full-scan or materialize unbounded rows; revocation uses `resource_grants_grantee_idx` |
| Isolation profile and marker | Invalid value fails startup; config check/doctor print profile; marker init/equal/tighten/refuse-weaken/relax-flag marker `previous_profile`/`relaxed_at` + operational log/concurrent startup never regresses/restored marker; stale replica `/readyz` 503, metric 0, protected `503 isolation_profile_stale`, recovery; single transient read failure does not flip readiness, while two consecutive failures or 15s without a successful read produce `/readyz` 503, metric 0, protected `503 isolation_profile_unavailable` until a successful read confirms a match; worker/enrollment exempt from the extra guard but still capability-bound; `/healthz` leaks no profile; marker table not in RLS array, no RLS, public revoked, runtime grants SELECT/INSERT/UPDATE only |
| Audit | Structured columns and `outcome` allow/deny; legacy rows readable; same-transaction audit for grant/transfer/claim/member removal/dream denial; details JSONB never the only storage; deployment profile relaxation recorded in marker metadata/operational log, not `audit_log` |
| Concurrency and locks | Grant create vs resource delete; grant refetch vs member removal; transfer vs event write; simultaneous grants at the limit; role change vs revoke; expired re-grant vs revoke; all obey `workspaces -> invitations -> memberships -> principals -> resource rows -> resource_grants` |
| Two-step rollout | Simulated lagging replica drains and fails closed after the marker advances; no pinned response/event change |

## 11. Operations and upgrade

- Documentation updated when the decisions are accepted: `docs/compatibility.md` (contract notes,
  new error codes), `docs/admin-api.md` (break-glass, orphaned resources, sharing
  administration, relaxation flag), `docs/upgrade.md` (marker, claim, rollback contract, two-step
  rollout), `docs/backup-restore.md` (marker as database fact), `docs/architecture.md`,
  `docs/design/identity-workspace-membership.md`, and `.env.example` (`MA_ISOLATION_PROFILE`).
- `ma-server doctor` reports the effective profile, owner-null resource counts per type, orphaned
  owner counts, and role-based credential guidance (dedicated service-principal keys for
  automation; human-bound keys inherit the human owner).
- `/readyz` and metrics expose `isolation_profile` and
  `isolation_profile_matches_db_marker`; `/healthz` remains minimal.
- Migration and rollout: roll out the marker-aware binary at the current profile; then advance the
  profile and roll restart. Relaxation from a stricter marker requires the explicit flag and is
  recorded in marker `previous_profile`/`relaxed_at` and structured operational logs. A rollback
  that drops owner/grant columns is destructive and loses sharing relationships
  and ownership; upgrade documentation states this. Backups/PITR include the marker and grant
  tables, and a restored marker is compared at startup.
- `MA_ISOLATION_PROFILE` changes are deployment configuration only; no API or runtime setting can
  change the profile. Heartbeat interval and marker-read timeout are implementation constants sized
  to bound stale-detection latency within a few seconds.
