# ADR 0064: Runtime authorization core

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0005](0005-storage-secrets-and-migrations.md), [ADR 0014](0014-pre-1.0-release-policy.md), [ADR 0016](0016-tenancy-identity-and-isolation.md), [ADR 0034](0034-pgbouncer-transaction-pooling-and-rls.md), [ADR 0048](0048-session-deleted-event-and-stream-termination.md), [ADR 0060](0060-workspace-membership-and-workspace-lifecycle.md), [ADR 0062](0062-minimal-dream-executor.md), [ADR 0065](0065-isolation-profiles-and-authorization-audit.md), [ADR 0066](0066-resource-sharing-transfer-claim-and-execution-authorization.md), [`docs/design/authorization-core.md`](../design/authorization-core.md), [`docs/design/identity-workspace-membership.md`](../design/identity-workspace-membership.md), [`docs/architecture.md`](../architecture.md), [`docs/compatibility.md`](../compatibility.md), [`docs/roadmap.md`](../roadmap.md)

## Context

Runtide's hard isolation boundary is the Workspace. Every workspace-owned table is protected by
forced PostgreSQL row-level security (RLS) keyed on `app.workspace_id` (ADR 0016, ADR 0034), routes
apply coarse-grained role-based checks (`GET`/`HEAD` require read, mutations require write), and
privileged writes pass through store-level authority checks. Identity is global user, Workspace
membership, principal, and role (ADR 0060), so every member of a Workspace currently shares the
Workspace's sessions, files, memory stores, dreams, and deployments. Resource tables carry no owner
or per-resource ACL, and audit actors are unstructured text.

Official Anthropic, OMA, and Orca similarly keep Workspace-level sharing without user-level
resource ACLs. That is not evidence that member-to-member privacy is unnecessary: Runtide needs
same-Workspace compartments, explicit sharing, transfer and claim, execution identity separate
from human subjects, and structured authorization audit while preserving the pinned Anthropic wire
contract (ADR 0014) and upgrade compatibility (ADR 0005).

Runtide implements one shared Authorization Core. Commercial providers extend it through the
`Subject`, `RoleRegistry`, and `PolicyProvider` interfaces and must not fork the authorization
model or the SQL filtering path. Edition scope is recorded in [`docs/roadmap.md`](../roadmap.md);
this ADR fixes only the technical decision. Schema, interfaces, SQL compilation, transaction
recipes, and literal routes are in [`docs/design/authorization-core.md`](../design/authorization-core.md).

## Decision

### Shared authorization core

The core consists of typed subjects, a unified resource descriptor (`workspace_id`,
`resource_type`, `resource_id`, `owner`), the actions `view`, `use`, `edit`, `delete`, `share`,
and `claim`, built-in resource roles, owner and grant relationships, a pure policy decision point,
a single query-scope compiler, and structured authorization events. Ownership, grants, sharing,
transfer, claim, built-in resource roles, subresource inheritance, execution authorization, and
structured audit are core capabilities available without a commercial layer.

### Workspace RLS and isolation profiles

- PostgreSQL RLS remains the tenant wall and continues to use only `app.workspace_id`. Runtide
  does not introduce a second RLS GUC such as `app.principal_id` and does not encode ownership or
  grant rules in RLS policies.
- The deployment-level `MA_ISOLATION_PROFILE` selects `workspace_shared` (default),
  `owner_scoped`, or `owner_scoped_strict` (ADR 0065). In `workspace_shared`, ordinary resource
  visibility and mutation behavior remain the current Workspace-shared RBAC semantics; owner and
  grant rows do not filter resource access. Ownership-management extension actions (share,
  transfer, claim) still follow the rules below so recorded ownership and grants stay consistent
  in every profile. In the two owner-scoped profiles, ownership, grants, and admin visibility
  rules take effect for ordinary resource access as well.
- Newly created privacy resources record ownership and creator attribution in every profile so
  that switching to an owner-scoped profile protects resources created after attribution existed.
  Historical rows are never guessed or backfilled. Written responses remain byte-compatible with
  existing behavior in `workspace_shared`.
- Workspace archive gating remains unchanged and precedes resource authorization.

### Resource classification and ownership

Privacy resources are `session`, `file`, `memory_store`, `dream`, and `deployment`. Each records a
nullable typed owner pair (`owner_subject_type`, `owner_subject_id`), each null or both non-null,
with the initial check `owner_subject_type IN ('principal')`, plus an independent
`created_by_principal_id` recording the initial creator. The canonical stored subject type is
`principal`; aliases such as `user` or `human_user` are not used.

Owner attribution follows the credential facts that exist in the system:

- A human principal (`principals.kind = 'user'`, including an API key bound to that principal)
  creates a privacy resource with `owner_subject_type = 'principal'` and `owner_subject_id = that
  principal`, after the request entry has validated active Workspace membership.
- A service principal (`principals.kind = 'service_account'`, whether a per-key minted principal
  or the canonical Workspace service principal) or a `system`/background principal creates a
  privacy resource with both owner columns `NULL`; the resource is workspace-visible under RBAC
  for its resource type. There is no unbound or shared key credential without a principal:
  `create_api_key` mints a `service_account` principal for a new key, historical null
  `api_keys.principal_id` rows were backfilled to the canonical service principal by migration
  0013, and this decision does not invent an unbound key concept.
- Visibility across credentials: a key bound to a human principal inherits that human's ownership
  and grants, so resources it creates are owned by that human. Any service-principal key creates
  and sees owner-null workspace-visible resources, so different service keys and service-backed BFF
  automation see each other's owner-null resources. A service principal sees another subject's
  owned resource only through an explicit grant to that principal or the audited admin/break-glass
  path; a service principal may also claim an owner-null resource under the Claim rule and then see
  it as owner. Human-bound
  keys of different humans do not see each other's owned resources unless granted.
- Historical resources and rows with null attribution remain owner-null and workspace-visible under
  existing RBAC; they are not guessed or backfilled. Claiming an owner-null resource creates an
  owner before any grant or transfer operation.
- Configuration and attribution-only resources (`agents`, `environments`, `skills`, `vaults`,
  `tunnels`, and `user_profiles`) gain only `created_by_principal_id`. They remain Workspace-shared
  under existing RBAC and are never owner-scoped or shared through resource grants. Membership,
  API keys, environment keys, invitations, runtime settings, and audit remain administrative
  surfaces. User profiles are labels for end customers and are never authorization subjects or
  owners in the core.

Subresources do not store separate ownership or grants. Session threads, session events, SSE and
replay streams, thread events and streams, and session resources derive visibility from the parent
session. Deployment runs derive visibility from the deployment. Memory versions derive visibility
from the memory store. A dream's newly created output memory store derives ownership from the
dream. A resource with a non-null owner keeps its owner and grants independent of its parent; a
grant on a session never grants an attached file or memory store.

Owner, creator, last editor, and execution identity are distinct concepts. Ownership transfer
changes only the owner pair; `created_by_principal_id` records who created the resource. Workers,
the Dream executor, schedulers, and reapers execute on behalf of a Workspace or resource and never
become resource owners or user authorization subjects. Artifact ownership inheritance is fixed in
ADR 0066.

### Subjects and request context

A `Subject` is `(subject_type, subject_id)`. The initial subject types are `principal` and the
synthetic `workspace_members` grantee/effective subject, whose `subject_id` is the Workspace id;
`workspace_members` is never an owner type. Active `user` and `service_account` principals share
subject type `principal`; later group, organization, user-profile, or other subject types extend
the checks through append-only migrations rather than rebuilding resource tables.

Each authenticated request builds a `SubjectContext` containing the Workspace id and primary
subject, the expanded `effective_subjects`, the caller's Workspace role, credential scopes, and
optional break-glass context. `effective_subjects` is `[primary, workspace_members]` only for an
authenticated active human Workspace member (`principals.kind = 'user'`); a `service_account`
principal never receives the synthetic `workspace_members` subject, and anonymous/unauthenticated
requests omit it. Future group subjects append there. Workspace membership and principal activity
are validated at request entry. Hot-path resource queries do not join `principals` or
`workspace_memberships`: member removal revokes active grants in the same transaction that removes
the membership and disables the principal (ADR 0066), and no authorization decision is cached.

### Actions and built-in resource roles

The actions mean:

- `view`: read metadata, bodies, event streams, or content, including read-only consumption as an
  Agent/Dream input or read-only mount;
- `use`: trigger execution or append state, such as sending session events, mounting resources
  writable, running a deployment, or writing new memories to a memory store;
- `edit`: change metadata or mutable resource state;
- `delete`: delete the resource or its members;
- `share`: manage grants and transfer ownership;
- `claim`: take ownership of an owner-null resource.

| Resource type | `view` | `use` | `edit` | `delete` | `share` |
|---|---|---|---|---|---|
| `session` | list, get, events, SSE, threads; read-only Dream input | send events, interrupt, tool confirmation, attach resources | PATCH, archive | delete session | manage grants, transfer |
| `file` | metadata, content download, read-only mount | — | — | delete file | manage grants, transfer |
| `memory_store` | store, memories, versions; read-only mount or Dream input | writable mount, write memory | modify/redact memory, update metadata | delete store or memory | manage grants, transfer |
| `dream` | list, get, status | cancel a running dream | archive, update metadata | delete dream | manage grants, transfer |
| `deployment` | list, get, runs | trigger run, creating a derived session | PATCH, pause, resume | delete deployment | manage grants, transfer |

Built-in resource roles are `builtin:viewer` (`view`), `builtin:operator` (`view`, `use`),
`builtin:editor` (`view`, `use`, `edit`), and `builtin:manager` (all five resource actions).
Actions a resource type does not support are absent for that type. Resource roles are distinct
from Workspace RBAC roles (`owner`, `admin`, `developer`, `viewer`) and are not interchangeable
with them.

`RoleRegistry` lives in the domain layer and resolves `role_ref` to an action set and
`roles_granting(resource_type, action)` to allowed role references. `workspace_members` grants are
restricted to `builtin:viewer` and `builtin:operator`. Future custom roles register in
`RoleRegistry` and flow into the same SQL compiler without schema or compiler forks. Ownership,
grants, admin override, and break-glass never raise the caller's Workspace RBAC role: a viewer who
owns a resource is still denied a write the viewer role cannot perform.

### Grant model rules

`resource_grants` is a workspace-owned, forced-RLS table with a surrogate primary key,
`workspace_id`, `resource_type`, `resource_id`, typed `grantee_type`/`grantee_id`, `role_ref`,
creator and lifecycle timestamps (`created_at`, `expires_at`, `revoked_at`,
`revoked_by_principal_id`). Its DDL and indexes are in the design document. The rules are:

- A grant targets exactly one privacy resource in the caller's Workspace and one typed grantee.
  `grantee_id` is never null; `workspace_members` grants use the Workspace id as `grantee_id`.
- A subject has at most one active role per resource, enforced by a partial unique index on
  non-revoked rows. Revocation preserves history; granting after revocation creates a new row.
  Policy ignores grants with `revoked_at` set or `expires_at <= now()`.
- `workspace_members` grants allow only `builtin:viewer` or `builtin:operator` and never grant
  `delete` or `share`. Under `owner_scoped` they are allowed with those constraints. Under
  `owner_scoped_strict`, creating a `workspace_members` grant on an owned resource is rejected and
  legacy `workspace_members` grants on owned resources are ignored by policy; only explicit
  subject grants are effective.
- Grants never target owner-null resources. Sharing requires an owner; an owner-null resource must
  be claimed first.
- `resource_id` is polymorphic with no cross-table foreign key. Creation validates that the
  resource exists in the same Workspace and the caller holds the required authority. Resource
  deletion or archival revokes its active grants in the same transaction.
- A resource accepts at most 64 active grants per resource and a grantee at most 256 active grants
  per Workspace; exceeding either limit is rejected with a 400 validation error.
- When a subject of any type is disabled or loses membership, owned resources do not cascade
  delete and do not become owner-null. They retain the original owner and become orphaned; only
  audited administration may view, transfer, archive, or delete them (ADR 0066).

Grant lifecycle transactions and lock order are specified once in the design document.

### Policy provider and access scope

The domain layer defines one `PolicyProvider` with two methods:

- `decide(request: &AuthorizationRequest, facts: &AuthorizationFacts) -> AuthorizationDecision`
  is a pure function with no I/O. The store or authorization service preloads
  `AuthorizationFacts` (profile, archive state, active matching grants for the resource and
  `effective_subjects`) before calling it.
- `list_scope(subject, resource_type, action) -> AccessScope` returns `AccessScope::All`, `None`,
  or `Match(ScopePredicate)`; the built-in provider returns only these pushdown forms.
  `ScopePredicate` supports `OwnerIs`, `OwnerIsNull`, `HasGrant { subjects, allowed_roles }`, `Or`,
  and `And`.

`PostFilter { candidate_scope }` exists solely as a controlled extension for an external commercial
policy engine that cannot be pushed into SQL. It requires a pushdown candidate scope plus
candidate-size and timeout bounds; the built-in provider never returns it.

`ma-store` owns the only `AccessScope` to SQL compiler. It matches parameterized subject tuples
(for example via `unnest` arrays or query-builder tuples), never string interpolation. List queries
and point reads compile the same predicate; point reads add the resource id condition so an
unmatched read naturally becomes 404. Interfaces, SQL templates, and index plan requirements are in
the design document.

The built-in provider applies this decision order:

1. A cross-Workspace resource or non-member access is `NotFound` (existing RLS and explicit
   Workspace predicates).
2. The existing archived-Workspace gate applies first, with unchanged error semantics.
3. If the caller's Workspace role cannot perform the operation, the result is `Deny` (403);
   ownership, grants, admin visibility, and break-glass never elevate the Workspace role.
4. Ownership-management actions follow the same rules in every profile:
   - `Action::Claim` is valid only on an owner-null resource and is allowed for its recorded
     creator when that principal is an active human member or an active (not disabled) service
     principal, or for a Workspace owner/admin with `manage_workspace`. Other ordinary members are
     denied, and an owned or orphaned resource cannot be claimed. Claim writes `owner.claimed`
     audit in the same transaction (ADR 0066).
   - Grant management and transfer on an owned resource require the `share` action: the owner, a
     grantee whose role grants `share`, or the audited admin override/break-glass path. A visible
     caller without `share` receives `403 resource_not_shared`; an invisible caller receives 404.
     Under `workspace_shared`, a Workspace owner/admin uses the implicit audited admin override
     for grant management and transfer and does not need a break-glass header.
   - Share, revoke, and transfer on an owner-null resource are rejected until it is claimed.
5. Under `workspace_shared`, all remaining actions return the existing RBAC result; owner and
   grant data do not change decisions.
6. An owner-null resource is workspace-visible under existing RBAC for its resource type and is
   not shareable.
7. The owner has every action its Workspace role permits.
8. A matching unrevoked, unexpired grant whose role grants the action through
   `effective_subjects` allows the action; under `owner_scoped_strict`, `workspace_members` grants
   are ignored for owned resources.
9. Workspace owner/admin visibility follows ADR 0065: `owner_scoped` uses an implicit audited
   override; `owner_scoped_strict` requires an explicit break-glass context and non-empty reason,
   with audit.
10. Otherwise a caller with no visibility path receives `NotFound` (404), while a caller that can
    see the resource but lacks the requested action receives `Deny` (403).

Denials of invisible resources map to the existing `404 not_found_error` envelope; visible but
insufficient actions map to `403 permission_error`, with
`error.details.error_code = "resource_not_shared"` for share-management and transfer operations.
Stale or unknown isolation-profile states use the `503` contract from ADR 0065. Pinned error
envelopes are unchanged.

### Enforcement

- The authentication entry point constructs `SubjectContext`; request handlers and store methods
  call the same `PolicyProvider` and the same `ma-store` compiler. `PolicyProvider` is the policy
  decision point, while request entry, handlers, and store queries are policy enforcement points
  using the same compiled scope. No route implements its own permission predicate.
- Every read of a privacy resource or bypass path — session events, SSE open and replay, threads,
  thread events, session resource lists, file metadata and content, memory stores, memories and
  versions, dream outputs, deployment runs, and run-derived session ids — uses the parent or
  resource predicate. File content has only the user-facing predicate path and the claim-bound
  worker hydration path.
- Resource deletion and archival revoke grants in the same transaction. Revocation timing and SSE
  behavior are fixed in ADR 0066: revocation applies to the next HTTP request, reconnect, and
  list/get; already open authenticated SSE streams follow the documented residual-risk semantics
  there.
- Background execution uses the dedicated background database role and is not a user subject.
  Delegated input reads, artifact ownership, and asynchronous re-checks are mandatory under
  ADR 0066; background executors never become owners or bypass caller visibility.
- The external API surface for shares, transfer, claim, capabilities, and execution-time
  enforcement is `/v1/runtide/**` under ADR 0066. Pinned `/v1/**` routes add no fields, query
  parameters, events, or SSE changes (ADR 0014); owner-scoped profiles only filter server-side
  list results and turn invisible reads into 404. Literal route paths are listed in the design
  document.
- Migrations are expand-only and append-only per ADR 0005: nullable owner and creator columns,
  resource grants, deployment marker, and nullable audit columns. No ownership is backfilled from
  unstructured audit text. Existing binaries ignore the new columns and tables, and
  `workspace_shared` preserves current behavior. `ma-server doctor` may surface owner-null counts
  and role-based credential guidance. Dropping owner or grant data on rollback is destructive;
  upgrade documentation records that trade-off.

## Invariants

- Workspace RLS stays keyed only on `app.workspace_id`; no second GUC or RLS ACL policy exists.
- `workspace_shared` remains the default and keeps visible behavior and wire output unchanged.
- Human principals own what they create; service/system principals create owner-null workspace
  resources; there is no unbound shared key credential concept.
- Historical resources are never assigned guessed owners; owner-null means workspace-visible and
  non-shareable until claimed.
- The canonical owner subject type is `principal`; `workspace_members` is a grantee/effective
  subject only and never an owner.
- Grants have non-null typed grantees, non-null role references, at most one active role per
  subject and resource, bounded active grants, and retain revoked history.
- Owner, creator, and execution identity remain separate; background executors never become
  owners.
- One policy provider interface and one SQL scope compiler serve all reads and bypass paths;
  `decide` performs no I/O and `list_scope` and point decisions share semantics.
- Grants on a parent never imply grants on independently owned child resources.
- Commercial providers extend `Subject`, `RoleRegistry`, and `PolicyProvider`; they never fork the
  SQL filtering path.
- Pinned `/v1/**` remains wire-identical.

## Non-goals and deferred mechanisms

- Not a second authentication plane, a second RLS GUC, or per-route permission code.
- Not User Profile as an authorization subject or owner, and not client-side hiding as a security
  control.
- Not Workspace groups, custom roles, or organization/user-profile subjects in the first model;
  the typed subject, grantee, and role fields keep them addable by append migration. Active
  `user` and `service_account` principals are grantable in the first model through
  `grantee_type = 'principal'`; groups and custom roles are deferred, not out of the architecture.
- Not a UI or console surface, and not application-layer defense against database or backup
  operators.
- Not guessing or backfilling ownership for historical rows; claim is the explicit path from
  owner-null to owned.
- Not ABAC, general ReBAC, external policy engines, approvals, or per-Workspace policy layering in
  the built-in provider; these are extended through `PolicyProvider` without modifying the core.
- Edition/commercial scope is not fixed by this ADR; see [`docs/roadmap.md`](../roadmap.md).

## Acceptance criteria

- The default `workspace_shared` profile passes the existing suite, cross-Workspace RLS tests,
  official SDK/worker smoke checks, and `spec-check` without changes; pinned `/v1/**` surfaces show
  no schema or wire diff.
- Parameterized tests cover human and service principals, key-bound credentials, owner,
  non-owner member, each built-in role, `workspace_members`, admin override, break-glass,
  cross-Workspace, removed-member, environment-key, and session-token subjects across the five
  privacy resources, actions, and three profiles, asserting list sets and status codes; invisible
  access is 404 and visible insufficient action is 403.
- Owner attribution tests cover human principal (`kind='user'` plus active membership) versus
  service/system principals (owner-null), API-key minting and canonical service principal behavior,
  cross-key visibility, and historical owner-null rows remaining workspace-visible.
- Ownership-management tests prove `Action::Claim` is reachable through the policy provider for
  recorded active creators and Workspace owner/admin, denied for ordinary members, rejected on
  owned/orphaned resources, and audit `owner.claimed`; share/transfer on owner-null is rejected
  until claim.
- A property test for the built-in provider asserts `decide == Allow` if and only if
  `list_scope` matches the resource for generated profiles, subjects, ownership, grants, expiry,
  revocation, and `workspace_members` states; `PostFilter` is tested only for the controlled
  external-provider boundary.
- Schema tests cover owner pair checks, the canonical `principal` type, no null grantees, one
  active role per subject and resource, expired re-grant behavior, revocation history, share
  limits, and cleanup on resource deletion; migrations are expand-only on data-bearing fixtures.
- Downgrade regression runs the previous binary against the new schema with the default
  `workspace_shared` profile and proves no behavior or protocol regression.
- Owner, creator, and executor remain distinct in code and tests; member removal leaves owned
  resources orphaned rather than owner-null, and no viewer gains access (ADR 0066).
- Bypass paths for events, SSE/replay, threads, session resources, file content, memory versions,
  dream output, and deployment runs reuse the same predicates, proven by negative tests.
- Owner-filtered list pagination and grant `EXISTS` queries are checked with `EXPLAIN` to confirm
  the owner list and grant indexes are used.
- `/v1/runtide/**` contract tests cover the literal share/transfer/claim/capability routes,
  idempotent role-change `PUT` and repeated `DELETE`, capability fields, body validation, and the
  documented error codes, and `docs/compatibility.md` registers the implemented error codes.
- Non-owner allowed paths and denied/revoked paths write structured authorization audit rows
  (ADR 0065); ordinary owner self-reads and owner-null normal reads do not generate high-frequency
  audit rows.

## Consequences

- Runtide gains a coherent authorization model that covers same-Workspace privacy, sharing,
  inheritance, execution identity, and audit, and that extends to groups, custom roles, and
  commercial governance without replacing owner, grant, or SQL filter structures.
- Handlers, stores, and workers converge on one policy implementation and one SQL predicate
  compiler; duplicate route-local permission logic is removed as resources are migrated.
- Queries on privacy resources carry owner/EXISTS predicates backed by owner and grant indexes;
  writes that change ownership or grants require the documented lock order, and every new resource
  read path must be added to the bypass test matrix.
- Operators must understand profiles, marker transition, owner-null resources, orphaned owners,
  and claim/transfer. Migration and rollback documentation must make clear that ownership history
  is not invented and that dropping grant data loses sharing state.
- Existing design text that states all members share all Workspace resources no longer describes
  owner-scoped behavior; the membership and RLS models from ADR 0016, ADR 0034, and ADR 0060 stay
  intact.
- Documentation updated when accepted: `docs/architecture.md`, `docs/compatibility.md`,
  `docs/admin-api.md`, `docs/upgrade.md`, `docs/roadmap.md`, and
  `docs/design/identity-workspace-membership.md`.

## Rejected alternatives

- **Keep workspace-shared RBAC only and add more Workspace roles.** RBAC cannot express
  member-to-member differences for the same role; adding permissions expands a matrix without
  resource relationships or private ownership.
- **Add a second RLS GUC such as `app.principal_id` and put ACL rules in RLS policies.** Background
  roles and both pool modes would need to maintain another context, list queries still require a
  SQL filter to avoid loading everything, and duplicate policy paths increase drift risk.
- **Use `owner_principal_id`, `grantee_principal_id`, and a `read`/`write` permission column.**
  This locks owners and grantees to principals, makes null grantee handling awkward for
  Workspace-wide sharing, forces schema rebuilds for groups or custom roles, and conflates action
  semantics.
- **Treat every API key as an unbound or shared credential.** The credential model has no such
  state: keys carry a bound principal, and ordinary keys mint service-account principals. A
  separate shared-key concept would produce a different security default from the facts and hide
  whether a key is human-bound or service-bound.
- **Adopt full ABAC or a general ReBAC service in the core.** Expression policies cannot be pushed
  into SQL list filters without drift, introduce a second consistency plane or runtime, and reduce
  static auditability in a single-stack Rust server. Extension points remain, but the built-in
  provider is deterministic and pushdown-only.
- **Backfill ownership from audit actor text or heuristics.** Most resources were created through
  shared or service credentials and audit actors are unstructured; guessed owners would mark
  service data as private or hide it incorrectly. Owner-null compatibility plus explicit claim is
  safer.
- **Gate ownership and grants per handler or per route.** Duplicated checks drift from list
  filtering and miss bypass paths such as SSE, events, threads, content, and async executors.
- **Let ownership exceed Workspace RBAC.** Treating an owner as implicitly writable even when its
  Workspace role is viewer creates a privilege escalation path outside role management.
- **Put edition and commercial product scope in the core ADR.** Edition boundaries change
  independently of the stable technical model; the ADR fixes only shared interfaces and the
  no-fork SQL invariant, and [`docs/roadmap.md`](../roadmap.md) tracks planned edition scope.
