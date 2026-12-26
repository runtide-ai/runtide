# ADR 0066: Resource sharing, transfer, claim, and execution authorization

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0005](0005-storage-secrets-and-migrations.md), [ADR 0014](0014-pre-1.0-release-policy.md), [ADR 0016](0016-tenancy-identity-and-isolation.md), [ADR 0048](0048-session-deleted-event-and-stream-termination.md), [ADR 0060](0060-workspace-membership-and-workspace-lifecycle.md), [ADR 0062](0062-minimal-dream-executor.md), [ADR 0064](0064-runtime-authorization-core.md), [ADR 0065](0065-isolation-profiles-and-authorization-audit.md), [`docs/design/authorization-core.md`](../design/authorization-core.md), [`docs/design/identity-workspace-membership.md`](../design/identity-workspace-membership.md), [`docs/architecture.md`](../architecture.md), [`docs/compatibility.md`](../compatibility.md), [`docs/admin-api.md`](../admin-api.md), [`docs/upgrade.md`](../upgrade.md), [`docs/roadmap.md`](../roadmap.md)

## Context

ADR 0064 defines ownership, typed grants, built-in resource roles, subresource inheritance, and the
policy and SQL compiler model. ADR 0065 defines isolation profiles, the monotonic database marker,
admin visibility tiers, and structured audit. These models need a stable external surface and
execution-time enforcement rules without changing the pinned `/v1/**` contract (ADR 0014).

Sharing and ownership operations cannot fit into pinned routes: those routes have no share,
transfer, claim, or capability fields and must stay wire-compatible with official clients and
workers. A same-Workspace member can still reach another member's resources through non-list
paths — SSE streams and replay, events, threads, file content, memory versions, Dream outputs, and
deployment runs — so authorization must cover every bypass rather than only list and get handlers.

Execution introduces confused-deputy risk. A Dream created by one member may reference another
member's private session or memory store, and a background executor running under the background
database role must not become a path for reading an input the creator could not read. Grant
revocation or member removal can race with a claimed Dream lease. Similarly, mounting a file or
memory store into a session or creating artifacts during execution can move data across ownership
boundaries if permission checks happen only in the UI or only in the worker.

Ownership transfer, owner-null resource claiming, grant lifecycle, member removal, and result
artifact inheritance therefore need explicit rules, audit, and an acceptance matrix. Exact
transaction recipes, lock order, and literal route paths are in
[`docs/design/authorization-core.md`](../design/authorization-core.md).

## Decision

### Runtide extension API surface

All sharing, ownership-management, and capability extensions live under `/v1/runtide/**`; none
adds fields, query parameters, events, or SSE changes to pinned `/v1/**` routes. The five stored
singular `resource_type` values map to five literal route prefixes:

| Stored `resource_type` | Literal route prefix |
|---|---|
| `session` | `/v1/runtide/sessions` |
| `file` | `/v1/runtide/files` |
| `memory_store` | `/v1/runtide/memory_stores` |
| `dream` | `/v1/runtide/dreams` |
| `deployment` | `/v1/runtide/deployments` |

For each prefix `P`, the extension exposes `GET P/{id}/shares`, `PUT P/{id}/shares`,
`DELETE P/{id}/shares/{grant_id}`, `POST P/{id}/transfer`, and `POST P/{id}/claim`; the complete
literal method/path table, request bodies, response shapes, and validation errors are specified in
the design document. No route uses an undefined resource-type wildcard.

- `GET .../shares` lists active grants for the resource and reports the caller's resource
  capabilities (`view`, `use`, `edit`, `delete`, `share`, `transfer`, `claim` as applicable).
  Revoked and expired grant history is retained in storage and audit but not listed as active.
- `PUT .../shares` creates or changes an active grant for a typed grantee (`principal` or
  `workspace_members`) and a `role_ref`, with an optional `expires_at`. Repeating an identical
  request is idempotent; changing the role follows the single-active-role lifecycle in the design
  document.
- `DELETE .../shares/{grant_id}` revokes a grant, recording `revoked_at` and
  `revoked_by_principal_id`; history remains, and repeated deletion preserves first revocation
  metadata.
- `POST .../transfer` transfers ownership to an active principal in the same Workspace whose
  `principals.kind` is `user` or `service_account` and whose `disabled_at` is null; synthetic
  `workspace_members` and disabled/removed principals are rejected.
- `POST .../claim` claims an owner-null resource under the `Action::Claim` rule in ADR 0064.
- `GET /v1/runtide/context` capabilities expose `isolation_profile` and `sees_others_resources`
  (ADR 0065) plus the supported resource-sharing capability set (resource types, grantee types,
  roles, whether `workspace_members` grants apply, and active-grant limits); per-resource
  capabilities are returned with share views so a BFF can render actions without querying pinned
  endpoints.

Share management on an owned resource requires the `share` action as defined in ADR 0064. A
visible caller without `share` receives 403 `resource_not_shared`; an invisible caller receives
404. Claim eligibility is defined only by ADR 0064. All routes use the ADR 0064 policy and compiler;
handlers contain no independent permission conditions. These routes are Runtide contracts and use
the existing error envelope with Runtide `error.details.error_code` values.

### Pinned wire compatibility

- Pinned `/v1/**` routes add no fields, query parameters, events, SSE changes, or error-envelope
  changes. In `workspace_shared`, responses are byte-compatible with current behavior.
- In owner-scoped profiles, list routes return only the caller's visible subset per ADR 0064.
  Pagination (`has_more`, `next_page`) is computed on the filtered set with the existing page
  logic, and cursor semantics are unchanged. Reads of invisible resources return
  `404 not_found_error`.
- No `include_shared`-style query parameter is added to pinned routes; the share list endpoint
  carries shared-versus-owned distinctions. Existing SSE and stream termination semantics stay in
  force (ADR 0048), with revocation granularity specified below.
- `/v1/runtide/**` extension routes are the only surface for grant, revoke, transfer, claim, and
  capability fields. Existing official SDK, CLI, and worker compatibility checks remain release
  gates (ADR 0014).

### Grant lifecycle and sharing rules

Grant lifecycle is governed by the rules in ADR 0064 and the transaction recipes in the design
document; the public behavior is:

- A grant targets exactly one privacy resource in the caller's Workspace and one typed grantee.
  Creation verifies the resource exists in the Workspace, the grantee is an active subject in the
  Workspace, and `role_ref` is registered by `RoleRegistry` for the resource type. Target, role,
  and limit violations are rejected with a 4xx validation error before mutation.
- A subject has at most one active role per resource and resource grant history is preserved across
  revocation and re-grant; policy ignores revoked and expired grants.
- `workspace_members` grants follow the constraints in ADR 0064.
- Owner-null resources are not shareable (ADR 0064); grant, revoke, and transfer requests on them
  are rejected until the resource is claimed. Sharing a session never creates grants on an attached
  file or memory store; each independently owned child resource requires its own grant.
- Active grants are bounded: at most 64 active grants per resource and at most 256 active grants
  per grantee per Workspace. Exceeding either limit returns `400 invalid_request_error` with
  `error.details.error_code = "grant_limit_exceeded"` and creates nothing.
- Grant changes are audited as `grant.created` or `grant.revoked` with actor, subject, and reason
  in the same transaction as the mutation.

### Transfer and claim

- Transfer changes only the owner pair of an owned resource. The owner, a `builtin:manager` grantee
  (which includes `share`), or a Workspace owner/admin through the audited `owner_scoped` override
  or `owner_scoped_strict` break-glass path may initiate it. The target is an active principal in
  the same Workspace with `principals.kind` in (`user`, `service_account`) and `disabled_at` null,
  matching ADR 0064 Claim eligibility for active human and service principals; synthetic
  `workspace_members`, disabled principals, and removed subjects are rejected.
  `created_by_principal_id` does not change, and existing grants are not silently rewritten; the
  new owner can revoke or change them. Transfer writes `owner.transferred` audit in the same
  transaction.
- Claim follows the `Action::Claim` rule in ADR 0064; the caller becomes the owner of the
  owner-null resource. Claim writes `owner.claimed` audit in the same transaction.
- Claiming an already owned resource, including an orphaned resource, is rejected with a 4xx
  conflict error. An orphaned resource retains its original owner and is handled through audited
  administration and transfer, not claim.
- Transfer and claim obey the same archived-Workspace, Workspace-role, and audit rules as other
  ownership mutations; ownership management cannot raise a caller's Workspace RBAC role.

### Member removal and orphaned resources

- Removing a member or disabling/removing a principal runs in one transaction that sets
  membership removal, disables the principal, revokes principal-bound credentials, revokes all
  active grants held by the removed principal as grantee, and revokes active grants on resources
  owned by the removed principal, following the lock order in the design document. Because
  decisions are not cached, the next request observes the change. Revoking grants on resources
  owned by the removed principal is an explicit strong-privacy policy: active collaborators lose
  shared access until an administrator transfers ownership.
- Resources owned by a removed principal retain the original owner pair and become orphaned. They
  are not deleted, not converted to owner-null, and not made workspace-visible. With their active
  grants revoked there is no ordinary access path: ordinary members receive 404.
- Only a Workspace owner/admin with `manage_workspace` may inspect, archive, delete, or transfer an
  orphaned resource, through audited `owner_scoped` implicit override or `owner_scoped_strict`
  break-glass. Administrative resource listings may filter for `orphaned_owner` resources. No
  viewer or ordinary member gains access through removal.
- Re-inviting the same human identity assigns a new `principal_id` and leaves the old principal
  disabled (identity membership semantics). Orphaned resources owned by the old principal do not
  heal automatically when that person rejoins; an administrator must audit and transfer them (or
  archive/delete them) explicitly. Claim remains restricted to owner-null resources.
- Credential guidance by role: human-bound API keys inherit their human owner and are revoked on
  member removal. Service-principal keys (per-key minted or canonical) remain valid after any human
  member removal but see only owner-null workspace-visible resources plus resources explicitly
  granted to that service principal. In `owner_scoped_strict`, operators should use dedicated
  service-principal keys per automation and grant only needed resources; do not treat a
  service-principal key as a path to human-private resources.
- The same orphan principle applies to future subject types: disabling or deleting a subject never
  cascades deletion and never converts ownership to null.
- The deployment marker and its startup/heartbeat rules are defined only in ADR 0065; membership
  removal does not alter the marker.

### Confused Deputy prevention and asynchronous execution

The following rules are hard REST/store rules, not worker or frontend conventions:

- **Dream creation fail-fast.** Creating a Dream validates that the caller holds `view` on every
  input session and memory store before persisting it. An invisible input returns 404 and no Dream
  or execution work is created. If a future request field names an output memory store, the caller
  must hold `use` on that store; an invisible store returns 404 and a visible store without `use`
  returns 403.
- **Dream execution-time re-check.** After the Dream executor claims a lease (ADR 0062) and before
  reading any input session or memory content or calling the model provider, it re-evaluates
  authorization for the Dream's recorded creator:
  - a human creator must still be an active Workspace member and must still hold `view` on every
    input under the current profile and `AuthorizationFacts`;
  - a service-principal creator (`service_account`) must have `principals.disabled_at IS NULL` and
    must still hold `view` on every input; revoking the API key affects future requests and does
    not retract resource sharing the principal already created, and key-level background provenance
    is deferred;
  - a historical Dream with a null `created_by_principal_id` is allowed only when every input
    resource is owner-null; any owned input fails the re-check.

  If the re-check fails, the executor marks the Dream `failed` without reading inputs, creating
  outputs, or billing usage, and writes structured audit with `outcome = deny`, `reason =
  authorization_revoked`, and `execution_identity = dream_executor` in the fenced terminal
  transaction. Lease generation fencing and failure semantics from ADR 0062 remain in force.
- **In-flight execution.** Once the re-check passes and model inference begins, the in-flight job
  completes under the normal lease and cancellation rules; there is no per-token revocation inside
  a single model call. Revocation or removal affects future executions and, if observed before
  inference, fails the Dream as above.
- **Session creation and resource attachment.** Creating a session or attaching a resource to a
  session validates the caller's permission on the target resource: a file read-only mount
  requires `view`; a memory-store read-only mount requires `view`; a writable memory-store mount
  requires `use`. Invisible targets return 404 and visible targets lacking the required action
  return 403. A shared session does not automatically share its attached files or memory stores;
  a collaborator needs a separate grant on each attached resource to view it.
- **Artifact and derived-resource ownership.** New files and memory stores created by a session or
  its worker inherit the session's owner pair, and a deployment run session inherits the
  deployment's owner rather than the triggering user. A dream's newly created output memory store
  inherits the Dream's owner. Writing into an existing shared memory store keeps that store's
  owner and only requires the validated mount permission; it does not re-own the store. Workers,
  Dream executors, and schedulers never become resource owners.
- **Bypass coverage.** SSE open/replay, events, threads and thread events, session resource lists,
  file metadata and content, memory versions, Dream outputs, and deployment runs all reuse the
  parent or resource predicate from ADR 0064. No handler or worker path performs an unchecked read.

### SSE revocation granularity

Revoking a grant or removing a member takes effect immediately at request granularity: the next
new HTTP request, SSE reconnect or newly built stream, and list/get observe the change, because
decisions are not cached (ADR 0064) and grants are revoked transactionally.

The initial implementation accepts a residual risk for already open SSE streams: a stream that was
authenticated before revocation or member removal is not proactively terminated by that change and
continues until it ends naturally. Existing session delete/archive stream termination (ADR 0048)
remains unchanged and still terminates streams through the existing interrupt/fence channel without
a new SSE event. "Immediate revocation" in this decision is therefore defined as request-granular,
not as real-time termination of open streams; proactive termination requires a separate ADR.
Documentation and compatibility notes must state this limitation explicitly.

### Worker and session-token invariants

The `ma_env_` Environment key allowlist and the `ma_st_` session token bound to a work item and
claim generation keep their exact semantics in all three isolation profiles. No user or principal
dimension is added to the worker protocol; claim generation fencing is unchanged. Worker hydration
of session files remains claim-bound. Authorization for user-facing access is evaluated by the
server before work is created and at attachment/execution checkpoints; worker-created artifacts
inherit the session owner without granting the worker identity any ownership. The stale-profile
guard exemptions for these routes are defined in ADR 0065.

### Error semantics

- Cross-Workspace resources, non-members, invisible resources, and orphaned resources for ordinary
  members return `404 not_found_error` without leaking existence.
- A visible resource with an insufficient role or action returns `403 permission_error`; share
  management denials use `error.details.error_code = "resource_not_shared"`; ordinary-member claim
  denial uses `claim_not_allowed`.
- A replica observing a stale isolation profile returns `503` with
  `error.details.error_code = "isolation_profile_stale"`; a marker or heartbeat read failure returns
  `503` with `isolation_profile_unavailable` (ADR 0065).
- Grant, transfer, and claim invariant violations (invalid role or grantee, invalid expiry, owner-null
  share, claiming an owned resource, `owner_scoped_strict` `workspace_members` grant, inactive
  transfer target, grant limit exceeded) are rejected with 4xx validation or conflict errors before
  mutation, with no side effects. Exact status codes and `error.details.error_code` values are
  specified in the design document and registered in `docs/compatibility.md`.
- Pinned error envelopes are unchanged; new Runtide error codes appear only on Runtide extension
  routes or the new marker fail-closed conditions.

### Migration and compatibility

- Migrations are append-only and expand-only per ADR 0005: nullable ownership/creator columns,
  resource grants, deployment marker (ADR 0065), and nullable audit columns (ADR 0065). No
  historical ownership is guessed or backfilled.
- Historical resources remain owner-null and workspace-visible under RBAC until explicitly
  claimed; they cannot be shared before claim. `ma-server doctor` may report owner-null and
  orphaned counts plus role-based credential guidance. Old binaries ignore new columns and tables;
  default `workspace_shared` deployments see no behavior change, and downgrade regression verifies
  the previous binary on the new schema with the default profile.
- Profile transitions follow the two-step binary and profile rollout in ADR 0065. A rollback that
  drops owner or grant columns is destructive because sharing relationships and ownership are
  lost; upgrade documentation states this.
- Documentation updated when accepted: `docs/compatibility.md` (contract notes, new error codes),
  `docs/admin-api.md` (break-glass, orphaned resources, sharing administration), `docs/upgrade.md`
  (marker, claim, rollback contract), `docs/architecture.md`, `docs/roadmap.md`, and
  `docs/design/identity-workspace-membership.md`.

## Invariants

- Pinned `/v1/**` routes, schemas, queries, events, and SSE streams are unchanged.
- Owner-null resources are not shareable and require claim; claim eligibility is defined only in
  ADR 0064; transfer and claim never change `created_by_principal_id`.
- Grants are single-active-role per subject and resource, never have null grantees, are bounded per
  resource and grantee, preserve revocation history, and never cascade to independently owned child
  resources.
- Member removal revokes active grants in the same transaction and leaves owned resources
  orphaned with the original owner; ordinary members see 404 and only audited admin paths may
  inspect or transfer them. Re-inviting creates a new principal and does not heal orphaned
  resources.
- Dream inputs, Dream execution, session mounts, and artifacts follow the Confused Deputy rules
  above; background executors never become owners or bypass caller visibility.
- Revocation applies to the next request, reconnect, and list/get; open authenticated SSE streams
  are not proactively closed in the initial implementation.
- Worker environment keys and session tokens keep their existing capability-binding and claim
  generation semantics in every profile.

## Non-goals and deferred mechanisms

- No changes to pinned `/v1/**` schema, query parameters, event shapes, SSE behavior, or error
  envelopes.
- No external policy decision point implementation, ABAC, custom roles, Organization policy, or
  approval workflow in the core; the extension interfaces remain for providers.
- No User Profile isolation or User Profile as an authorization subject.
- No UI or BFF implementation; capability fields are the server contract for a UI.
- No cross-Workspace sharing; ownership and grants remain inside one Workspace and RLS boundary.
- No per-token or mid-model-call revocation inside an already authorized in-flight Dream; checks
  occur at creation and before reading inputs, and future executions re-check.
- No proactive termination of already open SSE streams on revocation; that requires a separate ADR.
- No key-level provenance for asynchronous Dream re-checks; the recorded creator principal is
  re-evaluated.
- No change to worker environment-key routing, session-token capability binding, claim generation
  fencing, or the worker protocol.
- No ownership backfill or guessing; no second RLS GUC.
- Ordinary-member claim of arbitrary owner-null resources and group grant creation are deferred
  until their subject and policy rules are defined. Service-account grants are not deferred:
  `grantee_type = 'principal'` accepts active `user` and `service_account` principals (ADR 0064).

## Acceptance criteria

- A parameterized authorization matrix covers subjects (owner, same-Workspace non-owner member,
   `builtin:viewer`/`operator`/`editor`/`manager` grantees, `workspace_members` grantee, admin in
  `owner_scoped` (implicit audited override), admin in `owner_scoped_strict` without break-glass,
  admin in `owner_scoped_strict` with break-glass,
  cross-Workspace caller, removed member with old credential, environment key, and session token)
  across all five privacy resource types, all actions, and all three profiles, asserting list sets
  and status codes. Invisible access is 404 and visible insufficient action is 403 in owner-scoped
  profiles; `workspace_shared` matches current behavior.
- Bypass negative tests cover SSE open and replay with `Last-Event-ID`, session events, threads
  and thread events, file content, memory versions, Dream outputs, deployment runs and derived
  session ids, git-credential routes, and enrollment enumeration; every path reuses the resource
  predicate or its existing allowlist.
- The policy property test from ADR 0064 covers owner-null, owner, grant roles, expiry,
  revocation, `workspace_members`, and `owner_scoped_strict` ignoring of `workspace_members`;
  `PostFilter` remains restricted to a controlled external provider.
- Confused Deputy tests prove: a Dream referencing another member's private session or memory
  store is rejected with 404 and creates no Dream work or input reads; a session attaching another
  member's private file or memory store is rejected; a Dream authorized by a grant that is
  revoked before executor claim fails as `failed` with `authorization_revoked` audit and reads no
  input; a human creator removed before re-check, a disabled service-principal creator, and a
  historical creator-null Dream with any owned input all fail closed, while a creator-null Dream
  with all owner-null inputs is allowed; artifact files/memory stores inherit the session owner
  and are unreadable by non-owners; a shared session does not share an attached file or memory
  store; writing an existing shared store keeps its owner.
- Asynchronous revocation tests cover revocation before executor re-check (fails closed), member
  removal before re-check (fails closed and audited), and in-flight execution after a passing
  re-check (completes under normal lease/cancel rules).
- Member-removal tests prove the same transaction revokes active grants and bound credentials
  (including grants on the removed principal's owned resources, so collaborators lose access until
  admin transfer), owned resources remain orphaned with the original owner rather than
  owner-null, ordinary members receive 404, audited admin access works in both profiles, and admin
  transfer/archive/delete works without making the resource workspace-visible. Re-inviting the
  same identity assigns a new principal id, leaves the old principal disabled, and does not heal
  the orphaned resource without explicit admin transfer.
- Worker invariance tests prove environment-key queue routes, session-token allowlist routes, and
  claim generation fencing behave identically in all profiles, and worker/session artifacts
  inherit the session owner rather than worker identity.
- `/v1/runtide/**` contract tests prove every literal share/transfer/claim route and context
  capability field, idempotent role-change `PUT` and repeated `DELETE`, request body validation,
  and error codes; transfer accepts active human and service-account principals while rejecting
  disabled/removed principals and synthetic `workspace_members`. The implemented error codes are
  registered in the `docs/compatibility.md` implementation checklist.
- Default `workspace_shared` runs the existing test suite, cross-Workspace RLS tests, official
  SDK/worker smoke checks, and spec checks with zero regression and no pinned wire diff.
- Schema, plan, and concurrency tests cover expand-only migration on data-bearing fixtures, owner
  pair checks, no null grantees, single-active role, expired re-grant handling, revocation history,
  share-vertex limits (64 per resource, 256 per grantee), share-versus-delete, grant refetch versus
  member removal, and transfer-versus-event-write lock ordering following the design document's
  lock order. `EXPLAIN` tests prove owner-filtered pagination and grant `EXISTS` queries use the
  owner and grant indexes.
- SSE revocation tests prove a revoked grant or removed member is rejected on the next request,
  reconnect, and list/get, while an already open authenticated stream continues under the
  documented residual-risk semantics until natural end or existing session delete/archive
  termination.
- Downgrade regression runs the previous binary against the new schema with the default
  `workspace_shared` profile and proves no behavior or protocol regression.

## Consequences

- Runtide gains a complete sharing and ownership API under `/v1/runtide/**` while pinned clients
  and workers remain unchanged. Owners can share, revoke, transfer, and claim resources, and
  admins can recover orphaned or owner-null resources through audited paths.
- Confused Deputy and asynchronous execution paths are closed by explicit validation and
  re-check rules; artifact ownership stays predictable across background execution, and worker
  protocol compatibility is preserved.
- Member removal becomes safe for privacy: removed owners leave orphaned resources instead of
  broadcast-visible ones, and active grants are revoked transactionally.
- SSE revocation is intentionally request-granular in the initial implementation; operators and
  clients must not rely on immediate termination of open streams until a separate decision adds
  proactive close semantics.
- Implementation cost concentrates in authorization checks at resource attachment, Dream
  creation/execution, artifact creation, and every bypass read path; each must be added to the
  matrix and kept on the single policy/compiler path.
- Audit volume includes grant changes, transfers, claims, admin overrides, break-glass, and
  asynchronous denials; operators need upgrade documentation for claim, orphan handling, sharing
  semantics, and destructive rollback.
- UI/BFF clients must use the extension routes and error codes; pinned clients see only a narrowed
  visible set.

## Rejected alternatives

- **Add share or owner fields to pinned `/v1/**` routes.** This breaks the pinned schema,
  official SDKs, and worker matrix; `/v1/runtide/**` already provides an extension surface.
- **Add an `include_shared` query parameter to pinned lists.** It changes wire behavior and
  leaks ownership concepts; a dedicated share list endpoint carries the distinction.
- **Identify resource routes with an undefined `{resource_type}` wildcard.** Stored types are
  singular while public resource paths are plural; literal plural routes prevent mismatch and make
  the surface testable by `spec-check` and route tests.
- **Filter resources only in handlers or only for list endpoints.** Bypass paths (SSE, events,
  threads, content, memory versions, Dream outputs, runs) would leak, and list/get semantics
  would drift; one store compiler and shared predicates close all paths.
- **Validate Dream inputs only at creation.** A grant revoked or member removed before execution
  would let the background executor read private inputs; the lease-time re-check closes the race.
- **Require human membership for every Dream creator.** Per-key and canonical service principals
  have no membership rows; requiring membership would fail every API-key-created Dream. Checking
  human membership for human creators and non-disabled principal state for service creators
  matches the credential model.
- **Treat a null Dream creator as always denied or always allowed.** Historical Dreams lack creator
  attribution; allowing them only when every input is owner-null protects owned inputs without
  breaking legacy workspace-visible Dreams.
- **Have Dream executor re-check after reading inputs or inside each model token.** Reading before
  authorization leaks data, and per-token revocation makes in-flight jobs unpredictable; the
  check occurs after lease claim and before any input read.
- **Proactively terminate open SSE streams on revocation now.** Existing stream termination is tied
  to session delete/archive and the worker claim fence, not to grant rows; a new cross-process
  close mechanism would add scope and latency semantics. The initial decision documents the
  residual risk and leaves real-time revocation to a separate ADR.
- **Cascade a session share to its attached files and memory stores.** Sharing a session would
  silently expose unrelated private content; collaborators need explicit grants per resource.
- **Transfer ownership or convert to owner-null on member removal.** Automatic transfer changes
  ownership without consent, and owner-null conversion makes private data workspace-visible;
  orphaned owner plus audited admin transfer preserves privacy.
- **Expect re-invitation to restore access to orphaned resources.** A re-invite mints a new
  principal and disables the old one; auto-rebinding would silently re-grant old private data.
  Explicit audited transfer is the recovery path.
- **Turn owner-null resources into shares immediately or guess historical owners.** Owner-null
  means workspace-visible and non-shareable; explicit claim is accountable, and guessing from
  audit text misattributes service data.
- **Add user identity or per-token checks to the worker protocol.** Official worker compatibility
  is a release constraint; server-side validation plus capability-bound session tokens already
  enforce execution access.
- **Use an external policy engine or ReBAC service for sharing and execution checks.** It adds a
  second runtime and consistency plane; the pure `PolicyProvider` and `RoleRegistry` extension
  points cover future providers without forking the core.
- **Allow ordinary members to claim arbitrary owner-null resources.** Claiming legacy/service data
  requires an accountable owner/admin or recorded creator; broader member claim needs a separate
  product decision.
