# ADR 0065: Isolation profiles and authorization audit

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0005](0005-storage-secrets-and-migrations.md), [ADR 0014](0014-pre-1.0-release-policy.md), [ADR 0016](0016-tenancy-identity-and-isolation.md), [ADR 0034](0034-pgbouncer-transaction-pooling-and-rls.md), [ADR 0060](0060-workspace-membership-and-workspace-lifecycle.md), [ADR 0062](0062-minimal-dream-executor.md), [ADR 0064](0064-runtime-authorization-core.md), [ADR 0066](0066-resource-sharing-transfer-claim-and-execution-authorization.md), [`docs/design/authorization-core.md`](../design/authorization-core.md), [`docs/design/identity-workspace-membership.md`](../design/identity-workspace-membership.md), [`docs/architecture.md`](../architecture.md), [`docs/compatibility.md`](../compatibility.md), [`docs/admin-api.md`](../admin-api.md), [`docs/upgrade.md`](../upgrade.md), [`docs/roadmap.md`](../roadmap.md)

## Context

Runtide needs a security posture that operators can choose per deployment but cannot lower through
ordinary runtime configuration. Workspace runtime settings are writable through the API with the
`workspace_write` scope, take effect on the next harness step, and leave no deployment-level
decision record. Putting member isolation there would let a Workspace-level credential downgrade
its own privacy boundary and would conflict with the store/RLS enforcement model (ADR 0016,
ADR 0034, ADR 0060). The isolation posture is a deployment contract alongside deployment profile
and KMS configuration, validated at startup.

A deployment-level constant is still not enough during rolling updates. If a replica only checks a
recorded profile at startup, a new replica can advance the database marker to a stricter profile
while old replicas configured for a more permissive profile keep serving protected requests. A
deployment must be able to detect and drain such lagging replicas without a distributed
coordinator, and stale replicas must fail closed rather than continue allowing access.

Administrative access needs the same rigor. Owner-scoped profiles distinguish ordinary member
access from Workspace admin access, and the strict profile requires an explicit break-glass
declaration with a reason. Before this decision, `audit_log` records actors as unstructured text
and carries only generic outcome fields, so it cannot reliably answer who acted as a principal,
which global user or subject was involved, what isolation action occurred, what execution identity
performed it, or why it was allowed or denied.

## Decision

### Deployment isolation profile

`MA_ISOLATION_PROFILE` is a deployment-level startup configuration, parsed and validated with the
server configuration before serving requests. It is not a Workspace runtime setting and cannot be
changed through any API, PATCH route, header, or harness setting.

Its values are:

| Value | Rank | Visibility model |
|---|---|---|
| `workspace_shared` | 0 | Default; current Workspace-shared RBAC behavior and byte-compatible wire output |
| `owner_scoped` | 1 | Resource ownership, grants, owner-null workspace visibility, implicit audited admin override |
| `owner_scoped_strict` | 2 | Same as `owner_scoped`, but admin visibility requires explicit break-glass context and reasons; `workspace_members` grants on owned resources are rejected and ignored |

- An unset value resolves to `workspace_shared`; an invalid value fails startup.
- All three values are valid in every deployment profile; there is no hidden production-only default
  or asymmetric validation.
- Configuration check and doctor output print the effective profile. `GET /readyz` and metrics
  expose the current profile; `GET /healthz` stays uninformative so unauthenticated probes do not
  learn deployment policy. `GET /v1/runtide/context` capabilities add `isolation_profile` and
  `sees_others_resources` because that endpoint is a Runtide extension surface, not pinned wire.
- The profile is one deployment-wide choice that implies the per-resource behavior fixed in
  ADR 0064; no separate session-only switch is introduced.

### Database marker and monotonic startup

A global single-row marker records the effective deployment profile in the database. Its DDL,
table privileges, and connection-role usage are specified in the design document; this section is
the normative source for marker ownership and startup rules:

- The marker is deployment-global, not workspace-owned, and is not exposed through Workspace DML
  routes. It is part of database state and survives backup and restore.
- `deployment_isolation_profile` is not in the PostgreSQL RLS owned-table array and has no RLS
  policy. The migration role owns it; `PUBLIC` privileges are revoked and only `SELECT`, `INSERT`,
  and `UPDATE` are granted to `runtide_app` and `runtide_bg`. Runtime roles receive no `DELETE` or
  DDL privilege. Startup marker writes and heartbeat reads use the application connection role;
  background heartbeat reads use the background connection role.
- On first startup the server inserts the marker with its local profile. On every start the server
  compares its local profile rank with the marker rank:
  - local stricter than marker: atomically advance the marker under a row lock or conditional
    update and record the time; a concurrent starter cannot regress the marker to a weaker value;
  - local equal to marker: continue normally;
  - local weaker than marker: refuse to start unless the explicit startup flag
    `--allow-isolation-profile-relaxation` is present.
- A relaxation requires the explicit flag and updates
  `deployment_isolation_profile.previous_profile` and `relaxed_at` while emitting a structured
  operational log entry with the previous/new profile and signed reason. It is not written to the
  workspace-scoped `audit_log` because startup has no workspace id; it cannot be triggered through
  any runtime API. Normal tightening needs no flag.
- Restoring a backup or PITR snapshot restores its marker as database fact. If the restored marker
  is stricter than the environment profile, the same startup rule applies and the server fails
  unless the relaxation flag is supplied.

### Rolling heartbeat and fail-closed stale replicas

Each `ma-server` instance runs a lightweight background heartbeat that reads the single-row marker
every few seconds and caches the latest observation for readiness and request gating. No
distributed coordinator, consensus service, or external lock is introduced.

When a live process observes `local_profile < db_marker`:

- `GET /readyz` returns `503` and the metric `isolation_profile_matches_db_marker` becomes `0`, so
  load balancers and orchestrators drain the instance;
- protected requests fail closed with `503` and
  `error.details.error_code = "isolation_profile_stale"`, using the existing error envelope; no
  permission decision is served after the stale condition is observed;
- metrics continue to expose `isolation_profile` and `isolation_profile_matches_db_marker`;
  `/healthz` stays minimal; the process remains alive for diagnostics rather than being killed;
- after the instance restarts with a profile matching the marker, the heartbeat reports a match,
  readiness returns to healthy, and protected requests resume.

The guard never fails open. A confirmed observation that the marker has tightened
(`local_profile < db_marker`) fails closed immediately as above. A transient marker or database
heartbeat read failure does not flip readiness on the first failure: the instance retains its last
successful matching observation only within a bounded grace window. It enters
`isolation_profile_unavailable` (and `/readyz` returns `503`, the match metric is `0`, and protected
requests fail closed with `503 isolation_profile_unavailable`) when either two consecutive heartbeat
reads fail or no successful marker read has occurred for 15 seconds, whichever comes first. The
grace window is a bounded stale-observation allowance, not fail-open: after either threshold the
instance stays unavailable until a successful read confirms a match. Marker state inconsistent with
startup (a marker weaker than the local profile because of external database intervention) is a
confirmed observation and is treated as `isolation_profile_unavailable` immediately, with an
operational log entry.

The protected set is human user-facing and Workspace API key requests under `/v1/**`, including
business, admin, and extension routes and new SSE connection opens. Exempt from this additional
stale/unavailable guard are the worker/data-plane routes authenticated with `ma_env_` environment
keys and `ma_st_` session tokens (the existing allowlists), and the public enrollment routes
`GET /user-profiles/enrollment/{token}` and `POST /user-profiles/enrollment/{token}/complete`;
operational `/healthz`, `/readyz`, and `/metrics` stay reachable for diagnostics. The exempt
surface is not a user data plane: worker and session-token requests remain capability- and
claim-bound, and enrollment remains token-bound. Worker and enrollment requests do not receive the
extra guard error, but database unavailability still fails under their own failure semantics.

Because the check is periodic, detection is bounded by the heartbeat interval; tightening requires
the binary to understand the marker. The two-step upgrade runbook in `docs/upgrade.md` is:

1. Roll out binaries that understand the marker and heartbeat while keeping the current profile
   unchanged, and wait until all serving replicas run that binary.
2. Switch `MA_ISOLATION_PROFILE` to the stricter profile and roll restart. Any lagging replica that
   still has the old profile observes the stricter marker, becomes unready, and fails protected
   requests closed until restarted.

Mixing a binary that does not enforce marker heartbeat with a stricter marker is forbidden;
operators must complete step 1 before advancing the profile in step 2.

### Admin visibility and break-glass

- In `owner_scoped`, a caller with the Workspace owner or admin role and the appropriate
  administrative authority may implicitly override ownership for a resource, within the actions
  its Workspace role permits. Every override access writes a mandatory structured audit record
  (`isolation_action = owner_view`, reason `admin_override`); no special header is required.
- In `owner_scoped_strict`, implicit admin visibility does not exist. An administrator must supply
  a dedicated break-glass request header plus a non-empty reason; the request context carries a
  `BreakGlassContext` and the decision records isolation action `break_glass` and reason
  `break_glass`. Without a valid declaration the administrator is treated as an ordinary member:
  an invisible resource returns 404, and only ownership or an explicit grant grants access.
- Break-glass and admin override never elevate the caller's Workspace RBAC role; they only satisfy
  the resource visibility layer.
- Every break-glass and admin-override access is audited. Ordinary owner self-access is not
  recorded as a high-frequency audit row, and normal access to owner-null workspace-visible
  resources is not recorded as an owner view.

### Structured authorization audit

`audit_log` is extended expand-only with nullable structured columns, while the existing
`audit_log.details jsonb` remains available only for supplementary payloads. The structured columns
and their DDL are specified in the design document:

- `principal_id` — acting Workspace principal;
- `user_id` — global human user when the actor is a human identity;
- `subject_type` and `subject_id` — the affected subject (owner, grantee, or evaluated creator);
- `isolation_action` — the isolation/authorization action, such as `owner_view`, `break_glass`,
  `grant.created`, `grant.revoked`, `owner.transferred`, or `owner.claimed`;
- `execution_identity` — `worker`, `dream_executor`, or `scheduler` for background execution, and
  null for user requests;
- `reason` — `owner`, `grant`, `admin_override`, `break_glass`, or `authorization_revoked`.

Authorization audit reuses the existing `outcome` column for `allow` and `deny` rather than adding
a second outcome column. Existing audit rows retain `success`/`failure` values and legacy null
structured columns; readers accept both value sets. No backfill is attempted for legacy rows, and
old binaries ignore the new nullable columns.

Audit is mandatory for:

- admin overrides and break-glass access;
- grant creation, role change, and revocation;
- ownership transfer and claim;
- Confused Deputy rejections and Dream asynchronous authorization denials (`reason =
  authorization_revoked`, `execution_identity = dream_executor`);
- allowed non-owner access paths (grant-based, admin override, and break-glass) and explicit deny
  or revocation refusals on visible resources.

Deployment profile relaxation is excluded from the workspace-scoped `audit_log` because startup
has no workspace id; it is recorded in `deployment_isolation_profile.previous_profile`/`relaxed_at`
and structured operational logs.

Ordinary owner self-reads and owner-null normal workspace access are not high-frequency audited.
Invisible-resource 404 probes are not written as authorization audit rows. Grant, transfer, claim,
and membership-change audit rows are written in the same transaction as the mutation; Dream async
denial audit is written in the same fenced terminal transaction that marks the Dream failed
(ADR 0062, ADR 0066).

### Documentation and compatibility

Pinned `/v1/**` responses and error envelopes are unchanged except for the new Runtide error codes
on the marker fail-closed conditions (`isolation_profile_stale` and
`isolation_profile_unavailable`) and optional fields on `/v1/runtide/context`. Config check and
doctor report the effective profile. Documentation updated when this decision is accepted:
`docs/compatibility.md` (contract notes, new error codes), `docs/admin-api.md` (break-glass and
relaxation administration), `docs/architecture.md`, `docs/upgrade.md` (marker rules and two-step
runbook), `docs/backup-restore.md` (marker as database fact), `docs/roadmap.md`,
`docs/design/identity-workspace-membership.md`, and `.env.example` (`MA_ISOLATION_PROFILE`).

## Invariants

- The isolation profile is deployment startup configuration; no runtime setting or API can lower
  it.
- `workspace_shared` remains the default and keeps existing behavior.
- The database marker is single-row, global, monotonic under normal startup, and lowered only via
  the explicit relaxation flag recorded in marker metadata (`previous_profile`/`relaxed_at`) and
  structured operational logs. The marker table is not workspace-owned, has no RLS, and grants
  runtime roles only `SELECT`, `INSERT`, and `UPDATE`.
- Once an instance observes `local_profile < db_marker`, it becomes unready and fails protected
  requests closed with `503 isolation_profile_stale`.
- A marker read or heartbeat read failure never fails open: it is tolerated only for the bounded
  grace window (at most two consecutive failures or 15 seconds without a successful read); once
  either threshold is crossed, readiness returns 503, the match metric is 0, and protected requests
  return `503 isolation_profile_unavailable` until a successful read confirms a match.
- Worker environment-key routes, session-token routes, public enrollment routes, and operational
  probes are exempt from the additional stale/unavailable guard without changing their own
  capability, claim, token, or DB-failure semantics.
- Admin override is implicit and audited in `owner_scoped`; admin visibility requires an explicit
  break-glass header and non-empty reason and is audited in `owner_scoped_strict`.
- Authorization audit reuses `outcome` with `allow`/`deny`, leaves legacy rows intact, and adds
  only nullable expand-only columns rather than storing authorization facts solely in `details`.
- Owner self-reads are not high-frequency audited; admin and non-owner paths are.
- Worker and session-token protocol semantics, pinned wire, User Profile status, and RLS GUCs are
  untouched.

## Non-goals and deferred mechanisms

- No distributed coordinator, consensus service, external lock, or cross-replica gossip is added;
  PostgreSQL marker plus per-instance heartbeat is the mechanism.
- No per-Workspace profile override in the core. A future commercial policy provider may layer
  stricter policy above the deployment floor but never below it.
- No approval workflow, ticketing, time-limited break-glass issuance, or break-glass approval in
  the core; the core provides the header, reason, and audit.
- No WORM storage, SIEM export, legal hold, or audit retention policy.
- No changes to pinned `/v1/**` routes, worker or session-token protocol semantics, RLS context,
  or User Profile as an authorization subject.
- No UI for profile management or break-glass; administration is configuration and API/BFF
  responsibility.
- No defense against database or backup operators; marker and audit are application-level facts.
- Edition/commercial scope is not fixed by this ADR; see [`docs/roadmap.md`](../roadmap.md).

## Acceptance criteria

- Invalid `MA_ISOLATION_PROFILE` values fail startup; config check and doctor print the effective
  profile; runtime settings and APIs cannot alter it.
- Startup tests cover marker initialization, equal profile, monotonic tightening, refusal to
  weaken without the flag, weakening with the flag plus audit, concurrent startups never
  regressing the marker, and restored markers following the same rules.
- Schema tests prove the marker table is absent from the RLS owned-table array, has no RLS policy,
  has `PUBLIC` revoked, and grants `runtide_app`/`runtide_bg` only `SELECT`, `INSERT`, and `UPDATE`.
- A simulated stale replica with `local_profile < db_marker` returns `/readyz` 503, fails protected
  requests with `503 isolation_profile_stale`, reports
  `isolation_profile_matches_db_marker = 0`, and recovers after restarting with a matching
  profile; `/healthz` leaks no profile.
- A single transient marker or heartbeat read failure does not immediately fail readiness or
  protected requests; two consecutive failures or 15 seconds without a successful read (whichever
  comes first) return `/readyz` 503, report the match metric as 0, and fail protected requests with
  `503 isolation_profile_unavailable` until a successful read confirms a match. Worker
  environment-key routes, session-token routes, and public enrollment routes do not receive that
  additional guard error and keep their existing semantics.
- The documented two-step runbook is exercised with a lagging replica that drains and fails closed
  after the marker advances; no pinned response or event changes.
- Admin override in `owner_scoped` writes structured audit rows on every access;
  `owner_scoped_strict` without a valid break-glass header and reason behaves as an ordinary member
  (404 on invisible resources), and with them writes break-glass audit rows; neither path raises
  the Workspace RBAC role.
- Owner self-read creates no high-frequency audit row; grant changes, transfer, claim, admin
  override, break-glass, and Dream async denials populate the structured columns and reuse
  `outcome` with `allow`/`deny`; profile relaxation records
  `previous_profile`/`relaxed_at` and operational logs rather than `audit_log`; legacy audit rows
  remain readable; schema migrations are expand-only; new error codes are registered in
  `docs/compatibility.md`.
- Default `workspace_shared` behavior and pinned wire checks remain green.

## Consequences

- Operators get an explicit, deploy-time isolation choice that Workspace credentials cannot
  downgrade. Rolling profile changes have a defined drain and fail-closed behavior, and stale
  replicas are observable through readiness and metrics.
- Admin access is no longer silent: implicit override in `owner_scoped` and explicit break-glass
  in `owner_scoped_strict` are both auditable, and structured columns make authorization events
  queryable by principal, user, subject, execution identity, action, and reason.
- Operations become stricter: changing the profile requires a two-step rollout, old binaries must
  be retired before a marker advance, and relaxation is a deliberate audited flag. Operators
  monitoring readiness must expect temporary 503s while lagging replicas restart, and database
  connectivity failures on marker reads fail protected requests closed.
- Every authorization write path must populate structured audit fields transactionally with its
  mutation, and audit readers must accept both legacy and structured values. Audit volume grows
  for non-owner access while owner self-reads stay unbudgeted by design.
- Documentation and deployment templates must explain `MA_ISOLATION_PROFILE`, marker rules, the
  two-step upgrade runbook, break-glass headers, `.env.example`, and both marker error codes.
- Pinned API behavior, worker/session tokens, and default deployments are unaffected.

## Rejected alternatives

- **Make isolation profile a Workspace runtime setting.** Any credential with workspace-write can
  PATCH runtime settings; a deployment's privacy boundary would be self-downgradable and would
  leave no deployment-level record.
- **Check the marker only at startup.** Old replicas with a weaker local profile would keep
  serving after a new replica advances the marker, creating a mixed-profile security window.
- **Require a distributed coordinator or consensus store for profile rollout.** The deployment
  already has a single authoritative Postgres database and one marker row; a consensus service
  adds a new runtime dependency and failure mode for no additional safety.
- **Read the marker from the database on every protected request.** That adds a database roundtrip
  to every request; a lightweight heartbeat plus immediate fail-closed gating provides the drain
  behavior without a per-request marker query.
- **Fail open when the marker or heartbeat read fails.** Treating a database error as a match
  would let a partitioned replica serve under an unknown or outdated posture, defeating the
  fail-closed guarantee.
- **Apply the stale guard to worker, session-token, and enrollment routes.** Those surfaces are
  capability-, claim-, or token-bound and are not user data-plane requests; failing their protocol
  traffic during profile rollout would stall execution without improving the user-facing posture.
- **Let startup lower the marker to match the environment automatically.** A restored backup or a
  mis-set environment variable would silently weaken the recorded posture; relaxation must be an
  explicit audited flag.
- **Kill stale replicas from the database or a control loop.** Database state cannot safely manage
  processes; marking them unready and failing protected requests closed drains them without
  process-level interference.
- **Store structured authorization fields only in `audit_log.details` JSONB instead of adding
  columns.** JSONB cannot be stably indexed or constrained for the hot query fields (principal,
  user, subject, execution identity, action, reason), cannot express the actor/subject
  relationship or outcome semantics without parsing and application-side validation, and would
  make policy and compliance queries depend on untyped key shapes. `details` stays supplementary;
  typed nullable columns carry the queryable, enforceable authorization facts while reusing
  `outcome`.
- **Add a separate ACL outcome column or separate authorization audit table.** The existing
  `audit_log.outcome` already distinguishes results; reusing it with `allow`/`deny` keeps one
  audit stream, and nullable expand-only columns preserve old readers.
- **Audit every read, including owner self-reads.** High-volume owner reads would bury the
  administrative and sharing events that matter; mandatory audit is scoped to non-owner and
  administrative paths plus mutations and refusals.
- **Implement break-glass approval workflows in the core.** Approval and ticketing are governance
  capabilities above the core; the core enforces header, reason, and audit, and extends later
  through a policy provider.
- **Add per-Workspace policy overrides now.** It multiplies configuration and rollout states; the
  core keeps one deployment floor, and a stricter commercial provider can layer on top later.
