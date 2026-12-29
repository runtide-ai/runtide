# Design: Identity, Workspace, membership, and invitations

- **Status**: Accepted design. Global identity, membership, invitations, user-level/context routes,
  the workspace-selected OIDC cutover (including migration `0056` re-backfill and legacy JIT
  helper removal), and the archived-Workspace lifecycle (owner-only archive endpoint, access gate,
  worker/session/work/scheduler behavior, and no unarchive/delete) are implemented. The companion
  BFF/session contract remains planned; this document records the full target contract.
- **Scope**: Open-source backend contract for a global human identity, Workspace lifecycle,
  membership, invitations, current context, and non-human credential boundaries.
- **Out of scope (this design)**: SAML/SCIM, IdP group sync, cross-organization governance,
  compliance/WORM/SIEM, billing/chargeback, multi-region/multi-cluster control planes,
  enterprise connectors, fine-grained ABAC/approval workflows, and presentation/layout.
- **Related**: [ADR 0005](../adr/0005-storage-secrets-and-migrations.md),
  [ADR 0008](../adr/0008-auth-context-and-workspace-selection.md),
  [ADR 0009](../adr/0009-provisioning-and-clarifications.md),
  [ADR 0010](../adr/0010-credential-dispatch-and-idempotency.md),
  [ADR 0016](../adr/0016-tenancy-identity-and-isolation.md),
  [ADR 0023](../adr/0023-oidc-jwt-verification-backed-by-jsonwebtoken.md),
  [ADR 0034](../adr/0034-pgbouncer-transaction-pooling-and-rls.md),
  [`docs/admin-api.md`](../admin-api.md),
  [`docs/compatibility.md`](../compatibility.md),
  [identity/workspace auth contract](identity-workspace-auth-contract.md).

## 1. Contract and goals

This design closes the open-source human identity and team lifecycle on top of the existing
workspace-scoped control plane. Workspace is the only hard tenant boundary in this design.

The contract is:

- A person authenticates through OIDC and the same-origin BFF session. The server derives a
  global user from the verified `(issuer, subject)` identity, never from an unverified email.
- A global user can be an active member of one or more Workspaces. Membership and existing
  `principal_roles`, not an OIDC role claim or a workspace API key, authorize human access.
- First OIDC login does not silently create a personal Workspace and does not silently create a
  viewer principal. A user with no membership can list/create Workspaces, look up/accept an
  invitation, or read context without a selected Workspace.
- `ma-server bootstrap --workspace-name ... --admin` remains the root-of-trust path that creates
  an initial Workspace, an owner service principal, and a one-time admin key. That service
  principal is a legitimate owner-level inviter for the first human owner.
- Stored roles remain `owner`, `admin`, `developer`, `viewer`. Product-level naming may label
  `developer` as "member"; wire/storage values do not change in this design.
- Member administration covers membership only: all members share Workspace resources; this
  design does not introduce per-resource ACLs.
- Invitations use high-entropy opaque links and do not require email/SMTP.
- Public Claude Managed Agents API JSON/OpenAPI and Environment Worker protocol **wire shapes**
  remain unchanged. Human OIDC auth/selection semantics on existing `/v1/**` requests change as
  specified below; the §5.2 archived-Workspace gate also changes worker-visible scheduling/poll
  behavior and is part of the compatibility notes.
- New endpoints are under `/v1/runtide/**`; Organization stays internal and has no new auth or
  management plane in this design.

## 2. Baseline and implemented change

| Area | Baseline before this design | Target (implemented) |
|---|---|---|
| Tenant model | `organizations`/`workspaces` exist; only `org_default` is used; RLS is workspace-based | Workspace remains the only hard tenant; Organization stays internal data |
| Human identity | OIDC bearer verifies one issuer/audience/JWKS; token requires signed workspace claim; first login can create a workspace `user` principal as `viewer` | Global user + verified identity; active membership decides access; no silent workspace or viewer creation |
| Membership | `principals` are workspace-scoped; same IdP subject in two Workspaces becomes unrelated principals | Global user, user identities, and explicit workspace memberships with a workspace principal |
| Invitations | None | Token-hash invitations with lookup/preview, expiry, revocation, atomic single use, role rules |
| Workspace lifecycle | Current-Workspace `GET/PATCH` admin routes; `bootstrap` CLI creates Workspaces | User-level list/create, current-Workspace rename, and owner-only archive are implemented with the archived-Workspace access gate and worker/session/work/scheduler behavior; no unarchive or delete; bootstrap remains operator root |
| Context | No caller/workspace/principal/roles/auth-source endpoint | Add `GET /v1/runtide/context` |
| Role source | `principal_roles` authoritative; OIDC roles claim does not grant roles | Keep `principal_roles`; OIDC claims still do not grant roles |
| Admin API convention | Current-Workspace implicit, no `{workspace_id}` path, cross-Workspace resources return 404 | Preserve convention; member/invitation admin routes are current-Workspace; multi-Workspace list/create and invitation accept are user-level routes |
| Compatibility | `/v1/**` is pinned OpenAPI; Runtide-owned routes live under `/v1/runtide/**` | New endpoints live under `/v1/runtide/**`; pinned `/v1/**` JSON/OpenAPI wire shapes and Environment Worker wire shapes remain unchanged, while human OIDC auth/workspace-selection semantics and the §5.2 archived-Workspace worker-visible gate on existing routes intentionally changed and are documented in `docs/compatibility.md` and the auth ADR |

Existing credentials remain capability-scoped:

- Workspace API key (`ma_key_...`): fixed to one Workspace, not a human login credential;
- Environment key (`ma_env_...`): fixed to one Environment;
- Session token (`ma_st_...`): fixed to one Session/work claim.

## 3. Auth context, identity, and Workspace selection

### 3.1 Global identity resolution

 `ma-server` verifies the OIDC bearer as today. The verified `(issuer, subject)` maps through
 `user_identities` to one `users` row. If none exists, the server creates the global user and
 identity only after successful verification. `display_name` and optional email are display
 metadata; identity keys and authorization never use email.
 
 Issuer/subject normalization is fixed to ASCII-only whitespace and control handling:
`normalize_issuer(value)` rejects ASCII control characters first (`0x00..=0x1F`, `0x7F`),
then trims ASCII space `0x20` from both ends and removes trailing `/` characters;
`normalize_subject(value)` rejects ASCII control characters first, then trims ASCII space `0x20`
from both ends. Rust must use ASCII-only trimming (never Unicode `str::trim()`), and SQL uses
`btrim(value, ' ')`/`rtrim(..., '/')` with an explicit control-character rejection; an empty
result fails. The configured OIDC issuer is normalized by the same function at config load and
verification; issuers are not lowercased wholesale (path segments are case-sensitive). The auth
ADR records this exact helper and requires Rust + SQL migration cross-language fixtures.

OIDC resolution is a security-definer function taking only verified `(issuer, subject,
display_name)`—never a caller-supplied `user_id`: normalize, read an existing `user_identities`
row and return its `user_id` if present (runtime always trusts the stored mapping, allowing a
future multi-identity model). If absent, derive `usr_...` inside the function as `usr_` + first
32 lowercase hex chars of the SHA-256 of the UTF-8 byte sequence
`"runtide/user/v1" || 0x00 || issuer || 0x00 || subject` (where `0x00` is one NUL byte, not
literal backslash-zero; SQL uses `convert_to('runtide/user/v1','UTF8') || decode('00','hex') ||
convert_to(issuer,'UTF8') || decode('00','hex') || convert_to(subject,'UTF8')`; shared fixture
issuer `https://issuer.example` + subject `alice` => `usr_171b1260116d06f96598af10d2304e26`),
insert the
user with `ON CONFLICT (id) DO NOTHING`, and capture whether the INSERT actually created a row
(`GET DIAGNOSTICS ... ROW_COUNT`). If it did not insert, the existing user id must already be
owned by the same `(issuer, subject)` identity; an orphan `users` row or a different identity
owning that id (including a seeded row with no `user_identities` entry) raises an exception —
never silently merge. On a newly inserted user, verify no different identity owns that user id.
Insert the identity with `ON CONFLICT (issuer, subject) DO NOTHING` and re-read the identity's
`user_id`; if the stored mapping's user id differs from the derived id for a newly inserted
identity, raise. Display metadata may be refreshed without changing identity ownership. Concurrent
first-login requests converge on one user/identity and must be covered by concurrency and seeded
orphan/collision tests.
 
 Global user/identity resolution writes have no Workspace context and are **not** written to
 `audit_log` (whose `workspace_id` is NOT NULL and workspace-RLS-scoped). Workspace-owned effects
 created by the same request (membership, role, invitation, Workspace) use normal workspace audit;
 This design does not fabricate a workspace id for global identity writes.

OIDC `roles` claims do not confer authorization. Membership plus `principal_roles` for the active
Workspace principal determine access. This keeps the existing non-privilege semantics of OIDC
claims and keeps IdP group entitlement out of this design.

### 3.2 Selecting the active Workspace for human requests

 The same-origin BFF session selects the active Workspace and forwards the verified OIDC bearer
 plus a workspace selector derived from the session. The selector is fixed by ADR 0060 as the
 Runtide extension header `x-runtide-workspace-id` and is **non-authorizing input**: the
 server verifies membership on every request. This design has no cryptographically verifiable BFF-to-
 server assertion, so `ma-server` cannot distinguish a BFF-forwarded bearer from a direct OIDC
 bearer; all OIDC requests therefore report `auth_source = "oidc"`, and cookie/CSRF/Origin
 protection is a BFF responsibility, not a ma-server-verifiable session property.
 
 1. `ma-server` verifies the OIDC identity first.
 2. If the selector is present, it overrides an OIDC default workspace claim.
 3. If no selector is present, a configured OIDC workspace claim may supply the default.
 4. Resolve the selected Workspace's **active membership for that user first**. Unknown, removed,
    non-member, or missing membership returns `403 permission_error` with
    `details.error_code = "workspace_not_accessible"` (same response for unknown and non-member
    IDs; no existence leak). This check precedes archive-state disclosure.
 5. Only after active membership is established, an archived Workspace returns
    `403 permission_error` with `details.error_code = "workspace_archived"` for normal data/admin
    routes. Resource-level cross-Workspace lookup remains `404 not_found_error`.
 6. No arbitrary Workspace may be selected by an API key or a non-member OIDC user.
 
 The existing `anthropic-workspace-id` header is never a selector. For human OIDC requests, if it
 is present it is an assertion that must equal the final selected Workspace; mismatch returns
 `403 permission_error` with `details.error_code = "workspace_not_accessible"`, and if no
 selection exists it does not create one (`workspace_selection_required`). For workspace-bound
 credentials it keeps its existing fixed-binding assertion behavior (mismatch remains the existing
 `404 not_found_error` semantics).
 
 Human requests that need a Workspace but have no selector and no usable default return
 `400 invalid_request_error` with `details.error_code = "workspace_selection_required"`.
 
 `GET /v1/runtide/context` and `GET /v1/runtide/workspaces` are explicit read-only exceptions for
 archived Workspace visibility: an active member of an archived Workspace sees its `archived_at`
 and read-only context/list entry. A non-member selecting an archived Workspace still receives
 `workspace_not_accessible`. Context may also be called with no selected Workspace and returns
 `workspace: null` / `principal: null` for an OIDC user; when a Workspace is selected and
 accessible, those fields are always non-null. Invitation lookup/accept use the valid invitation
 token's bound Workspace instead of a selector/membership lookup; archived workspace handling is
 defined in §5.4.

### 3.3 User-level auth lane and route families

Workspace data/admin routes continue through the workspace `AuthContext`/RLS pipeline. User-level
extension routes (`GET/POST /v1/runtide/workspaces`, `POST /v1/runtide/invitations/lookup`,
`POST /v1/runtide/invitations/accept`, and OIDC `GET /v1/runtide/context` without workspace)
must run an explicit user-level auth lane: OIDC/BFF verification, global-user resolution, and
user/rate-limit/idempotency handling without fabricating a Workspace ID. The auth ADR must define
the route-family dispatch, `AuthContext` representation (or a sibling user context), rate-limit
bucket, and idempotency behavior; `AuthContext.workspace_id` must not be made optional across all
existing workspace handlers. Workspace API keys are not valid human credentials on these routes;
 `context` additionally accepts a Workspace API key through the normal workspace lane.
 
 User-level mutating routes must resolve the Workspace id exclusively on the server (from the
 locked invitation/token row for accept, or the new Workspace row created by POST) and perform
 all Workspace-owned writes through `begin_scoped_tx(workspace_id)`/the equivalent scoped store
 operation so FORCE RLS `app.workspace_id` is always set to the server-derived id. Selector or
 `anthropic-workspace-id` headers never set the RLS GUC and are never trusted for user-level
 writes. Cross-Workspace write-isolation tests must cover accept/create.
 
 Admin routes under `/v1/runtide/admin/**` follow the existing admin contract (no
 `anthropic-beta` requirement). Non-admin extension routes under `/v1/runtide/**`, including the
 new user-level routes, require the Managed Agents beta header and keep existing
 `anthropic-version` validation when present, like existing runtime-settings routes; the existing
 worker-only `POST /v1/runtide/session-resources/{resource_id}/git-credential` route keeps its
 current header exemption. The auth ADR records this fixed contract and its tests.
 
 User-level routes reject `Idempotency-Key` with `400 invalid_request_error` and
 `details.error_code = "idempotency_not_supported"`; workspace creation is protected by unique
 name conflict and invitation acceptance by atomic token state, not by replayed responses.
 Secret-issuance invitation creation also rejects `Idempotency-Key` with the same error. After
OIDC verification, user-level routes are rate-limited in the user-level auth lane by a global
`user_id`-keyed in-memory token bucket per server replica (matching the existing pre-auth
limiter's per-replica semantics; no new global un-scoped DB table is introduced). The bucket map
must be bounded with deterministic eviction (same max-tracked policy as `PreAuthLimiter`); before
resolution, the existing pre-auth/IP limiter remains. Exceeding the limit returns
`429 rate_limit_error` with `Retry-After` and `details.error_code = "user_rate_limited"`; the
bucket is keyed by global `user_id`, not displayed/email data. The auth ADR fixes exact bucket
capacity/refill/eviction settings and documents that multi-replica deployments enforce the limit
per replica unless a future shared store is added.

### 3.4 Boundary credential behavior

 | Credential | Workspace binding | Human membership | Context auth source |
 |---|---|---|---|
 | OIDC bearer (direct or BFF-forwarded) | Selected Workspace, active membership verified per request | Yes | `oidc` |
 | Workspace API key, with or without principal binding | Fixed to one Workspace | No | `workspace_api_key` |
 | Environment key | Fixed to one Environment | No | Not eligible for context |
 | Session token | Fixed to one Session/work claim | No | Not eligible for context |
 
 `GET /v1/runtide/context` accepts OIDC and Workspace API key credentials; environment and
 session credentials are denied. Workspace API key context always has `user: null`; if the key is
 bound to a principal, `principal` is that bound principal (it may have `kind=user` for a
 principal-bound automation key, but is not a human login), and `capabilities` are the
 intersection of the key scopes and the principal's roles. An unbound Workspace key reports the
 canonical Workspace service principal. A dev proxy/key must never be represented as a logged-in
 human user.

### 3.5 BFF session contract (required companion auth design)

The BFF/auth ADR must define and test:

- OIDC authorization-code login with PKCE, state, nonce, issuer/audience validation;
- `Secure`/`HttpOnly`/`SameSite` session cookie, rotation/expiry, logout clearing the session
  and selected Workspace;
- CSRF/Origin checks on state-changing API methods (`POST`, `PATCH`, `DELETE`) and explicit
  rejection of cross-origin/unsafe requests;
 - selected Workspace stored server-side per BFF session, with multi-tab behavior explicitly
   session-scoped (last selection wins) or per-tab; no client-forgeable authorization;
 - the selector header forwarded by the BFF is treated by `ma-server` only as non-authorizing
   input; the BFF must also forward the Managed Agents beta header on new non-admin
   `/v1/runtide/**` routes and validate `anthropic-version` when present. This design does not
   claim a verifiable BFF session assertion at ma-server, so context reports
   `auth_source = "oidc"`. If a later ADR introduces signed BFF assertions/mTLS to distinguish a
   BFF session, it may add `oidc_session` without changing selector semantics;
 - no human API key is placed in client-side credential storage and no dev proxy path is treated
   as human login.

## 4. Data model

 All schema changes are append-only expand migrations (ADR 0005); the next migration number after
 0053 is 0054+. New Workspace-owned tables use `workspace_id`, `ENABLE/FORCE ROW LEVEL SECURITY`,
 and the `app.workspace_id` context from `begin_scoped_tx` (ADR 0034). Global user/identity rows
 are not Workspace-owned and are accessed only through dedicated store operations or
 security-definer functions with explicit caller identity; no API exposes arbitrary user listing.
 Explicit DB privilege boundary: migrations revoke default PUBLIC access on `users`/
`user_identities` and conditionally revoke `runtide_app`/`runtide_bg` only if those roles exist
(same `IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname='runtide_app')` pattern as existing
migrations),
 then grant only narrow security-definer functions used for identity resolution and authorized
 member-list projection to `runtide_app` (`REVOKE PUBLIC` on functions, fixed `SET search_path`;
 functions are owned by the owner/migration role). In deployments that use a separate
 least-privilege application role, direct application SQL cannot read/write global identity
 tables outside those functions. If the application connects as the migration owner/superuser,
 that boundary is not enforced by these grants and the operator deployment mode must be
 documented; migrations still avoid granting global-table DML to other roles.

### 4.1 New tables

**`users`** (global human identity)

- `id text PRIMARY KEY` (`usr_...`),
- `display_name text NOT NULL`,
- `email text` (optional display metadata; never an identity key),
- `created_at`, `updated_at`.

**`user_identities`**

- `user_id text NOT NULL REFERENCES users(id) ON DELETE CASCADE`,
- `issuer text NOT NULL`,
- `subject text NOT NULL`,
- `email text` (optional identity metadata),
- `created_at`,
- `PRIMARY KEY (issuer, subject)`,
- index on `(user_id)`.

This design remains on the existing single configured OIDC issuer/audience/JWKS lane; the schema can
hold multiple identities later without changing membership semantics.

**`workspace_memberships`** (Workspace-owned, FORCE RLS)

- `workspace_id text NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE`,
- `user_id text NOT NULL REFERENCES users(id) ON DELETE CASCADE`,
- `principal_id text NOT NULL REFERENCES principals(id)` (the Workspace-scoped human
  principal used by existing authorization/key logic),
- `created_at timestamptz NOT NULL DEFAULT now()`,
- `joined_at timestamptz NOT NULL DEFAULT now()` (current active join time),
- `removed_at timestamptz` (NULL for active membership),
- `PRIMARY KEY (workspace_id, user_id)`,
- `UNIQUE (principal_id)`,
- composite FK `(workspace_id, principal_id) REFERENCES principals(workspace_id, id)` (requires
  the expand unique constraint `principals(workspace_id, id)` and uses the
  `migrations/0011_workspace_referential_integrity.sql` composite-FK pattern),
- index for user-level membership lookup.

 Membership is the human-access source of truth. Roles are not duplicated here: existing
 `principal_roles` rows for `principal_id` remain the single stored role source. Removing a member
 sets `removed_at`, disables that human principal, and revokes its principal-bound API keys;
 audit history remains. Re-inviting an identity reactivates the existing membership row:
 `removed_at` is cleared, `joined_at` is set to the new join time, a new active `principal_id` is
 assigned, and the old principal remains disabled for audit. Invited roles are applied to the new
 principal; roles are never silently copied from a removed principal. The product API must treat
 `created_at` as first link time and `joined_at` as current membership start.
 
 Principal history is intentionally carried by the disabled old `principals` row plus
 workspace audit rows, not by a separate membership-period table in this design: after reactivation the
 membership row points only to the current principal, and the prior period is recovered from
 the old principal's audit trail/timestamps. Tests must assert old principal disabled + audit
 row retained; a membership-period table is a future option if product later needs a
 first-class timeline.

**`workspace_invitations`** (Workspace-owned, FORCE RLS)

- `id text PRIMARY KEY` (`invt_...`),
- `workspace_id text NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE`,
- `role text NOT NULL CHECK (role IN ('owner', 'admin', 'developer'))`,
- `token_hash bytea NOT NULL UNIQUE` (SHA-256 of a high-entropy random token; plaintext is
  returned once and never stored or logged),
- `created_by_user_id text REFERENCES users(id)` (nullable for bootstrap service principals),
- `created_by_principal_id text NOT NULL` with composite FK
  `(workspace_id, created_by_principal_id) REFERENCES principals(workspace_id, id)`,
- `created_by_display_name text NOT NULL` (snapshot for pending-list display),
- `expires_at timestamptz NOT NULL`,
- `revoked_at timestamptz`,
- `accepted_at timestamptz`,
- `accepted_by_user_id text REFERENCES users(id)`,
- `created_at`, `updated_at`,
- unaccepted/unrevoked index on `(workspace_id, expires_at)` where accepted/revoked are NULL
  (list computes `pending` vs `expired` from `expires_at`).

`viewer` remains an existing role assignable through role-management after join in this design. Owner
invitations are allowed only while the Workspace has zero active human owners, to establish the
first human owner (bootstrap owner service principal or existing owner). Once an active human
owner exists, `role=owner` invitation creation is rejected (`409 conflict_error`,
`details.error_code = "owner_invitation_not_allowed"`). Invitation role assignment must respect
the inviter's current eligibility at creation and acceptance using one shared store predicate
(see §5.3/§5.4). Inviter eligibility is revalidated in both create and accept transactions under
the Workspace row lock; the composite FK prevents an inviter principal from a different
Workspace even if application validation is bypassed.

**Workspace lifecycle field**

Add nullable `archived_at timestamptz` to `workspaces` (expand migration). Archive is a
non-destructive state transition; normal data-plane and admin access to archived Workspaces is
rejected, archived Workspaces remain visible in every member's `GET /v1/runtide/workspaces`
listing and read-only context, and this design does not implement deletion or unarchive.

### 4.2 Principal identity uniqueness, OIDC functions, and backfill

Existing OIDC provisioning enforces `(workspace_id, identity_provider, external_subject)` with a
unique index that also covers disabled principals. To support historical audit rows plus
re-invitation after removal, the migration must:

1. keep disabled principal rows for audit;
2. validate/normalize principal identity mappings **before** adding constraints:
   - any `kind != 'user'` principal carrying `identity_provider` or `external_subject` is an
     identity-mapping conflict and makes the migration fail loudly with an operator report of
     offending principal ids/Workspaces. This design does not silently strip mappings or turn it into a
     human member; the operator resolves it before retrying migration;
   - any `kind='user'` principal with only one of `identity_provider`/`external_subject` set is
     a malformed partial mapping and fails migration loudly (never guessed/normalized silently);
   - any unmapped `kind='user'` principal (legal legacy record without identity mapping) is
     normalized to `kind='service_account'` in the migration, preserving id, roles, API keys,
     audit rows, and resource ownership; it is not a human login and creates no membership;
   - new writes forbid identity mapping on non-user principals and forbid unmapped/partially
     mapped `kind='user'` principals (application validation plus DB checks:
     `(identity_provider IS NULL) = (external_subject IS NULL)` and the kind/mapping rule added
     after validation);
3. replace the all-rows unique index with an active uniqueness rule explicitly restricted to
   human principals: `(workspace_id, identity_provider, external_subject) WHERE kind = 'user'
   AND identity_provider IS NOT NULL AND external_subject IS NOT NULL AND disabled_at IS NULL`;
4. retire `runtide_oidc_principal` and its JIT provisioning callers in migration `0056`.
   Migration `0054` retained and replaced it in place for pre-cutover server binaries so
   lookup/insertion used the shared normalization helpers and matched only `kind='user'`
   principals, preventing duplicate viewer principals for normalized identities; `0056`
   reconciles post-0054 JIT-created rows, drops the function, and revokes EXECUTE. Resolution uses
   a new non-provisioning security-definer function that queries `kind='user'` explicitly, never
   creates a JIT viewer principal, and resolves a global user and active membership exclusively;
   every OIDC lookup in ma-store/ma-server includes `kind='user'`;
5. low-level principal write paths are fixed, not optional: `POST /v1/runtide/admin/principals`
   with `kind=user` is rejected; human users enter only through invitation/workspace creation/
   OIDC membership accept; low-level `DELETE /principals/{id}` for a mapped human principal is
   rejected in favor of member removal (see §5.3);
6. coordinate migration and server cutover: the new server does not call the old JIT viewer
   path, and old server binaries are not supported across the membership cutover for OIDC login.
   Deployment/upgrade documentation states the required order and the retired old JIT behavior.

Backfill existing `kind='user'` principals with non-null identity mapping:

1. normalize legacy `identity_provider`/`external_subject` with the SQL helper (`btrim` +
   `rtrim(..., '/')` issuer, `btrim` subject; empty/control-character values fail migration), then
   deduplicate identities by the normalized `(identity_provider, external_subject)` into one
   `users` row; use the same deterministic user-id derivation as runtime; if two normalized
   identities collide on a derived user id, fail migration;
2. insert `user_identities` (mapping unique `(issuer, subject)`);
3. deterministic backfill metadata: `users.created_at = MIN(principal.created_at)` across mapped
   principals; `users.display_name` = display name of the mapped principal with the latest
   `(created_at, id)` (email is NULL unless a later profile source adds it); membership
   `created_at = MIN(principal.created_at)`, `joined_at = MIN(principal.created_at)`, and if
   disabled `removed_at = MAX(principal.disabled_at)`; tests assert these values;
4. if `principal.disabled_at` is NULL, insert active `workspace_memberships` linking the human
   principal; if disabled, insert a membership with `removed_at` set from step 3 and do not
   grant access. Legacy active human memberships with zero human owners are an explicit
   transitional state (old JIT viewers); they remain readable/usable but owner-only bootstrap
   invitation can establish the first human owner;
5. preserve existing `principal_roles`, API keys, audit rows, and all resource ownership;
6. fail migration if any mapped user principal cannot be linked into one deterministic global
   user/identity/membership record, or if a mapped non-user principal remains after validation.

Because `sqlx::migrate!` runs pure SQL without `OidcConfig`, the SQL migration does not compare
issuers with runtime configuration: it deterministically normalizes values and emits a
`RAISE NOTICE` listing every distinct legacy issuer (and any normalization changes). The explicit
`ma-server migrate`/startup preflight (or documented operator runbook) compares the distinct
normalized legacy issuers against the configured OIDC issuer set and fails/reports ambiguous
mismatches before enabling human membership; this preflight is a required test. The migration
must not silently split one person's history into multiple global users. `ma-server migrate`
runs migrations first and then, only when OIDC configuration is present, compares distinct
`user_identities.issuer` values with the configured `MA_OIDC_ISSUER` after the shared ASCII-space
trim and trailing-`/` normalization; a mismatch exits with `OIDC issuer preflight failed` and
requires the operator to fix the issuer configuration or stored identities before enabling
human membership. Because migrations commit before preflight runs, 0054 may already be recorded
when preflight fails; re-run `ma-server migrate` after remediation.

The migration must fail loudly if a mapped `kind='user'` principal cannot be linked, and for any
mapped service/system principal. Service/system principals without mappings are never converted
into human memberships. New Workspace-owned tables must be created/readable under the migration
role only with the ownership/BYPASSRLS guard pattern; migration errors roll back the whole
transaction. Existing Workspace/env/session keys are not disturbed.

 Canonical Workspace service principal: migration-0013/bootstrap Workspaces use the deterministic
`Workspace service principal` (kind `service_account`) with id `prin_` +
md5(`workspace:<workspace_id>`). This design fixes bootstrap topology: the canonical service principal
always receives the owner role (including non-`--admin` bootstrap); `bootstrap --admin` makes the
API key issued by that bootstrap invocation additionally carry the `WorkspaceAdmin` scope
(non-admin bootstrap issues a read/write key), not the service-principal role. Re-running
`bootstrap --admin` is the operator path to obtain an admin key for a legacy non-admin bootstrap
Workspace before first-human-owner setup. HTTP `POST /v1/runtide/workspaces` must create
the same canonical service principal + owner role in its transaction (no automatic admin key;
key issuance remains an explicit admin action), so bootstrap/API-created Workspaces have one
topology and operator/audit/test expectations do not diverge. Migration/backfill must also
upgrade existing legacy non-`--admin` bootstrap Workspaces: verify the canonical service
principal exists and grant it the owner role idempotently if it currently has only developer;
missing/colliding canonical ids, a disabled canonical principal, or a canonical principal whose
role set is neither owner-containing nor exactly developer fail preflight/migration with an
operator report (no automatic creation). README/CLI/ADR 0009 docs
and bootstrap/preflight tests must cover both fresh and
legacy non-`--admin` Workspaces.
 
 Every new or reactivated human `kind='user'` principal created by OIDC membership accept or
 Workspace creation must populate `identity_provider`/`external_subject` from the verified OIDC
 `(issuer, subject)` pair. DB CHECKs enforce exact mapping shape:
 `((kind = 'user') = (identity_provider IS NOT NULL AND external_subject IS NOT NULL))` and
 `(identity_provider IS NULL) = (external_subject IS NULL)` (added after backfill/normalization).
 Existing queries that count/select mapped human principals—including last-owner/credential
 guards such as `identity.rs` owner-key counting—must be migrated to count active
 memberships/user identities rather than assuming identity-mapped principals imply membership.
 The owner guard is one query: an active human owner exists iff there is a
 `workspace_memberships m JOIN principals p ON p.workspace_id=m.workspace_id AND p.id=m.principal_id
 JOIN principal_roles pr ON pr.workspace_id=m.workspace_id AND pr.principal_id=p.id` row with
 `m.removed_at IS NULL`, `p.kind='user'`, `p.disabled_at IS NULL`, and `pr.role='owner'`;
 service/system principals are excluded. Migration/backfill tests must prove active
 partial-unique coverage and owner-guard behavior for new principals.

## 5. API surface and behavior

All new endpoints are Runtide extensions under `/v1/runtide/**`, not pinned Claude Managed
Agents API. Errors use the shared envelope; stable `details.error_code` values identify
workspace-selection/invitation states. One-time invitation output is `Cache-Control: no-store`.
Workspace-owned writes are audited with Workspace and actor attribution. Global user/identity
first-login writes occur without a Workspace context and are explicitly excluded from
`audit_log` (no synthetic workspace id); see §3.1. Cross-Workspace resource lookup returns
`404 not_found_error`.

### 5.1 Context

`GET /v1/runtide/context` (OIDC/BFF or Workspace API key)

Returns effective caller context:

```json
{
  "type": "context",
  "auth_source": "oidc",
  "user": {"id": "usr_...", "display_name": "...", "email": null},
  "workspace": {"id": "ws_...", "name": "...", "archived_at": null},
  "principal": {
    "id": "prin_...",
    "kind": "user",
    "display_name": "...",
    "roles": ["admin"]
  },
  "capabilities": {
    "manage_members": true,
    "manage_workspace": true
  }
}
```

- `auth_source` is exactly `oidc` or `workspace_api_key` for this endpoint. `oidc` covers both
  direct OIDC bearer and BFF-forwarded bearer; this design does not report an unverifiable
  `oidc_session` source.
- OIDC with no selected Workspace: `workspace` and `principal` are `null`; `user` is present.
- OIDC with selected unknown/non-member Workspace: return `403 permission_error` with
  `details.error_code = "workspace_not_accessible"` (do not fall back to `workspace: null`).
- OIDC with selected accessible Workspace: all three fields are non-null; archived selection
  keeps `workspace` (with `archived_at`) and `principal` readable but capabilities for
  workspace/member management are false.
- Workspace API key: `user` is `null`; `principal` is the key's bound principal if present
  (including a principal-bound `kind=user` automation key, which is still not a human login),
  otherwise the canonical Workspace service principal; `workspace` is its fixed Workspace;
  capabilities reflect the intersection of key scopes and principal roles.
- Context never returns secrets or unrelated membership/user data.

### 5.2 Workspace lifecycle

| Method and path | Credential / authorization | Behavior |
|---|---|---|
| `GET /v1/runtide/workspaces` | OIDC/BFF user; no Workspace selection required | List only the caller's memberships where `removed_at IS NULL` (including memberships of archived Workspaces) with Workspace id/name, effective role, archive state; removed memberships and cross-user/organization data are excluded |
| `POST /v1/runtide/workspaces` | OIDC/BFF user | Create Workspace, canonical Workspace service principal (kind `service_account`, owner role), human `user` principal (owner role), and active membership in one transaction; plain INSERT (never bootstrap upsert), validate name, map duplicate name to `409 conflict_error` with `error_code = "workspace_name_conflict"` without revealing the holder; audit |
| `GET /v1/runtide/admin/workspaces` | Active Workspace admin credential | Existing current-Workspace read; active response includes `archived_at: null`. Archived Workspace requests are denied by the archived gate with `403 workspace_archived` (no extra exemption) |
| `PATCH /v1/runtide/admin/workspaces` | Active Workspace admin; owner for protected fields if introduced | Existing rename behavior; Workspace id is implicit, never a path/body field |
| `POST /v1/runtide/admin/workspaces/archive` | Active Workspace owner | Set `archived_at`; deny later data-plane/admin access; retain data and audit; no delete/unarchive in this design |

Creation policy: any authenticated OIDC user may create a Workspace and becomes its owner;
the bootstrap CLI remains the operator/headless creation path. Workspace names stay globally
unique in this design (existing schema); self-service conflict behavior is explicit and does not leak
another Workspace's details. Workspace list/create and invitation acceptance are user-level
routes and do not accept Workspace API keys as human identity.

Archived Workspace semantics:

- Owner may archive; archive is an administrative state transition. After the archive is
  committed, new human or Workspace-API-key data/admin requests are denied with `403 permission_error` and
  `error_code = "workspace_archived"` **after** the membership/active-credential check
  (non-members still receive `workspace_not_accessible`). This includes archived
  `/v1/runtide/admin/**` routes such as invitation list/create/revoke; there is no admin-route
  exception, so invitation creation on an archived Workspace returns `403`, not `409`.
- Retained data/audit remains available for operator recovery/export. No delete/unarchive in
  this design.
- Invitation lookup (user-level token route) reports the `workspace_archived` state; invitation
  accept rejects the valid token with `409 conflict_error`,
  `error_code = "workspace_archived"`.
- `GET /v1/runtide/workspaces` and `GET /v1/runtide/context` are the only workspace-selected
  read-only exemptions so active human members can see an archived membership; Workspace API key
  requests to `/v1/runtide/context` on an archived Workspace return `403 workspace_archived`.
  All other human/admin/Workspace-API-key data routes deny archived selection.
- Existing claimed work reaches terminal settlement under normal lease fencing, while new work
  is never created:
  - environment keys not backing a live claim are revoked on archive; a retained in-flight
    environment key's `poll` returns the existing empty poll response (HTTP `200` with JSON
    `null`) immediately for an archived Workspace, without entering long-poll waiting; it must
    not return `204`. `ack` (environment key or bound session token), `heartbeat`, `stop`, and
    existing-work lookup remain allowed for already-issued claims until terminal state or lease
    expiry;
  - session-token SSE/event/tool-result routes remain allowed for already-claimed in-flight work
    until its current claim settles (so workers can submit results and close the turn), but new
    harness work/step scheduling, new user turns, and new session creation are denied;
  - an archived gate in the scheduler prevents new work creation, retries that would create new
    work, and background schedulers that create new sessions/turns for the archived Workspace.
    It must NOT skip in-flight claim settlement, lease/stopping reaper, outbox/SSE event
    delivery, audit writes, or retention/cleanup jobs. Tests cover denied new-work paths,
    in-flight worker completion, and active/stopping work settling after archive.
 - Existing in-flight HTTP requests may finish; they must not create new work or mutate archived
   Workspace membership/invitations after the archive commit. All workspace-owned membership/
  role/removal/archive/invitation mutations re-check `workspaces.archived_at` under the locked
  Workspace row and reject archived state, not merely at the request gate. New session/turn/work
  creation transactions (including retries that create new work) also acquire a Workspace-row
  lock that conflicts with archive `FOR UPDATE` (at least `FOR SHARE` or `FOR UPDATE`) and
  re-read `archived_at` before inserting; an archive commit cannot race past a request gate to
  leave stranded new work.
 - A repeated archive request on an already archived Workspace returns `403 workspace_archived`
   through the archived gate; no second state transition occurs.

### 5.3 Members, memberships, and roles

`GET /v1/runtide/admin/members` (current Workspace; **owner/admin only**)

- Lists active human memberships (`removed_at IS NULL`): `user_id`, `principal_id`, `display_name`,
  optional email, effective roles from `principal_roles`, status, created/joined timestamps.
- Service accounts/system principals are excluded; their existing principal APIs remain.
- Member-list access is not granted to developer/viewer roles.

Role/membership rules:

- Roles remain stored only in `principal_roles`; no second role column exists.
- **Owner** may invite admin/developer **once the Workspace has an active human owner** (while zero active human owners, only `role=owner` bootstrap invitations are allowed) and remove admin/developer/viewer members. Human owner
  membership/role is **immutable in this design**: an active human owner cannot be removed, disabled, or
  demoted, and owner role grant/revoke for human principals is rejected
  (`409 conflict_error`, `details.error_code = "owner_role_immutable"`). Owner succession /
  transfer is explicitly deferred to a later ADR. A bootstrap Workspace may have zero active
  human owners and an owner service-account principal; owner invitations are allowed only while
  zero active human owners exist, to establish the first human owner. A migrated/legacy
  Workspace may transitionally have active human memberships and zero active human owners
  (old OIDC JIT viewers); this zero-owner state is allowed and recoverable only via the
  bootstrap owner invitation. Once an active human owner exists, this design forbids removing/demoting
  the owner to zero (human owner membership/role immutable). The owner guard counts only the
  active human membership join (never service/system owner principals). The bootstrap
  service-account owner remains operator root but does not satisfy the human-owner invariant.
- **Admin** may invite/remove **developer** members only (not admin/owner); admin cannot change
  human roles. Admin retains existing service-account management rules for service principals;
  human owner role grants/revokes are rejected (`owner_role_immutable`), and service-account
  owner grants retain the existing `AssignOwner`/authority checks.
- **Developer/viewer** cannot manage members or view `/admin/members`.
- The role hierarchy is enforced in the shared store layer, not only in a new route, so
  existing `/v1/runtide/admin/principals/{id}/roles` cannot bypass it for human principals.
  Store APIs for `create_principal`, `grant_principal_role`, `revoke_principal_role`,
  `disable_principal`, and principal-key creation accept an explicit `ActorAuthority` argument
  (workspace id, acting principal id, effective role/scopes, credential source) passed from the
  authenticated route; the store validates role hierarchy/owner protection under the locked
  Workspace row before writes and re-reads `archived_at` in the same transaction. Existing store
  callers/tests migrate to pass authority; no route-only guard is sufficient. Owner guard
  queries count only the active membership join above (active human owner memberships/user
  principals); service/system owner principals never satisfy the human-owner invariant. Human
  owner role grant/revoke is rejected (`owner_role_immutable`) in this design.
- `POST /v1/runtide/admin/principals` with `kind=user` is rejected (`400 invalid_request_error`,
  `error_code = "human_principal_via_invitation_required"`); human users enter only through
  workspace creation, invitation acceptance, or OIDC membership resolution. Service/system
  principals continue through existing low-level routes.
- Low-level `DELETE /v1/runtide/admin/principals/{id}` for a mapped human principal (or a
  principal with a linked membership) is rejected with `409 conflict_error`,
  `error_code = "use_member_removal"` and directs callers to
  `DELETE /v1/runtide/admin/members/{principal_id}`; it never silently applies or bypasses
  member removal. It therefore cannot leave an active membership linked to a disabled human
  principal. Service-account/system disable keeps existing behavior. Update `docs/admin-api.md`.
- `DELETE /v1/runtide/admin/members/{principal_id}` removes non-owner membership according to
  the caller matrix: owner can remove admin/developer/viewer; admin can remove developer only.
  Removal disables the human principal, deactivates its membership, revokes principal-bound
  workspace keys, and invalidates pending invitations created by that member. Shared Workspace
  API keys remain valid and require operator rotation; the audit/message states this.
- Member removal and role changes use the canonical lock order `workspaces -> invitations ->
  memberships -> principals`: lock the Workspace row, lock/invalidate pending invitations
  created by the target/affected member before membership/principal rows, then update
  membership/principal rows; see §6 invariant 4.
- `ActorAuthority` is also required for human role/principal writes called by admin handlers;
  service-account role writes retain existing authority checks but still validate actor scope and
  owner-grant rules in the store.
- Self-removal and owner transfer are not implemented in this design; operator recovery uses the
  bootstrap CLI (`--admin` owner service principal/key) and, while zero active human owners
  exist, the first-human-owner invitation flow, with an operator runbook in docs. After
  establishing the first human owner, operators should rotate/revoke the bootstrap owner service
  key when no longer needed; human owner membership/role is immutable and last-human-owner
  invariants remain backend-enforced.

### 5.4 Invitations

Admin routes (current Workspace; owner/admin authorization):

- `GET /v1/runtide/admin/invitations` — list unaccepted/unrevoked invitations (`accepted_at` and
  `revoked_at` NULL), including expired rows with computed status `pending|expired`; fields id,
  role, creator display snapshot, expires_at, created_at, status. Never returns plaintext token.
- `POST /v1/runtide/admin/invitations` — body `{"role":"owner"|"admin"|"developer"}`. The shared
  `inviter_can_invite(workspace, inviter_principal, invited_role)` predicate is reused by
  create/lookup/accept: a human inviter needs an active membership, active human principal, and
  role permitting the invited role (owner may invite admin/developer, and may invite owner only
  while zero active human owners; admin may invite developer only and never owner); a
  service-account inviter needs an active same-Workspace principal with a role permitting the
  invited role and needs no membership row (owner may invite admin/developer, and may invite
  owner only while zero active human owners; admin may invite developer only and never owner).
  While a Workspace has zero active human owners, only
  `role=owner` invitations are allowed; non-owner invitation creation is rejected with
  `409 conflict_error`, `details.error_code = "owner_bootstrap_required"` (lookup/accept treat
  such a token as `inviter_ineligible`). `owner` invitations additionally require zero active
  human owners. On an archived Workspace the archived admin gate returns `403 workspace_archived`
  (rechecked under the Workspace row lock). Returns 200 with id, role, expires_at, and one-time
  plaintext token;
  `Cache-Control: no-store`. Only a token hash is persisted. This route is a secret-issuance
  path: `Idempotency-Key` is rejected with `400 invalid_request_error`,
  `details.error_code = "idempotency_not_supported"` so the token never enters idempotency
  replay state; admin success responses follow the existing 200 convention.
- `DELETE /v1/runtide/admin/invitations/{invitation_id}` — revoke a pending invitation; owner
  may revoke owner/admin/developer invitations; admin may revoke developer invitations. Archived
  Workspace gate applies (`403 workspace_archived`, after active membership/credential check).

User-level routes:

- `POST /v1/runtide/invitations/lookup` — OIDC/BFF user, no Workspace selection required; body
  `{"token":"..."}`. Does NOT consume the token. Returns minimal safe metadata for the token
  holder: Workspace id/name, invitation role, expiry, current state
  (`pending|expired|revoked|used|workspace_archived|inviter_ineligible|already_member`). It
  never returns token plaintext or other member data. Invalid/unknown tokens share a stable
  `409 conflict_error` with `error_code = "invitation_unavailable"`. State precedence is
  deterministic: unknown/invalid token -> 409; `accepted_at` -> `used`; `revoked_at` ->
  `revoked`; `expires_at <= now()` -> `expired`; archived Workspace -> `workspace_archived`;
  inviter fails `inviter_can_invite` (including owner invitation when a human owner now exists,
  or inviter principal disabled/removed/wrong current role) -> `inviter_ineligible`; caller
  already an active member -> `already_member`; otherwise `pending`. Invitation routes use the
  token-bound Workspace as authority (no selector/membership pre-check); non-holders learn
  nothing. Accept performs the same checks and is authoritative.
- `POST /v1/runtide/invitations/accept` — OIDC/BFF user, no Workspace selection required; body
  `{"token":"..."}`. Lock order: resolve invitation id/workspace without lock from token hash,
  lock the `workspaces` row `FOR UPDATE`, then lock the invitation row `FOR UPDATE` and
  revalidate hash/state; lock inviter membership/principal rows and target membership/principal
  rows in a fixed order (`workspaces -> invitations -> memberships -> principals`). Under those
  locks atomically verify hash, expiry, revocation, acceptance state, the shared
  `inviter_can_invite` eligibility, and Workspace archive state; reactivate/create membership
  and workspace principal in the same transaction; assign the invited role only if the identity
  is not already an active member, except the first-human-owner bootstrap case: when the
  invited role is `owner` and the Workspace has zero active human owners, an already-active
  human member's existing principal is granted owner role (controlled exception to
  `owner_role_immutable`) and becomes the first human owner; consume the token
  (`accepted_at`/`accepted_by_user_id`) in every successful accept; return joined Workspace
  id/name and effective role with no token echo. Already-member non-owner acceptance consumes
  the token atomically, returns 200 with current membership and does not change its role.
  Expired/
  revoked/used/invalid/inviter-ineligible tokens return `409 conflict_error`,
  `error_code = "invitation_unavailable"`;
  archived Workspace returns the same envelope with `error_code = "workspace_archived"`.
  Error precedence is identical to lookup's §5.4 precedence: `used`/`revoked`/`expired` take
  precedence over `archived`, and `archived` precedes `inviter_ineligible`; therefore an
  expired invitation in an archived Workspace yields lookup `expired` and accept
  `409 invitation_unavailable`, not `workspace_archived`. Lookup `already_member` maps to accept
  returning `200` with the current membership unchanged.

Invitation invariants:

- token has at least 256 bits of randomness; only its SHA-256 hash is stored; never logged or
  returned by list/read APIs;
- expires after 7 days; list shows expired rows with computed status;
- one-time use via row lock/conditional update; all workspace membership/role/archive/invitation
  mutations use the canonical lock order `workspaces -> invitations -> memberships ->
  principals` (lock the Workspace row first, then relevant invitation rows, then membership and
  principal rows), so concurrent accepts, demotion/removal, and archive linearize without
  deadlock; concurrent accepts have one winner;
- the shared `inviter_can_invite` predicate is checked at creation and acceptance; human
  inviters require active membership + active principal, service-account inviters require an
  active same-Workspace principal with no membership row; demotion/removal invalidates pending
  invites at acceptance and via role/removal cleanup; lookup exposes `inviter_ineligible` for
  any missed cleanup; while zero active human owners only `owner` invitations are valid
  (non-owner create is rejected `owner_bootstrap_required`; any legacy/manually-created
  non-owner token is `inviter_ineligible` at lookup/accept);
- every successful accept, including `already_member`, atomically consumes the token; two
  different pending tokens for the same user are each consumed independently, and the second
  accept returns 200 without changing role/membership;
- accepting an existing membership never upgrades/downgrades the existing role and never
  creates a duplicate principal, except the zero-human-owner `owner` bootstrap invitation which
  grants owner role to the existing active human principal; lookup `already_member` remains
  visible before accept and becomes `used` after the token is consumed;
- removal of a member revokes their pending invitations; no email/SMTP dependency;
- archived admin routes (including invitation create/list/revoke) are denied by the `403
  workspace_archived` gate; lookup reports `workspace_archived`; accept rejects with `409
  workspace_archived`.

### 5.5 Workspace-scoped authorization and error contract

- Human data/admin requests require an active membership and selected active Workspace; the
  normal role→scope mapping and `require_*` checks stay authoritative.
- `workspace_selection_required` (`400 invalid_request_error`), `workspace_not_accessible`
  (`403 permission_error`, also membership-first for archived unknown/non-member selection),
  `workspace_archived` (`403 permission_error` on normal/admin routes including invitation
  create/list/revoke; `409 conflict_error` on invitation accept), `workspace_name_conflict`
  (`409 conflict_error`), `invitation_unavailable` (`409 conflict_error`, including expired/
  revoked/used/inviter-ineligible), `idempotency_not_supported` (`400 invalid_request_error`),
  `human_principal_via_invitation_required` (`400 invalid_request_error`),
  `use_member_removal` (`409 conflict_error`), `owner_role_immutable` (`409 conflict_error`),
  `owner_invitation_not_allowed` (`409 conflict_error`), `owner_bootstrap_required`
  (`409 conflict_error`), `human_identity_required` (`403 permission_error`, Workspace key/
  non-OIDC credential on user-level routes), `context_credential_required` (`403 permission_error`,
  environment/session token on context), `user_rate_limited` (`429 rate_limit_error`, with
  `Retry-After`) are the stable `details.error_code` values for new or changed routes.
- Invitation lookup returns `workspace_archived`/`inviter_ineligible` as 200 state values, not
  as error envelopes; lookup never consumes tokens.
- Resource lookups crossing Workspaces still return `404 not_found_error`.
- Membership is checked before archive disclosure on workspace-selected routes; archived
  Workspace requests then fail before resource queries. Workspace list/context are explicit
  read-only exceptions; worker/session in-flight lifecycle routes follow §5.2.
- `assign-owner`/last-owner invariants remain backend-enforced; no client pre-judges owner
  changes. Human owner role membership is immutable in this design; only bootstrap first-human-owner
  invitation acceptance can create the first human owner, and no human owner demotion/removal is
  permitted.

## 6. Security and failure invariants

1. No OIDC token or `roles` claim grants membership or roles without an active membership row
   and existing `principal_roles` rows.
2. Global user/identity reads are limited to the authenticated identity or controlled
   security-definer lookup; no public API lists users/identities across users or Workspaces.
   Explicit carve-outs: owner/admin `GET /v1/runtide/admin/members` may read the active member
   rows of the current Workspace (user_id, display_name, optional email, principal/roles), and
   invitation lookup/list may return the creator display snapshot and the token holder's
   Workspace metadata as specified. No arbitrary global user directory/listing exists.
3. Invitation token plaintext exists only in the create response; logs, audit, list, lookup,
   and database rows contain only hash/metadata. Global identity resolution writes are not
   written to workspace `audit_log`; workspace-owned writes are audited.
4. All membership/role/removal/archive/invitation mutations use the fixed lock order
   `workspaces -> invitations -> memberships -> principals` (accept resolves workspace from
   token before locking), and concurrent accepts/demotion/removal/archive linearize under those
   locks; every such write re-reads `workspaces.archived_at` under the locked Workspace row and
   rejects archived state; a second accept cannot create duplicate membership/role state.
5. No Workspace deletion in this design; archive is non-destructive and history/data remain for
   operator recovery/export.
6. Terminology for this invariant: a **mapped human member principal** is a `kind='user'`
   principal carrying an identity mapping, global user, and active membership; removal/role
   changes preserve human-owner invariants (owner membership/role immutable; once an active
   human owner exists it cannot be reduced to zero; a migrated/legacy state with active human
   memberships and zero human owners is allowed until first owner establishment; service owner
   principals excluded) and never leave
   such a principal without membership or a membership without a Workspace principal. Legacy unmapped `kind='user'`
   principals are normalized to `service_account` during migration; new unmapped `kind='user'`
   creation is forbidden. Non-user principals may not carry identity mappings, enforced by
   application validation and DB constraints.
7. New Workspace-owned tables are FORCE RLS protected and have cross-Workspace isolation tests;
   cross-Workspace membership/invitation lookups use security-definer functions with fixed
   `SET search_path`, `REVOKE PUBLIC`, and migration-role ownership/BYPASSRLS prerequisites.
   Global `users`/`user_identities` tables have no direct `runtide_app` grants; only narrow
   security-definer functions are executable by the application role.
8. Archived Workspace selection is denied after active-membership resolution and before
   resource access except for documented read-only list/context exemptions for active human
   members; Workspace API key context returns `403 workspace_archived`; admin routes
   (including invitation create/list/revoke) return `403 workspace_archived`, invitation accept
   returns `409 workspace_archived`, worker/session in-flight lifecycle routes follow §5.2
   (including poll returning HTTP 200 `null`), and new-work schedulers are skipped while
   in-flight settlement/reaper/outbox/audit/retention work continues. Non-members never learn
   archive state.
9. `users`, `user_identities`, invitation token hashes, and audit records are never returned in
   public error envelopes; secrets are redacted from tracing.
10. `Idempotency-Key` is rejected (`idempotency_not_supported`) on user-level routes and
    secret-issuance invitation creation; no secret/token is ever stored in idempotency replay
    state. User-level requests are rate-limited in the user-level auth lane by global user id;
    pre-auth/IP limiting remains for unresolved requests.

## 7. Migration, rollout, and companion BFF requirements

- Migrations are expand-only from 0054: new tables/columns/indexes, global user/identity/
  membership backfill, partial active-principal unique index, retirement of OIDC JIT provisioning
  in `0056` (with `0054` replacing it in place during the cutover), and a new non-provisioning
  identity resolver. The migration role guard must raise if it cannot read source rows;
  use transaction-scoped window or `NO FORCE`/copy/`FORCE` restoration with rollback on mismatch.
- OIDC JIT retirement is explicit. Migration `0054` retains
  `runtide_oidc_principal(text,text,text,text,text)` for pre-cutover server binaries and replaces
  it with a normalization-aware, `kind='user'`-only lookup/insert that still provisions viewers.
  Migration `0056` reconciles any `kind='user'` principals created by the legacy JIT helper after
  0054 so every mapped human principal has a global user and membership, then
  `DROP FUNCTION runtide_oidc_principal(text,text,text,text,text)` and revokes EXECUTE from
  application roles; no replacement under the old name is retained. Migration tests assert the
  old function is absent and cannot provision.
- Backfill exactness: mapped `kind='user'` principals map to one deterministic global user and
  membership; mapped `kind != 'user'` principals fail migration with an operator report;
  unmapped `kind='user'` principals are normalized to `service_account` (preserving id/roles/
  keys/audit); disabled mapped principals produce memberships with `removed_at` set and no
  active access; service/system principals without mappings are excluded. New writes reject
  both non-user identity mappings and unmapped `kind='user'` creation.
- Migration/DDL must install the global-table privilege boundary (`REVOKE ALL` on `users`/
  `user_identities` from `PUBLIC`, conditional `runtide_app`/`runtide_bg` global-table revoke and
  workspace-table grants if roles exist, narrow security-definer grants) and the canonical
  Workspace service principal for HTTP-created
  Workspaces; exact backfill/constraint failures must roll back the migration transaction.
- New workspace-owned tables (`workspace_memberships`, `workspace_invitations`) get ENABLE/FORCE
  RLS plus conditional `GRANT SELECT, INSERT, UPDATE, DELETE ... TO runtide_app` when that role
  exists, matching existing migration pattern; application-role RLS tests must cover them. The
  existing `workspaces` table (no `workspace_id` column) is **not** given FORCE RLS by this decision;
  it only gains `archived_at` via expand migration. Existing bootstrap/background/retention
  `workspaces` query paths must be covered by regression tests.
- All new session/turn/work creation and archive transactions use the shared Workspace-row lock
  and lock-internal `archived_at` recheck; add deterministic archive-vs-create-session/work
  concurrency tests (no stranded work after archive).
- Global user/identity security-definer functions accept only verified identity inputs; member-list
  projection functions assert `p_workspace_id = current_setting('app.workspace_id', true)` (or
  derive the Workspace solely from the GUC) and never accept arbitrary user/workspace ownership
  from callers.
- The new `/v1/runtide/**` invitation/secret-issuance route emits `details.error_code =
  "idempotency_not_supported"`; existing pinned `/v1/tunnels/.../reveal_token|rotate_token` and
  `/v1/user_profiles/.../enrollment_url` secret-issuance errors keep their existing envelope
  (or, if shared middleware is changed, `docs/compatibility.md` must explicitly record the
  additive optional `details` field and pinned tests must be updated).
- Do not invalidate existing workspace API keys, environment keys, session tokens, resource
  ownership, audit history, or service principals.
- OIDC login behavior on existing `/v1/**` requests changed (auth/selection/membership errors,
  no JIT viewer, `auth_source = "oidc"`, selector non-authorizing); JSON shapes/OpenAPI/worker
  wire shapes are unchanged. Specifically, missing Workspace selection/claim changed from the
  previous 401/OIDC path to `400 workspace_selection_required`, `anthropic-workspace-id` mismatch
  changed from `404 not_found_error` to `403 workspace_not_accessible` for human OIDC, and OIDC
  tokens without a workspace claim may use user-level/context routes; configured OIDC issuer is
  compared after the documented ASCII normalization. The §5.2 archived-Workspace gate also
  changes worker-visible scheduling/poll behavior (poll returns HTTP 200 `null`; existing claims
  finish). The auth ADR records both classes and exact status/error changes in
  `docs/compatibility.md`, requires coordinated migration/server cutover, and documents the
  unsupported mixed-version OIDC JIT window; `docs/upgrade.md` and `docs/compatibility.md` call
  this out.
 - BFF/auth companion design must cover OIDC login/logout/session expiry, PKCE/state/nonce,
   Secure/HttpOnly/SameSite cookies, CSRF/Origin enforcement, selected-Workspace storage and
   multi-tab behavior, and no client-persisted human API keys. This design has no verifiable BFF
   assertion at ma-server, so the selector is non-authorizing input and context reports
   `auth_source = "oidc"`; a future signed assertion/mTLS may add `oidc_session` by ADR. This
   design does not claim cookie/CSRF controls are complete until that companion ADR is accepted
   and tested.
 - Public `/v1/**` JSON/OpenAPI wire shapes, Environment Worker shapes, and existing
   service-account key flows remain unchanged, while human OIDC auth/workspace-selection semantics
   on existing `/v1/**` requests changed as described above and are documented in
   `docs/compatibility.md`; `docs/admin-api.md`, the route-extractor matrix, and ADR 0008/0010/0016
   amendments were updated in the same change.
- User-level routes reject `Idempotency-Key` (`idempotency_not_supported`) and rate-limit by
   global user id (per-replica in-memory token bucket, 429 + Retry-After); secret-issuance
   invitation create rejects it with the same `details.error_code` envelope. Lock order
   `workspaces -> invitations -> memberships -> principals` is mandatory for all membership/
   role/removal/archive/invitation mutations; concurrent accept/archive/demotion tests are
   required.

## 8. Acceptance and test requirements

Implementation provides deterministic tests for:

 1. migration/backfill across existing mapped user principals (including legacy zero-owner +
    active legacy human members), duplicate subject across
    Workspaces, disabled principals, unmapped user principals (normalized to service_account),
    mapped non-user principals (migration fails), partial identity mappings (migration fails),
    service/system principals, same-Workspace duplicate normalized identity failing migration,
    derived user-id collision failing migration, deterministic backfill metadata, ASCII
    issuer/subject normalization with Rust/SQL cross-language fixtures + preflight mismatch
    reporting, canonical Workspace service principal creation (including non-`--admin` bootstrap
    owner role) and missing/colliding canonical-id preflight failure, unified bootstrap/API
    topology, new human principal identity mappings + exact DB CHECKs,
    owner/credential guard migration to the single active-human-owner-membership query,
    global-table privilege/RLS guards + new workspace-owned table `runtide_app` grants +
    security-definer GUC assertions, 0054 normalization-aware legacy JIT lookup/insert coverage,
    the 0056 DROP/EXECUTE revocation and post-0054 JIT backfill reconciliation, and
    migration role fails loudly with rollback;
 2. active/non-member/unknown/archived Workspace selection error codes and cross-Workspace 404
    isolation (membership check precedes archive disclosure; non-member archived ID yields
    `workspace_not_accessible`); no-selection user-level routes; `anthropic-workspace-id`
    human assertion mismatch and workspace-bound behavior;
 3. first OIDC identity resolution creates a global user but no membership/Workspace; concurrent
    first-login requests converge on one identity; seeded deterministic-user-id collision and
    seeded orphan `users` row collision raise loudly (no silent identity merge); workspace
    list/create (including canonical service principal and duplicate-name no-leak) and
    invitation lookup/accept behavior, including archived Workspace handling; user-level
    Idempotency-Key rejection (`details.error_code` only for new `/v1/runtide/**`; pinned
    secret-issuance envelope unchanged or compatibility-updated) and per-user rate limit
    (429 + Retry-After, per-replica bounded/evicted bucket); server-derived scoped-tx Workspace
    id and cross-Workspace write isolation for accept/create; Workspace key on user-level routes
    returns `human_identity_required`, env/session token on context returns
    `context_credential_required`;
 4. owner/admin/developer/viewer member-management and role matrix, human-owner protection,
    human owner immutability (no removal/demotion/owner-role grant/revoke; owner invite only
    while zero human owners; bootstrap service-account owner does not satisfy the human-owner
    invariant); while zero human owners non-owner invitation create is rejected
    `owner_bootstrap_required` and admin-first accept yields `inviter_ineligible`; owner/service
    owner can create owner invitation only while zero human owners; accepting an owner invitation
    as first human member creates owner, and an already-active legacy human member accepting a
    zero-owner owner invitation is promoted to owner; after a human owner exists owner invitation
    create returns `owner_invitation_not_allowed` and lookup/accept `inviter_ineligible`;
    bootstrap `--admin` and non-`--admin` both create owner service principal, and legacy
    non-`--admin` bootstrap Workspaces are upgraded to canonical owner service principal;
    admin cannot bypass role hierarchy through low-level principal role routes or
    `POST /principals(kind=user, role)` creation (rejected), low-level human-principal disable
    rejected in favor of member removal, store ActorAuthority enforcement, owner/credential guards
    counting active memberships/user identities (not merely mapped principals), pending
    invitation cleanup on removal/demotion;
 5. invitation creation/lookup/expiry/revocation/single-use/concurrency/atomic accept, lookup
    state precedence including inviter_ineligible and explicit expired-plus-archived precedence
    (lookup `expired`, accept `invitation_unavailable`); shared `inviter_can_invite` predicate
    (human active membership + service-account same-workspace active principal without
    membership; zero-human-owner only owner invitations); first-human-owner bootstrap via
    owner service principal; already-member accept consumes token and returns 200; two pending
    tokens for same user accepted independently; secret-issuance rejection of Idempotency-Key
    with `details.error_code` on new route and pinned unchanged/compatibility-tested; no-token
    leak assertions on list/audit/log paths; and concurrent accept vs demotion/removal/archive
    linearization including lock-internal `archived_at` recheck under the documented lock order;
 6. `GET /v1/runtide/context` for OIDC member, Workspace API key bound to service/user principal
    (`user: null`, capabilities intersection), no selected Workspace, archived Workspace (active
    human member 200; Workspace API key 403 `workspace_archived`), and denied environment/
    session credentials; auth_source is exactly `oidc`/`workspace_api_key`;
 7. owner-only Workspace archive denial (admin routes 403 including invitation create/list/
    revoke, accept 409, non-member membership-first error, retained data/audit, read-only
    list/context exemptions); archived poll returns HTTP 200 JSON null (never 204); in-flight
    worker/session lifecycle completion with no new work; new-work schedulers skipped while
    in-flight settlement/reaper/outbox/audit/retention continue; concurrent archive vs
    member/role/invitation writes and vs create-session/turn/work recheck archived state under
    the Workspace lock;
 8. RLS/security-definer/global privilege tests for new tables, identity lookup functions, and
    member-list projection; `workspaces` remains without FORCE RLS by this decision with
    bootstrap/background/retention query regressions; new human-principal DB CHECKs and dropped
    old JIT function tests; DB tests use the repository Postgres harness and fail rather than
    skip when the database variable is absent; global identity writes do not create audit rows;
9. BFF/auth companion tests (once that ADR is implemented): login/logout/cookie/CSRF/Origin,
   selected-Workspace session behavior, selector as non-authorizing input, and no fake human
   identity in dev-proxy mode;
10. no regression in official API contract, admin role/key lifecycle, worker behavior (except
    the documented §5.2 archived-Workspace gate), or public OpenAPI/spec checks;
    docs/compatibility records intentional human OIDC auth-semantics changes and archived-gate
    worker-visible behavior on /v1/**.

## 9. ADR/decision gates and explicit deferrals

The following decisions are fixed by this design and are recorded in
[ADR 0060](../adr/0060-workspace-membership-and-workspace-lifecycle.md) (Accepted), together
with the required companion/amendment decisions below, before code changes:

- new auth context/Workspace-selection ADR: global user, membership source of truth, BFF
  session selector as non-authorizing input, `auth_source = "oidc"` for all OIDC requests,
  CSRF/cookie ownership at BFF, no silent OIDC JIT membership, user-level auth lane,
  Idempotency-Key rejection (`idempotency_not_supported`) and per-user rate-limit contract,
  `anthropic-workspace-id` assertion precedence, and `anthropic-beta` route-family contract;
- amendment/superseding decisions for ADR 0008/0010/0016 (including ADR 0010's explicit
  "no HTTP route creates or traverses workspaces in v1" and route-extractor matrix), ADR 0009
  (bootstrap `--admin` adds WorkspaceAdmin scope; canonical service principal is always owner),
  and ADR 0023/0034 where needed; no implementation before these ADRs;
- workspace creation policy: authenticated OIDC user may create a Workspace and becomes owner;
  HTTP and bootstrap creation both create the canonical Workspace service principal with owner
  role (HTTP has no automatic admin key); bootstrap CLI remains the operator/headless root;
  global name uniqueness and explicit conflict behavior;
- invitation role policy: while zero active human owners only owner invitation is allowed
  (non-owner create rejected `owner_bootstrap_required`); after an active human owner exists,
  owner may invite admin/developer and owner invitation is disallowed (`owner_invitation_not_allowed`);
  admin developer only; bootstrap owner service principal may create the first owner invitation
  without a membership row; viewer assignable after join; human owner role/membership is
  immutable in this design and owner transfer is deferred;
- membership re-invitation/reactivation semantics, deterministic active-principal partial unique
  index restricted to `kind='user'`, principal history carried by disabled principal + audit
  (membership period table deferred), mapped non-user principals fail migration, unmapped
  `kind='user'` principals normalize to `service_account`, and OIDC provisioning/JIT function
  retirement/cutover;
- direct `POST /principals kind=user` is rejected
  (`human_principal_via_invitation_required`); low-level `DELETE /principals/{id}` for a mapped
  human principal is rejected (`use_member_removal`); human users enter only via workspace
  creation/invitation/OIDC membership; store APIs accept explicit `ActorAuthority` and enforce
  the role hierarchy in the store (no route-only guard; update `docs/admin-api.md`);
- workspace archive lifecycle: owner-only archive; all archived admin routes including
  invitation create/list/revoke return `403 workspace_archived`; user-level accept returns `409
  workspace_archived`; lookup reports `workspace_archived`; only list/context are read-only
  exemptions; worker/session in-flight lifecycle routes are defined in §5.2; no unarchive/delete
  in this design;
- invitation lookup state precedence includes `inviter_ineligible`; expired rows appear with
  computed status; accept/lookup share checks; invitation/admin mutation lock order
  `workspaces -> invitations -> memberships -> principals`;
- global identity first-login uses deterministic user-id upsert/conflict read, writes are
  excluded from workspace audit_log, and `users`/`user_identities` have no direct `runtide_app`
  grants (narrow security-definer functions only);
- principal-bound Workspace API keys are valid machine credentials: context has `user: null`,
  returns bound principal (including kind=user), and capabilities are key scopes ∩ principal
  roles; no API key is represented as human login;
- backfill issuer normalization + `ma-server migrate`/preflight mismatch reporting before
  enabling membership; non-user mapped principals fail migration; deterministic backfill
  metadata; migration role/RLS checks, new workspace-owned table grants, security-definer GUC
  assertions, and global privilege boundary are mandatory;
- self-removal/owner-transfer explicitly deferred from this design with operator owner-recovery runbook;
- workspace invitation link base URL is deployment/consumer configuration, not stored in DB;
- Organization lifecycle is explicitly deferred to a separate open-source follow-up, not a
  commercial-only capability; update the minimum-scope plan so this design does not claim it closed;
- open-source parity follow-ups intentionally not included in this design (tracked separately, not
  commercial-only): multi-issuer/multi-provider OIDC configuration, verifiable BFF assertion/
  `oidc_session`, OIDC jti revocation/key expiry, Email OTP/social OAuth, email-delivered
  invitations, Organization lifecycle, member self-leave, owner transfer, membership-period
  timeline, additional role customization.

No commercial-only identity capability is introduced by this design.
