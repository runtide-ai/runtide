# Compatibility contract notes

Reference detail split from [`compatibility.md`](../compatibility.md).

The contract references for extension surfaces and acceptance are defined by the ADRs, not by this
page:

- Deployment isolation profile (Runtide extension): `MA_ISOLATION_PROFILE` accepts
  `workspace_shared` (default), `owner_scoped`, or `owner_scoped_strict` in every deployment
  profile; invalid values fail configuration loading/startup, `config check` and `doctor` print the
  effective value, and no API or Workspace runtime setting can change it. Startup reconciles the
  value with the deployment-global `deployment_isolation_profile` marker and refuses a weaker
  profile without `--allow-isolation-profile-relaxation` (recorded in marker
  `previous_profile`/`relaxed_at` and operational logs, not `audit_log`). A background heartbeat
  gates protected `/v1/**` human and Workspace API-key requests and `/readyz` with the
  `isolation_profile_stale`/`isolation_profile_unavailable` `503` codes above, and `/metrics`
  exposes `runtide_isolation_profile{profile="..."} 1` and
  `runtide_isolation_profile_matches_db_marker`; `/healthz` stays `{"status":"ok"}` without profile
  disclosure. `/readyz` includes `isolation_profile` when ready. `GET /v1/runtide/context`
  capabilities add `isolation_profile` (string), `isolation_read_path_enforced` (`true`),
  `sees_others_resources` (`true` for `workspace_shared`, `false` for `owner_scoped` and
  `owner_scoped_strict`), and `sharing` (shareable resource types, grantee types, built-in resource
  roles, `workspace_members_grants`, and the active-grant limits; see the sharing/transfer/claim
  note below). The heartbeat reads the marker with the background database role: if
  that role is unavailable, `/readyz` drains after the grace window and protected
  human/Workspace-key requests fail closed with `isolation_profile_unavailable`, while exempt
  environment-key/session-token data-plane traffic, public enrollment, and operational probes keep
  their own capability/claim and database-failure semantics without the additional guard error.
  Dream create input validation, Dream executor creator re-checks, Dream output / deployment
  run-session ownership inheritance, session and deployment mount target validation,
  shared-session attachment isolation, and session artifact ownership inheritance are enforced as
  documented below. Owner-scoped authorization covers the five privacy resource families:
  sessions (including events, SSE, threads, and session resources), files, memory stores and their
  memories/versions, dreams, and deployments plus deployment runs (which inherit the parent
  deployment predicate).
- Owner-scoped resource authorization (Runtide extension): no pinned `/v1/**` response, request,
  or SSE shape changes. In `owner_scoped` and `owner_scoped_strict`, the existing session, file,
  memory store/memory/version, dream, and deployment/deployment-run routes apply ownership, grant,
  implicit admin override, and break-glass visibility while keeping Workspace RBAC as the upper
  bound: list results are filtered before the existing cursor or limit+1 pagination logic, and
  invisible or cross-Workspace resources return the existing `404 not_found_error`. Visible
  resources lacking an action return `403 permission_error` (`resource_not_shared` for share and
  transfer refusals, `claim_not_allowed` for ordinary-member claims; see the sharing note below).
  `owner_scoped_strict` accepts the
  Runtide headers `x-runtide-break-glass: true` and
  `x-runtide-break-glass-reason` (trimmed non-empty, at most 256 bytes); missing or invalid values
  are ignored without a `400`. Structured authorization audit uses `outcome` `allow`/`deny`,
  `isolation_action` `owner_view`/`break_glass`/`access_denied` (for visible denials), and `reason`
  `owner`/`grant`/`admin_override`/`break_glass`; owner self-access, owner-null normal Workspace
  access, and invisible `404` probes are not audited. Grant revocation and member removal apply at
  request granularity: already open SSE streams are not proactively terminated in this release.
  Worker environment-key, session-token, and claim-bound routes keep their existing raw store and
  capability semantics. `POST /v1/dreams` validates `view` on every referenced input memory store
  and session under the current profile and facts before persisting the Dream: invisible or
  cross-Workspace inputs return `404 not_found_error` with no Dream row or execution work, a
  visible input lacking the action returns `403 permission_error`, and a visible archived memory
  store keeps its existing `400 invalid_request_error` after visibility is settled. After claiming
  a lease and before reading input content or calling the model, the Dream executor re-checks the
  recorded creator (active non-disabled human member, non-disabled service account, or null creator
  only over owner-null inputs) with `view` on every input under the current profile; a failure
  marks the Dream `failed` with error type `dream_authorization_failed`, zero usage, no output, and
  an `authorization_revoked` `dream_executor` denial audit in the same fence, and a passed re-check
  lets the in-flight job complete under normal lease/cancel rules. A completed Dream's output
  memory store inherits the Dream's owner pair and `created_by_principal_id`; a deployment run
  session inherits the deployment's owner pair and `created_by_principal_id` instead of the
  scheduler or invoking actor; owner-null parents produce owner-null children, and executors,
  schedulers, and workers never become owners. `POST /v1/sessions` resource entries and
  `POST /v1/sessions/{id}/resources` validate the caller's action on each file or memory-store
  target inside the mutation transaction before any row is written: file and `read_only` memory
  mounts require `view`, `read_write` and default memory mounts require `use`, invisible or
  cross-Workspace targets return `404 not_found_error`, visible targets lacking the action return
  `403 permission_error`, and rejected requests create no session or resource row; GitHub
  repository resources have no target privacy ACL. Deployment resource configuration validates the
  same target actions on create and resource replacement. Grant, admin override, and break-glass
  allows on mount targets write structured target audit rows in the mutation transaction while
  owner self and owner-null access are not audited. In owner-scoped profiles, session resource
  lists, point reads, and embedded session `resources` arrays require the caller's independent
  `view` on each attached file or memory store: hidden attachments are omitted from filtered
  pagination and point reads return `404 not_found_error`, GitHub attachments follow session
  visibility, target grants take effect immediately, and session grants never cascade. Files and
  memory stores created through a session or worker context inherit the session's owner pair and
  recorded creator (`Store::session_artifact_attribution`); owner-null sessions produce owner-null
  artifacts and workers, executors, and schedulers never become owners. The pinned wire adds no
  session-token or worker file/memory-store creation route; session tokens keep their existing
  attached-file read and mounted memory read/write allowlist. Writing into an existing
  shared memory store with `use` keeps the store's owner pair and creator unchanged. Worker
  environment-key queue routes and claim-bound session-token allowlists, fencing, and raw
  hydration keep their existing semantics in every profile, including full attachment hydration.
  Accepted boundaries: already-open SSE streams are not proactively terminated on grant revocation
  or member removal (revocation is request-granularity for new requests, reconnects, and
  list/get); there is no session-scoped output artifact route; sharing a session does not cascade
  grants to attached resources; background execution re-checks use the recorded principal without
  key-level provenance; and existing attachments remain claim-bound for worker hydration until
  removed. `workspace_shared` keeps its existing behavior and wire output unchanged.
- Resource sharing, transfer, and claim (Runtide extension): every route is a literal path under
  `/v1/runtide/**` for the five privacy families —
  `GET`/`PUT /v1/runtide/{sessions,files,memory_stores,dreams,deployments}/{id}/shares`,
  `DELETE .../{id}/shares/{grant_id}`, `POST .../{id}/transfer`, and `POST .../{id}/claim`. No
  pinned `/v1/**` route, response body, event, or SSE shape changes. Request bodies are strict
  (`deny_unknown_fields`): `PUT` accepts `grantee_type` (`principal` or `workspace_members`),
  `grantee_id`, `role_ref` (`builtin:viewer`/`builtin:operator`/`builtin:editor`/`builtin:manager`),
  and an optional RFC 3339 `expires_at`; `transfer` accepts `target_principal_id`; `claim` accepts
  `{}`. `GET` returns `resource_type`, `resource_id`, the typed `owner` pair or `null`, the caller's
  `capabilities` (`view`, `use`, `edit`, `delete`, `share`, `transfer`, `claim`), and the active
  grants ordered by creation time; revoked and expired grants are not listed. `PUT` returns the
  active grant view and is idempotent for an identical active grant; a role change revokes the old
  row and inserts a new one in one transaction. `DELETE` returns `204 No Content` and is idempotent,
  preserving the first revocation metadata; a later grant to the same grantee always gets a new grant
  id. `transfer` changes only the owner pair (the recorded creator and grants are untouched) and
  requires an active `user`/`service_account` principal in the same Workspace. `claim` only applies
  to an owner-null resource and is allowed for the recorded active creator or a Workspace
  owner/admin. Grant management and transfer require the `share` action (owner, a `share`-granting
  role grantee, or an audited admin override/`owner_scoped_strict` break-glass); the share view on an
  owner-null resource falls back to ordinary resource visibility so eligible callers can see
  `capabilities.claim`. Active grants are capped at 64 per resource and 256 per grantee in a
  Workspace, counted before insert with no side effects on refusal; `workspace_members` grantees are
  limited to `builtin:viewer`/`builtin:operator` and are rejected on owned resources in
  `owner_scoped_strict`. Grant creation/role change/revocation, transfer, and claim each write
  structured audit in the same transaction (`grant.created`, `grant.revoked`, `owner.transferred`,
  `owner.claimed`, with `reason` `owner`/`grant`/`admin_override`/`break_glass`). Member removal and
  principal disablement revoke, in the same transaction and in the documented lock order, the active
  grants on the principal's owned resources and the grants the principal holds; the resources keep
  their original owner pair and become orphaned (invisible to ordinary members, still
  viewable/archivable/deletable/transferable by an audited admin, never claimable).
- Session effective tools (Runtide extension): `GET
  /v1/runtide/sessions/{session_id}/effective-tools` is an additive literal route outside the
  pinned OpenAPI surface that adds no pinned `/v1/**` request, response, event, or SSE changes. It
  follows the standard `/v1` authentication and `managed-agents-2026-04-01` beta-header rules,
  requires `workspace_read`/`ResourceRead`, and rejects environment keys and claim-bound session
  tokens. Owner-scoped visibility applies: unknown, cross-Workspace, and invisible sessions return
  `404 not_found_error`. The response is `{"type": "session_effective_tools", "session_id":
  "...", "tools": [{"name": "<tool>", "kind": "builtin"|"custom"}], "mcp_servers": [...],
  "latest_manifest": null | {...}}`. `tools` lists only enabled built-in and custom tools from the
  session agent snapshot sorted by name (MCP tools are runtime-discovered and summarized by
  `latest_manifest.tool_count`); `mcp_servers` is the deduplicated sorted snapshot declaration;
  `latest_manifest` maps the newest `harness_model_attempts` row and its request manifest to
  `provider_id`, `wire_model`, `message_count`, `tool_count`, `tools_sha256`, `system_sha256`,
  `state`, and `started_at` (missing manifest fields are `null`) and never returns provider state,
  usage, or error details.
- SSE streams support the resume extension (`?replay=1` and `Last-Event-ID: <seq>`) on session and
  thread event streams; without either, the default stream delivers only events emitted after open.
  A session event stream closes after delivering `session.status_terminated`; a stream opened for an
  already-terminated session closes after replaying any backlog. Session deletion emits
  `session.deleted` and terminates active session and thread streams after any earlier buffered
  events; streams opened after deletion return `404 not_found_error` (ADR 0048). Preview
  backpressure drops frames in whole pairs: a dropped `event_start` is rolled back so the stream
  never forwards `event_delta` frames for an event whose start was not delivered.
- Unified workspace runtime settings (Runtide extension): deployment defaults come from the
  documented `MA_*` variables and workspaces can override 21 keys at runtime through
  `GET /v1/runtide/runtime-settings` (`workspace_read`) and `PATCH
  /v1/runtide/runtime-settings` (`workspace_write`). GET/PATCH return
  `{"type":"workspace_runtime_settings","values":{...},"defaults":{...},"overrides":{...}}` with
  all 21 keys; `values` are effective merged values, `defaults` are deployment configuration
  values, and `overrides` contains only explicit workspace overrides. PATCH accepts a JSON object
  containing any subset of keys: omitted keys stay unchanged, `null` clears the override to the
  deployment default, and correctly typed values set overrides; unknown keys, wrong types,
  out-of-range values, invalid enums, and merged cross-field violations
  (`mcp_max_page_response_bytes` must be at least `mcp_max_catalog_bytes`) return the standard
  `400 invalid_request_error` envelope, while `{}` is an allowed no-op. Updates persist in the
  RLS-protected `workspace_runtime_settings` table with an audit record and apply to the next
  harness model step or server-executed tool/multiagent operation, while an in-flight attempt keeps
  its snapshot. Stored override rows that contain unknown keys, null entries, wrong types, or
  out-of-range values are read tolerantly: invalid entries are ignored with a warning so GET, PATCH
  (`null` clear or value set), and harness steps continue to work, and PATCH rewrites the row from
  the valid overrides plus the request body; merged cross-field failures fall back to deployment
  defaults on GET instead of returning 500. The keys are `thinking_content_enabled`, `thinking_content_max_bytes`,
  `harness_max_model_attempts`, `harness_model_timeout_seconds`,
  `multiagent_max_concurrent_threads`, `multiagent_max_threads_per_session`,
  `mcp_discovery_timeout_seconds`, `mcp_max_list_pages`, `mcp_max_tools`, `mcp_max_cursor_bytes`,
  `mcp_max_tool_name_bytes`, `mcp_max_tool_schema_bytes`, `mcp_max_catalog_bytes`,
  `mcp_max_page_response_bytes`, `mcp_max_description_chars`, `mcp_load_mode`,
  `mcp_max_eager_tools`, `mcp_max_eager_catalog_bytes`, `web_timeout_seconds`,
  `web_fetch_max_bytes`, and `web_fetch_max_redirects`. Global `web_allowed_hosts`/search
  endpoint/key, `mcp_allowed_hosts`, `mcp_server_policies_json` (which keeps precedence per
  server), and MCP list-cache settings remain deployment-only. Numeric bounds are inclusive:
  `thinking_content_max_bytes` 1024-1048576, `harness_max_model_attempts` 1-10,
  `harness_model_timeout_seconds` 1-3600, `multiagent_max_concurrent_threads` 1-25,
  `multiagent_max_threads_per_session` 1-1000, `mcp_discovery_timeout_seconds` 1-300,
  `mcp_max_list_pages` 1-1024, `mcp_max_tools` 1-65536, `mcp_max_cursor_bytes` 1-1048576,
  `mcp_max_tool_name_bytes` 1-4096, `mcp_max_tool_schema_bytes` 1-16777216,
  `mcp_max_catalog_bytes` 1-33554432, `mcp_max_page_response_bytes` 1-67108864,
  `mcp_max_description_chars` 1-65536, `mcp_max_eager_tools` 1-1024,
  `mcp_max_eager_catalog_bytes` 1-16777216, `web_timeout_seconds` 1-300,
  `web_fetch_max_bytes` 1-16777216, and `web_fetch_max_redirects` 0-10; `mcp_load_mode` is
  `auto`, `essential`, or `discoverable`. The same bounds apply to the deployment `MA_*`
  configuration, and stored out-of-range overrides fail closed instead of being applied. Each
  harness model step or server-executed tool/multiagent operation reads the workspace override row
  from Postgres once (an indexed primary-key lookup, not cached across steps), so updates apply to
  the next step. Workspace `harness_model_timeout_seconds` overrides apply to harness model
  attempts, harness MCP tool calls, and harness-side MCP OAuth refreshes (clamped to the 10-second
  OAuth outbound ceiling); the HTTP
  `POST /v1/vaults/{vault_id}/credentials/{credential_id}/mcp_oauth_validate` route keeps the
  deployment-default OAuth timeout. The endpoint is outside the pinned
  Claude Managed Agents OpenAPI surface and worker protocol, follows the normal `/v1` beta-header
  rule, accepts workspace API keys/OIDC, and denies session and environment keys.
- Environment worker auto-launch (Runtide extension, ADR 0067): `PUT
  /v1/runtide/environments/{environment_id}/worker-desired-state` (`workspace_write` +
  `ResourceWrite`), `GET /v1/runtide/environments/{environment_id}/worker-status`
  (`ResourceRead`), and `POST /v1/runtide/environments/{environment_id}/worker-retry`
  (`ResourceWrite`) are additive literal routes outside the pinned OpenAPI surface; pinned
  `/v1/**` environment, worker, and work protocol shapes are unchanged. Workspace API keys and
  OIDC members with the required permission reach these routes under the normal `/v1` beta-header
  rule; environment keys, session tokens, and invalid launcher-family credentials are rejected
  (`403 permission_error` or `401 authentication_error`), and unknown or cross-Workspace
  Environments return `404 not_found_error`. `PUT` accepts `{"desired_state": "running"|"stopped",
  "profile": "<opaque>"}` where `profile` is optional/`null` (defaults to
  `MA_WORKER_LAUNCH_DEFAULT_PROFILE`) and must match `^[a-z0-9][a-z0-9._-]{0,63}$`; it returns
  `environment_id`, `desired_state`, `profile`, and a monotonic `revision`. An equivalent `PUT`
  does not increment the revision, create a launch row, or emit audit; a profile or desired-state
  change increments the revision once and supersedes the prior launch in the same transaction.
  `POST .../worker-retry` accepts `{}` and returns the same shape as `worker-status`; it is
  idempotent while a launch is `requested`/`provisioning`/`online`, conflicts when desired state is
  `stopped` or absent (`409 conflict_error` + `worker_desired_stopped`), and otherwise creates a new
  launch request at the unchanged revision with cleared counters/errors. `GET .../worker-status`
  returns `environment_id`, `desired_state`, `effective_state`, `state_gate`, `profile`, `revision`,
  `launch` (`null` when no launch exists, otherwise launch lifecycle identifiers, state, revision,
  profile, attempts/failures/backoff, lease owner/expiry, worker/provider attribution,
  credential-active and presence freshness flags, bounded last error, cleanup/blocking fields, and
  terminal reason), and `workers` (`total`/`active` from the existing Environment Work stats
  windows, launch-scoped `auto_online`, and observed worker rows with `source`
  `auto`/`manual`, `launch_request_id`, and display-only `worker_type`, `sandbox_provider`, and
  `runtime_version` labels). No field exposes credential material, lease tokens, launcher
  configuration, or provider payloads longer than 512 bytes. When
  `MA_WORKER_LAUNCH_ENABLED=false` (default), both write routes return `409 conflict_error` +
  `worker_launch_disabled`, while `worker-status` and `GET /v1/runtide/context` keep working;
  `capabilities.worker_launch` is `{"enabled": <bool>}` with no profile list. Additional coded
  errors on the existing envelope: `400 invalid_request_error` + `worker_desired_state_invalid` /
  `worker_profile_invalid`, `409 conflict_error` + `environment_archived` /
  `worker_launch_contended` (with `Retry-After: 1`), `429 rate_limit_error` +
  `worker_active_quota_exceeded` / `worker_launch_queue_full` (with `Retry-After: 1`) /
  `worker_launch_rate_limited` (with `Retry-After` from the fixed 60-second window), and
  `worker_desired_stopped` / `worker_launch_disabled` as above. The per-Workspace churn lane
  (`MA_WORKER_LAUNCH_CHANGE_LIMIT_PER_MINUTE`, default 20, independent of `requests_per_minute`)
  counts `POST /v1/environments`, `DELETE /v1/environments/{id}`, desired-state `PUT`, and
  `worker-retry` after authentication and before mutation (including equivalent `PUT`s and
  idempotent retries); exceeding it on the two pinned Environment lifecycle routes is a deliberate
  Runtide behavior difference returning the same `429` envelope plus `Retry-After` and
  `worker_launch_rate_limited`, while `GET .../worker-status` is not counted. Environment `work.poll`
  keeps its pinned shape while accepting optional `x-runtide-launch-request-id`,
  `x-runtide-worker-type`, `x-runtide-sandbox-provider`, and `x-runtide-runtime-version` headers:
  launch attribution still comes from the authenticated environment credential metadata, a
  mismatching launch header is ignored for attribution and logged without failing the request, and
  over-long or non-printable label values are dropped. `GET/PUT /v1/runtide/admin/limits` adds
  `max_active_workers` (`null` or a non-negative integer) to the existing workspace limits
  contract, and the three extension writes emit `worker_launch.desired_state_update`,
  `worker_launch.requested`, `worker_launch.retry`, and `worker_launch.superseded` audit rows with
  no credential material. Workspace request-rate limiting applies to non-admin Workspace routes
  only: `/v1/runtide/admin/**` routes skip the workspace `requests_per_minute` check so an
  administrator can always inspect and repair limits, while pre-authentication throttling and admin
  RBAC still apply.
- Internal launcher API (non-Workspace backend surface, ADR 0067): `POST
  /internal/launcher/claims`, `POST /internal/launcher/launches/{launch_request_id}/reports`,
  `POST /internal/launcher/launches/{launch_request_id}/credentials`, and `GET
  /internal/launcher/snapshot` are served outside `/v1` and are neither part of the pinned
  Anthropic OpenAPI surface nor Workspace extension routes. They require no beta or
  `anthropic-version` header and accept only `Authorization: Bearer ma_lau_...`, compared at
  startup-loaded SHA-256 digests (`MA_WORKER_LAUNCH_CREDENTIAL_FILE` preferred: regular,
  non-symlink, mode `0600` or stricter, one plaintext `ma_lau_...` or `sha256:<64 hex>` value per
  line; or development-only `MA_WORKER_LAUNCH_CREDENTIAL`, rejected in the production deployment
  profile). Plaintext launcher credentials are never logged, stored, audited, or returned; each
  credential line maps to a stable `launcher_id` (`default`, `credential-2`, ...) used for the
  launcher-lane RLS GUC and audit actor, and every digest is compared without early exit.
  Workspace API keys, environment keys, session tokens, and malformed/missing bearers return `401
  authentication_error` + `details.error_code = "launcher_unauthorized"`; a `ma_lau_...` credential
  is likewise rejected on `/v1/**`. Unknown method/path pairs return `404 not_found_error` without
  an error code; POST routes require `Content-Type: application/json`; body read, size, or deadline
  failures return the JSON error envelope (`413 request_too_large` / `408 request_timeout`) and
  record the operation outcome (`request_too_large` / `request_timeout`) in the launcher operation
  ledger; every response (including
  credential issuance and errors) carries `Cache-Control: no-store` and `Pragma: no-cache`; and
  `MA_WORKER_LAUNCH_ENABLED=false` returns `409 conflict_error` + `launch_disabled` after
  authentication. `POST .../claims` accepts optional `limit` (clamped `1..=8`) and optional
  `lease_owner` (also accepted as `x-launcher-id`, defaulting to the accepted credential label)
  and returns launched lease projections
  with server-issued `lease_ttl_seconds`/`lease_expires_at`, one-time `ltr_...` lease tokens, labels,
  persisted attempt/backoff/last-error state, and cleanup-only claims over terminal `stopped` and
  `failed` rows. `POST .../reports` accepts `lease_token`, `event` (`worker_started`, `adopted`,
  `progress`, `worker_failed`, `release`, `stopped`), and optional `worker_id`, `provider_ref`,
  `error_code`, and `error_message`; invalid events, label-unsafe ids, or malformed bodies return
  `400 invalid_request_error` + `launch_event_invalid`, while unknown launches return `404
  not_found_error` + `launch_not_found`, stale/wrong/expired leases return `409 conflict_error` +
  `launch_lease_lost`, and disallowed states return `409 conflict_error` +
  `launch_not_claimable`. `POST .../credentials` accepts only `lease_token` and executes
  revoke-then-issue for one claimed launch (a plaintext `ma_env_...` key appears exactly once in
  that response, never in the database, logs, or audit) and maps a lost unique-index race to
  `409 conflict_error` + `launch_state_conflict`.
  `GET .../snapshot` returns launch and launch-adjacent rows (including desired/effective state,
  archive gate, cleanup blocker, credential-active flag, derived provider labels, and last
  attributed presence timestamp) with an opaque keyset `cursor`, `limit` clamped `1..=500`,
  `next_cursor`, and `server_time`; it exposes no Workspace content, credential rows, or
  cross-Workspace counts. The internal lane reaches only its five narrow launcher-plane RLS
  policies: launch rows for claims/reports, read-only desired state, launch-bound `environment_keys`
  (manual keys are invisible), read-only `environment_work_workers` presence, and insert-only
  `audit_log`.
- Identity, workspace membership, invitations, and context (Runtide extension):
  `GET/POST /v1/runtide/workspaces`, `POST /v1/runtide/invitations/lookup`,
  `POST /v1/runtide/invitations/accept`, and `GET /v1/runtide/context` are additive routes outside
  the pinned OpenAPI surface. User-level Workspace and invitation routes accept only verified human
  OIDC bearers (`403 permission_error` + `details.error_code = "human_identity_required"` for
  Workspace API keys/environment/session tokens), require the `managed-agents-2026-04-01` beta
  header and validate `anthropic-version` when present, reject `Idempotency-Key` with
  `idempotency_not_supported`, and apply a per-replica in-memory per-global-user bucket (capacity
  120, refill 2/second, 4096 tracked users; exhaustion returns `429 rate_limit_error` with
  `Retry-After` and `user_rate_limited`). No selector or GUC is used for user-level writes; accept
  and Workspace creation derive the Workspace id on the server and use scoped transactions.
  OIDC `GET /v1/runtide/context` resolves the global user without creating a Workspace/principal,
  accepts the non-authorizing `x-runtide-workspace-id` selector with active-membership validation
  (`workspace_not_accessible`), returns `workspace`/`principal` as `null` without a selector, and
  keeps archived active members readable with capabilities false; Workspace API key
  context returns `403 workspace_archived` for archived Workspaces and intersects key scopes with
  principal roles. Environment/session credentials on context return
  `context_credential_required`. Admin `GET/DELETE /v1/runtide/admin/members` and
  `GET/POST/DELETE /v1/runtide/admin/invitations` manage the current Workspace; invitation creation
  is secret issuance (`Cache-Control: no-store`, SHA-256 token hash only, 7-day expiry, single
  use, `idempotency_not_supported` on `Idempotency-Key`). Low-level `POST /admin/principals` with
  `kind=user` returns `human_principal_via_invitation_required`, low-level human/member-linked
  disable returns `use_member_removal`, and human owner role/removal changes return
  `owner_role_immutable`. Human OIDC workspace-selected routes on the pinned `/v1/**` surface no
  longer provision JIT viewer principals: a verified bearer resolves one global user, selects the
  Workspace from the non-authorizing `x-runtide-workspace-id` selector or verified workspace claim
  default, and requires an active membership (unknown/non-member/removed/disabled returns
  `403 permission_error` + `workspace_not_accessible`; missing selection returns `400
  invalid_request_error` + `workspace_selection_required`; `anthropic-workspace-id` is an assertion
  only and mismatch returns `403 workspace_not_accessible`, while Workspace API key mismatch stays
  `404 not_found_error`). Membership roles from `principal_roles` authorize requests; OIDC role
  claims never grant roles. Workspace lifecycle: the owner-only
  `POST /v1/runtide/admin/workspaces/archive` route sets `archived_at`, writes a `workspace.archive`
  audit record, and returns the `workspace` projection; repeated archive returns `403 permission_error`
  + `workspace_archived` without a second transition. There is no unarchive or delete endpoint.
  Archived Workspaces deny human OIDC and Workspace API key data/admin requests with
  `403 permission_error` + `workspace_archived` after membership/credential checks (Workspace list
  and active-member context remain read-only readable with capabilities false; Workspace API key
  context returns `403 workspace_archived`; non-members still receive `workspace_not_accessible`).
  Invitation lookup reports state `workspace_archived` and accept returns `409 conflict_error` +
  `workspace_archived` for a valid token, with expired/revoked/used taking precedence.
  Environment keys not backing a live claim are revoked on archive; a retained in-flight
  environment key's `poll` for an archived Workspace returns HTTP `200` with JSON `null`
  immediately, never `204` or a long-poll; `ack` (environment key or bound session token),
  `heartbeat`, `stop`, existing-work lookup, and session-token SSE/event/tool-result routes remain
  available for already-claimed work until terminal state or lease expiry, while new sessions, user
  turns, new work, retries, harness claims, and scheduled deployment runs are denied or skipped
  under the Workspace row lock. In-flight settlement,
  lease/stopping reaper, outbox/SSE delivery, audit, and retention/cleanup continue; archived data
  remains retained for operator export or backup/PITR recovery. Migration
  `0056_identity_workspace_m3.sql` reconciles
  post-0054 JIT-created mapped principals and drops `runtide_oidc_principal`; the
  migration/server cutover is coordinated, mixed-version old server binaries are unsupported, and
  old OIDC JIT provisioning mixed with the new membership schema is unsupported. Deploy it
  together with a matching client that supports the Workspace selector contract, not
  independently ahead of that client.
- Legacy thinking-content override API removal: `GET/PUT /v1/runtide/thinking-content` and the
  `thinking_content_setting` response shape are removed with no compatibility shim; clients use
  `GET/PATCH /v1/runtide/runtime-settings` with `thinking_content_enabled` and
  `thinking_content_max_bytes`. Migration `0053_workspace_runtime_settings.sql` copies every
  existing `workspace_thinking_content` row into `workspace_runtime_settings` and validates each
  copied workspace; the migration role must be able to read the forced-RLS legacy table (table
  owner/member, superuser, or `BYPASSRLS`) and otherwise the migration fails with an error rather
  than silently copying zero rows. The legacy `workspace_thinking_content` table is retained for
  one release for rolling-upgrade safety and is removed in a later release; no legacy handler,
  route, or shim remains in this release.
- Optional Runtide thinking-content extension (ADR 0059): deployment default disabled
  (`MA_THINKING_CONTENT_ENABLED=false`); the `thinking_content_enabled` and
  `thinking_content_max_bytes` workspace runtime-settings overrides control the extension for the
  next model step. Official `agent.thinking` canonical events and start-only previews are
  unchanged, and no worker-protocol change is required. When effectively enabled, the server
  commits one server-generated `runtide.thinking` event per completed readable reasoning block in
  successful model steps (`type`, `id`, `processed_at`, `text`, `truncated`, bounded by the
  effective `thinking_content_max_bytes`, deployment default 65536, range `1024..=1048576`),
  ordered after official `agent.thinking` and before `agent.message`/tool-use events; retries,
  failures, and interrupted attempts persist none. The additive `event_deltas[]=runtide.thinking`
  stream query value is accepted on session and thread streams regardless of the switch (unknown
  values still return `400 invalid_request_error`), and extension previews use the existing
  `event_start`/`event_delta` frames with `content.type = "thinking"` and per-block canonical ids
  only while enabled. Official `agent.thinking` previews are start-only for every driver (including
  ACP). `runtide.thinking` is excluded from model-context projection, compaction summaries,
  retry/replay provider state, and token/budget accounting; it follows normal workspace RLS,
  thread-local visibility, replay, idempotency, and retention rules, public event writes reject it,
  and tracing never logs readable thinking text. Strict consumers that request only official event
  types see no change.
- Usage accounting normalizes cache-inclusive provider/ACP input totals into non-cached
  `input_tokens` with separate `cache_creation_input_tokens` and `cache_read_input_tokens`.
  `span.model_request_end.model_usage`, session/thread usage, usage ledger rows, cost reports, and
  monthly budgets count each token once; context-window usage anchors sum all input components.
  Historical rows written before this normalization retain their original cache-inclusive
  `input_tokens` and are not backfilled: a pre-upgrade session's context-window anchor can
  overestimate its prompt until the next model call records normalized usage, and historical
  session/thread usage aggregates, usage-ledger rows, and cost values remain unchanged.
- Context-window usage anchors are reused only while the anchored attempt's request manifest
  matches the current rendered request: the system-prompt SHA-256, exposed tool count, and a
  deterministic tools SHA-256 over name, description, and canonically ordered `input_schema`.
  Attaching a memory store or skill, adding/removing MCP tools, or changing a tool schema between
  requests invalidates the anchor; the next budget decision falls back to the full local prompt
  estimate instead of under-counting the prompt. Unchanged system/tools keep reusing the anchor,
  and anchors whose span started before the latest compaction checkpoint remain ignored. The
  manifest fingerprint is internal to `harness_model_attempts.request_manifest`; canonical events,
  public wire fields, and migrations are unchanged. Attempt rows written before the tools
  fingerprint existed are treated as mismatched until a new model call records usage.
- Context windows resolve from the resolved route's model `limits.context` when present, then a
  harness model-family table, with host overrides taking precedence. Claude 4.5-generation and
  earlier 4.x families use 200,000 tokens; Claude 4.6/4.7/4.8 and 5-series families (including
  mythos) use 1,000,000 tokens; unknown models have no assumed window and rely on provider
  context-overflow recovery. Output fitting and the 80% compaction trigger use the resolved
  window, so extended-window models compact at 800,000 estimated prompt tokens.
- Compaction transcript summaries preserve `user.define_outcome` descriptions with their rubric
  semantics (`text` content inline; `file` rubrics as the `[rubric file: <file_id>]` pointer only)
  under an `Outcome` section, and child `agent.thread_message_received` delegation prompts under a
  `Delegated Task` section instead of treating them as user instructions. Checkpoint projection
  deterministically re-injects the latest active primary-thread outcome definition (superseded,
  interrupted, and terminal outcomes are not re-injected) and any child-thread delegated task
  prompt summarized before the boundary, placed after the summary and before the kept suffix so
  anchor prefix accounting includes them. The checkpoint event shape, safe-boundary pairing rules,
  and ADR 0039 persist/compaction contract are unchanged; `user.define_outcome` is also a valid
  safe-boundary start event.
- Acceptance matrix ([ADR 0007](../adr/0007-compatibility-acceptance-and-release.md),
  [ADR 0010](../adr/0010-credential-dispatch-and-idempotency.md),
  [ADR 0032](../adr/0032-tier2-compatibility-and-upstream-drift.md), superseding the deferral clauses
  of [ADR 0014](../adr/0014-pre-1.0-release-policy.md)): Tier 1 official SDKs (Python, TypeScript, Go,
  Java) and official worker helpers are required on every PR and release; Tier 2 official SDKs
  (C#, Ruby, PHP) run in `sdk-compat-tier2` and are required by `release-gate`, covering the
  `environments`, `agents`, `files`, and `sessions` resource groups; the scheduled
  upstream drift workflow reports SDK/CLI drift and configured OpenAPI digest drift, records the
  OpenAPI check as skipped when `RUNTIDE_UPSTREAM_OPENAPI_URL` is unconfigured, and fails on
  configured unreachable sources or reported drift.

