# Configuration

Reference detail for `ma-server` configuration, the deployment isolation profile, and environment variables. See [`architecture.md`](../architecture.md) for the component overview.

`ma-server` loads configuration with this precedence: built-in defaults < declarative config file <
`MA_*` environment variables < explicit CLI flags (the global `--config <path>` flag selects the
file and the global `--allow-isolation-profile-relaxation` flag applies only to the serve startup
path; there are no per-setting CLI flags). The config file is optional: `--config <path>`
overrides `MA_CONFIG_FILE`, which overrides `runtide.toml` in the working directory. An absent
default file is ignored; a file selected by `--config` or `MA_CONFIG_FILE` must exist and parse.
The selected file must be a regular file (symlinks are rejected). Because it may contain secrets,
restrict it to mode `0600`; group/other-accessible permissions produce a warning in development and
are rejected under `deployment_profile = "production"`.

The file is a flat TOML subset: top-level `key = value` entries with `#` comments, an optional UTF-8
BOM, and quoted string, boolean, integer, or float values. Table headers and arrays are rejected.
Keys map one-to-one onto the `MA_*` variables below; file values use the same parsing, validation,
and deployment-profile checks as environment values, and secrets are never logged or printed.

## Deployment isolation profile

`MA_ISOLATION_PROFILE` (config key `isolation_profile`) is deployment startup configuration, not a
Workspace runtime setting and not changeable through any API, PATCH route, header, or harness
setting. Values are `workspace_shared` (default, rank 0), `owner_scoped` (rank 1), and
`owner_scoped_strict` (rank 2). An unset value resolves to `workspace_shared`; an invalid value fails
configuration loading, startup, `config check`, and `doctor` for every deployment profile. `config
check` prints the effective value with its source and `doctor` prints it in the `config` check.

`ma-server` reconciles the local profile with the single-row deployment-global
`deployment_isolation_profile` marker at startup using the application database role: a missing
marker is inserted with the local profile; a stricter local profile atomically advances the marker
under a row lock and records `previous_profile`/`recorded_at`; an equal profile continues; a weaker
local profile refuses startup unless the global `--allow-isolation-profile-relaxation` flag is
supplied, in which case the marker records `previous_profile`, `relaxed_at`, and `recorded_at` and
emits a structured operational log (relaxation is not written to workspace-scoped `audit_log`).
Concurrent startups serialize on the marker row and never regress it during normal tightening. The
marker table has no RLS, is owned by the migration role, grants the runtime roles only `SELECT`,
`INSERT`, and `UPDATE`, and restored backup/PITR markers follow the same startup comparison.

Each serving process runs a background heartbeat (2-second interval, 5-second read timeout) using
the background database role and caches the latest observation in a process-level guard owned by
`AppState`. A confirmed stricter marker (`local < marker`) becomes stale immediately: `/readyz`
returns `503`, `runtide_isolation_profile_matches_db_marker` becomes `0`, and protected human and
Workspace API-key `/v1/**` requests (business, admin, extension, and new SSE opening requests) fail
closed with `503 api_error` and `error.details.error_code = "isolation_profile_stale"`. A confirmed
weaker marker (`local > marker`, for example an external database change) becomes unavailable
immediately with `isolation_profile_unavailable` and an operational log. Marker read failures never
fail open: one transient failure retains the previous matching observation within the grace window,
while two consecutive failures or 15 seconds without a successful matching read (whichever comes
first) fail closed as `isolation_profile_unavailable` until a successful read confirms a match.
Worker environment-key routes, session-token routes, public enrollment routes, `/healthz`, and
`/metrics` are exempt from the extra guard; authentication failures still return their normal
errors before the guard is evaluated. `/readyz` is not exempt from the guard: it returns 503 when
the guard is stale or unavailable and drains the replica from load balancing. `/healthz` stays
`{"status":"ok"}` and leaks no profile. `/readyz` includes `isolation_profile` when ready;
`/metrics` exposes
`runtide_isolation_profile{profile="..."} 1` and `runtide_isolation_profile_matches_db_marker`.
`GET /v1/runtide/context` capabilities include `isolation_profile`,
`isolation_read_path_enforced` (`true`), `sees_others_resources` (`true` for
`workspace_shared`, `false` for `owner_scoped` and `owner_scoped_strict`), and
`worker_launch` (`{"enabled": <bool>}`, no profile list). A cached matching
observation also fails closed when no successful marker read has occurred for the grace window, so
a dead heartbeat task cannot fail open.

The marker heartbeat uses the background database role (`MA_DATABASE_BACKGROUND_URL`, or
`MA_DATABASE_URL` when unset). If that role is unavailable or cannot read the marker, `/readyz`
drains after the grace window and protected human/Workspace-key requests fail closed with
`isolation_profile_unavailable`; exempt environment-key/session-token data-plane traffic, public
enrollment, and operational probes keep their own capability/claim and database-failure semantics
without receiving the additional isolation guard error.

Current behavior scope: marker reconciliation, startup relaxation rules, the heartbeat fail-closed
guard, readiness, metrics, context capabilities, and owner-scoped authorization for all five
privacy resource families are enforced. Every authenticated human or Workspace API-key request
builds a request subject context (primary principal, `workspace_members` only for active human
members, Workspace role, credential scopes, optional break-glass context). OIDC request
authorization reuses the enabled `kind = "user"` principal and active membership that
authentication validated earlier in the same request (the global user id is deterministic from
the normalized issuer and subject); Workspace API-key authentication returns the key context,
archived state, bound principal id and kind, and human membership activity in its single
pre-context security-definer lookup, and request authorization reuses those same-request facts
without another query. No authorization decision is cached across requests. Session routes
(`list`, `get`, events, SSE open/replay, threads, thread events and streams, session resources),
file routes (`list`, metadata, content, delete), memory store routes (stores, memories, memory
versions), dream routes (`list`, `get`, cancel, archive), and deployment routes (`list`, `get`,
update, archive, pause, unpause, run, deployment-run list/get) use the shared domain policy
provider and the single `ma-store` `AccessScope` compiler for list pushdown and scoped point
reads/mutations.
Memory versions reuse the parent memory store predicate; deployment runs reuse the parent
deployment predicate; worker environment-key routes and claim-bound session-token/git-credential
routes keep their capability and claim semantics unchanged. Ownership, grants, implicit admin
override (`owner_scoped`), and explicit break-glass headers (`owner_scoped_strict`) never raise the
Workspace RBAC role; invisible or cross-Workspace resources return `404 not_found_error`, and
visible resources lacking an action return `403 permission_error`. Structured authorization audit
covers override, break-glass, grant allow, visible denials, and one list row per request for
override or grant-backed lists; owner self-access, owner-null normal access, and invisible `404`
probes are not audited. Session archive/delete, file delete, memory store archive/delete, dream
archive, and deployment archive revoke active grants in the same transaction. Sharing, transfer, and
claim run on the literal `/v1/runtide/{sessions,files,memory_stores,dreams,deployments}/{id}/shares`,
`.../shares/{grant_id}`, `.../transfer`, and `.../claim` routes through the same policy provider
(`share` and `claim` actions), the same grantee/role/expiry validation, the
`workspaces -> invitations -> memberships -> principals -> resource rows -> resource_grants` lock
order, and the 64-per-resource/256-per-grantee active-grant limits; `GET /v1/runtide/context`
publishes the matching `sharing` capability block. Member removal and principal disablement revoke
both directions of grants in the same transaction and leave the owned resources orphaned with their
original owner pair.

Dream creation validates `view` on every referenced input memory store and session through the
shared policy provider before persisting the Dream (invisible inputs `404`, visible lacking action
`403`, visible archived memory stores keep `400`, no row/work on failure). The Dream executor
re-checks the recorded creator after renewing its lease and before reading input content or
calling the model (active non-disabled human member / non-disabled service account with `view` on
every input; null creator only over owner-null inputs); a denial writes the fenced `failed`
transition, zero usage, empty outputs, and `authorization_revoked` `dream_executor` audit in one
transaction. A completed Dream's output memory store inherits the Dream's current owner pair and
`created_by_principal_id`, and a deployment run session inherits the deployment's owner pair and
`created_by_principal_id` rather than the scheduler or invoking actor; owner-null parents produce
owner-null children, and executors/schedulers/workers never become owners.

Session creation and resource attachment validate each file and memory-store target against the
caller (file and `read_only` memory mounts require `view`; `read_write` and default memory mounts
require `use`; invisible targets are `404`, visible targets lacking the action are `403`, and
rejected requests create no session or resource row), and deployment resource configuration
validates the same targets on create and resource replacement. In owner-scoped profiles session
resource lists, point reads, and embedded session `resources` arrays require independent target
`view` for file and memory-store attachments: hidden attachments are filtered, point reads return
`404`, and GitHub repository attachments follow session visibility. Target grants take effect
immediately and session grants never cascade. Files and memory stores created for a session inherit
the session's owner pair and recorded creator through the store-layer
`session_artifact_attribution` helper; workers, Dream executors, and schedulers never become
owners; owner-null sessions produce owner-null artifacts; and writes into an existing shared memory
store with `use` keep the store's owner and creator unchanged. Worker environment-key routes and
claim-bound session-token raw hydration keep their existing capability and claim semantics in every
profile, including full session attachment hydration. Accepted boundaries: already-open SSE streams
are not proactively terminated on grant revocation or member removal (revocation is
request-granularity for new requests, reconnects, and list/get); there is no session-scoped output
artifact route; sharing a session does not cascade grants to attached resources; background
execution re-checks use the recorded principal without key-level provenance; and existing
attachments stay claim-bound until removed. Default `workspace_shared` behavior and wire output are
unchanged.

The following 21 keys are deployment defaults and can be overridden per workspace at runtime
through `GET/PATCH /v1/runtide/runtime-settings`: `thinking_content_enabled`,
`thinking_content_max_bytes`, `harness_max_model_attempts`, `harness_model_timeout_seconds`,
`multiagent_max_concurrent_threads`, `multiagent_max_threads_per_session`,
`mcp_discovery_timeout_seconds`, `mcp_max_list_pages`, `mcp_max_tools`, `mcp_max_cursor_bytes`,
`mcp_max_tool_name_bytes`, `mcp_max_tool_schema_bytes`, `mcp_max_catalog_bytes`,
`mcp_max_page_response_bytes`, `mcp_max_description_chars`, `mcp_load_mode`,
`mcp_max_eager_tools`, `mcp_max_eager_catalog_bytes`, `web_timeout_seconds`,
`web_fetch_max_bytes`, and `web_fetch_max_redirects`. Overrides are stored in
`workspace_runtime_settings` with forced workspace RLS and audited updates; omitted keys follow
the deployment defaults. Numeric bounds are inclusive and match the runtime-settings API: see
[`compatibility.md`](../compatibility.md) for the per-key minimum and maximum values. The same bounds
apply to deployment `MA_*` configuration, and stored out-of-range overrides fail closed. Each
harness model step or server-executed tool/multiagent operation reads the override row once from
Postgres (an indexed primary-key lookup, not cached across steps). Workspace
`harness_model_timeout_seconds` overrides apply to harness model attempts, harness MCP tool calls,
and harness-side MCP OAuth refreshes (clamped to the 10-second OAuth outbound ceiling); the HTTP
`POST /v1/vaults/{vault_id}/credentials/{credential_id}/mcp_oauth_validate` route keeps the
deployment-default OAuth timeout. `MA_WEB_ALLOWED_HOSTS`, `MA_WEB_SEARCH_ENDPOINT`,
`MA_WEB_SEARCH_API_KEY`, `MA_MCP_ALLOWED_HOSTS`, `MA_MCP_SERVER_POLICIES_JSON`, and the MCP
list-cache settings remain deployment-wide (per-server MCP policies keep precedence over
workspace defaults).

| Config-file key | Environment variable |
| --- | --- |
| `database_url` | `MA_DATABASE_URL` |
| `database_background_url` | `MA_DATABASE_BACKGROUND_URL` |
| `database_migrate_url` | `MA_DATABASE_MIGRATE_URL` |
| `database_listen_url` | `MA_DATABASE_LISTEN_URL` |
| `database_pool_mode` | `MA_DATABASE_POOL_MODE` |
| `retention_interval_seconds` | `MA_RETENTION_INTERVAL_SECONDS` |
| `bind_addr` | `MA_BIND_ADDR` |
| `auto_migrate` | `MA_AUTO_MIGRATE` |
| `lock_connections` | `MA_IDEMPOTENCY_LOCK_CONNECTIONS` |
| `max_connections` | `MA_DATABASE_MAX_CONNECTIONS` |
| `database_acquire_timeout_ms` | `MA_DATABASE_ACQUIRE_TIMEOUT_MS` |
| `database_statement_timeout_ms` | `MA_DATABASE_STATEMENT_TIMEOUT_MS` |
| `database_idle_in_transaction_session_timeout_ms` | `MA_DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS` |
| `database_max_lifetime_ms` | `MA_DATABASE_MAX_LIFETIME_MS` |
| `max_body_bytes` | `MA_MAX_BODY_BYTES` |
| `http_max_connections` | `MA_HTTP_MAX_CONNECTIONS` |
| `http_header_read_timeout_seconds` | `MA_HTTP_HEADER_READ_TIMEOUT_SECONDS` |
| `http_request_body_timeout_seconds` | `MA_HTTP_REQUEST_BODY_TIMEOUT_SECONDS` |
| `kms_provider` | `MA_KMS_PROVIDER` |
| `kms_master_key` | `MA_KMS_MASTER_KEY` |
| `vault_addr` | `MA_VAULT_ADDR` |
| `vault_token` | `MA_VAULT_TOKEN` |
| `vault_transit_key` | `MA_VAULT_TRANSIT_KEY` |
| `vault_namespace` | `MA_VAULT_NAMESPACE` |
| `dek_cache_ttl_seconds` | `MA_DEK_CACHE_TTL_SECONDS` |
| `deployment_profile` | `MA_DEPLOYMENT_PROFILE` |
| `isolation_profile` | `MA_ISOLATION_PROFILE` |
| `blob_backend` | `MA_BLOB_BACKEND` |
| `blob_dir` | `MA_BLOB_DIR` |
| `s3_endpoint` | `MA_S3_ENDPOINT` |
| `s3_bucket` | `MA_S3_BUCKET` |
| `s3_region` | `MA_S3_REGION` |
| `s3_access_key_id` | `MA_S3_ACCESS_KEY_ID` |
| `s3_secret_access_key` | `MA_S3_SECRET_ACCESS_KEY` |
| `server_base_url` | `MA_SERVER_BASE_URL` (falls back to `MA_BASE_URL`) |
| `enrollment_base_url` | `MA_ENROLLMENT_BASE_URL` (falls back to `server_base_url`) |
| `model_provider` | `MA_MODEL_PROVIDER` |
| `model_providers_json` | `MA_MODEL_PROVIDERS_JSON` |
| `anthropic_api_key` | `MA_ANTHROPIC_API_KEY` (environment fallback `ANTHROPIC_API_KEY`) |
| `anthropic_base_url` | `MA_ANTHROPIC_BASE_URL` (environment fallback `ANTHROPIC_BASE_URL`) |
| `harness_lease_ttl_seconds` | `MA_HARNESS_LEASE_TTL_SECONDS` |
| `harness_max_model_attempts` | `MA_HARNESS_MAX_MODEL_ATTEMPTS` |
| `harness_model_timeout_seconds` | `MA_HARNESS_MODEL_TIMEOUT_SECONDS` |
| `harness_concurrency` | `MA_HARNESS_CONCURRENCY` |
| `thinking_content_enabled` | `MA_THINKING_CONTENT_ENABLED` |
| `thinking_content_max_bytes` | `MA_THINKING_CONTENT_MAX_BYTES` |
| `mcp_allowed_hosts` | `MA_MCP_ALLOWED_HOSTS` |
| `mcp_discovery_timeout_seconds` | `MA_MCP_DISCOVERY_TIMEOUT_SECONDS` |
| `mcp_max_list_pages` | `MA_MCP_MAX_LIST_PAGES` |
| `mcp_max_tools` | `MA_MCP_MAX_TOOLS` |
| `mcp_max_cursor_bytes` | `MA_MCP_MAX_CURSOR_BYTES` |
| `mcp_max_tool_name_bytes` | `MA_MCP_MAX_TOOL_NAME_BYTES` |
| `mcp_max_tool_schema_bytes` | `MA_MCP_MAX_TOOL_SCHEMA_BYTES` |
| `mcp_max_catalog_bytes` | `MA_MCP_MAX_CATALOG_BYTES` |
| `mcp_max_page_response_bytes` | `MA_MCP_MAX_PAGE_RESPONSE_BYTES` |
| `mcp_max_description_chars` | `MA_MCP_MAX_DESCRIPTION_CHARS` |
| `mcp_list_cache_ttl_seconds` | `MA_MCP_LIST_CACHE_TTL_SECONDS` |
| `mcp_list_cache_max_bytes` | `MA_MCP_LIST_CACHE_MAX_BYTES` |
| `mcp_list_cache_max_entries` | `MA_MCP_LIST_CACHE_MAX_ENTRIES` |
| `mcp_load_mode` | `MA_MCP_LOAD_MODE` |
| `mcp_max_eager_tools` | `MA_MCP_MAX_EAGER_TOOLS` |
| `mcp_max_eager_catalog_bytes` | `MA_MCP_MAX_EAGER_CATALOG_BYTES` |
| `mcp_server_policies_json` | `MA_MCP_SERVER_POLICIES_JSON` |
| `oidc_issuer` | `MA_OIDC_ISSUER` |
| `oidc_audience` | `MA_OIDC_AUDIENCE` |
| `oidc_jwks_uri` | `MA_OIDC_JWKS_URI` |
| `oidc_workspace_claim` | `MA_OIDC_WORKSPACE_CLAIM` |
| `oidc_roles_claim` | `MA_OIDC_ROLES_CLAIM` |
| `oidc_subject_claim` | `MA_OIDC_SUBJECT_CLAIM` |
| `log_format` | `MA_LOG_FORMAT` |
| `metrics_token` | `MA_METRICS_TOKEN` |
| `otel_exporter_otlp_endpoint` | `MA_OTEL_EXPORTER_OTLP_ENDPOINT` |
| `otel_service_name` | `MA_OTEL_SERVICE_NAME` |
| `otel_sample_rate` | `MA_OTEL_SAMPLE_RATE` |
| `auth_rate_limit_per_minute` | `MA_AUTH_RATE_LIMIT_PER_MINUTE` |
| `auth_max_concurrent` | `MA_AUTH_MAX_CONCURRENT` |
| `acp_harnesses_json` | `MA_ACP_HARNESSES_JSON` |
| `acp_allow_stdio_in_production` | `MA_ACP_ALLOW_STDIO_IN_PRODUCTION` |
| `web_allowed_hosts` | `MA_WEB_ALLOWED_HOSTS` |
| `web_timeout_seconds` | `MA_WEB_TIMEOUT_SECONDS` |
| `web_fetch_max_bytes` | `MA_WEB_FETCH_MAX_BYTES` |
| `web_fetch_max_redirects` | `MA_WEB_FETCH_MAX_REDIRECTS` |
| `web_search_endpoint` | `MA_WEB_SEARCH_ENDPOINT` |
| `web_search_api_key` | `MA_WEB_SEARCH_API_KEY` |
| `multiagent_max_concurrent_threads` | `MA_MULTIAGENT_MAX_CONCURRENT_THREADS` |
| `multiagent_max_threads_per_session` | `MA_MULTIAGENT_MAX_THREADS_PER_SESSION` |
| `worker_launch_enabled` | `MA_WORKER_LAUNCH_ENABLED` |
| `worker_launch_credential_file` | `MA_WORKER_LAUNCH_CREDENTIAL_FILE` |
| `worker_launch_credential` | `MA_WORKER_LAUNCH_CREDENTIAL` |
| `worker_launch_default_profile` | `MA_WORKER_LAUNCH_DEFAULT_PROFILE` |
| `worker_launch_max_active_per_workspace` | `MA_WORKER_LAUNCH_MAX_ACTIVE_PER_WORKSPACE` |
| `worker_launch_global_cap` | `MA_WORKER_LAUNCH_GLOBAL_CAP` |
| `worker_launch_queue_cap` | `MA_WORKER_LAUNCH_QUEUE_CAP` |
| `worker_launch_failure_threshold` | `MA_WORKER_LAUNCH_FAILURE_THRESHOLD` |
| `worker_launch_backoff_initial_ms` | `MA_WORKER_LAUNCH_BACKOFF_INITIAL_MS` |
| `worker_launch_backoff_max_ms` | `MA_WORKER_LAUNCH_BACKOFF_MAX_MS` |
| `worker_launch_lease_seconds` | `MA_WORKER_LAUNCH_LEASE_SECONDS` |
| `worker_launch_presence_timeout_seconds` | `MA_WORKER_LAUNCH_PRESENCE_TIMEOUT_SECONDS` |
| `worker_launch_sweep_seconds` | `MA_WORKER_LAUNCH_SWEEP_SECONDS` |
| `worker_launch_sweep_batch` | `MA_WORKER_LAUNCH_SWEEP_BATCH` |
| `worker_launch_change_limit_per_minute` | `MA_WORKER_LAUNCH_CHANGE_LIMIT_PER_MINUTE` |
| `worker_launch_history_retention_days` | `MA_WORKER_LAUNCH_HISTORY_RETENTION_DAYS` |
| `tunnels_enabled` | `MA_TUNNELS_ENABLED` |

Example `runtide.toml`:

```toml
deployment_profile = "development"
database_url = "postgres://runtide:runtide@localhost:5432/runtide"
bind_addr = "127.0.0.1:8080"
max_connections = 10
kms_provider = "local"
blob_backend = "local"
blob_dir = "./data/blobs"
```

Validate effective configuration without requiring database connectivity:

```bash
ma-server config check [--explain] [--config <path>]
```

`config check` loads defaults, the selected config file, and the environment, runs
`validate_runtime()`, and prints every effective setting with its source (`default`, `file`, `env`,
or `cli`) while redacting secret values as `<redacted>`/`<unset>`. `--explain` adds setting
descriptions, precedence and security warnings, and remediation text for invalid values; the command
exits nonzero when configuration cannot be loaded or fails runtime validation.

Run one-shot diagnostics without mutating state:

```bash
ma-server doctor [--json] [--strict] [--config <path>]
```

`doctor` validates configuration and checks the local blob directory's existence and permissions
(without creating it), configured blob backend settings (local or S3 client construction), KMS
settings (local master key or Vault Transit client construction), worker auto-launch configuration
summary (enabled/disabled, default profile, caps, and stuck-launch statistics), Postgres connectivity,
and schema readiness against `_sqlx_migrations`. Text output prints `PASS`/`WARN`/`FAIL`/`SKIP` rows
with actionable remediation; `--json` emits `{ "ok": bool, "checks": [...] }` and `--strict` also
exits nonzero on warnings. Output is secret-safe and the command exits nonzero when any check fails.

| Variable | Required | Default | Meaning |
| --- | --- | --- | --- |
| `MA_CONFIG_FILE` | no | `runtide.toml` if present | Optional path to the declarative TOML configuration file; overridden by `--config <path>` |
| `MA_DATABASE_URL` | yes | — | Primary Postgres connection string (application role) |
| `MA_DATABASE_BACKGROUND_URL` | production | primary URL | Privileged/BYPASSRLS connection string for outbox, retention, maintenance, and harness/work reaping; required in production |
| `MA_DATABASE_MIGRATE_URL` | migrate/validate | primary URL | Privileged schema-owner/BYPASSRLS connection string for `ma-server migrate` and `validate-constraints` |
| `MA_RETENTION_INTERVAL_SECONDS` | no | `300` | Retention/tombstone sweep interval in seconds |
| `MA_BIND_ADDR` | no | `127.0.0.1:8080` | HTTP listen address |
| `MA_SERVER_BASE_URL` | no | `http://127.0.0.1:8080` (or `MA_BASE_URL` fallback) | Public base URL for absolute server URLs (for example user-profile enrollment links); https required in production |
| `MA_ENROLLMENT_BASE_URL` | no | resolved `MA_SERVER_BASE_URL` | Public base URL for user-profile enrollment links; falls back to the resolved server base URL when unset or blank; same http(s)/credentials/query/fragment rules and https required in production |
| `MA_AUTH_RATE_LIMIT_PER_MINUTE` / `MA_AUTH_MAX_CONCURRENT` | no | `600` / `128` | Pre-authentication request budget per TCP peer IP per server replica for `/v1/**` routes and public user-profile enrollment routes (probes exempt; size for aggregate traffic behind ingress/SNAT) and global concurrent authentication-attempt budget |
| `MA_DEPLOYMENT_PROFILE` | no | `production` | `production` requires Vault Transit KMS + S3 blobs (server) and container or kubernetes sandbox + https worker URL (worker) with a unique worker identity (`MA_WORKER_ID`/`--worker-id`, stable per worker for crash reconciliation), plus https for server and enrollment base URLs/OIDC/S3/OTLP, a separate background DB role, and `MA_AUTO_MIGRATE=false`; `development` allows local providers and loopback HTTP |
| `MA_ISOLATION_PROFILE` | no | `workspace_shared` | Deployment isolation profile: `workspace_shared`, `owner_scoped`, or `owner_scoped_strict`; valid in every deployment profile, validated at startup/config load, compared with the deployment-global database marker, and gated at runtime by the heartbeat fail-closed guard (see Deployment isolation profile above); lowering below the marker requires `--allow-isolation-profile-relaxation` on serve |
| `MA_SANDBOX_PROVIDER` | no | `local` | Worker sandbox provider: `container` or `kubernetes` required in production, `local` allowed only with `development` |
| `MA_SANDBOX_CONTAINER_IMAGE` / `MA_SANDBOX_CONTAINER_RUNTIME` / `MA_SANDBOX_CONTAINER_CPUS` / `MA_SANDBOX_CONTAINER_MEMORY_MB` / `MA_SANDBOX_CONTAINER_PIDS_LIMIT` / `MA_SANDBOX_CONTAINER_DISK_MB` / `MA_SANDBOX_CONTAINER_EGRESS` | container or kubernetes | — / `docker` / `1.0` / `512` / `256` / `1024` / `none` | Container sandbox image/runtime selector (`docker` uses the Docker API socket; `podman`/absolute path invokes the CLI) and shared resource limits (CPU, memory, PID, storage quota; also used by the Kubernetes provider). Egress mode (`none` or `proxied`; `proxied` is container-only) |
| `MA_SANDBOX_CONTAINER_EGRESS_ALLOWLIST` / `MA_SANDBOX_CONTAINER_EGRESS_ALLOW_HTTP` / `MA_SANDBOX_CONTAINER_EGRESS_*_TIMEOUT_SECONDS` / `MA_SANDBOX_CONTAINER_EGRESS_MAX_*` / `MA_SANDBOX_CONTAINER_EGRESS_CA_VALIDITY_SECONDS` / `MA_SANDBOX_CONTAINER_EGRESS_PROXY_PORT` / `MA_SANDBOX_CONTAINER_EGRESS_HOST_GATEWAY_FIREWALL_ACKNOWLEDGED` | proxied | empty / `false` / `5` / `10` / `120` / `32` / `32768` / `16777216` / `67108864` / `86400` / `3128` / `false` | Proxied egress exact `host[:port]` allowlist, development-only plaintext HTTP opt-in, bounded proxy timeouts/concurrency/header and body sizes, ephemeral CA lifetime, fixed gateway listener port (`>= 1024`), and ADR 0042 host/network firewall acknowledgement required when `proxied`; validated at startup. Proxied containers receive `HTTPS_PROXY`/`https_proxy` (plus plaintext `HTTP_PROXY`/`http_proxy` only when `ALLOW_HTTP` is enabled) and the read-only public CA path via `SSL_CERT_FILE`, `GIT_SSL_CAINFO`, `NODE_EXTRA_CA_CERTS`, `REQUESTS_CA_BUNDLE`, `CURL_CA_BUNDLE`, and `PIP_CERT` (ADR 0051); `none` egress receives neither and the system trust store is unchanged |
| `MA_SANDBOX_CONTAINER_SESSION_MAX_CONTAINERS` / `MA_SANDBOX_CONTAINER_SESSION_IDLE_TIMEOUT_SECONDS` / `MA_SANDBOX_CONTAINER_SESSION_CLEANUP_TIMEOUT_SECONDS` | no | `8` / `1800` / `10` | Persistent session container/Pod lifecycle bounds: per-worker cap, idle reclamation timeout, and force-removal cleanup timeout (validated at startup; shared by container and kubernetes providers) |
| `MA_SANDBOX_KUBERNETES_IMAGE` / `MA_SANDBOX_KUBERNETES_NAMESPACE` / `MA_SANDBOX_KUBERNETES_API_URL` / `MA_SANDBOX_KUBERNETES_TOKEN_FILE` / `MA_SANDBOX_KUBERNETES_CA_CERT_FILE` / `MA_SANDBOX_KUBERNETES_WORK_VOLUME` / `MA_SANDBOX_KUBERNETES_NODE_NAME` / `MA_SANDBOX_KUBERNETES_QUOTA_ENFORCEMENT_ACKNOWLEDGED` | kubernetes | — / — / `https://kubernetes.default.svc` / `/var/run/secrets/kubernetes.io/serviceaccount/token` / `/var/run/secrets/kubernetes.io/serviceaccount/ca.crt` / — / — / `false` | Kubernetes Pod sandbox provider (ADR 0043): image, sandbox namespace, `https` API URL (production), per-request ServiceAccount token file, CA bundle, shared work volume (`pvc:<claim>` or `hostPath:<absolute path>`), worker node pinning for `hostPath`, and required PID/disk/NetworkPolicy enforcement acknowledgement. `proxied` egress is rejected; the worker creates per-Pod deny-all NetworkPolicies |
| `MA_AUTO_MIGRATE` | no | `false` | Apply migrations at startup (development only) |
| `MA_DATABASE_MAX_CONNECTIONS` | no | `10` | Primary Postgres connection pool size per server replica |
| `MA_DATABASE_ACQUIRE_TIMEOUT_MS` | no | `5000` | Postgres pool acquire timeout in milliseconds |
| `MA_DATABASE_STATEMENT_TIMEOUT_MS` | no | `120000` | Per-statement timeout applied to primary and lock pool connections, in milliseconds (`1..=3600000`); bounds one running SQL statement |
| `MA_DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS` | no | `300000` | Idle-in-transaction session timeout applied to primary and lock pool connections, in milliseconds (`1..=3600000`); terminates a transaction left idle between statements |
| `MA_DATABASE_MAX_LIFETIME_MS` | no | `1800000` | Maximum lifetime of pooled Postgres connections on both pools, in milliseconds (`1..=86400000`); pooled sessions are recycled after this lifetime |
| `MA_DATABASE_POOL_MODE` | no | `direct` | Postgres pool topology: `direct` (direct Postgres with RLS pool hooks) or `transaction_pooler` (PgBouncer transaction pooling: prepared-statement cache disabled, transaction-local `set_config`, dedicated `MA_DATABASE_LISTEN_URL`) |
| `MA_DATABASE_LISTEN_URL` | transaction_pooler | primary/background URL | Direct Postgres connection string dedicated to `LISTEN`/`NOTIFY`; required when `MA_DATABASE_POOL_MODE=transaction_pooler` |
| `MA_IDEMPOTENCY_LOCK_CONNECTIONS` | no | `4` | Separate advisory-lock pool size |
| `MA_MAX_BODY_BYTES` | no | `10485760` | Request body size cap |
| `MA_HTTP_MAX_CONNECTIONS` | no | `1024` | Maximum concurrent accepted HTTP listener connections; surplus connections receive `503` with `Retry-After: 1` instead of being queued |
| `MA_HTTP_HEADER_READ_TIMEOUT_SECONDS` | no | `10` | Seconds allowed to read a request header block; the same timeout closes idle keep-alive connections between requests |
| `MA_HTTP_REQUEST_BODY_TIMEOUT_SECONDS` | no | `60` | Wall-clock seconds allowed to read a request body (in addition to `MA_MAX_BODY_BYTES`); timeout returns `408` with `request_timeout` |
| `MA_KMS_PROVIDER` | no | `local` | `vault` required in production; `local` development-only |
| `MA_KMS_MASTER_KEY` | local KMS | — | Dev KMS master secret (required when `MA_KMS_PROVIDER=local`) |
| `MA_VAULT_ADDR` / `MA_VAULT_TOKEN` / `MA_VAULT_TRANSIT_KEY` / `MA_VAULT_NAMESPACE` | vault KMS | — / — / — / empty | Vault Transit address (`https` required in production; loopback-only `http` in dev; no embedded credentials/query/fragment), token, transit key name, and optional namespace |
| `MA_DEK_CACHE_TTL_SECONDS` | no | `120` | TTL in seconds for the bounded in-process zeroizing DEK cache (`0` disables caching; values above `86400` clamp to `86400`); retirement waits at least twice this TTL after demotion for cross-replica cache drain |
| `MA_BLOB_BACKEND` | no | `local` | `local` or `s3`; `s3` required in production |
| `MA_BLOB_DIR` | no | `./data/blobs` | Local blob root |
| `MA_S3_ENDPOINT` / `MA_S3_BUCKET` / `MA_S3_REGION` / `MA_S3_ACCESS_KEY_ID` / `MA_S3_SECRET_ACCESS_KEY` | s3 backend | — / — / `us-east-1` / — / — | S3-compatible store settings; https required in production, plaintext http accepted only for loopback development endpoints; endpoint rejects embedded credentials/query/fragment |
| `MA_LOG_FORMAT` | no | `text` | Structured logging format: `text` or `json`; both redact sensitive field names (server and worker) |
| `MA_METRICS_TOKEN` | no | — | Optional bearer token protecting `GET /metrics` |
| `MA_OTEL_EXPORTER_OTLP_ENDPOINT` / `MA_OTEL_SERVICE_NAME` / `MA_OTEL_SAMPLE_RATE` | no | — / `ma-server` / `1.0` | Optional OTLP/HTTP JSON root-span exporter, service name, and sample rate (`0.0..=1.0`); https required in production when set; endpoint rejects embedded credentials/query/fragment |
| `MA_OIDC_ISSUER` / `MA_OIDC_AUDIENCE` / `MA_OIDC_JWKS_URI` | no | — | OIDC/JWT bearer authentication; all three must be set together; production requires https issuer and JWKS; issuer/JWKS reject embedded credentials/query/fragment; the configured issuer is normalized with ASCII-space trim and trailing-`/` removal; subjects are matched exactly without whitespace folding; first login creates only a global user/identity (no Workspace, principal, membership, or viewer); Workspace-selected routes require active membership via the `x-runtide-workspace-id` selector or verified workspace claim default, with `anthropic-workspace-id` as an assertion only; OIDC role claims never grant roles; JWKS responses are bounded to 256 KiB and 64 usable RS256 keys; stale cached keys are served for up to 24h during JWKS outages, and verification returns `503 api_error` + `details.error_code = "oidc_unavailable"` when no usable key set/cache is available |
| `MA_OIDC_WORKSPACE_CLAIM` / `MA_OIDC_ROLES_CLAIM` / `MA_OIDC_SUBJECT_CLAIM` | no | `workspace_id` / `roles` / `sub` | OIDC claim names (`roles` is retained for configuration compatibility and never grants Workspace authorization) |
| `RUST_LOG` | no | `info` | `tracing-subscriber` filter directive |
| `MA_BASE_URL` / `MA_API_KEY` | CLI | `http://127.0.0.1:8080` / — | Defaults for `ma-server api-key`, `env-key`, `workspace` admin HTTP commands; model-provider `ANTHROPIC_*` fallback is not used, redirects are disabled, and non-loopback URLs must use `https` |
| `MA_MODEL_PROVIDER` | no | `anthropic` | Default provider for bare model ids; must exist in the effective `MA_MODEL_PROVIDERS_JSON` profiles (or the legacy `anthropic` profile) |
| `MA_MODEL_PROVIDERS_JSON` | no | — | JSON array of provider profiles (`id`, `protocol` `anthropic`/`openai-compatible`, optional `base_url`, mutually exclusive `api_key`/`api_key_env`, `list_models` default `true`, explicit `models`, optional `catalog` block with `protocol`, inherited `base_url`/`api_key`/`api_key_env`/`list_models`, and openai-compatible `path` with no empty/dot segments); `api_key_env` names a deployment-defined environment variable; profile and catalog base URLs follow the outbound URL policy (https in production, loopback http only outside production, no credentials/query/fragment); an omitted catalog key inherits the profile key only on the same origin (scheme, host, effective port), and a cross-origin catalog with a profile key requires an explicit `catalog.api_key` or `catalog.api_key_env` or configuration loading fails |
| `MA_ANTHROPIC_API_KEY` | model calls | — | Server-side Anthropic API key (`ANTHROPIC_API_KEY` also accepted); missing key fails model requests cleanly |
| `MA_ANTHROPIC_BASE_URL` | no | `https://api.anthropic.com` | Anthropic Messages base URL (`ANTHROPIC_BASE_URL` also accepted) when `MA_MODEL_PROVIDERS_JSON` is unset; must use https in production, plaintext http is allowed only for loopback outside production, and rejects embedded credentials/query/fragment |
| `MA_HARNESS_LEASE_TTL_SECONDS` | no | `30` | Harness run lease TTL |
| `MA_HARNESS_MAX_MODEL_ATTEMPTS` | no | `3` | Maximum model attempts per step (`1-10`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_HARNESS_MODEL_TIMEOUT_SECONDS` | no | `300` | Per-attempt model timeout in seconds (`1-3600`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_HARNESS_CONCURRENCY` | no | `4` | Concurrent harness run workers |
| `MA_THINKING_CONTENT_ENABLED` | no | `false` | Deployment-default enablement for the opt-in Runtide thinking-content extension (ADR 0059): persists readable reasoning as `runtide.thinking` canonical events and streams it as `event_deltas[]=runtide.thinking` previews; each workspace can override enablement at runtime through `GET/PATCH /v1/runtide/runtime-settings`; disabled preserves the official contract with no extension events or previews |
| `MA_THINKING_CONTENT_MAX_BYTES` | no | `65536` | Deployment-default maximum UTF-8 bytes of readable thinking text persisted per block and streamed per preview block (`1024..=1048576`); longer blocks persist the largest valid UTF-8 prefix with `truncated: true`; workspace-overridable through `/v1/runtide/runtime-settings` |
| `MA_ACP_HARNESSES_JSON` | no | empty | JSON array of standard Zed ACP v1 harness drivers (id, version, description, optional top-level `turn_timeout_seconds` default 300, range 1..=315360000 for independent setup/prompt deadlines, transport with absolute stdio `cwd`, `permission_mode` deny/allow_once, optional pool settings `max_processes` default 1, `max_sessions_per_process` default 16 (`0` = ephemeral), `idle_ttl_seconds` default 300, `ephemeral` default false, `shared_trusted_execution_domain` default false, capabilities); stdio env is explicit or selected via `env_allowlist`; production HTTP URLs require HTTPS and reject loopback/private/link-local hosts |
| `MA_ACP_ALLOW_STDIO_IN_PRODUCTION` | no | `false` | Explicit operator opt-in for stdio ACP commands in the `production` deployment profile; commands and `cwd` must be absolute paths |
| `MA_MCP_ALLOWED_HOSTS` | no | empty | Optional comma-separated allowlist of MCP hostnames permitted to resolve to loopback, link-local, or private addresses in the `production` deployment profile; HTTPS is still required |
| `MA_MCP_DISCOVERY_TIMEOUT_SECONDS` | no | `30` | Single overall MCP tool discovery deadline in seconds covering connection initialization and all pages (`1-300`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_MCP_MAX_LIST_PAGES` | no | `64` | Maximum MCP `tools/list` pages requested per server (`1-1024`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_MCP_MAX_TOOLS` | no | `2048` | Maximum MCP tools accepted per server before discovery fails closed (`1-65536`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_MCP_MAX_CURSOR_BYTES` | no | `65536` | Maximum MCP `nextCursor` size in UTF-8 bytes (`1-1048576`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_MCP_MAX_TOOL_NAME_BYTES` | no | `256` | Maximum MCP tool name size in UTF-8 bytes; overlong names fail discovery rather than being renamed (`1-4096`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_MCP_MAX_TOOL_SCHEMA_BYTES` | no | `65536` | Maximum compact serialized MCP tool input-schema size in bytes (`1-16777216`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_MCP_MAX_CATALOG_BYTES` | no | `4194304` | Maximum accumulated compact MCP catalog size in bytes per server (`1-33554432`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_MCP_MAX_PAGE_RESPONSE_BYTES` | no | `8388608` | Maximum raw MCP page JSON/SSE response size in bytes enforced before parsing (`1-67108864` and at least `MA_MCP_MAX_CATALOG_BYTES`, workspace-overridable through `/v1/runtide/runtime-settings`); the effective transport cap is `max(MA_MCP_MAX_PAGE_RESPONSE_BYTES, 2 * MA_MCP_MAX_CATALOG_BYTES)` |
| `MA_MCP_MAX_DESCRIPTION_CHARS` | no | `2048` | Maximum sanitized MCP tool description length in Unicode characters before accounting (`1-65536`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_MCP_LIST_CACHE_TTL_SECONDS` | no | `60` | Successful MCP discovery cache TTL in seconds (`0` disables caching; must be non-negative); entries are scoped by workspace, canonical URL, credential binding, and token fingerprint |
| `MA_MCP_LIST_CACHE_MAX_BYTES` | no | `67108864` | Global MCP discovery cache weight cap in bytes with LRU eviction (must be positive); weight is catalog bytes plus fixed per-entry/per-tool structural overhead and entries larger than the cap are not cached |
| `MA_MCP_LIST_CACHE_MAX_ENTRIES` | no | `256` | Global MCP discovery cache entry cap with LRU eviction (must be positive) |
| `MA_MCP_LOAD_MODE` | no | `auto` | Default MCP exposure mode: `auto`, `essential`, or `discoverable` |
| `MA_MCP_MAX_EAGER_TOOLS` | no | `24` | Auto-group eager MCP tool-count threshold (`1-1024`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_MCP_MAX_EAGER_CATALOG_BYTES` | no | `32768` | Auto-group eager MCP catalog-byte threshold (`1-16777216`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_MCP_SERVER_POLICIES_JSON` | no | `{}` | JSON object of per-server MCP overrides keyed by canonical server URL; accepted keys are `load_mode`, `max_tools`, `max_catalog_bytes`, and `list_cache_ttl_secs` (`0` disables caching for that server); unknown keys, invalid modes/values, non-HTTP(S) URLs, and duplicate canonical keys are rejected |
| `MA_WEB_ALLOWED_HOSTS` | no | empty | Optional comma-separated allowlist of `web_fetch`/`web_search` target hostnames permitted to resolve to non-global addresses in the `production` deployment profile |
| `MA_WEB_TIMEOUT_SECONDS` | no | `30` | Per-operation timeout in seconds for `web_fetch` and `web_search` (`1-300`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_WEB_FETCH_MAX_BYTES` | no | `1048576` | Maximum response bytes read for one `web_fetch` request; larger bodies are truncated and flagged (`1-16777216`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_WEB_FETCH_MAX_REDIRECTS` | no | `3` | Maximum redirects followed by one `web_fetch` request (0-10, workspace-overridable through `/v1/runtide/runtime-settings`); each hop is revalidated |
| `MA_WEB_SEARCH_ENDPOINT` | no | — | Tavily-compatible JSON endpoint for `web_search`; unset fails closed with `unavailable`; production requires https and rejects embedded credentials/query/fragment |
| `MA_WEB_SEARCH_API_KEY` | no | — | Optional bearer key for the search endpoint (secret; never logged or emitted in events) |
| `MA_MULTIAGENT_MAX_CONCURRENT_THREADS` | no | `8` | Maximum unsettled active child delegations per multiagent session (`1-25`, ADR 0045) |
| `MA_MULTIAGENT_MAX_THREADS_PER_SESSION` | no | `64` | Maximum total child threads created over a multiagent session's lifetime (`1-1000`, archived/terminated children still count, ADR 0045) |
| `MA_WORKER_LAUNCH_ENABLED` / `MA_WORKER_LAUNCH_DEFAULT_PROFILE` | no | `false` / `default` | Enable the Environment worker auto-launch extension write routes and internal `/internal/launcher/**` API, and use the default launcher profile for `PUT` requests omitting `profile`; the read route, launcher authentication, and `capabilities.worker_launch` remain available while disabled |
| `MA_WORKER_LAUNCH_CREDENTIAL_FILE` / `MA_WORKER_LAUNCH_CREDENTIAL` | no | — / — | Accepted launcher credentials: preferred regular, non-symlink file with mode `0600` or stricter containing one plaintext `ma_lau_...` or `sha256:<64 hex>` value per line (blank lines skipped, malformed/duplicate lines and permissive modes fail startup), or a development-only single inline credential rejected in production; startup keeps only SHA-256 digests plus stable labels (`default`, `credential-2`, ...), and at least one source is required when `MA_WORKER_LAUNCH_ENABLED=true` |
| `MA_WORKER_LAUNCH_MAX_ACTIVE_PER_WORKSPACE` / `MA_WORKER_LAUNCH_GLOBAL_CAP` / `MA_WORKER_LAUNCH_QUEUE_CAP` | no | `8` / `32` / `128` | Default per-Workspace active auto-launched worker cap (zero allowed; overridden by `workspace_limits.max_active_workers`), deployment-wide active cap enforced at claim time, and global `requested` backlog bound |
| `MA_WORKER_LAUNCH_FAILURE_THRESHOLD` / `MA_WORKER_LAUNCH_BACKOFF_INITIAL_MS` / `MA_WORKER_LAUNCH_BACKOFF_MAX_MS` | no | `5` / `1000` / `600000` | Server-owned crash-loop failure threshold (`>=1`), initial retry delay, and delay ceiling (`>= initial`) |
| `MA_WORKER_LAUNCH_LEASE_SECONDS` / `MA_WORKER_LAUNCH_PRESENCE_TIMEOUT_SECONDS` | no | `60` / `30` | Claim lease TTL (clamped `15..=900`) and online presence staleness bound; startup/config load rejects `LEASE_SECONDS < 2 * PRESENCE_TIMEOUT_SECONDS` naming both variables |
| `MA_WORKER_LAUNCH_SWEEP_SECONDS` / `MA_WORKER_LAUNCH_SWEEP_BATCH` / `MA_WORKER_LAUNCH_CHANGE_LIMIT_PER_MINUTE` / `MA_WORKER_LAUNCH_HISTORY_RETENTION_DAYS` | no | `15` / `200` / `20` / `30` | Server-side presence sweep cadence and per-tick batch bound for stale `online` launches, per-Workspace churn-lane limit across Environment create/delete and desired-state/retry writes (independent of `requests_per_minute`), and terminal launch/revoked launch-credential retention window in days |
| `MA_TUNNELS_ENABLED` | no | `false` | Enables the control-plane-only `/v1/tunnels` and certificate extension preview routes; no tunnel data-plane runtime exists yet |
| `MA_WORKER_ENVIRONMENT_KEY` | worker CLI | — | Environment service key for `ma-worker` when `--environment-key-file` is not used |
| `MA_WORKER_ID` | no | random per process | Stable worker identity (unique among concurrently live workers; `--worker-id` takes precedence). A stable identity reused after restart lets startup reconciliation remove that worker's stale session containers; empty/omitted is unique live but cannot reconcile a crashed prior process |
| `MA_WORKER_CONCURRENCY` | no | `1` | Concurrent sandbox execution units per `ma-worker` process (global FIFO execution permit pool); one process hosts a shared attachment manager, one poll/claim loop, and the process `worker_id` |
| `MA_WORKER_MAX_ATTACHMENTS` | no | `max(8, MA_WORKER_CONCURRENCY)`, clamped to a finite provider cap | Maximum live session attachments per `ma-worker` process, including attachments waiting for admission or a permit and poll capacity reservations; parked attachments hold no execution permit but consume worker memory, disk, sandbox/Pod quota, SSE connections, and heartbeats. Explicit values below concurrency or above the shared `MA_SANDBOX_CONTAINER_SESSION_MAX_CONTAINERS` provider cap fail startup; an unset default above the provider cap is clamped with a warning (startup fails if the clamp would fall below concurrency) |
| `MA_WORKER_STREAM_CONNECT_TIMEOUT_SECONDS` | no | `15` | Worker session event stream connect handshake timeout in seconds (must be positive) |
| `MA_WORKER_STREAM_IDLE_TIMEOUT_SECONDS` | no | `60` | Worker session event stream idle read timeout between frames in seconds (must be positive) |
| `MA_WORKER_PROBE_ADDR` | no | empty (disabled) | Worker HTTP probe/metrics listener address (`/healthz`, `/readyz`, `/metrics`); the listener has no bearer token, so bind it only to loopback or a network where ingress to that port is restricted (Helm admits scrapers via `networkPolicy.worker.probeIngressFrom`) |
| `MA_LAUNCHER_CONFIG_FILE` / `MA_LAUNCHER_API_URL` / `MA_LAUNCHER_ID` / `MA_LAUNCHER_CREDENTIAL_FILE` / `MA_LAUNCHER_WORKER_BINARY` / `MA_LAUNCHER_WORK_ROOT` | launcher | `runtide-launcher.toml` (when present) / — / hostname / — / `/usr/local/bin/ma-worker` / `/var/lib/runtide/launcher` | `ma-worker-launcher` configuration for the TOML file (also `--config <path>`), server base URL (https unless loopback), claim lease owner label, plaintext `ma_lau_...` credential file (regular non-symlink, mode `0600` or stricter, exactly one line), `local-process` worker executable, and per-launch work-root directory. Precedence is `--config`, then environment, then file, then defaults. |
| `MA_LAUNCHER_RECONCILE_SECONDS` / `MA_LAUNCHER_CLAIM_BATCH` / `MA_LAUNCHER_MAX_CONCURRENT` / `MA_LAUNCHER_ONLINE_TIMEOUT_SECONDS` / `MA_LAUNCHER_REAPER_BATCH` / `MA_LAUNCHER_SHUTDOWN_GRACE_SECONDS` / `MA_LAUNCHER_DEFAULT_PROFILE` / `MA_LAUNCHER_PROBE_ADDR` | launcher | `5` / `4` / `8` / `120` / `32` / `30` / `default` / empty (disabled) | Reconcile period, claims per iteration (`1..=8`), local concurrent-launch cap, presence wait, reaper bound, shutdown release window, informational default profile (must exist in the configured `[[profiles]]`; the server's `MA_WORKER_LAUNCH_DEFAULT_PROFILE` must also exist there), and optional `/healthz`/`/metrics` probe listener (an explicit empty value disables a file-configured `probe_addr`). Launcher profiles themselves are TOML `[[profiles]]` tables only; no `MA_LAUNCHER_*` override adds or edits a profile. |

`ma-server config check` reports the launcher credential file path (or unset), the redacted inline
credential source, and the accepted launcher credential count; `ma-server doctor` augments the
`worker_launch` check with accepted credential count, current launch counts by state, and stuck
`requested`/`cleanup_required` counts when the database and schema checks pass, without printing
credential material. Both stuck windows use the configured lease TTL (`MA_WORKER_LAUNCH_LEASE_SECONDS`).
The `worker_launch` check fails when enabled with no accepted launcher credentials and warns with
remediation when either stuck count is nonzero.
Workspaces at cap is not reported in this build because the launcher lane cannot read
`workspace_limits`; that statistic is deferred to sweep/ops wiring.

Production code reads `std::env::var` only in typed configuration modules — `ma-server::config`
(including `MA_CONFIG_FILE` and the config-file log format lookup), `ma-worker::config`
(`MA_DEPLOYMENT_PROFILE`, `MA_SANDBOX_PROVIDER`, and stream timeout settings), and
`ma-worker-launcher::config` (its single `env_lookup` boundary for `MA_LAUNCHER_*`) — plus the
`ma-worker` CLI boundary for `MA_WORKER_ENVIRONMENT_KEY`; database tests read
their required test variables with a file-level clippy allow. `scripts/check-env-example.sh`
(run in CI) verifies that `MA_*`, `ANTHROPIC_*`, `ENV_` constants, and direct `std::env::var`
variable names are documented in `.env.example`.
