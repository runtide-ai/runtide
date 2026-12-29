# Server runtime architecture

Reference detail for the HTTP request pipeline, provider catalog, dreams, HTTP surface, and persistence. See [`architecture.md`](../architecture.md) for the component overview.

## Request pipeline

All `/v1/**` API routes, the two public user-profile enrollment routes, and the internal
`/internal/launcher/**` routes pass through a pre-authentication limiter
(`MA_AUTH_RATE_LIMIT_PER_MINUTE`, `MA_AUTH_MAX_CONCURRENT`) that rejects excess requests with
`429 rate_limit_error` and `Retry-After` before credential extraction; `/healthz`, `/readyz`, and
`/metrics` are exempt so API bursts or shared SNAT peer IPs cannot trigger probe failures. The
limiter keeps one in-memory token bucket per TCP peer IP (`ConnectInfo`) per server replica with
bounded per-entry eviction (idle refilled buckets first, then the least-depleted bucket). The
bucket key is only the
TCP peer IP: client-supplied headers such as `X-Forwarded-For` are ignored, and PROXY protocol
headers are not parsed or accepted, so ingress header forwarding does not change the bucket key.
Only an L4 path that preserves the client source address gives each client its own bucket. The
Helm chart renders `server.service.type` (default `ClusterIP`) and templates
`server.service.externalTrafficPolicy` for `LoadBalancer`/`NodePort` Services. Those types default
to `externalTrafficPolicy: Cluster` and SNATs unless the values set it to `Local`;
`externalTrafficPolicy` is applied only to `NodePort`/`LoadBalancer` Services. Use an L4 path that
preserves the client source address (the client TCP connection terminates at the pod). Setting
`externalTrafficPolicy: Local` on an L7 ingress controller's own Service does not change the peer
IP `ma-server` sees. Direct L4 traffic must also be admitted by `networkPolicy.server.ingressFrom`
(the default admits same-namespace worker pods and the `ingress-nginx` namespace), for example by
adding a selector or `ipBlock`; when `networkPolicy.enabled` is true (the default), the server
NetworkPolicy drops direct L4 traffic otherwise. On cloud load balancers using pod-target modes,
the node/pod firewall or security group must allow the preserved client source address. Otherwise,
behind ingress, ClusterIP, load balancers, or SNAT, all clients share the peer IP and therefore
one bucket per replica.
`MA_AUTH_RATE_LIMIT_PER_MINUTE` (default `600`/minute) is therefore sized for the aggregate
request rate behind those hops as the primary control. The listener itself bounds transport
resource use before any request is parsed: `MA_HTTP_MAX_CONNECTIONS` (default `1024`) caps
concurrent accepted connections and rejects surplus connections with `503` and `Retry-After: 1`
without queueing; `MA_HTTP_HEADER_READ_TIMEOUT_SECONDS` (default `10`) bounds request-header
reads (slow clients) and closes idle keep-alive connections between requests;
`MA_HTTP_REQUEST_BODY_TIMEOUT_SECONDS` (default `60`) bounds each request-body read by wall-clock
time. `/metrics` exposes `runtide_http_connections_active` and
`runtide_http_connections_rejected_total` so connection-cap saturation is visible. Tracked client
buckets are bounded by the compile-time constant `MAX_TRACKED_CLIENTS=4096` (not configurable via
env or Helm values); at capacity the server drops idle buckets that have refilled to capacity, then
evicts one least-depleted bucket, preserving active throttling state. Every `/v1/**` request then
passes through `ma-server::middleware::api_pipeline` and receives `Cache-Control: no-store` and
`Pragma: no-cache`. Known paths reached with an unsupported method return `405
invalid_request_error` with an RFC 9110 `Allow` header listing the supported methods. `/v1`
correlation always uses a server-minted `req_...` id for audit and authorization while an inbound
bounded `x-request-id` is echoed and attached only as the `client_request_id` request log field. The
public user-profile enrollment routes do not enter `api_pipeline`: they
require no API key, beta, version, or Workspace headers, consume the same pre-authentication
token bucket and global concurrent budget before database work, and also receive
`Cache-Control: no-store` and `Pragma: no-cache`. The internal launcher routes
(`/internal/launcher/**`) are merged outside the `/v1` nest and likewise do not enter
`api_pipeline`: they need no beta, version, or Workspace headers, reject every method/path pair
outside the closed four-operation set with `404 not_found_error`, authenticate only
`Authorization: Bearer ma_lau_...` against startup-loaded constant-time-compared SHA-256 digests
(`401 authentication_error` + `launcher_unauthorized`, with `ma_key_`/`ma_env_`/`ma_st_` rejected
and no matching-credential hint), require JSON content type on POST, attach the credential label as
the launcher transaction GUC, and set `Cache-Control: no-store`/`Pragma: no-cache` on every
response. `MA_WORKER_LAUNCH_ENABLED=false` returns `409 conflict_error` + `launch_disabled` after
authentication. The launcher lane is non-Workspace and isolated by its five narrow RLS policies
rather than Workspace credentials or the human/Workspace isolation guard:

1. Every request carries a hard body size cap (`MA_MAX_BODY_BYTES`, default 10 MiB) and a
   wall-clock body read deadline (`MA_HTTP_REQUEST_BODY_TIMEOUT_SECONDS`, default 60 seconds);
   overflow returns `413 request_too_large` and a missed deadline returns `408` with
   `request_timeout`. The body is buffered only after the checks below have admitted the request,
   so requests that rate limiting, header validation, authentication, or authorization rejects are
   answered without the server reading their bodies. Request-body deadlines cover only the
   inbound body read, not SSE or other streaming responses. Launcher body read failures return the
   JSON error envelope and record the operation outcome in the launcher operation ledger.
2. Managed Agents headers are validated: `anthropic-beta` must include
   `managed-agents-2026-04-01` on Managed Agents routes; `mcp-tunnels-2026-06-22` on tunnel routes;
   `dreaming-2026-04-21` or `managed-agents-2026-04-01` on dream routes; memory-store routes also
   accept `agent-memory-2026-07-22`; Files/Skills/Models/User profiles/Complete routes accept the
   official SDK's omitted header (ADR 0012, ADR 0029). Admin extension paths under
   `/v1/runtide/admin/**` are exempt; the non-admin Runtide extension
   `/v1/runtide/runtime-settings` follows the normal Managed Agents beta requirement;
   `anthropic-version`, when present, must be `2023-06-01` or `2026-10-21`.
3. Credentials dispatch by prefix and route family (ADR 0010): workspace API keys
   (`x-api-key` or Bearer `ma_key_...`), human OIDC bearers, environment service keys (Bearer
   `ma_env_...`, only on their environment's work queue/claim routes), and claim-bound session
   tokens (Bearer `ma_st_...`, only on worker-reachable session routes plus the claim's
   ack/heartbeat/stop). Work retrieve/update (`/work/{work_id}`) use workspace API keys; list/poll/stats/ack/heartbeat/stop use environment
   keys, with ack/heartbeat/stop also accepting the bound session token. Read-only admin visibility of
   the environment work list and stats uses the admin route family
   (`/v1/runtide/admin/environments/{id}/work` and `/work/stats`, workspace admin credentials only)
   and never exposes the worker poll secret or poll/ack/heartbeat/stop control endpoints; the
   worker transport remains environment-key (or claim-bound session-token for ack/heartbeat/stop)
   exclusive. Malformed credential shapes
   are rejected before database lookup. Missing/invalid credentials return `401 authentication_error`;
   valid credentials outside scope return `403`. Workspace API keys keep the fixed Workspace
   binding: `anthropic-workspace-id` mismatch returns `404 not_found_error`. Human OIDC resolves a
   global user and then selects a Workspace from the non-authorizing `x-runtide-workspace-id`
   selector or the verified workspace claim default, verifies active membership (`403
   workspace_not_accessible` otherwise), and applies the archived-Workspace gate (`403
   workspace_archived` for normal data/admin routes after membership is established;
   `GET /v1/runtide/workspaces` and active-member `GET /v1/runtide/context` are read-only archive
   exceptions). OIDC `anthropic-workspace-id` is only an assertion; mismatch returns `403
   workspace_not_accessible` and a missing selection returns `400 workspace_selection_required`.
   User-level routes (`/v1/runtide/workspaces`, invitation lookup/accept) use a separate OIDC-only
   lane with no Workspace binding; `GET /v1/runtide/context` accepts OIDC or a Workspace API key.
4. Handlers require the matching scope (`workspace_read`, `workspace_write`, `workspace_admin`,
   `environment_work`, or `session_claimed`).
5. Write requests with `Idempotency-Key` run short transactions on the dedicated lock pool
   (`MA_IDEMPOTENCY_LOCK_CONNECTIONS`) to replay a matching live response, return `409` for a
   payload mismatch or a concurrent in-progress claim that does not finish within the 5-second wait
  bound, or claim the key with a 60-second leased in-progress marker (encoded with status `0` and
  a JSON token as the body, renewed every 15 seconds while the handler runs). The handler runs
  without holding a lock-pool connection; requests with a status below `500` finalize the row with
  a 24-hour expiry (`204 No Content`, `205 Reset Content`, and `304 Not Modified` store `null` and
  replay with an empty body), `5xx` responses and unstorable bodies release the claim immediately
  so retries execute, and abandoned claims expire with the lease and are replaced on the next
  claim.

The legacy `POST /v1/complete` route uses the same workspace monthly token-budget check as the
harness, run after request validation and before the provider call; a reached budget returns
`429 rate_limit_error` without contacting the provider. After a valid provider response it records
one `usage_ledger` row (`session_id` `sys:v1/complete`, attempt id `compl_<workspace id>_<upstream
completion id>`, provider id `anthropic`, response model) priced through workspace `model_prices`.
Provider `usage` is used when present and valid, with omitted recognized fields recorded as `0`;
missing or malformed usage falls back to estimating the prompt and completion tokens with the
shared text estimator and a warning limited to status and response keys. Ledger writes are
best-effort after the response is produced: write failures log an error and still return the
unchanged completion response. The sentinel session appears in admin usage-report `by_session` rows
without affecting session usage fields. Budget `429` responses follow the shared idempotency
pipeline and are replayed under the same `Idempotency-Key` until the stored record expires.

## Multi-provider model catalog (ADR 0057, with catalog discovery amendment)

`MA_MODEL_PROVIDERS_JSON` is a JSON array of provider profiles (`id`, `protocol`, optional
`base_url`, mutually exclusive `api_key`/`api_key_env`, `list_models`, explicit `models`, and an
optional `catalog` block) injected as one `ProviderConfig` into both the harness `ProviderRouter`
and `AppState.models`. `protocol` is `anthropic` or `openai-compatible` (`openai` alias). When the
variable is unset, the existing `MA_MODEL_PROVIDER`/`MA_ANTHROPIC_API_KEY`/`MA_ANTHROPIC_BASE_URL`
(and `ANTHROPIC_*` aliases) configuration builds one `anthropic` profile; `MA_MODEL_PROVIDER` must
always name a profile in the effective set. Profile ids are unique `[A-Za-z0-9._-]+` strings and
must not consist only of dots (`.`/`..`), base URLs follow the outbound URL policy (no
credentials/query/fragment; https in production; loopback http only outside production),
`api_key_env` resolves a deployment-defined variable (for example `MA_OPENAI_API_KEY`) during
config loading, and missing key material is allowed for anonymous profiles. Debug output and
config reports redact keys.

Each profile may add an optional `catalog` block to decouple Models API discovery from the
inference protocol: `catalog.protocol` (`anthropic` or `openai-compatible`), optional
`catalog.base_url` (inherits the profile base URL), optional `catalog.api_key` or
`catalog.api_key_env` (mutually exclusive), optional `catalog.list_models` (inherits the profile
flag), and optional openai-compatible `catalog.path` (`/`-prefixed,
no query/fragment/whitespace/empty or dot segments). When `catalog.api_key` and `catalog.api_key_env`
are both omitted, the profile key is inherited only when `catalog.base_url` shares the profile
origin (scheme, host, and effective port; host case and default ports normalize). When the profile
has an inference key and `catalog.base_url` targets a different origin, configuration loading fails
and requires an explicit `catalog.api_key` or `catalog.api_key_env`; the inference credential is
never sent cross-origin. Anonymous profiles without a profile key send no catalog credential. Top-level
`models` remains the explicit operator fallback catalog. Without `catalog`, discovery uses the
profile's protocol, base URL, key, and `list_models` exactly as before, and legacy configuration
remains unchanged.

`GET /v1/models` and `GET /v1/models/{model_id}` keep the pinned OpenAPI envelope, `ModelInfo`
required fields, single-segment retrieve path, and optional `beta=true` behavior; they add an
optional `provider=<id>` query parameter (empty or duplicate -> `400`, unknown ->
`404 not_found_error` `model provider not found`, omitted -> default provider). Other unknown query
parameters remain `400`. The `anthropic` catalog adapter keeps native `/v1/models` cursor envelopes
and model objects unchanged when `list_models=true` (forwarding `before_id`/`after_id`/`limit`/`beta`
and sending `x-api-key`/`anthropic-version` when configured), and uses explicit `models` when the
effective `list_models=false` or the native endpoint returns `404`/`405`/`501`; authentication,
rate-limit, 5xx, network, timeout, redirect, oversized, and malformed failures never fall back. The
`openai-compatible` catalog adapter normalizes the base URL (trimming trailing `/`) and queries an
explicit `catalog.path` when set, `<base>/models` when the base path ends in `/v1`, and otherwise
tries `<base>/v1/models` then `<base>/models`, continuing only on `404`/`405`/`501`. It sends
`Accept: application/json` and `Authorization: Bearer <key>` only when a key is set; it accepts
`data[]`, `models[]`, and `models` maps (object, string, or `null` values; string values are
display names, with blank strings and `null` falling back to the id), preferring the first
non-empty supported shape: `data[]` first, with `data: null` or an empty `data` array falling back
to `models`, and applies the same explicit fallback rules. Discovery follows OpenAI-compatible
pagination (`has_more`, `last_id`/`next_token`/`next_cursor`, or same-origin `nextLink`; cursor
pages use `after=<cursor>`) bounded to 10 pages, 10,000 models, and a 30-second overall deadline per
endpoint; a budget-truncated catalog is cached as partial without an `ETag` and skips conditional
revalidation. Without explicit models, unsupported endpoints return route-specific `404` errors
(`model provider does not support listing models` for list, `model not found` for retrieve).
Normalized catalogs sort and deduplicate by id, preserve provider-local ids without `/`, map
`display_name`/`name` to `display_name` (otherwise the id), preserve valid RFC3339 timestamps,
normalize integer Unix-seconds `created_at`/`created` in `0..=4102444800` to RFC3339, and otherwise
use `1970-01-01T00:00:00Z`, set Anthropic-only metadata (`max_input_tokens`, `max_tokens`,
`capabilities`) to `null`, and include `allowed_fallback_models: null` only when `beta=true`.
Normalized lists paginate locally with `before_id`/`after_id`/`limit` (1..=1000, default 20);
cursors must be 1-256 bytes and unknown cursors return `400`.

Catalog resolution layer order is live provider-native discovery, fresh in-process cache, negative
unsupported marker, last-good revalidation, then explicit `models`. Successful non-empty discovered
normalized catalogs are cached in process for 5 minutes per provider id in a bounded 64-entry table;
native Anthropic passthrough is not cached and explicit `models` fallbacks are derived per request
without overwriting the discovered last-good entry. Expired last-good entries are retained and
revalidated with `If-None-Match` when an `ETag` was captured; the validator is bound to the
candidate endpoint that issued it, and a `304 Not Modified` refreshes the TTL, adopts any refreshed
`ETag`, and returns the last-good catalog. A successful response without an `ETag` keeps the
previous same-endpoint validator instead of clearing it. Failures and empty lists never overwrite
last-good; an empty
successful response serves the existing last-good catalog when present and otherwise returns an
empty envelope, without fabricating model ids. Explicit `models` fallback does not overwrite a
discovered last-good entry. When native list discovery returns unsupported statuses (`404`/`405`/`501`)
for every candidate, the provider is marked unsupported for a bounded 60-second TTL in a separate
bounded 64-entry marker table; single-resource retrieve requests never set this marker (an Anthropic
retrieve `404`/`405`/`501`, such as a missing model, and an OpenAI-compatible candidate chain
triggered by retrieve follow retrieve fallback rules without marking the provider). Within that TTL
list and get skip upstream discovery and serve explicit `models` directly (or the route-specific
`404` without explicit models). The marker is cleared by successful list discovery or revalidation
and is never set for authentication, permission, rate-limit, 5xx, network, timeout, redirect,
oversized, or malformed-response failures. Upstream Models statuses map
`400`/`413`/`414`/`415`/`422`/`431` to `invalid_request_error` (400), `401`/`403`/`404` to their
matching statuses, `408`/`409`/`425`/`500`/`502`/`503`/`504` to `503 api_error` (retryable
unavailable), `429` to `429 rate_limit_error`, `529` to `529 overloaded_error`, and other `5xx` or
unexpected statuses to `500 api_error`; a numeric `Retry-After` on `429`/`503`/`529` is capped at
30 seconds and returned on the Models error response while `/v1/complete` keeps its previous
classification. Each upstream Models request has a 10-second per-request timeout bounded by the
30-second overall pagination deadline for one endpoint and a 2 MiB streamed response limit with
redirects disabled. Multiple `anthropic` profiles can route inference by
configured id prefix; `openai-compatible` profiles are catalog-only and reject inference with a
non-retryable configuration failure. Catalog protocol `openai-compatible` only describes model-list
discovery and does not enable OpenAI inference (neither Responses nor Chat Completions); Gemini,
Bedrock, and Vertex native APIs are not implemented. `POST /v1/complete` keeps legacy Anthropic
default-provider semantics.

## Dream execution (ADR 0062)

Dreams are executed by a background worker in `ma-server` on the existing background store and
`ProviderRouter`; no Managed Agents session, environment worker, or sandbox is created. A tick
claims runnable dreams (`pending`, or `running` whose lease expired) per workspace oldest-first in unarchived
workspaces with `FOR UPDATE SKIP LOCKED`, up to the concurrency-bound batch, and atomically sets
`status = running`, lease owner/expiry, `claim_generation + 1`, `attempt_count + 1`, and
`started_at = COALESCE(started_at, now)`. Renewals require the live owner/generation and an
unexpired lease; terminal writes verify the same fence inside the transaction so a stale owner,
canceled dream, or archived workspace cannot overwrite results or leave output rows. Expired
running dreams at 3 attempts fail closed as `dream_execution_exhausted`.

After renewing the claimed lease and before reading any input content, building the prompt, or
calling the model, the executor re-evaluates authorization for the Dream's recorded creator under
the process isolation profile and current facts (no cached decision): a human creator must still
be an active Workspace member (membership not removed and `principals.disabled_at IS NULL`) with
`view` on every input; a service-account creator must not be disabled and must have `view` on
every input; a Dream with a null creator is allowed only when every input resource is owner-null.
A failed re-check writes the fenced terminal failure in one transaction: status `failed`, error
type `dream_authorization_failed`, zero usage, empty outputs, and one `dream.use` denial audit
with `reason = authorization_revoked`, `execution_identity = dream_executor`, and
`isolation_action = access_denied`; no input is read and no model is called. A lost lease or
canceled Dream abandons the attempt without writing that failure or audit. Once the re-check
passes, the in-flight job completes under the normal lease and cancellation rules. Ticks skip
claiming while the process isolation guard is not `Matched` (the database marker is stale,
unavailable, or unconfirmed), and an already claimed lease is abandoned before lease renewal or
re-check; no inputs are read, no model is called, and no result or audit is written until a
matching marker is observed again.

Execution then re-validates and reads declared memory-store memories and primary-visible session events
in deterministic bounded pages (50,000 characters total, 4,000 per item, 200 items per source,
truncated with markers) and fails closed for missing/archived inputs before calling the model.
The workspace monthly token budget is checked first (`dream_budget_exceeded`). The configured model
is called with no tools and 4096 output tokens under the existing lease TTL, timeout, retry, and
concurrency settings; lease/cancel checks run before attempts, during stream waits/collection, and
between retries.

Successful output is written atomically with the fenced dream completion: a new workspace memory
store named `Dream <dream_id>` with description `Consolidated output of dream <dream_id>`,
metadata `{"dream_id":"<dream_id>"}`, one `/dream.md` memory, and one `created` version. The new
store inherits the Dream's owner pair current at completion and `created_by_principal_id`, never
the executor; an owner-null Dream produces an owner-null store. The dream
gets `outputs = [{"type":"memory_store","memory_store_id":"<id>"}]`, cumulative usage, `completed`
status, `ended_at`, and a `dream.complete` audit. Empty or oversized output fails with
`dream_output_empty`/`dream_output_too_large`; a length-limit, content-filter, or error finish
fails `dream_output_incomplete` without storing the partial document; provider failures fail
`dream_model_error`; failed dreams keep empty outputs, accumulated usage, and a bounded sanitized
`DreamError`. Usage is also written to
`usage_ledger` with sentinel `session_id = sys:v1/dreams` and deterministic attempt id
`dream_<dream_id>_<claim_generation>`; ledger failures are logged without changing the dream.
`POST /v1/dreams/{id}/cancel` and workspace archive clear leases; archiving a workspace cancels all
non-terminal dreams in the same transaction. The pinned response shape and null `session_id` are
unchanged.

## HTTP surface

| Area | Routes |
| --- | --- |
| Probes | `GET /healthz` (200 `{"status":"ok"}`), `GET /readyz` (200 ready; 503 `api_error` when the database is unreachable or schema is behind) |
| Agents | `POST/GET /v1/agents`, `GET/POST /v1/agents/{id}`, `POST /v1/agents/{id}/archive`, `GET /v1/agents/{id}/versions` |
| Environments | `POST/GET /v1/environments`, `GET/POST/DELETE /v1/environments/{id}`, `POST /v1/environments/{id}/archive` |
| Files | `POST/GET /v1/files` (multipart field `file`), `GET/DELETE /v1/files/{id}`, `GET /v1/files/{id}/content` |
| Memory stores | `POST/GET /v1/memory_stores`, `GET/POST/DELETE /v1/memory_stores/{id}`, `POST /v1/memory_stores/{id}/archive`, `POST/GET /v1/memory_stores/{id}/memories`, `GET/POST/DELETE /v1/memory_stores/{id}/memories/{memory_id}`, `GET /v1/memory_stores/{id}/memory_versions`, `GET /v1/memory_stores/{id}/memory_versions/{version_id}`, `POST .../redact` |
| Skills | `POST/GET /v1/skills` (multipart `files` + optional `display_title`), `GET/DELETE /v1/skills/{id}`, `POST/GET /v1/skills/{id}/versions`, `GET/DELETE /v1/skills/{id}/versions/{version}`, `GET .../content` (zip) |
| Vaults | `POST/GET /v1/vaults`, `GET/POST/DELETE /v1/vaults/{id}`, `POST /v1/vaults/{id}/archive`, `POST/GET /v1/vaults/{id}/credentials`, `GET/POST/DELETE /v1/vaults/{id}/credentials/{credential_id}`, `POST .../archive`, `POST .../mcp_oauth_validate` |
| Models | `GET /v1/models`, `GET /v1/models/{model_id}` (provider profile proxy/normalization; `?beta=true` and `?provider=<id>` accepted) |
| Deployments | `POST/GET /v1/deployments`, `GET/POST /v1/deployments/{id}`, `POST .../archive`, `POST .../pause`, `POST .../unpause`, `POST .../run` |
| Deployment runs | `GET /v1/deployment_runs`, `GET /v1/deployment_runs/{id}` |
| Dreams | `POST/GET /v1/dreams`, `GET /v1/dreams/{id}`, `POST /v1/dreams/{id}/cancel`, `POST /v1/dreams/{id}/archive` |
| Tunnels | `POST/GET /v1/tunnels`, `GET /v1/tunnels/{id}`, `POST .../archive`, `POST .../reveal_token`, `POST .../rotate_token`, `POST/GET .../certificates`, `GET .../certificates/{certificate_id}`, `POST .../certificates/{certificate_id}/archive`; control-plane resources and credentials only, with no connector or data-plane runtime |
| User profiles | `POST/GET /v1/user_profiles`, `GET/POST /v1/user_profiles/{id}`, `POST /v1/user_profiles/{id}/enrollment_url`; public `GET /user-profiles/enrollment/{token}` (pending minimal context, read-only) and `POST /user-profiles/enrollment/{token}/complete` (single-use atomic completion with `user_profile.enrollment.complete` audit); no API key/beta, shared pre-auth limiter, `Cache-Control: no-store`, uniform `404 not_found_error` for unknown/malformed/expired/consumed/archived tokens |
| Legacy completions | `POST /v1/complete` (configured provider proxy with `usage_ledger` accounting and monthly budget precheck; streaming rejected) |
| Sessions | `POST/GET /v1/sessions` (list accepts `deployment_id`), `GET/POST/DELETE /v1/sessions/{id}`, `POST /v1/sessions/{id}/archive`, `POST/GET /v1/sessions/{id}/events`, `GET /v1/sessions/{id}/events/stream` |
| Session resources | `POST/GET /v1/sessions/{id}/resources`, `GET/POST/DELETE /v1/sessions/{id}/resources/{resource_id}` |
| Session threads | `GET /v1/sessions/{id}/threads`, `GET /v1/sessions/{id}/threads/{thread_id}`, `POST .../archive`, `GET .../events`, `GET .../stream` |
| Runtime settings (Runtide extension) | `GET/PATCH /v1/runtide/runtime-settings` (workspace read/write; returns `values`/`defaults`/`overrides` for all 21 workspace-overridable keys; PATCH applies a key subset, `null` clears to the deployment default, and validates types/ranges/enums/cross-field constraints; includes the ADR 0059 `thinking_content_enabled`/`thinking_content_max_bytes` keys and applies to the next harness step/tool operation) |
| Environment work | `GET /v1/environments/{id}/work`, `GET .../work/stats`, `GET .../work/poll`, `GET/POST .../work/{work_id}`, `POST .../work/{work_id}/ack`, `POST .../heartbeat`, `POST .../stop` |
| Environment worker (Runtide extension) | `PUT /v1/runtide/environments/{id}/worker-desired-state` (`workspace_write` + `ResourceWrite`), `GET /v1/runtide/environments/{id}/worker-status` (`ResourceRead`), `POST /v1/runtide/environments/{id}/worker-retry` (`ResourceWrite`); additive extension routes with desired-state/revision writes, launch status and observed-worker projection, admission caps/queue/churn-rate errors, audit actions, and `409 worker_launch_disabled` on writes when `MA_WORKER_LAUNCH_ENABLED=false` |
| Internal launcher (non-Workspace backend API) | `POST /internal/launcher/claims`, `POST /internal/launcher/launches/{launch_request_id}/reports`, `POST /internal/launcher/launches/{launch_request_id}/credentials`, `GET /internal/launcher/snapshot`; bearer `ma_lau_...` only, no beta/version headers, `Cache-Control: no-store` on every response, closed operation set (`404 not_found_error` without a code for unknown paths/methods), and coded errors `launcher_unauthorized` (401), `launch_disabled` (409), `launch_not_found` (404), `launch_lease_lost` / `launch_not_claimable` / `launch_state_conflict` (409), and `launch_event_invalid` (400); lease TTL is server-issued, reports cover `worker_started`/`adopted`/`progress`/`worker_failed`/`release`/`stopped`, credential calls revoke-then-issue with plaintext returned once, and snapshots use an opaque keyset cursor with `limit` clamped `1..=500` |
| Admin extension | Canonical contract in [`admin-api.md`](../admin-api.md): `GET/PATCH /v1/runtide/admin/workspaces`, `GET/POST /v1/runtide/admin/api_keys`, `DELETE .../api_keys/{key_id}`, `GET/POST /v1/runtide/admin/environments/{id}/keys`, `DELETE .../keys/{key_id}`, `GET /v1/runtide/admin/audit_log`, `GET/POST /v1/runtide/admin/principals`, `DELETE .../principals/{principal_id}`, `GET/POST .../roles`, `DELETE .../roles/{role}`, `POST .../api_keys`, `GET/PUT /v1/runtide/admin/limits`, `GET /v1/runtide/admin/model_prices`, `GET/PUT/DELETE /v1/runtide/admin/model_prices/{provider_id}/{model}`, `GET /v1/runtide/admin/usage`, `GET /v1/runtide/admin/harnesses`, `GET/PUT /v1/runtide/admin/workspaces/harness`, `GET/PUT /v1/runtide/admin/agents/{id}/harness`, `GET /v1/runtide/admin/environments/{id}/work`, `GET .../work/stats` |
| Unknown / wrong method | `404 not_found_error` / `405 invalid_request_error` in the error envelope |

`GET/PUT /v1/runtide/admin/limits` includes `max_active_workers`, the per-Workspace active
auto-launched worker cap (`null` uses the deployment default; `0` rejects new running transitions).
`GET /v1/runtide/context` capabilities include `worker_launch: {"enabled": <bool>}`.

`GET /metrics` exposes the implemented server-side worker-launch series:
`runtide_launcher_operations_total{operation,outcome}` for the four internal launcher
operations, `runtide_worker_launch_requests_total{route,outcome}` for the three extension routes,
`runtide_worker_launch_admission_total{outcome}` (`allowed`, `quota`, `queue`, `rate_limited`,
`contended`, `disabled`), `runtide_worker_launch_claims_total{outcome}` (`claimed`, `empty`,
`no_headroom`, `unauthorized`), `runtide_worker_launch_report_total{event,outcome}`,
`runtide_worker_launch_credentials_total{action}` (`issue`, `revoke` from the credential endpoint),
`runtide_worker_launch_transitions_total{from,to}` (only transitions observed from claim/report
results: `requested`→`provisioning` and active→`failed`), and the
`runtide_worker_launch_backoff_seconds` histogram (computed delays on non-terminal `worker_failed`
reports). When `MA_WORKER_LAUNCH_ENABLED=true`, the scrape also queries the launcher lane for
`runtide_worker_launch_active` and `runtide_worker_launch_state{state}` gauges (counting current
launches only), plus `runtide_worker_launch_stuck{kind}` (`requested`/`cleanup` staleness counts past
the configured lease TTL). The server-side presence sweep runs every `MA_WORKER_LAUNCH_SWEEP_SECONDS` when
`MA_WORKER_LAUNCH_ENABLED=true` and emits `runtide_worker_launch_presence_expired_total` for
launches expired out of `online`; transitions from extension writes, presence, archive, retry,
and supersede are not instrumented. Structured launcher logs carry
workspace/environment/launch ids, operation, lease generation, and outcome, never credential or
lease-token material; path-supplied launch ids are validated and bounded before logging.

No session-scoped output artifact route (`/v1/sessions/{id}/outputs`) or sandbox
`/mnt/session/outputs` capture path is exposed. Current file/artifact surfaces are Files for direct
client upload/download, session resources for mounted files (`/mnt/session/uploads/*`, input) and
`read_write` memory-store mounts whose agent-generated files write back to the memory store,
session events for content blocks referencing Files via `BlobStore`, and dream completion writing
a new memory store at `/dream.md`.

Every non-2xx response uses `ma_api::ApiError::envelope`. Internal error details are logged via
`tracing` and never returned to callers.

## Persistence, blobs, and secrets

- `ma-server migrate` applies pending migrations from `migrations/` and exits; the serving process
  migrates at startup only with `MA_AUTO_MIGRATE=true` (default `false`). `/readyz` compares the
  full embedded migration set (version, order, and checksum) against `_sqlx_migrations` and fails
  while any migration is missing, unsuccessful, out of order, or checksum-mismatched. Migration
  scripts that copy legacy forced-RLS workspace rows (for example
  `0053_workspace_runtime_settings.sql`) require `MA_DATABASE_MIGRATE_URL` to connect as the table
  owner (or a member of the owner role), a superuser, or a role with `BYPASSRLS`; the migration
  raises an error instead of silently copying zero rows and verifies every copied row before
  committing.
- `ma-server migrate` runs pending migrations first and then, only when OIDC is configured
  (`MA_OIDC_ISSUER`), compares distinct stored `user_identities.issuer` values with the configured
  issuer after ASCII-space trimming and trailing-`/` removal (the same normalization is applied to
  the configured issuer at load and verification). A mismatch exits non-zero with
  `OIDC issuer preflight failed`; preflight is skipped when OIDC is disabled. Because migrations
  commit before preflight runs, migration 0054 (and 0056) may already be recorded when preflight
  fails; do not start the server with mismatched issuers, align the configuration or stored
  identities, and re-run `ma-server migrate`.
- `ma-server validate-constraints` runs `ALTER TABLE ... VALIDATE CONSTRAINT` for every `NOT VALID`
  foreign key in the current schema inside one transaction and exits; it fails without validating
  any constraint when a legacy row still violates one.
- Tables: `idempotency_keys`, `workspaces`, `api_keys`, `audit_log`, `agents`, `agent_versions`,
  `environments`, `files`, `memory_stores`, `memories`, `memory_versions`, `skills`,
  `skill_versions`, `vaults`, `credentials`, `workspace_data_keys`, `workspace_data_key_versions`, `sessions`,
  `session_threads`, `session_events`, `session_deleted_events`, `session_resources`, `environment_work`,
  `environment_work_workers`, `environment_worker_desired_state`, `environment_worker_launches`,
  `workspace_rate_lane_windows`, `session_tokens`, `environment_keys`, `harness_runs`,
  `harness_model_attempts`, `harness_tool_calls`, `harness_mcp_tool_state`, `event_outbox`, `deletion_tombstones`,
  `principals`, `principal_roles`, `users`, `user_identities`, `workspace_memberships`,
  `workspace_invitations`, `workspace_limits`, `workspace_rate_windows`,
  `workspace_runtime_settings`, legacy `workspace_thinking_content` (retained for one release after
  migration `0053_workspace_runtime_settings.sql` and removed in a later release), `usage_ledger`,
  `model_prices`, `organizations`, `deployments`, `deployment_resource_secrets`,
  `deployment_runs`, `dreams`, `tunnels`, `tunnel_certificates`, `user_profiles`, and
  `user_profile_enrollment_urls`. Environment worker desired-state, launch, and churn-lane tables
  use forced workspace RLS; `environment_keys.launch_request_id` records launch-bound credentials,
  `environment_work_workers` carries optional launch attribution and self-reported labels,
  `workspace_limits.max_active_workers` overrides the deployment active-worker cap, and
  Environment/Workspace archive transitions update the desired-state archive gate while
  terminalizing and revoking launch state. The internal launcher lane runs under
  transaction-local `app.launcher_id` and five narrow permissive policies: launch rows for
  claims/reports, read-only desired state, launch-bound `environment_keys` only (manual keys are
  invisible), read-only `environment_work_workers` presence, and insert-only `audit_log`; the
  launcher GUC is set only by `Store::begin_launcher_tx`. Launcher credentials (`ma_lau_...`) are
  deployment configuration rather than database state: `ma-server` hashes the values accepted from
  `MA_WORKER_LAUNCH_CREDENTIAL_FILE` (or the development-only inline source) at startup and keeps
  only digests and stable labels in memory, while `ma-worker-launcher` reads its own plaintext
  credential file and keeps only per-launch local work-root files (`credential`, `provider.json`,
  `state.json`) with no Workspace data or durable launch state. Archiving or terminating a
  session stops its active work and revokes its session tokens in the same transaction. Every workspace-owned table
  carries `workspace_id` and queries filter by it. Migration `0011_workspace_referential_integrity.sql`
  adds `workspace_id` foreign keys to `workspaces(id)` with `ON DELETE CASCADE` and composite
  `(workspace_id, id)` parent keys with `(workspace_id, ...)` child foreign keys so Postgres rejects
  cross-workspace parent-child references. Those foreign keys are added `NOT VALID`, so legacy
  orphan rows are not revalidated while all new inserts and updates are enforced. Migration
  `0079_deployment_workspace_references.sql` adds composite `NOT VALID` foreign keys from
  `deployments` to `environments` and `agents` so deleting a referenced environment or agent is
  rejected and new deployments cannot reference another Workspace's parent rows. Migrations
  `0014_rls_and_identity.sql`, `0015_operations.sql`, and `0022_multiversion_dek.sql` enable and
  force PostgreSQL row-level security on workspace-owned tables with policies keyed on
  `current_setting('app.workspace_id', true)`. In `MA_DATABASE_POOL_MODE=direct` (default), request
  handlers run inside a task-local workspace context applied by the primary pool's `before_acquire`
  hook, while `MA_DATABASE_POOL_MODE=transaction_pooler` (ADR 0034) disables prepared-statement
  caches and session-scoped pool hooks, scopes every workspace query with transaction-local
  `set_config('app.workspace_id', ..., true)` via `Store::begin_scoped_tx`/`Store::scoped_conn`,
  and routes `LISTEN`/`NOTIFY` over a direct `MA_DATABASE_LISTEN_URL` connection. Privileged
  background workers (outbox, retention, harness/work reaping, maintenance, deployments, dream
  execution) use `MA_DATABASE_BACKGROUND_URL` (required in production; development falls back to `MA_DATABASE_URL`)
  under a separate BYPASSRLS role with RLS pool hooks disabled and a lazy lock pool. The background
  role bypasses RLS by design; the application role must be non-owner and non-BYPASSRLS for RLS to
  confine requests, migrate with `MA_DATABASE_MIGRATE_URL`, and be granted `EXECUTE` on the
  security-definer pre-context auth helpers plus the narrow global identity-resolution and
  current-workspace member-list helpers (the migration grants a role named `runtide_app` when
  present). Migration `0054_identity_workspace_membership.sql` adds global `users`/`user_identities`
  tables with no direct application-role or background-role DML and workspace-owned
  `workspace_memberships`/`workspace_invitations` tables with forced RLS. Migration
  `0055_identity_workspace_m2.sql` adds the narrow cross-Workspace membership-list and invitation
  lookup security-definer functions; the migration conditionally grants EXECUTE only to a role
  named `runtide_app`, so a differently named application role must be granted EXECUTE on both
  functions manually (matching `docs/production-validation.md`). Migration
  `0057_user_profile_enrollment_consumption.sql` adds `user_profile_enrollment_urls.consumed_at`
  and narrow token-hash lookup/completion security-definer functions for the public enrollment
  routes, which check the profile exists and the Workspace is unarchived and write the completion
  audit row atomically; it grants EXECUTE to the migration role and to `runtide_app` when present,
  so a differently named application role needs explicit grants on both functions. Migration
  `0058_dream_executor_leases.sql` adds internal dream execution columns (`started_at`,
  `lease_owner`, `lease_expires_at`, `claim_generation`, `attempt_count`), non-negative checks,
  and a partial claim index; the server background dream executor uses these for
  `FOR UPDATE SKIP LOCKED` claims and generation fencing (ADR 0062). Migration
  `0056_identity_workspace_m3.sql` reconciles mapped
  `kind='user'` principals created by the legacy OIDC JIT helper after 0054 into deterministic
  global users, identities, and memberships (preserving roles, keys, audit history, disabled
  state, and existing memberships; failing loudly on duplicates/collisions) and then drops and
  revokes `runtide_oidc_principal(text,text,text,text,text)`, which no longer exists. OIDC first
  login creates only the global user and identity mapping; Workspace access is authorized by an
  active membership and its `principal_roles`, and OIDC role claims never grant roles. Tunnel
  connector tokens are encrypted with the
  workspace DEK/AAD; enrollment URL tokens are stored only as SHA-256 hashes with a 24-hour expiry,
  consumed at most once via `POST /user-profiles/enrollment/{token}/complete` (which sets
  `consumed_at` and writes the `user_profile.enrollment.complete` audit row in one statement), and
  neither expired nor consumed rows are pruned automatically by the server. `GET` enrollment
  lookups are read-only. Expired `idempotency_keys` rows are deleted in
  bounded `FOR UPDATE SKIP LOCKED` batches by a background maintenance task started by `ma-server`
  (every 5 minutes while serving, stopping on shutdown), and expired `stopping` environment work is
  finalized by the background reaper every 5 seconds in workspace-scoped batches. Work-stop and
  reaper finalization persist the stopped row before waking the session run; a wake failure warns
  without rolling back the stopped row or skipping remaining reaper rows, and the compensation
  sweep re-wakes the run later. Legacy
  single-column foreign keys covered by the composite workspace foreign keys are removed by
  migrations `0043`-`0046`, and audited index additions/redundancy removals are governed by
  migrations `0024`-`0042` (ADR 0038). Canonical session events are mirrored to a transactional `event_outbox` by a background worker, and retention sweeps mark and physically purge expired sessions/events under workspace policy overrides with deletion tombstones recorded for restore reconciliation. `session_deleted_events` sentinel rows survive the session hard-delete cascade, are purged in bounded batches by `sweep_retention` after the workspace `session_events_days` retention window, and are removed with `session`/`session_events` tombstones by `replay_deletion_tombstones` and restore reconciliation (ADR 0048). The same bounded sweep deletes idle `environment_work_workers` rows (default 7 days after last poll), `session_tokens` belonging to terminal `stopped` work once both the work's terminal timestamp (`COALESCE(stopped_at, updated_at)`) and any `revoked_at` are older than the token window (default 7 days), and terminal `stopped` `environment_work` rows (default 30 days after stop), using the per-workspace `environment_work_worker_days`, `session_token_days`, and `environment_work_days` overrides. Non-terminal work (`queued`, `starting`, `active`, `stopping`) and its tokens are never deleted by retention; each sweep class is individually bounded by the batch limit, and while eligible tokens are pruned before terminal work deletion, cascade from terminal work deletion can additionally remove that work's remaining tokens. Queue retention windows must exceed the longest running work lifetime and stopping grace. Migrations `0059`-`0060` add concurrent indexes matching the idle-worker and terminal-work cuts and drive terminal-work token cleanup through `session_tokens_work_idx`.
- Blobs: `BlobStore` is implemented on the `object_store` crate as `LocalBlobStore` (development,
  `object_store::local::LocalFileSystem`) and `S3BlobStore` (`object_store::aws::AmazonS3` against
  an S3-compatible endpoint, path-style with `allow_http` only for loopback development endpoints;
  production requires an `https` endpoint without credentials/query/fragment). Object
  keys are `<workspace_id>/<sha256>/<record_id>` so deleting one record never removes bytes
  another record still references. Uploaded files and skill zip bundles share this store.
- Credentials: each workspace gets a 32-byte DEK wrapped by the `Kms` trait with active metadata in
  `workspace_data_keys` (`encryption_version`, `kek_id`, `kek_version`, `dek_version`, `status`,
  `wrapped_dek`, and timestamps) and multi-version history in `workspace_data_key_versions`
  (ADR 0033, migration `0022_multiversion_dek.sql`). Encrypted rows in `credentials`,
  `session_resources`, `deployment_resource_secrets`, and `tunnels` record their `*_dek_version`,
  enabling zero-downtime two-phase DEK rotation (`begin_rotate_workspace_dek`, bounded
  `FOR UPDATE SKIP LOCKED` re-encryption batches that skip credentials with live OAuth refresh
  leases, and `retire_workspace_dek_version`) while older ciphertexts remain readable. Every
  encrypted write locks its DEK version row `FOR KEY SHARE` inside the sealing transaction so a
  concurrent retirement (`FOR UPDATE`) serializes: a write either observes the retired status,
  invalidates its cached active DEK, and retries under the current active DEK (or returns a typed
  conflict), or commits first and is visible to retirement's reference check.
  `retire_workspace_dek_version` additionally rejects retirement with `Conflict` until the demoted
  version's `updated_at` is at least twice the DEK cache TTL old, draining stale active-version
  caches across replicas. Unwrapped DEKs are held in a bounded, zeroizing in-process TTL cache
  (`MA_DEK_CACHE_TTL_SECONDS`, default `120`, `0` disables caching, values above `86400` clamp to
  `86400`) so KMS HTTP calls stay outside open database transactions. Local
  development uses `LocalKms` derived from `MA_KMS_MASTER_KEY`; the `production` deployment profile
  requires `MA_KMS_PROVIDER=vault` with Vault Transit settings (`MA_VAULT_ADDR`,
  `MA_VAULT_TOKEN`, `MA_VAULT_TRANSIT_KEY`, optional `MA_VAULT_NAMESPACE`). `VaultTransitKms`
  rejects non-loopback plaintext `http://` addresses and retries transient transport/429/5xx
  failures with bounded backoff. Auth payloads are encrypted with AES-256-GCM using AAD
  `workspace_id:credential_id:auth` and responses expose only non-secret fields; OAuth refresh
  and live validation use an owner-fenced credential lease and CAS persistence (ADR 0030). Workspace,
  environment, and session credentials are stored as SHA-256 hashes; environment/session tokens are
  never returned after issuance.
- `ma-server bootstrap --workspace-name <name> [--admin]` creates or finds the workspace, issues one
  API key (plaintext printed once), and records audit entries. `api-key`, `env-key`, and `workspace`
  subcommands call the canonical `/v1/runtide/admin/**` HTTP API (see [`admin-api.md`](../admin-api.md))
  with an admin key (`--api-key`/`MA_API_KEY`, `--base-url`/`MA_BASE_URL`). `workspace update-name`
  uses `PATCH /v1/runtide/admin/workspaces`; `--workspace-id` is a client-side assertion against
  `GET /v1/runtide/admin/workspaces`, not a path segment. Admin CLI credentials never fall back to
  model-provider `ANTHROPIC_*` variables, redirects are disabled, and plaintext `http` is accepted
  only for loopback URLs.
- Backup and restore use the scripts and runbook in [`backup-restore.md`](../backup-restore.md):
  `scripts/backup-lib.sh`, `scripts/backup-postgres.sh`, `scripts/backup-set.sh`,
  `scripts/verify-backup-set.sh`, `scripts/restore-postgres.sh`, `scripts/restore-drill.sh` (JSON
  evidence report/RPO/RTO), `scripts/pitr-archive.sh`, `scripts/pitr-basebackup.sh`, and
  `scripts/pitr-restore.sh` cover custom-format dumps, backup sets with manifest/blob/KMS
  references, checksum verification, tombstone reconciliation, a temporary-database restore drill,
  WAL archiving, and PITR staging. Kubernetes templates are under `deploy/backup/`. Target-topology
  scheduling, WAL archive offsite copy, blob-store and KMS-material backup, and the production
  RPO/RTO verification remain deployment-operator responsibilities.
