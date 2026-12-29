# Compatibility known deltas

Reference detail split from [`compatibility.md`](../compatibility.md).

- Persistent bash shell and `restart` (ADR 0050): the `agent_toolset_20260401` bash tool schema
  advertises a persistent shell and optional `restart: boolean`; an upgraded `ma-worker` keeps
  cwd/env/background jobs within one claim and refuses commands after the shell is gone until
  `restart: true`, while a healthy container/Pod stays. Older Runtide worker binaries remain
  wire-compatible but predate this behavior: they run one-shot commands, ignore `restart` when a
  command is also present, and reject restart-only calls as a missing command. The official
  SDK/CLI workers implement the pinned persistent-shell and `restart` semantics. No worker protocol
  event shape or database schema changes.
- Worker stop-time result flush and reclaim replay suppression (ADR 0055): the Runtide poll-only
  `secret` opaque payload additionally carries an internal numeric `claim_generation` hint; the
  public Work object, canonical session events, and database schema are unchanged. Official
  `EnvironmentWorker` helpers read only `sessions_token` and ignore unknown secret keys, so they
  remain wire-compatible; a missing, non-integer, non-positive, or legacy secret decodes to no
  hint. A worker that stops after completing a tool flushes the genuine result with one bounded
  best-effort POST under the deterministic result event id and treats a stale-claim `412`
  rejection as a warning rather than a fatal result. A reclaimed Runtide worker (claim generation
  greater than 1) does not re-execute open unsettled calls replayed from the earlier claim and
  leaves them to server recovery (`UNKNOWN_TOOL_RESULT`); generation 1 and hint-less claims keep
  the existing replay behavior. Official workers that do not read the hint keep the previous
  behavior and still rely on the server's claim-generation recovery and their own result posting.
- MCP outcome-unknown retry authorization (ADR 0056): MCP call failures after `tools/call` is
  dispatched (timeout, transport, service, protocol, interrupt, lease loss) are recorded as an error
  `agent.mcp_tool_result` whose text is exactly `Tool outcome unknown: operation may have committed;
  another attempt requires explicit authorization.`; pre-dispatch URL/argument/credential/initialize
  failures and authentication (`401`/`403`) failures keep their existing typed error results and
  refresh behavior. A later MCP call with the same server, raw tool name, and canonical input
  (object key order insensitive, array order sensitive) whose latest result was outcome-unknown is
  evaluated as `ask` even under an `always_allow` toolset and uses the existing
  `pending_confirmation`/`requires_action` confirmation flow; a known result from an `allow`
  evaluation, or an `ask` evaluation with a matching `user.tool_confirmation` decision (including
  explicit user denial), clears the gate, while synthetic `deny` results (policy denial,
  deferred/inactive tool, invalid input) and an interrupted unconfirmed parked ask do not because
  the server tool never ran. A second identical allowed call in one model batch is also escalated to
  `ask`. Canonical event types/fields, public wire fields, tool-call states, and the database schema
  are unchanged.
- Agent model options: agent create/update and session model overrides validate and normalize
  `model.effort` (`low`, `medium`, `high`, `xhigh`, `max`; bare string or `{"type": level}`) and
  `model.speed` (`standard`, `fast`). Every Anthropic Messages request made by the built-in
  `native@1` harness through `ma-provider` (normal steps, compaction, retries, and the outcome
  judge, which resolves the same agent snapshot model) forwards stored options through pinned
  `opencode-ai` 0.1.1 `AnthropicOptions`: `effort` becomes `output_config.effort`, and `speed`
  becomes the Messages `speed` field while the SDK adds the `fast-mode-2026-02-01`
  `anthropic-beta` value (including when `speed` is explicitly `standard`). When both fields are
  absent (or given as `null` at the API boundary and omitted from the stored model), no
  `provider_options` are attached, so the provider request body and headers stay unchanged (no
  `output_config`, `speed`, or fast-mode beta entry). Omitting `model.effort` does not resolve to
  a per-model default at save time as the upstream spec prose describes; it stays absent and the
  provider default applies. Runtide does not pre-validate per-model effort/speed capability;
  unsupported combinations pass through and are rejected by the upstream provider as request
  errors. Malformed stored option values fail route resolution with a non-retryable
  `model_request_failed_error` before any request is sent rather than being dropped. ACP Lane A
  harnesses receive only the model id through `session/set_config_option` and do not forward
  `effort` or `speed`.
- Outcome evaluation (ADR 0047): `user.define_outcome` starts work and evaluation spans/aggregates
  follow the pinned event schemas without new wire fields or migrations. Current deviations from
  spec prose/reference details: `max_iterations_reached` settles idle `end_turn` directly without
  a final acknowledgment model turn; each start span is followed by one immediate
  `span.outcome_evaluation_ongoing` heartbeat (no periodic additional heartbeats); file rubrics are
  resolved lazily on each evaluation iteration (not cached across iterations or restarts; files
  over 1 MiB or 262,144 characters fail) and a rubric-resolution failure emits a `failed` end span
  linked to its start span instead of an unlinked verdict; `needs_revision` followed by budget
  exhaustion leaves a non-terminal `needs_revision` aggregate row while the turn settles idle
  (supersession instead converges it to interrupted); budget stop before a start span leaves the
  aggregate at its last non-terminal state (`pending`, `running`, `evaluating`, or
  `needs_revision`) with `completed_at = null`, while a primary `user.interrupt` converges every
  non-terminal aggregate row to terminal `interrupted` (`outcome evaluation interrupted by user`,
  `completed_at` at the interrupt event) even when no end span is emitted, and
  `running` retains the latest verdict explanation while revising; the judge reuses the primary thread's agent snapshot model through the existing
  provider route (no auxiliary judge model configuration) and its usage appears on the end span
  and in `usage_ledger` under a synthetic `matt_outcome_` attempt id but not in `sessions.usage`
  or thread usage. Server feedback `user.message` events are written only by the harness with the
  exact `<outcome_feedback iteration="N">...</outcome_feedback>` envelope; a client `user.message`
  or `user.interrupt` before a start span supersedes the active outcome without a span; a
  non-feedback `user.message`, a newer `user.define_outcome`, or a primary `user.interrupt`
  converges older non-terminal rows to terminal `interrupted` (see the superseded-outcome
  projection note below). Because `user.message` has no server-marker field, a
  client-authored `user.message` matching that exact envelope is indistinguishable from server
  feedback for outcome derivation (clients must not author it). Judge explanations are trimmed and
  capped at 4,096 characters on end spans, aggregates, and feedback. Evidence redaction treats
  secret/token/password/authorization/authentication/credential/cookie/api-key keys (including
  `auth` segments and camelCase auth headers) and bearer/key-prefixed values as sensitive while
  leaving unrelated names such as `author` and bare `key` fields unredacted; client-executed tool
  results (`user.tool_result`, `user.custom_tool_result`) are included in judge evidence so their
  content and `is_error` flag participate; any historical tool error, `session.error`, or non-zero
  `exit_code` in the session trajectory is sticky and prevents `satisfied` even if a later retry
  succeeds. The judge runs a fixed 4 attempts (1 initial attempt plus 3 retries) independent of
  `harness_max_model_attempts` and uses the effective `harness_model_timeout_seconds` per attempt;
  timeout, interrupt polling,
  and lease renewal cover both provider stream establishment and stream collection. Execution loss during judging does not synthesize an `interrupted` end: the recovered
  primary run re-enters evaluation with a new start/ongoing cycle and normal verdict, while an
  explicit pending `user.interrupt` closes the newest lost start as terminal `interrupted` with
  zero usage; lease epoch fencing rejects stale-owner commits (ADR 0063). Outcome evaluation skips
  while any session tool call
  is open (including parked children) and resumes after the settling result; multiagent evaluation
  is primary-thread/session scoped and judges primary-visible evidence with child thread ids.
- Failed-attempt usage (ADR 0063): provider usage accumulated before a model stream error, missing
  terminal finish, per-attempt timeout, interrupt, or lease loss is carried by the driver outcome.
  Each attempt settles that usage once in its fenced commit (attempt row, `span.model_request_end`,
  session `usage_delta`, and `usage_ledger`); retries bill each attempt separately and successful
  attempts keep the existing single-billing path. Judge attempts carry accumulated usage on
  failure and interrupt and sum across retries into the end span, synthetic ledger entry, and
  report. Crash recovery of an in-flight attempt keeps zero usage because the process-local
  accumulator cannot be recovered, and a lease-lost owner cannot bill due to lease fencing. The
  per-attempt timeout bounds provider connect/stream waits; applying a received event is bounded
  by host I/O with the outer driver-step watchdog as fallback, and multi-chunk compaction summary
  failures are a carve-out that does not retain partial chunk usage.
- Superseded outcome projection (ADR 0063): a non-feedback `user.message` or a newer
  `user.define_outcome` converges every older non-terminal `outcome_evaluations` row (`pending`,
  `running`, `evaluating`, `needs_revision`) to terminal `interrupted` with explanation
  `outcome evaluation superseded by newer user input` and `completed_at` from the superseding
  event's `processed_at`; a primary `user.interrupt` converges the same rows to `interrupted`
  with explanation `outcome evaluation interrupted by user` and `completed_at` from the interrupt
  event's `processed_at`; no canonical end span is synthesized. A new `user.define_outcome` keeps
  its own new `pending` row open, and a feedback `user.message` never supersedes. The terminal
  check matches `has_open_outcome`, so superseded or interrupted orphan starts no longer keep the
  session open. Once an aggregate row is terminal, a late non-terminal
  `span.outcome_evaluation_end` (such as a superseded judge's `needs_revision`) does not reopen
  it: the row keeps its terminal result, explanation, and `completed_at`, while the end span
  remains in the event stream.
- Multimodal content projection (ADR 0046): `user.message` and tool-result `image`/`document`
  blocks are preserved verbatim in canonical events and SSE and projected to providers in original
  order. API validation rejects empty or malformed base64 (including mixed standard/URL-safe
  alphabets and non-canonical trailing bits), image MIME types outside `image/png`, `image/jpeg`
  (`image/jpg` normalizes to `image/jpeg`), `image/gif`, `image/webp`, document base64 MIME types
  outside `application/pdf`/`text/plain`, document text sources whose MIME essence is not
  `text/plain` (case and parameters ignored), non-`http(s)` or
  credential-bearing URLs, and media limits (5 MiB per image, 32 MiB per document or per content
  array, 100 media blocks per content array, URLs ≤4096 bytes, file ids ≤128 bytes). The 100-block
  and 32 MiB platform limits apply per content array and do not bound media accumulated across
  multi-turn history or MCP-generated media outside a single MCP result's budget; aggregate
  requests exceeding provider limits may be explicitly rejected by the provider.
  Unknown/malformed stored blocks, redacted markers, unavailable files, and unsupported provider
  media become deterministic text placeholders rather than JSON dumps or silent drops; media-only
  messages get `(see attached image)`, `(see attached document)`, or `(see attached content)`.
  Workspace `file` sources are resolved per native driver step for `native@1` from active
  post-checkpoint thread events through workspace-scoped file metadata plus blob storage and
  inlined as base64 (no cross-step cache);
  missing, unreadable, oversized, or cross-workspace files become
  `[image: file <id> unavailable]` / `[document: file <id> unavailable]`. URL sources are validated
  but not fetched by Runtide; user-message and tool-result URL media are forwarded to the
  configured provider. Client-side invalid or oversized URLs degrade to placeholders, while
  upstream acceptance of valid URL media (especially inside tool results) depends on provider/API
  support, is not verified against a live Anthropic API offline, and upstream rejection surfaces
  as an explicit request error rather than silent degradation. Document `title`/`context`/
  `citations` (optional `citations: {"enabled": <bool>}` accepted on the wire) pass through
  Anthropic native metadata for user messages; tool-result documents pass
  `title` as the SDK filename and render `context`/`citations` as explicit text annotations because
  the pinned SDK tool-result file part has no native metadata field. Error tool results degrade
  media to text placeholders while preserving `is_error`. MCP image blocks and embedded image
  resources become canonical image blocks subject to a per-result budget of 100 image blocks and
  32 MiB decoded bytes, with over-budget images replaced by
  `[MCP image omitted: media limit exceeded]`; audio, resource links, non-image binary resources,
  and unknown MCP blocks become short text placeholders while `structured_content` keeps its JSON
  fallback. Budgeting uses fixed per-media token estimates (1600 image, 2000 document), not
  estimates derived from base64 byte size; truncation applies only to text, and compaction/ACP
  output use deterministic `[image omitted: <media_type>]` /
  `[document omitted: <media_type>]` placeholders without base64.

- Built-in web tools (ADR 0044): `web_fetch` and `web_search` are executed by the server harness
  (`harness_tool_calls.family = "web"`), not by workers; worker result fencing still accepts only
  `builtin` `user.tool_result` events, and workers ignore web tool names on the event stream.
  `web_fetch` returns a text block with final URL/status/content-type/truncation metadata plus the
  (possibly truncated) body; `web_search` returns canonical `search_result` blocks capped at five
  results. Tool failures are ordinary `agent.tool_result` errors (`is_error: true`) whose text is
  `web_fetch_error: <code>: <message>` or `web_search_error: <code>: <message>` using official
  error-code spellings. `web_search` requires `MA_WEB_SEARCH_ENDPOINT` (Tavily-compatible JSON
  `results` contract; optional bearer `MA_WEB_SEARCH_API_KEY`) and fails closed with `unavailable`
  when unset; production requires HTTPS and non-global destinations are rejected unless named in
  `MA_WEB_ALLOWED_HOSTS`. Managed Agents usage has no web-request counters, so none are reported.

- `native@1` system-prompt skill exposure lists custom skills declared by the executing thread's
  agent snapshot; it does not inline `SKILL.md` bodies, does not expose Anthropic built-in skill
  entries, and omits unresolved or conflicting skill references. Worker hydration is custom-only:
  `type: anthropic` entries are skipped and logged at debug level (with the `skill_id` only; their
  contents are not fetched or logged), while custom skills load as the deduplicated union across
  coordinator and roster threads. Both the worker and prompt exposure sanitize skill directories
  identically. ACP drivers keep their own skill handling.

- Malformed tool-call arguments: when a provider stream reports tool input that is not valid JSON,
  the model step records canonical `agent.tool_use` (empty `{}` input, `evaluated_permission:
  "deny"`) paired with an error `agent.tool_result` (`is_error: true`). The error text names the
  tool and includes only a parser summary such as the serde error location; provider raw argument
  bytes are never echoed into the error text, canonical events, or subsequent model requests.
  Malformed-argument error text is bounded to 2048 UTF-8 bytes with deterministic middle
  truncation and an explicit `[... truncated N of M bytes ...]` marker before the canonical error
  event is written; the server harness and embedded local runner apply the same bound to
  driver-supplied error text. Normal tool calls, successful results, canonical event schemas, and
  the existing 64 KiB model-projection tool-result budget are unchanged.

- ACP Lane A harness behavior (ADR 0037): stdio uses a persistent multiplexed process pool with
  workspace/config-isolated keys by default (`max_processes=1`, `max_sessions_per_process=16`,
  `idle_ttl_seconds=300`); a successful turn retains a session binding and the next turn sends only
  the trailing `user.message` delta, while any abnormal finish or process loss falls back to a fresh
  `session/new` with full stateless replay. Ephemeral mode is selected with `ephemeral: true` or
  `max_sessions_per_process: 0`. Setup and prompt phases have independent hard deadlines from
  `MA_ACP_HARNESSES_JSON`'s top-level `turn_timeout_seconds` (default 300, range
  1..=315360000), not the model `step_timeout`. Setup failures (including setup timeouts and
  retryable transport errors) may be
  retried without sending a prompt, but a failure after `session/prompt` dispatch (timeout,
  transport/stream error, unexpected stream end, or 5xx/429/connect failure) is terminal, reports
  `ACP prompt outcome unknown`, performs only bounded best-effort `session/cancel` and close
  cleanup, and never automatically opens a new session or replays the prompt. Standard model
  propagation uses `session/set_config_option` only
  when `session/new` advertises a `Model`-category (or id `model`) select option containing the
  requested model, and degrades gracefully on `-32601` or missing options. Standard ACP
  `usage_update.used`/`size` are context-window occupancy diagnostics (`AcpContextUsage`), never
  billable `input_tokens` or usage-ledger entries. Optional `session/prompt` result `usage`
  extensions (`inputTokens`/`outputTokens` and optional cached counts) are mapped into normal
  attempt, session, and usage-ledger accounting after removing the cached counts from the
  cache-inclusive `inputTokens` value; absent usage remains `None`.
  Observed external `tool_call`/`tool_call_update` updates are acp-scoped structured diagnostics
  (`AcpToolCallObservation`) and are never projected into canonical `agent.tool_use` /
  `agent.tool_result` events, preserving SDK event pairing and avoiding `MissingToolResult`.

- Loop guard: the built-in `native@1` driver runs with fixed `LoopGuardConfig::default()`
  thresholds—a soft corrective hint at 3 consecutive identical tool calls or 5 consecutive
  all-error tool rounds, and a hard step stop at 5 repeats or 7 error rounds. Evaluation scans only
  the trailing model-request rounds bounded by the effective hard thresholds (see
  [`crates/ma-harness/README.md`](../../crates/ma-harness/README.md#loop-guard) and
  `crates/ma-harness/src/loop_guard.rs`). There is no per-agent, per-session, or server
  configuration path for these thresholds: `MA_*` environment variables and the admin harness
  binding endpoints do not change them, and the server registry constructs `native@1` with the
  default `NativeHarnessDriver`.
- Models provider profiles and normalization (ADR 0057):
  - `MA_MODEL_PROVIDERS_JSON` configures `anthropic` and `openai-compatible` profiles; the legacy
    `MA_MODEL_PROVIDER`/`MA_ANTHROPIC_API_KEY`/`MA_ANTHROPIC_BASE_URL` variables still produce one
    `anthropic` profile when unset. `MA_MODEL_PROVIDER` must name a profile in the effective set
    or configuration loading fails fast. Profile `api_key`/`api_key_env` are mutually exclusive;
    anonymous profiles send no auth header. Each profile may also set an optional `catalog` block:
    `protocol` (`anthropic` or `openai-compatible`), optional `base_url` (inherits the profile),
    optional mutually exclusive `api_key`/`api_key_env`, optional `list_models` (inherits the
    profile flag), and optional openai-compatible `path` (`/`-prefixed, no
    query/fragment/whitespace/empty or dot segments). When catalog key configuration is omitted,
    the profile key is inherited only when `catalog.base_url` shares the profile origin (scheme,
    host, effective port). A cross-origin catalog on a profile with an inference key requires an
    explicit `catalog.api_key` or `catalog.api_key_env`; configuration loading fails otherwise,
    so the inference key is never sent to a third-party host.
    Top-level `models` remains the explicit fallback catalog; profiles without `catalog` behave
    exactly as before.
  - Runtide extension: `provider=<id>` on both Models routes selects a configured profile and adds no
    public JSON field or path. Empty or duplicate `provider` values return `400`; unknown profile
    ids return `404 not_found_error` with `model provider not found`; omitted uses the default
    provider; other unknown query parameters remain `400`.
  - Anthropic catalog adapters with `list_models=true` proxy `/v1/models` and
    `/v1/models/{model_id}` with the existing cursor/limit/`beta=true` forwarding and unchanged
    envelopes/model objects. The effective `list_models=false`, or native `404`/`405`/`501` with a
    non-empty explicit `models` list, serves the normalized explicit catalog. Without explicit
    models those statuses return `not_found_error`: `model provider does not support listing
    models` for list and `model not found` for retrieve; this intentionally reclassifies upstream
    `405`/`501` from the previous `api_error` alongside the existing `404` behavior. Authentication,
    permission, rate limit, 5xx, network, timeout, redirect, oversized, and malformed responses
    never fall back.
  - OpenAI-compatible catalog adapters normalize the base URL (trimming trailing `/`) and query an
    explicit `catalog.path` when set, `<base>/models` when the base path ends in `/v1`, and
    otherwise try `<base>/v1/models` then `<base>/models`, continuing to the next candidate only on
    `404`/`405`/`501`. They send `Accept: application/json` and `Authorization: Bearer <key>` only
    when a key is configured, and accept standard `data[]`, `models[]`, and `models` maps (object,
    string, or `null` values; string values are display names, with blank strings and `null`
    falling back to the id), preferring the first non-empty supported shape: `data[]` first, with
    `data: null` or an empty `data` array falling back to `models`. Catalog discovery follows
    OpenAI-compatible pagination (`has_more`, `last_id`/`next_token`/`next_cursor`, or same-origin
    `nextLink`; cursor pages use `after=<cursor>`) bounded to 10 pages, 10,000 models, and a
    30-second overall deadline per endpoint. A catalog truncated by one of those budgets is cached
    as partial without an ETag and skips conditional revalidation. Without explicit models,
    unsupported endpoints return route-specific `not_found_error` messages (`model provider does
    not support listing models` for list, `model not found` for retrieve). Malformed entries or
    ids fail with `model provider returned an invalid model list` rather than returning an empty
    or partial list.
  - Normalized models contain exactly the pinned required `ModelInfo` fields: `id` (provider-local,
    no `/`), `type: "model"`, `display_name` (provider `display_name` or `name`, otherwise the id),
    `created_at` (valid RFC3339 preserved; integer Unix-seconds `created_at`/`created` in
    `0..=4102444800` normalized to RFC3339; otherwise epoch sentinel `1970-01-01T00:00:00Z`),
    `max_input_tokens: null`, `max_tokens: null`, and `capabilities: null`. With `beta=true`,
    `allowed_fallback_models: null` is also present; non-beta responses omit that field.
  - Normalized catalogs sort and deduplicate by id and paginate locally with
    `before_id`/`after_id`/`limit` (`1..=1000`, default `20`); cursors must be 1-256 bytes; empty
    pages use `first_id: null`, `last_id: null`, `has_more: false`; empty, oversized, or unknown
    cursors return `400 invalid_request_error`.
    Catalog resolution order is live provider-native discovery, fresh in-process cache (5 minutes
    per provider id, bounded 64 entries), ETag revalidation of the retained last-good catalog
    (`304 Not Modified` refreshes the TTL and adopts any refreshed `ETag`; the validator is bound
    to its issuing endpoint and a tagless success retains it), then explicit `models`. Native
    Anthropic passthrough is
    not cached. Failures and empty lists never overwrite last-good; an empty successful response
    serves last-good when present and otherwise returns an empty envelope without fabricating ids.
    Explicit fallback does not overwrite a discovered last-good cache entry. When native list
    discovery returns `404`/`405`/`501` for every candidate, the provider is marked unsupported for
    a bounded 60-second TTL in a separate bounded 64-entry table; single-resource retrieve requests
    never set this marker (an Anthropic retrieve `404`/`405`/`501`, such as a missing model, and an
    OpenAI-compatible candidate chain triggered by retrieve follow retrieve fallback rules without
    marking the provider). Within that TTL list and get skip upstream discovery and serve explicit
    `models` directly (or the route-specific `not_found_error` without explicit models). The marker
    is cleared by successful list discovery/revalidation and is never set for authentication,
    permission, rate-limit, 5xx, network, timeout, redirect, oversized, or malformed-response
    failures.
  - Upstream Models statuses map `400`/`413`/`414`/`415`/`422`/`431` to
    `invalid_request_error` (400), `401`/`403`/`404` to their corresponding statuses,
    `408`/`409`/`425`/`500`/`502`/`503`/`504` to `503 api_error` (retryable unavailable),
    `429` to `429 rate_limit_error`, `529` to `529 overloaded_error`, and other `5xx` or
    unexpected statuses to `500 api_error`. A numeric `Retry-After` header on `429`/`503`/`529`
    is capped at 30 seconds and returned on the Models error response. The legacy `/v1/complete`
    route keeps its previous status classification.
  - Each upstream Models request has a 10-second per-request timeout bounded by the 30-second
    overall pagination deadline for one endpoint, a 2 MiB streamed response body limit, and
    redirects disabled. Errors use fixed phrases without keys, provider URLs, or upstream bodies.
  - Scope: OpenAI-compatible inference (`/v1/messages`/streaming) is not supported; configured
    `openai-compatible` profiles are catalog-only and reject inference as a non-retryable provider
    configuration failure. Catalog protocol `openai-compatible` only describes model-list discovery
    and does not imply OpenAI inference (Responses or Chat Completions). Anthropic-protocol
    profiles can route inference by configured id prefix. `POST /v1/complete` keeps legacy
    Anthropic default-provider semantics.
- Workspace API keys are issued by `ma-server bootstrap` or canonical `POST /v1/runtide/admin/api_keys` (see [`admin-api.md`](../admin-api.md)); there is no hosted Console.
- Pagination envelopes follow per-resource upstream shapes: some lists omit `next_page`, some
  return `next_page: null`, and skills list also returns `has_more`. Sessions list always emits
  `prev_page: null`; backward pagination through `prev_page` is not implemented.
- List `limit` bounds match the pinned OpenAPI maxima: environments list and skill-version list
  accept `1..=1000` (default `20`) and reject larger values with `400 invalid_request_error`.
- Known paths reached with an unsupported method (including `OPTIONS`) return
  `405 invalid_request_error` with an RFC 9110 `Allow` header listing the supported methods.
- Every `/v1` response carries `X-Request-Id`: a supplied non-empty `x-request-id` (trimmed, at
  most 128 bytes) is echoed and recorded only as the `client_request_id` log field, while audit
  and authorization correlation always uses a server-minted `req_...` id.
- Metadata patches use shared `merge_metadata` semantics across resources: a string value
  (including an empty string) upserts the key and only `null` deletes it; omitted keys are
  preserved. This deliberately differs from the upstream environment-metadata prose that
  describes empty-string deletion.
 - Work metadata patches accept at most 16 keys with key length ≤64 and string values ≤512 characters; `null` deletes a key.
 - Work heartbeats clamp client `desired_ttl_seconds` to the server-owned range `5..=300` seconds, including the value persisted and returned in `ttl_seconds`.
 - Send-events batches accept at most 1000 events; larger batches return `400 invalid_request_error` with `events must contain at most 1000 events`.
- `mcp_oauth_validate` is probe-first: a 2xx MCP initialize probe returns `valid` without calling
  the token endpoint; 401/403 triggers refresh when configured, and transport/429/5xx/redirect
  outcomes report `unknown` with scrubbed captures. OAuth refresh persists rotated tokens through a
  database lease and CAS before use; see ADR 0030.
- MCP tool discovery and deferred exposure are bounded and fail-closed (ADR 0053 Phases 1-3):
  unusually large but legitimate MCP servers may be rejected unless deployment limits are raised,
  exceeding limits fails discovery and terminates the session through
  `mcp_connection_failed_error` rather than truncating the catalog or returning an empty list,
  and descriptions are Unicode-sanitized and truncated while tool names are never renamed.
  Transient discovery failures (connection, DNS, transport, and overall discovery timeout) do not
  terminate the session (ADR 0054): the harness emits a non-terminal `session.error` with
  `mcp_connection_failed_error`, `retry_status: {"type": "retrying"}`, and `mcp_server_name` for
  each degraded server, continues the step with the remaining servers, and retries discovery on
  the next step/turn. Incomplete discovery does not persist a new internal exposure baseline
  (a matching existing baseline remains applied; otherwise available eager tools are used).
  Authentication, OAuth definitive refresh, URL/SSRF/credential policy, configuration, malformed
  credential URL, multiple matching credentials, and `MA_MCP_*` discovery limit failures remain
  terminal. No public wire fields or session event types are added.
  Discovery runs from the harness step path on cache misses. Successful discovery is cached per
  workspace/canonical URL/credential binding/token fingerprint with
  `MA_MCP_LIST_CACHE_TTL_SECONDS` (default 60, `0` disables) and global LRU caps
  `MA_MCP_LIST_CACHE_MAX_BYTES` (64 MiB) and `MA_MCP_LIST_CACHE_MAX_ENTRIES` (256); failed
  discovery is not cached, eviction only causes rediscovery, and `tools/list_changed`
  notifications are not subscribed. MCP exposure mode and thresholds are deployment configuration
  only (`MA_MCP_LOAD_MODE`, `MA_MCP_MAX_EAGER_TOOLS`, `MA_MCP_MAX_EAGER_CATALOG_BYTES`,
  `MA_MCP_SERVER_POLICIES_JSON`) and add no fields to the public agents, sessions, tools, or
  events schemas. Under the default `auto` mode, large catalogs are deferred per thread; when any
  server is deferred, the model request and canonical session event stream can contain Runtide's
  internal `search_mcp_tools` and `select_mcp_tools` tools (reserved names, no new session event
  types, only in deferred mode) recorded as canonical `agent.tool_use`/`agent.tool_result` with
  `evaluated_permission: "allow"` when executed and completed `builtin` tool-call rows. A reserved
  meta-tool name invoked on a thread without a deferred exposure plan is recorded with
  `evaluated_permission: "deny"` and returns a fail-closed error result. Active deferred tool
  selection is persisted internally in `harness_mcp_tool_state` in the same commit; agent
  tool/MCP snapshot updates reset it and compaction clears the active set. Calls to inactive
  deferred MCP tools fail closed with an error result instructing the model to call
  `select_mcp_tools` first; active and eager MCP tools keep the existing canonical MCP event and
  permission behavior. Clients consuming session events should tolerate these reserved internal
  tool names.
- Deployment schedules use a strict 5-field POSIX cron parser with IANA timezones: fields are
  separated by ASCII whitespace, values and steps are unsigned ASCII decimal digits (names are
  accepted only for month and day-of-week), and non-ASCII characters (including a BOM) are rejected
  with `400 invalid_request_error`. Archived
  deployments render `status: "active"` with `archived_at` set and empty `upcoming_runs_at`;
  paused deployments keep `status: "paused"`, retain `last_run_at`, and also render empty
  `upcoming_runs_at`. Scheduled anchor timestamps use the application clock for create, update,
  and unpause, and a schedule reference still in the future defers the tick with a warning and a
  `future_reference` summary count. Unpause re-anchors the schedule to the application clock and
  clears `last_run_at` when a schedule exists, so occurrences that came due while paused are not
  replayed on resume. Cron occurrences follow literal wall-clock matching: a local time that does
  not exist during a DST gap produces no occurrence, and a local time repeated during a DST fold
  produces only its first occurrence (the repeated local hour's second real hour has no
  occurrence).
  Background ticks run per server replica and each active scheduled deployment considers at most
  20 occurrences per tick, oldest-first, between its last run (or schedule anchor, else creation
  time) and the tick time. Recovery after downtime is bounded catch-up: due occurrences fire
  oldest-first, and a claim advances `schedule_last_run_at` to the tick time, so when more than 20
  occurrences are pending, the oldest 20 fire in that tick and the remaining pending occurrences
  from that backlog are skipped rather than retried on later ticks. A batch that includes a
  candidate whose deterministic 0-29 second per-occurrence jitter has not elapsed is deferred to a
  later tick instead of advancing past it. Each occurrence is claimed atomically under the
  deployment row lock with the revision and active/archive/schedule guards, then deduplicated on
  its unjittered scheduled time across replicas and restarts; a concurrent schedule replacement
  cannot be overwritten by an older claim cursor. Pending runs older than 300 seconds are swept
  to `unknown_error` and their occurrence is not retried; if a successful session is created
  after its run was swept, finalization links the session and clears the sweep error instead of
  orphaning it. In-progress pending
  runs remain visible in deployment-run lists with null `session_id` and `error` (non-terminal),
  while `GET /v1/deployment_runs/{id}` returns `409 conflict_error` for a pending run younger
  than 300 seconds; an older pending run renders as `unknown_error` (and the sweep records that
  error). Failed scheduled runs record their error and later occurrences in the batch
  continue, except errors other than `session_rate_limited_error`,
  `session_creation_rejected_error`, and `session_creation_transient_error` auto-pause the
  deployment when the revision-guarded update applies and stop the batch, while those three leave
  it active; a concurrent change that makes the auto-pause update miss is counted as an
  `auto_pause_conflicts` tick conflict and retried on a later tick. Transient storage/KMS failures
  during session creation map to `session_creation_transient_error`, log the underlying error,
  and retain a sanitized reason on the run. A stored schedule that can no longer be parsed (for
  example a timezone missing from the runtime tzdata) is surfaced explicitly instead of being
  silently skipped: the deployment is auto-paused with `paused_reason`
  `{"type":"error","error":{"type":"schedule_unreadable_error"}}`, increments the scheduler's
  unreadable counter, and fires no run. `POST /v1/deployments/{id}/run` executes synchronously
  and returns a completed or failed run with HTTP 200; admitted manual runs continue to finalize
  if the client disconnects, and transient finalize failures are retried. Deployment params reject
  `budget` because it is absent from the pinned schema.
- `/v1/models` serves the configured provider profiles (ADR 0057, including its catalog discovery
  amendment): optional per-profile `catalog` blocks decouple discovery from the inference protocol;
  Anthropic catalog passthrough or normalized OpenAI-compatible catalog discovery with candidate
  endpoints, explicit model fallbacks, local pagination, a 5-minute per-provider cache with
  ETag/last-good retention, and a 60-second unsupported-listing marker, selected by default
  provider or the Runtide `provider=<id>` query extension; an unconfigured provider returns a typed
  server error and failures never fabricate an empty list. `anthropic-beta` is optional on Models
  routes for official SDK compatibility.
- Dreams execute through the server background executor (ADR 0062): each tick claims pending or
  lease-expired running dreams in unarchived workspaces with `FOR UPDATE SKIP LOCKED`, a
  `claim_generation` fence, and at most 3 claim attempts (`dream_execution_exhausted` thereafter).
  After claiming a lease and before reading inputs or calling the model, the executor re-checks the
  recorded creator's `view` access to every input under the current isolation profile (an active,
  non-disabled human member, a non-disabled service account, or a null creator over owner-null
  inputs only); a denial fails the dream with `dream_authorization_failed`, zero usage, no output,
  and an `authorization_revoked` `dream_executor` audit in the same fenced transaction. Once the
  check passes, in-flight model work completes under normal lease and cancellation rules. Dream
  executor ticks skip claiming and already claimed work abandons without input reads, model calls,
  or results while the process isolation guard does not confirm a matching database marker; Dreams
  remain pending/running until the guard matches again.
  Inputs are re-validated at execution and read deterministically with bounded truncation
  (missing/archived inputs fail with `dream_input_missing`/`dream_input_archived`). The workspace
  token budget is checked before input reading or model calls (`dream_budget_exceeded`). The model
  is resolved from the dream `model` JSON and called with no tools and 4096 max tokens under the
  existing harness lease TTL, model timeout, and attempt settings; cancellation and lease loss stop
  execution without writing results. Completion creates one new workspace memory store named
  `Dream <dream_id>` (owner pair and `created_by_principal_id` inherited from the Dream, never the
  executor) with a single `/dream.md` memory and version in the same transaction as the
  fenced dream update, then records usage on the dream and in `usage_ledger` (`session_id`
  `sys:v1/dreams`, attempt id `dream_<dream_id>_<claim_generation>`). Empty or >102400-byte output
  fails with `dream_output_empty`/`dream_output_too_large`; model output that finishes with a
  length-limit, content-filter, or error stop reason fails with `dream_output_incomplete` without
  storing the partial document and keeps accumulated usage; provider failure or retry exhaustion
  fails with `dream_model_error` and sanitized bounded messages. `POST /v1/complete` proxies the
  configured provider's legacy completion endpoint and rejects streaming.
- `POST /v1/complete` accounting is an operational extension layered on the provider proxy:
  - Usage comes from the provider response's top-level `usage` object when it has at least one
    valid non-negative integer token count (including nested `cache_creation` buckets). Omitted
    recognized fields are recorded as `0` with the same `TokenUsage::from_json` semantics as the
    harness; the server does not infer or fabricate missing fields. When `usage` is absent or
    malformed, the server estimates `input_tokens` from the request `prompt` and `output_tokens`
    from the response `completion` with the shared text-token estimator, logs a warning containing
    only the fallback status and response key names, and records the estimate. The ledger row has
    no estimated/measured marker; admin cost reports cannot distinguish the two.
  - Rows are written only after the provider response validates and use provider id `anthropic`,
    the response `model` for pricing, the fixed sentinel `session_id` `sys:v1/complete`, and
    `attempt_id` `compl_<workspace id>_<upstream completion id>`. The workspace id keeps identical
    upstream completion ids from different workspaces from colliding under the global
    `usage_ledger.attempt_id` unique constraint. The sentinel is not a real session: it appears as
    its own row in admin `GET /v1/runtide/admin/usage` `by_session`, while `sessions.usage` and
    thread usage remain harness-model-attempt only. Reusing the same upstream completion id within
    one workspace is a no-op via the `usage_ledger.attempt_id` unique constraint. An
    `Idempotency-Key` replay returns the stored response without calling the provider or writing
    another ledger row.
  - The workspace monthly token budget is checked after request validation and before the provider
    call; a reached budget returns `429 rate_limit_error` and skips the provider. Like the harness
    path, enforcement is check-before-call and record-after-response, so concurrent requests can
    slightly overshoot the configured budget. The shared request pipeline stores every non-5xx
    response for 24 hours under an `Idempotency-Key` scoped to the calling Workspace and
    authenticated principal, so a budget `429` is replayed for that key and principal until the
    record expires; retrying after the budget is raised requires a new key. Replays
    preserve the stored status, body, and replay-safe headers (`Retry-After`, `Warning`,
    `Content-Type`, and `anthropic-*`/`runtide-*` response headers); pipeline headers such as
    `x-request-id`, `Cache-Control`, and `Pragma` are regenerated and never replayed.
  - A ledger write failure is logged at error level and the already-produced `200` completion
    response is still returned; the response wire shape is unchanged and never exposes usage.
- Tunnel create ignores caller-supplied domains (the request has no domain field) and assigns a
  globally unique generated domain; revealing or rotating a token on an archived tunnel returns a
  conflict error, archiving a tunnel also archives its certificates, and registering a CA
  certificate checks its X.509 validity window against the server's current UTC time. Tunnel
  support is control-plane only: no connector or data-plane runtime serves MCP traffic through the
  generated `t-*.tunnels...` domains. User-profile enrollment URL creation stores only the token hash and
  24-hour expiry and returns `{base}/user-profiles/enrollment/{token}` using the effective enrollment
  base URL (`MA_ENROLLMENT_BASE_URL`, falling back to the resolved server base URL:
  `MA_SERVER_BASE_URL`, then `MA_BASE_URL` when unset or blank, then the `http://127.0.0.1:8080`
  default). Config loading validates that base URL at startup (rejecting non-http(s) URLs,
  credentials, query, and fragment; the production profile requires https), while the issuance
  handler revalidates the in-memory value as a defense-in-depth guard and returns `500 api_error`
  before generating a token or inserting a row if it is empty or invalid. Runtide serves the
  matching public `GET /user-profiles/enrollment/{token}` (read-only pending context) and
  `POST /user-profiles/enrollment/{token}/complete` (single-use atomic completion with audit). Both
  routes are outside `/v1`, require no API key or beta header, use the shared pre-authentication
  limiter, return `Cache-Control: no-store`, and return the same `404 not_found_error` for unknown,
  malformed, expired, consumed, or archived-Workspace tokens. Completion never mutates profile
  fields or trust grants. Expired or consumed enrollment rows are not pruned automatically by the
  retention job; rows remain until the owning user profile or workspace is deleted (cascade).
- Session-scoped output artifacts are not exposed: there is no `/v1/sessions/{id}/outputs` route,
  no `/mnt/session/outputs` capture/index path, and no such operation in the pinned OpenAPI. Current
  file/artifact surfaces are Files (direct client upload/download), session resources (file mounts
  `/mnt/session/uploads/*` and `read_write` memory mounts whose agent-generated files write back to
  the memory store), session events (content blocks referencing Files via `BlobStore`), and dream
  completion writing a new memory store holding one memory at `/dream.md`.
- Production HTTPS guards reject non-https server public base URL (`MA_SERVER_BASE_URL`),
  enrollment base URL (`MA_ENROLLMENT_BASE_URL`, falling back to the server base URL), OIDC
  issuer/JWKS, Vault address, S3 endpoint, and OTLP endpoint; S3
  plaintext `http` is accepted only for loopback development endpoints. Admin CLI credentials come
  only from `MA_API_KEY`/`--api-key` (no `ANTHROPIC_*` fallback), redirects are disabled, and
  plaintext `http` is accepted only for loopback `MA_BASE_URL` values.
- OIDC subject mappings are workspace-scoped (migration `0021_oidc_principal_workspace_scope.sql`);
  an identity mapping in one workspace never blocks or resolves a login in another workspace.
  Subjects are matched exactly as issued (migration `0068_oidc_subject_exact.sql` preserves
  leading/trailing spaces; candidate/registered subjects are never whitespace-folded), while
  whitespace-only and ASCII-control subjects remain invalid. JWKS ingestion is bounded to 256 KiB
  and 64 usable RS256 keys; transient JWKS failures serve cached keys stale for up to 24 hours,
  and verification with no usable key set returns `503 api_error` with
  `details.error_code = "oidc_unavailable"` instead of an invalid-token `401`.
- GitHub repository hydration is clone/checkout only: branch and commit checkouts are validated
  during worker hydration, and an active token is resolved through the session-token-only
  `/v1/runtide` extension. Authenticated `git push`/`fetch` from inside the sandbox after clone is
  not supported; repository URLs must use HTTPS (the development profile permits HTTP loopback for
  local fixtures).
- `read_write` memory-store write-back happens after each completed tool call and on clean session
  end or graceful work stop. A CAS/path conflict blocks further sync for that mount and is surfaced
  as a tool or final-sync error; read-only mounts reject write/edit tools but are not enforced as an
  OS-level read-only filesystem in the local sandbox.
- Memory `view=basic|full` is supported; memory get/create/update default to `full`, memory list and
  memory-version list routes default to `basic`, and `full` list reads clamp `limit` to at most 20.
  Memory list `depth` and memory-version `session_id`/`api_key_id`/`operation` filters are rejected
  with `400`.
- Proxied container egress trusts the ephemeral per-session CA through the standard client CA
  environment variables `SSL_CERT_FILE`, `GIT_SSL_CAINFO`, `NODE_EXTRA_CA_CERTS`,
  `REQUESTS_CA_BUNDLE`, `CURL_CA_BUNDLE`, and `PIP_CERT` pointing at the read-only
  `/run/runtide/ca.pem`; the container root filesystem is read-only, so the system trust store is
  not modified and clients that ignore these variables still fail TLS verification (ADR 0051).
- Skills content download returns the stored zip built from the uploaded files; files must share a
  top-level directory containing `SKILL.md`.
- Skills list accepts `source=custom` and `source=anthropic`; `source=anthropic` always returns an
  empty collection because Runtide stores only custom skills, and other source values return
  `400 invalid_request_error`.
- Skill responses carry both the pinned-spec field names and the official TypeScript SDK aliases
  (`display_title`/`display_name`, `latest_version`/`latest_version_id`) while the pinned spec and
  SDK versions carry different names (ADR 0012).
- Cloud environments are rejected; only `self_hosted` is supported.
- Official TypeScript, Python, Go, and Java client SDK smokes, Tier 2 C#, Ruby, and PHP client SDK
  smokes (covering `environments`, `agents`, `files`, and `sessions`), and the official Python,
  TypeScript, Go `EnvironmentWorker` + `ant` CLI worker smokes run
  in CI against a local mock model provider, along with the pinned OpenAPI surface and
  dependency/image pin checks (`make spec-check`) and a real MinIO/S3 integration test against the
  MinIO digest pinned in `spec/pins.md`; `v*` tag pushes run the release checks above. The weekly
  and manually dispatched upstream drift workflow reports live SDK/CLI drift and configured
  OpenAPI digest drift (ADR 0032), recording the OpenAPI check as skipped when
  `RUNTIDE_UPSTREAM_OPENAPI_URL` is unconfigured; check the latest workflow run/job summary for
  current drift status rather than assuming pins are current.
- The local subprocess sandbox and local KMS implementation are development-only; the `production`
  deployment profile requires Vault Transit KMS + S3 blobs on the server and `container` or
  `kubernetes` sandbox + an https server URL on the worker, and rejects local providers. The `ma-worker` local sandbox
  confines built-in file tools with descriptor-relative no-follow walks (symlink and path-swap
  escapes are rejected) and executes `bash` in a persistent per-claim shell with process-group
  timeout/cancellation, `restart`, and Gone-until-restart semantics (ADR 0050; sanitized baseline
  environment including `PS1`/`PS2`/`TERM`/`HISTFILE`), but it is not a hardened OS sandbox
  (`LocalProcess` isolation, no read-only mount, resource-limit, or egress enforcement).
  The container provider runs one persistent session container per claimed work item and reuses
  it across `bash` tool calls; containers carry `runtide.managed`, `runtide.worker_id`,
  `runtide.work_id`, and `runtide.claim_generation` labels and are reused only for an exact active
  claim (stale generations are removed, never adopted). Containers run with CPU/memory/PID limits,
  a runtime storage quota (`--storage-opt size=<disk_mb>m`, failing closed if the runtime rejects
  it), read-only mounts, and `none` egress by default (file tools keep the confined host-side
  workspace that is bind-mounted into the container). `proxied` egress adds a per-session internal
  network with DNS pinned to `127.0.0.1`, a host-side ephemeral-CA credential-injecting HTTP(S)
  proxy bound to the network gateway at a fixed port, exact allowlist/SSRF/path checks, and the
  ADR 0042 host firewall acknowledgement; the container receives the proxy URL variables and the
  read-only public CA path through `SSL_CERT_FILE`, `GIT_SSL_CAINFO`, `NODE_EXTRA_CA_CERTS`,
  `REQUESTS_CA_BUNDLE`, `CURL_CA_BUNDLE`, and `PIP_CERT` (ADR 0051), while the root filesystem
  stays read-only and the system trust store is not modified; real upstream credentials stay
  host-side. Bash runs in one long-lived interactive shell process through `docker exec -i` or the
  Docker API exec endpoint with attached stdin (`attach_stdin: true`); each shell records its pid file, and
  timeout, cancellation, exit, restart, or cleanup kills the shell and background jobs through the
  existing kill exec without removing the healthy container. A timeout/cancel/exit/transport loss
  marks the shell gone and subsequent calls are refused until `restart: true`; the container is
  reused across bash calls, while work completion, stop, lease loss, idle reclamation,
  per-worker container caps, and worker shutdown force-remove containers within the bounded
  cleanup timeout. Startup reconciliation removes only this worker's stale labeled containers and
  leaves foreign or unmanaged containers untouched; runtime-unavailable admission and
  reconciliation fail closed with no local-sandbox or unproxied fallback. Registered read-only
  resources are copied to a sealed mirror outside the writable workdir and bind-mounted `ro`, so
  the writable workspace bind never contains sealed inodes. For the default `docker` runtime,
  commands go through the Docker daemon HTTP API via `bollard`, so the worker host needs a
  reachable Docker socket and no CLI; `podman` and absolute-path runtimes invoke that runtime CLI.
  Its capability report and conformance tests cover path confinement, cancellation, persistent
  reuse, orphan/idle/quota cleanup, resource limits, and egress denial. Session containers are
  owned by the worker identity (`MA_WORKER_ID` / `--worker-id`; `--worker-id` wins over env).
  Concurrent live workers must use distinct identities; a stable identity reused by a restarted
  worker lets startup reconciliation remove that worker's stale labeled containers, whereas the
  default random per-process identity (used when unset) is unique live but cannot reconcile
  containers left by a crashed previous process. The Helm chart defaults `MA_WORKER_ID` to the
  pod name via the Downward API and rejects a fixed `worker.workerId` when multiple live replicas
  could share it. Production operators must provide a reachable Docker daemon socket or the
  configured runtime as described in `docs/helm.md`.
  The Kubernetes Pod sandbox provider (`MA_SANDBOX_PROVIDER=kubernetes`) runs one persistent Pod
  per claimed work item in a dedicated namespace with the same claim labels, reuse, orphan/idle/
  quota cleanup, and bounded removal, executing `bash` in one long-lived shell over the Kubernetes
  `pods/exec` WebSocket subresource with `stdin=true` channel-0 client frames and mounting only
  that sandbox's workdir and sealed read-only mirrors by `subPath`
  from a shared PVC or node `hostPath` volume. Pods run as the worker workdir UID/GID with a
  read-only root filesystem, capabilities dropped, `allowPrivilegeEscalation: false`,
  `seccompProfile: RuntimeDefault`, no ServiceAccount token or service links, and a fixed
  environment; each Pod has a matching deny-all `NetworkPolicy`. The provider supports `none`
  egress only (`proxied` is rejected fail-closed), reads the worker ServiceAccount token per
  request from a mounted file, and requires the ADR 0043 deployment acknowledgement for per-Pod
  PID/disk quota and NetworkPolicy enforcement. Offline conformance tests cover the contract,
  lifecycle, Pod/NetworkPolicy hardening, exec framing, timeout/cancellation, and fail-closed
  paths against a fake runtime and local HTTP/WebSocket API double; live target-cluster validation
  (including CNI NetworkPolicy denial and PID/disk quota enforcement) remains the ignored manual
  gate and is not claimed as passed here.
- Workspace-owned tables enforce `workspace_id` and composite parent-child foreign keys via
  migration `0011_workspace_referential_integrity.sql`; legacy rows are accepted through `NOT VALID`
  constraints while new writes are checked. Migrations `0014_rls_and_identity.sql` and
  `0015_operations.sql` enable and force PostgreSQL row-level security on workspace-owned tables
  using `app.workspace_id` set by the server pool hooks. Production deployments must use a
  non-owner, non-BYPASSRLS database role for `MA_DATABASE_URL`; background workers use
  `MA_DATABASE_BACKGROUND_URL` (or the primary URL in development) and must run with a
  privileged/BYPASSRLS role for cross-workspace sweeps. Workspace filters remain required in
  application queries as defense in depth. Deleting a mounted file or memory store clears the
  attachment's parent reference and leaves the resource row with a cleared reference; worker
  hydration skips resources whose file or memory-store reference was cleared instead of failing
  session admission, and the detached row can be removed through the session resource delete route.
  Deleting an environment referenced by a session returns `409`.
