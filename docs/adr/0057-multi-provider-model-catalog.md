# ADR 0057: Multi-provider model catalog

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0002](0002-wire-contract-and-conventions.md), [ADR 0029](0029-deployments-and-models-api.md), [ADR 0035](0035-model-provider-adapter-contract.md)
- **Amends**: [ADR 0029](0029-deployments-and-models-api.md) (the Models proxy may select among multiple configured provider profiles with typed protocol adapters, explicit model fallbacks, normalized response shaping, local pagination, and in-process caching; the accepted decision body is unchanged)

## Context

ADR 0029 defined `/v1/models` and `/v1/models/{model_id}` as a thin proxy to one
Anthropic-compatible provider configured through `MA_MODEL_PROVIDER`, `MA_ANTHROPIC_API_KEY`, and
`MA_ANTHROPIC_BASE_URL`. Deploying several gateways or a non-Anthropic OpenAI-compatible catalog
therefore required reconfiguring the server or could not list models at all.

Provider catalogs differ in more than authentication: Anthropic exposes a cursor-paginated
`/v1/models` envelope with `ModelInfo` objects, while OpenAI-compatible providers commonly expose
`/models` (under a `/v1` prefix) as `data[]`, `models[]`, or a `models` map keyed by model id, and
may return integer creation timestamps or no release date. Some providers also do not implement a
models endpoint at all. Operators still need the pinned public Models API to stay compatible with
official Anthropic SDKs, which means the response envelope, `ModelInfo` required fields, and the
single-segment `/v1/models/{model_id}` retrieve path are fixed.

## Decision

### 1. Provider profiles

1. `MA_MODEL_PROVIDERS_JSON` configures a JSON array of model provider profiles. Each profile has:
   - `id` (required, unique, non-empty, `[A-Za-z0-9._-]+`, no `/`, and not consisting only of
     `.` characters),
   - `protocol` (required: `anthropic` or `openai-compatible`; `openai` is accepted as an alias),
   - `base_url` (optional; default `https://api.anthropic.com` for `anthropic` and
     `https://api.openai.com/v1` for `openai-compatible`; validated with the existing outbound URL
     rules—no credentials, query, or fragment; production requires https; development plaintext
     http is limited to loopback),
   - `api_key` and `api_key_env` (mutually exclusive; `api_key_env` is resolved while loading
     configuration and a missing or empty referenced value is a configuration error; when neither
     is set the profile is anonymous and sends no auth header),
   - `list_models` (optional boolean, default `true`; `false` requires a non-empty `models` list),
   - `models` (optional list of non-empty single-segment model ids used as an explicit catalog or
     fallback; duplicates are removed).
2. `MA_MODEL_PROVIDER` (default `anthropic`) selects the default provider. The selected id must
   exist in the final profiles; otherwise configuration loading fails without echoing secrets.
3. When `MA_MODEL_PROVIDERS_JSON` is unset, legacy `MA_MODEL_PROVIDER`,
   `MA_ANTHROPIC_API_KEY`/`ANTHROPIC_API_KEY`, and
   `MA_ANTHROPIC_BASE_URL`/`ANTHROPIC_BASE_URL` behavior is preserved by constructing one
   `anthropic` profile with native listing enabled. Legacy missing-key failures keep their existing
   typed behavior.
4. `ma-server` builds one `ProviderConfig` from the loaded profiles and injects it into both the
   harness `ProviderRouter` and `AppState.models`, so model catalog and inference resolve the same
   configuration. Provider profile debug output redacts API keys.

### 2. Protocol adapters and explicit fallback

1. The `anthropic` adapter uses the native Anthropic Models API when `list_models=true`: it
   forwards `before_id`, `after_id`, `limit`, and `beta=true`, sends `x-api-key` and
   `anthropic-version` when configured, validates the cursor envelope, and returns the provider
   response unchanged. When `list_models=false`, or when the native endpoint returns `404`, `405`,
   or `501` and the profile carries explicit `models`, Runtide serves the explicit catalog through
   the normalization and local pagination rules below. Authentication (`401`/`403`), rate limit
   (`429`), server (`5xx`), network, timeout, redirect, oversized, and malformed-response failures
   never silently fall back.
2. The `openai-compatible` adapter normalizes the base URL (trimming trailing `/`; appending
   `/models` when the path already ends in `/v1`, otherwise `/v1/models`) and lists models when
   `list_models=true`. It sends `Accept: application/json` and `Authorization: Bearer <key>` only
   when an API key is configured, and accepts standard `data[]`, `models[]`, and `models` maps
   (object or `null` values). When `list_models=false`, or when the native endpoint returns `404`,
   `405`, or `501` and explicit `models` are configured, the explicit catalog is served. For
   listing, an unsupported listing endpoint without explicit models returns
   `NotFound("model provider does not support listing models")`. Other failures return typed errors
   and never fabricate an empty list.
3. Retrieval follows the same adapter rules. Native Anthropic `GET /v1/models/{model_id}` responses
   pass through unchanged; native `404`, `405`, or `501` with explicit `models` falls back to the
   explicit catalog, and without explicit models returns `NotFound("model not found")` (the
   `openai-compatible` retrieve path likewise returns `NotFound("model not found")` when its native
   listing endpoint is unsupported and no explicit models are configured). Normalized catalogs
   resolve the single-segment path id locally and return `NotFound("model not found")` when absent.
4. Intentional status classification change: previously the legacy Anthropic Models client mapped
   upstream `405` and `501` responses to `Api("model provider returned an unexpected response")`,
   while `404` mapped to `NotFound` (`model provider does not support listing models` for list,
   `model not found` for retrieve). Upstream `404`, `405`, and `501` are now classified uniformly
   as an unsupported native endpoint: explicit `models` fall back locally, and otherwise list and
   retrieve return the route-specific `NotFound` messages above. This intentionally changes `405`
   and `501` from `Api` to `NotFound`; authentication, permission, rate limit, server, network,
   timeout, redirect, oversized, and malformed failures remain non-fallback errors.
5. Runtide never guesses an unknown provider response shape and never uses a local static catalog
   as its sole source or as a claim about live provider availability. Explicit `models` are
   operator-declared fallbacks, not invented availability.

### 3. Public Models API extension

1. `GET /v1/models` and `GET /v1/models/{model_id}` keep the pinned OpenAPI response shape, the
   single-segment `model_id` path, the `{data, first_id, last_id, has_more}` envelope, and optional
   `beta=true` behavior. Model ids remain provider-local raw ids without aggregated provider
   prefixes.
2. Runtide adds an optional documented query parameter `provider=<id>` selecting a configured
   profile for either route. An empty or duplicate `provider` value returns `400`; an unknown
   provider returns `404 not_found_error` with message `model provider not found`; omitted
   `provider` uses the configured default provider. Other unknown query parameters remain `400`.
   No public JSON field or path is added.
3. This query parameter is a compatibility delta recorded in `docs/compatibility.md`.

### 4. Normalization

Every normalized `ModelInfo` contains exactly the pinned required fields: `id`, `type: "model"`,
`display_name`, `created_at`, `max_input_tokens`, `max_tokens`, and `capabilities`. Rules:

- Accepted OpenAI-compatible list shapes are `data[]`, `models[]`, and `models` maps; when a
  response carries both `data` and `models`, `data` takes precedence.
- `id` preserves the provider-local id and must be a non-empty single segment without `/`;
  invalid entries fail the response with
  `Api("model provider returned an invalid model list")`.
- `display_name` uses a non-empty provider `display_name` or `name`, otherwise the id.
- `created_at` preserves a valid RFC3339 `created_at` or `created` string; otherwise (including
  OpenAI integer `created`) it is the epoch sentinel `1970-01-01T00:00:00Z`.
- `max_input_tokens`, `max_tokens`, and `capabilities` are `null` because non-Anthropic providers do
  not report Anthropic metadata; Runtide does not fabricate values.
- When `beta=true`, each normalized model also includes `allowed_fallback_models: null`; when
  `beta` is false the field is omitted.

### 5. Pagination, caching, limits, and errors

1. Anthropic native passthrough pagination is unchanged. Normalized catalogs are sorted by id
   ascending with duplicates removed and paginated locally using `before_id`/`after_id` cursors,
   `limit` (`1..=1000`, default `20`), and `has_more`; unknown cursors return
   `InvalidRequest`, and empty pages report `first_id: null` and `last_id: null`.
2. Runtide caches successful normalized catalogs in process for 5 minutes, partitioned by provider
   id, bounded to a small fixed number of entries, and returning clones. Failures never overwrite
   cached entries. Anthropic native passthrough responses are not cached.
3. Each Models list/get upstream request has a 10-second total timeout, a 2 MiB response body
   limit enforced while streaming, and disabled redirects. Errors are typed through `ModelsError`
   with fixed phrases and never include API keys, provider base URLs, or upstream bodies.

### 6. Scope boundaries

- This ADR covers model catalog discovery, provider profiles, and the public Models API. It does
  not enable OpenAI-compatible inference (`/v1/messages` or streaming); that requires a later ADR.
- `ProviderRouter` resolves multiple Anthropic-protocol profiles by configured id prefix (using
  each profile's base URL and key). OpenAI-compatible profiles fail inference with a typed
  configuration failure explaining that protocol inference is not enabled.
- `POST /v1/complete` keeps legacy Anthropic default-provider semantics and does not route through
  OpenAI-compatible profiles.

### 7. Rejected alternatives

- **A local static catalog as the sole source.** Rejected: it drifts from the configured provider
  and invents availability and metadata.
- **Hard-coded provider-only environment variables** (for example only `MA_OPENAI_API_KEY` and
  `MA_OPENAI_BASE_URL`). Rejected: it does not scale to multiple endpoints of the same protocol;
  `api_key_env` lets deployments name their own secret variables while configuration stays typed.
- **Passing OpenAI raw responses through to clients.** Rejected: official Anthropic SDKs require
  pinned `ModelInfo` fields and the `{data, first_id, last_id, has_more}` envelope.
- **Aggregated provider-prefixed public model ids.** Rejected: it breaks the pinned single-segment
  `/v1/models/{model_id}` retrieve path and official SDK clients.
- **Reusing the `opencode-ai` bundled catalog.** Rejected: it is a static catalog, not the
  configured provider's live list, and does not carry provider endpoint credentials.
- **Automatically guessing unknown provider response formats.** Rejected: ambiguous parsing can
  silently fabricate or mislabel models; supported shapes are explicit and malformed lists fail.

## Consequences

- Operators can configure multiple Anthropic-compatible gateways and OpenAI-compatible model
  catalogs over `MA_MODEL_PROVIDERS_JSON`, while existing single-provider deployments continue to
  work unchanged.
- Public Models API responses for normalized providers are deterministic and pinned-compatible,
  but carry `null` Anthropic-only metadata (`max_tokens`, `capabilities`) and an epoch sentinel when
  a provider omits release dates.
- Anthropic-protocol inference can route to multiple configured profiles; OpenAI-compatible
  profiles remain catalog-only until a later ADR defines inference translation.
- `docs/compatibility.md` records the `provider` query extension, the normalized field rules, and
  the unsupported-endpoint `405`/`501` classification change.

## Amendment: catalog discovery decoupling and layered fallback (2026-12-22)

This section amends the accepted decision above without rewriting its history. Where it conflicts
with sections 1, 2, 4, or 5 above, this amendment governs. It does not change the public Models API
wire shape, the `provider=<id>` extension, route-specific `404`/`405`/`501` classification, or the
set of enabled inference protocols.

### A1. Context and reference survey

The original profile model coupled catalog discovery to the profile's inference protocol. Some
vendors expose an Anthropic-compatible Messages endpoint for inference but do not implement an
Anthropic Models API at that base URL, while exposing a standard OpenAI-compatible model listing
on another base URL (or on a `/v1` prefix). Hand-maintained static `models` lists then drift from
the provider's actual availability and can advertise identifiers that do not exist.

A survey of 17 open-source agent and CLI repositories found the same mainstream pattern: a
provider catalog is a separate concern from the inference protocol, discovery uses the provider's
native listing endpoint, successful results are cached with a TTL (often with ETag revalidation or
last-good retention), and an explicit static catalog is only the final fallback. None of the
surveyed implementations relied on a third-party CDN as the default source of truth.

### A2. Catalog profile block

1. Each `MA_MODEL_PROVIDERS_JSON` profile accepts an optional `catalog` object:
   - `protocol` (required within `catalog`: `anthropic` or `openai-compatible`; `openai` alias),
   - `base_url` (optional; inherits the profile `base_url` when omitted; validated by the same
     outbound URL policy and production https rule as profile base URLs),
   - `api_key` and `api_key_env` (mutually exclusive; resolved at config load; when both are
     omitted the catalog inherits the profile `api_key`, including `None` for anonymous profiles),
   - `list_models` (optional; inherits the profile `list_models` when omitted),
   - `path` (optional; openai-compatible catalogs only; must start with `/`, must not contain
     query, fragment, whitespace, control characters, empty path segments, or `.`/`..` segments;
     overrides automatic candidate paths).
2. Profile-level `protocol`, `base_url`, `api_key`/`api_key_env`, `list_models`, and `models`
   retain their existing meaning: they drive inference and the default discovery settings, and
   `models` remains the explicit operator-declared fallback catalog. Profiles without `catalog`
   behave exactly as before. Legacy `MA_MODEL_PROVIDER`/`MA_ANTHROPIC_*` configuration and
   `MA_MODEL_PROVIDERS_JSON` entries without `catalog` remain backward compatible.
3. A profile may therefore declare `protocol: "anthropic"` for Anthropic Messages inference while
   setting `catalog.protocol: "openai-compatible"` and a catalog-specific `base_url` for model
   discovery. Discovery uses the catalog protocol, base URL, key, flag, and optional path; the
   router and Models API retrieve fallback still use the profile's top-level inference fields only
   where applicable.

### A3. Two protocol dimensions and vendor/protocol matrix

Catalog protocol and inference protocol are independent:

1. **Catalog protocol** selects how the Models API obtains its list:
   - `anthropic`: native Anthropic Models API passthrough (`GET .../v1/models`,
     `GET .../v1/models/{model_id}`) with existing cursor/limit/`beta=true` forwarding and
     unchanged native envelopes.
   - `openai-compatible`: provider-native discovery of `GET /models` under the normalized base
     URL, regardless of how inference is performed. This catalog protocol uses the standard
     OpenAI-compatible `GET /v1/models` style listing; it is unrelated to choosing between
     OpenAI Responses and Chat Completions for inference.
2. **Inference protocol** in this repository remains limited to `anthropic` (Anthropic Messages,
   including Anthropic-compatible gateways) through `ProviderRouter`; `openai-compatible` profiles
   remain catalog-only and reject inference with a non-retryable configuration failure.
   `POST /v1/complete` remains legacy Anthropic default-provider only.
3. Vendor/protocol support matrix:

   | Vendor family | Catalog discovery | Inference |
   | --- | --- | --- |
   | Anthropic native | `anthropic` native Models API | Anthropic Messages (`protocol: anthropic`) |
   | Anthropic-compatible gateways | `anthropic` native Models API, or `openai-compatible` catalog when the gateway exposes a standard models endpoint | Anthropic Messages |
   | OpenAI-compatible providers, gateways, and self-hosted servers (OpenAI, OpenRouter, Ollama, vLLM, custom gateways, etc.) | `openai-compatible` standard models discovery through configuration only | Not enabled in this task. Planned OpenAI-native inference uses the OpenAI Responses API (`POST /v1/responses`; the pinned `opencode-ai` dependency exposes Responses protocol support) as the primary target; Chat Completions-only gateways will be a separate compatibility profile (for example `openai-chat`) in later work. |
   | Other native APIs (Gemini, Bedrock, Vertex, and similar) | Not implemented (future native adapters) | Not implemented (future native adapters) |

   The `openai-compatible` catalog protocol must not be read as OpenAI inference support, and the
   Models API does not expose any vendor-specific inference field or route.

### A4. Layered discovery and fallback chain

Catalog resolution evaluates layers in this order:

1. **Live provider-native discovery.** With `list_models=true`, the `anthropic` catalog adapter
   queries its native endpoint as above. The `openai-compatible` catalog adapter normalizes the
   base URL by trimming whitespace and trailing `/`, then:
   - if `catalog.path` is configured, queries exactly `{base}{path}`;
   - otherwise, when the normalized base path ends in `/v1`, queries `{base}/models`;
   - otherwise tries `{base}/v1/models` first and `{base}/models` second.
   It sends `Accept: application/json` and `Authorization: Bearer <key>` only when a key is
   configured. It continues to the next candidate only on `404`, `405`, or `501`; all other
   failures stop discovery immediately.
2. **Successful catalog cache.** A successful non-empty discovered normalized catalog is cached in
   process for 5 minutes per provider id in a bounded entry table. A fresh cache entry serves list and get
   without upstream traffic. Native Anthropic passthrough responses are not cached.
3. **Last-good revalidation.** The last successful normalized catalog is retained after TTL expiry
   (not overwritten by failures or empty lists) and is revalidated with `If-None-Match` when an
   `ETag` was captured; `304 Not Modified` refreshes the TTL and returns the last-good catalog.
   On a successful empty catalog response, the last-good catalog is retained and served when one
   exists; without a last-good entry, an empty normalized envelope is returned. No model id is
   fabricated.
4. **Explicit `models` fallback.** Top-level `models` is used only when `list_models=false` (or
   the catalog's inherited effective `list_models=false`) or when all native candidates return
   unsupported statuses (`404`/`405`/`501`). It is served through normalization and local
   pagination and does not overwrite a discovered last-good cache entry. Without explicit models,
   unsupported endpoints retain route-specific `NotFound` messages. When native list discovery
   returns `404`/`405`/`501` for every candidate, the provider's catalog listing is marked
   unsupported for a bounded 60-second TTL in a bounded per-provider marker table kept separate
   from the discovered catalog cache. Single-resource retrieve requests never set this marker:
   Anthropic native retrieve `404`/`405`/`501` (for example a missing model), and an
   OpenAI-compatible candidate chain triggered by retrieve, follow the retrieve fallback rules
   without marking the provider unsupported. Within that TTL, list and get requests skip upstream
   discovery and serve explicit `models` directly (or the route-specific `NotFound` without
   explicit models). The marker never overwrites a discovered last-good catalog and is cleared by
   a successful list discovery or revalidation.
5. **No silent fallback on failures.** Authentication (`401`/`403`), rate limit (`429`), server
   (`5xx`), network, timeout, redirect, oversized, and malformed-response failures return typed
   errors. They never fall back to explicit models, continue to another candidate, overwrite the
   last-good cache entry, or set an unsupported marker.
6. Accepted OpenAI-compatible response shapes remain `data[]` (preferred when both `data` and
   `models` appear), `models[]`, and `models` maps. Map values may be objects, strings (used as
   the display name; blank strings fall back to the id), or `null`; other value types or invalid
   ids fail with `model provider returned an invalid model list`.

### A5. Why not default to a models.dev CDN

Runtide does not fetch a shared third-party catalog (for example models.dev) by default:
- it would add an external runtime dependency and privacy/egress surface outside the operator's
  configured provider policy, while the server already enforces strict outbound URL rules;
- a public registry can drift from the provider the deployment actually calls and cannot carry
  provider endpoint credentials or private/custom deployments;
- production deployments may be offline or restrict external HTTPS destinations, and the pinned
  public Models API must only report models the configured provider serves;
- provider-native discovery plus an explicit `models` fallback keeps operator configuration
  authoritative. A future optional registry import would require its own decision and is not a
  default source of truth.

Security and compatibility constraints from section 5 continue to apply to discovery: a 10-second
per-request timeout (each candidate request is bounded independently, so the automatic
two-candidate OpenAI-compatible chain can take up to about 20 seconds in the worst case before
explicit fallback), a 2 MiB streamed response cap, redirects disabled, fixed typed error phrases,
catalog base URL validation, and API key redaction in profile debug output, config reports, and
errors. Profile and catalog API keys are never returned on the public wire.

### A6. Verification scope

Unit and mock-HTTP coverage includes cross-protocol catalog overrides (Anthropic inference profile
with OpenAI-compatible catalog and the reverse), base URL candidate continuation on
`404`/`405`/`501`, no continuation or explicit fallback on authentication failures, `data[]` /
`models[]` / object-string-null map normalization, explicit `path`/key overrides, `list_models=false`
explicit fallback, ETag `304` revalidation, empty-list last-good retention, cache invalidation
rules, unsupported-endpoint negative-cache repeat-request counts and TTL expiry, timeout/body-limit/
redirect bounds, and key/URL leak checks. Config tests cover inheritance, mutual exclusion, invalid
protocols/URLs/paths, production https enforcement, legacy compatibility, and report redaction.
Handler tests continue to verify the pinned Models envelope and `provider=<id>` query behavior.
Database integration tests are unaffected by this amendment.
