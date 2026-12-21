# ADR 0046: Multimodal Content Projection and Provider Media Contract

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0004](0004-events-and-state.md), [ADR 0012](0012-sdk-compatibility-beta-and-skill-aliases.md), [ADR 0031](0031-security-hardening-for-1.0.md), [ADR 0035](0035-provider-acl-and-harness-model-types.md), [ADR 0039](0039-native-compaction-checkpoints-and-local-runner.md)

## Context

The pinned Managed Agents API accepts `text`, `image`, and `document` content blocks in
`user.message` and `text`, `image`, `document`, and `search_result` blocks in tool results, with
`base64`, `url`, `file`, and document `text` sources. Before this decision, canonical events and
SSE preserved those blocks, but the model boundary could represent only text: `UserContentPart`
had only `Text`, `ToolResultValue` had only `Text` and `Error`, context projection extracted text
only, MCP non-text blocks were JSON-dumped into text, and compaction/ACP/budgeting only saw text.
Callers received a successful event response while the model never saw the attached content.

The pinned `opencode-ai` Anthropic adapter already carries `MediaPart`, `MediaAsset`,
`MediaSource` (`Bytes`, `Base64`, `Url`, `Ref`), document metadata through Anthropic native
metadata (`title`, `context`, `citations`), and rich `ToolResultContentPart` values. The gap was
Runtide's internal contract, projection, materialization, and validation rather than the provider
transport. Media also crosses cache stability, workspace isolation, file storage, URL policy, and
bounded-resource concerns that must be fixed explicitly rather than left to provider failures.

## Decision

### 1. Canonical wire and validation boundary

- The public wire shapes stay exactly as pinned in `spec/anthropic/openapi.json`: `image` blocks
  have `type` and `source`; `document` blocks have `type`, `source`, nullable `title`, and nullable
  `context`; sources remain `base64` (`data`, `media_type`), `url` (`url`), `file` (`file_id`), and
  document-only `text` (`data`, `media_type = text/plain`).
- Canonical `user.message`, `user.tool_result`, `user.custom_tool_result`, and generated
  `agent.tool_result`/`agent.mcp_tool_result` events store accepted blocks verbatim in original
  order. Event listing and SSE echoes never include projection placeholders, resolved file bytes,
  or provider metadata.
- `ma-api` validates media at the HTTP boundary and returns `400 invalid_request_error` on:
  - empty or malformed base64 data (standard or URL-safe alphabet, with optional padding);
  - image `media_type` outside `image/png`, `image/jpeg` (`image/jpg` normalizes to
    `image/jpeg`), `image/gif`, and `image/webp`;
  - document base64 `media_type` outside `application/pdf` and `text/plain`;
  - document `text` source `data` empty or `media_type` other than `text/plain`;
  - URLs that are not absolute credential-free `http`/`https` URLs or exceed 4096 bytes;
  - `file_id` values longer than 128 bytes;
  - decoded image sources over 5 MiB, decoded document sources over 32 MiB, total decoded media in
    one content array over 32 MiB, or more than 100 image/document blocks in one content array.
- These limits are documented in `docs/compatibility.md`. Text-only requests and previously valid
  image/document shapes within these bounds keep their wire fields and bytes unchanged.

### 2. Harness model and projection contract

- `ma_harness::model` owns `UserContentPart::{Text, Image, Document}`, `MediaSource::{Base64,
  Url, File, Text}`, `ImagePart`, `DocumentPart` (optional `title`, `context`, `citations`, cache,
  and native metadata), and `ToolResultValue::{Text, Error, Content}`. The existing `Text` and
  `Error` tool-result shapes and assistant `provider_state` serialization stay byte-compatible;
  older text-only rows deserialize unchanged. Rich tool results serialize as
  `{"type":"content","content":[...]}` with text/image/document parts in order.
- `events.rs`, `context/projection.rs`, and context derivation use one ordered content projector.
  Text, image, and document parts keep their original order; `search_result` blocks become text.
  Unknown, malformed, or unsupported stored blocks become deterministic short text placeholders
  (for example `[unsupported content block: <type>]`, `[image unavailable: invalid base64]`),
  never JSON dumps.
- A user message or rich tool result that contains only media receives a deterministic text
  placeholder before the media (`(see attached image)`, `(see attached document)`, or
  `(see attached content)`), ensuring the provider always receives a legal text-plus-media shape.
- Workspace file sources are resolved per native driver step before model request assembly through
  `HarnessHost::resolve_media_file`; the server host reads `files` with the authenticated
  workspace filter and loads bytes from `BlobStore`, then inline-encodes base64. Resolution is not
  cached across driver steps. Missing, unreadable, oversized, or cross-workspace files become
  explicit placeholders such as `[image: file <id> unavailable]`; raw file ids are never sent to
  the provider as resolvable media sources. Hosts without a blob store (embedded local runner and
  ACP replay) use the same placeholders.
- Tool results preserve rich content: `user.tool_result` events containing image/document blocks
  are materialized into canonical `agent.tool_result` events in original order, while text-only
  results keep the legacy joined-text canonical shape. `user.custom_tool_result` remains its own
  canonical event and is consumed directly by projection without generating a separate
  `agent.tool_result`. Projection keeps ordered rich parts for successful results. Error tool
  results degrade media to deterministic text placeholders while preserving `is_error`, because
  provider error tool results do not accept media. Text parts are truncated at the existing 64 KiB
  projection bound; image/document payloads are never truncated or rewritten. MCP
  `ContentBlock::Image` and embedded image resources map to real canonical image blocks (validated
  and per-image size-checked), subject to a per-result budget of 100 image blocks and 32 MiB
  decoded bytes matching the API's per-content limits; images beyond the budget become
  `[MCP image omitted: media limit exceeded]`. Audio, resource links, non-image binary resources,
  and unknown MCP blocks become short text placeholders, while `structured_content` keeps its
  existing no-content JSON fallback.
- Budgeting charges fixed estimates per media part (`IMAGE_TOKEN_ESTIMATE = 1600`,
  `DOCUMENT_TOKEN_ESTIMATE = 2000`) rather than counting base64 as text; the estimates are fixed
  constants and are not derived from base64 byte size. Compaction transcripts and ACP prompts
  render deterministic media placeholders (`[image omitted: <media_type>]`,
  `[document omitted: <media_type>]`) and never include base64 payloads.
- Text-only projection bytes, message ordering, and prompt-cache prefixes remain unchanged.
  Appending media to later turns does not alter earlier message bytes; cache breakpoints may land
  on the last media content part of a user message.

### 3. Provider media contract

- `ma-provider` maps user `ImagePart`/`DocumentPart` to `opencode_ai::schema::messages::MediaPart`
  and `MediaAsset`/`MediaSource`: base64 sources stay base64, document text sources encode to
  `text/plain` base64 for the SDK's text-document lowering, HTTP(S) URLs map to provider URL
  sources (images and PDF documents), and document `title`, `context`, and `citations` are passed
  through `opencode-ai`'s Anthropic native metadata options.
- Rich tool results map to `opencode_ai::schema::tools::ToolResultContentPart::{Text, File}` in
  order. Tool-result document titles pass through the SDK's filename/title path; context and
  citations, which the SDK's tool-result file part cannot carry natively, are emitted as explicit
  deterministic text annotations (`[document context: ...]`,
  `[document citations enabled|disabled]`) rather than silently dropped.
- Media capability checks use `Model::modalities()` when the pinned provider supplies modalities:
  a model that does not declare image or document input receives explicit text placeholders for
  the unsupported kind. When no modalities metadata is available, the Anthropic Messages adapter
  relies on protocol lowering. Unsupported media types, malformed base64, oversized payloads,
  oversized/unsupported URLs, invalid citations, and unresolved file sources degrade to explicit
  `[image omitted: ...]` / `[document omitted: ...]` / unavailable text placeholders; no invalid
  media block is silently dropped or forwarded. Valid URL sources inside tool results are emitted
  as SDK tool-result file URI parts; whether the upstream provider/API accepts URL media there
  depends on provider support and is not verified against a live Anthropic API in offline tests.
  An upstream rejection surfaces as an explicit request failure rather than client-side silent
  rewriting.
- Media parts keep cache hints; `cache_control` can be attached to an image/document content block
  when that block is the selected cache boundary.

### 4. Security and resource boundaries

- Runtide does not fetch media URLs itself. URL sources are validated as absolute credential-free
  `http`/`https` URLs and forwarded to the configured provider, which evaluates them under its own
  fetch policy; no new server-side outbound fetch path or SSRF bypass is introduced.
- Workspace isolation is enforced at resolution time: file media is looked up with
  `Store::get_file(workspace_id, file_id)` and the blob key is only used after a workspace-scoped
  row hit. Cross-workspace ids are indistinguishable from missing files and become placeholders.
- Explicit size, count, and URL-length bounds limit base64, MCP image, and file-resolution work;
  base64 is validated without decoding into memory during projection. The API's 100-block and
  32 MiB platform limits apply to a single content array; they do not bound media accumulated
  across multi-turn history or generated MCP media outside a single MCP result's budget, and an
  aggregate request exceeding provider limits may be explicitly rejected by the provider.

## Consequences

- Bearer-model input in `user.message` and tool results now reaches the Anthropic model as real
  image/document blocks instead of disappearing, while canonical event history remains lossless
  and replayable.
- Text-only behavior, persisted text-only tool results, and existing provider replay state remain
  compatible; no database migration or public wire field change is introduced.
- File-backed media depends on the server host being wired with `BlobStore`; embedded/local hosts
  and ACP replay intentionally render deterministic placeholders.
- Tool-result documents cannot carry provider-native citation configuration through the pinned
  `opencode-ai` schema; their context/citations are preserved as explicit text annotations.
- Docs updated: `docs/architecture.md`, `docs/compatibility.md`, and `docs/design/ma-harness.md`.

## Rejected alternatives

- **Serialize media blocks as JSON text** (the previous MCP behavior): preserves bytes for humans
  but does not deliver images/documents to the model and wastes context on base64 text.
- **Silently drop or truncate media**: violates caller intent and makes delivered prompts
  non-reproducible from the event log; explicit deterministic placeholders keep the session
  recoverable and auditable.
- **Pass workspace `file_id` through as an Anthropic file source**: leaks an internal identifier
  that the provider cannot resolve and breaks workspace-scoped file semantics.
- **Fetch media URLs in `ma-server` directly**: would require a new SSRF/DNS-pinning/egress policy
  surface and duplicate the provider's URL handling.
- **Change public document blocks to add fields**: pinned schemas use
  `additionalProperties: false`; title/context remain the public wire fields and citations stay
  internal/provider metadata.
