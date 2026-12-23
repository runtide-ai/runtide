# ADR 0059: Optional Runtide thinking-content extension events

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0001](0001-official-worker-compatibility.md), [ADR 0002](0002-wire-contract-and-conventions.md), [ADR 0004](0004-events-and-state.md), [ADR 0045](0045-multiagent-coordinator-and-subagent-threads.md), [ADR 0046](0046-multimodal-content-projection.md), [ADR 0055](0055-worker-result-flush-and-reclaim-fencing.md), [`docs/compatibility.md`](../compatibility.md), [`docs/design/ma-harness.md`](../design/ma-harness.md)

## Context

Claude Managed Agents defines `agent.thinking` as a progress signal, not a content carrier. Its
canonical event carries only the base fields `type`, `id`, and `processed_at`; its SSE preview
contract is start-only (`event_start` with `event.type = "agent.thinking"`), with no content
deltas. Runtide must preserve that official contract for default deployments and for every harness
driver.

Some operators nevertheless need readable provider reasoning text for display, audit, or
troubleshooting without changing the default Claude Managed Agents compatibility contract,
without forwarding opaque provider state, and without putting reasoning back into model context.

This extension has to fit the existing model and event pipeline:

- model streams are normalized into provider-neutral `AssistantContentPart::Reasoning` parts.
  A reasoning part may contain readable `text`, plus `encrypted`, `cache`, `native`, signatures,
  redacted/opaque blocks, or provider-native metadata that must never become display text;
- canonical session events are append-only and carry base fields `type`, `id`, and `processed_at`;
- SSE preview frames are ephemeral, local, lossy, and limited to the existing `event_start` and
  `event_delta` frame names;
- `native@1` currently emits the official `agent.thinking` preview as start-only, while the ACP
  mapper currently also emits `event_delta` frames under `agent.thinking`. This ADR requires all
  drivers to honor the official start-only preview contract; readable content belongs only to the
  opt-in extension;
- retried or failed model attempts may produce preview frames but must not write speculative
  thinking content into the canonical event log.

This decision defines one optional, server-owned extension event and preview contract. It does
not add provider adapters, change the official event schema, or change the Environment Worker
protocol.

## Decision

### 1. Runtime switch and attempt policy

- Server configuration `MA_THINKING_CONTENT_ENABLED` (boolean, default `false`) is the
  deployment-default enablement (`default_enabled`). Server configuration
  `MA_THINKING_CONTENT_MAX_BYTES` (integer, default `65536`; valid range `1024..=1048576`) bounds
  persisted and previewed readable thinking text for the deployment.
- Add a workspace-scoped Runtide extension API override backed by the
  `workspace_thinking_content` table (`workspace_id` primary key referencing `workspaces`,
  `enabled boolean NOT NULL`, `updated_at timestamptz NOT NULL DEFAULT now()`, workspace RLS).
  An absent row means the workspace follows `MA_THINKING_CONTENT_ENABLED`.
  - `GET /v1/runtide/thinking-content` requires `workspace_read` and returns
    `{"type":"thinking_content_setting","enabled":bool,"default_enabled":bool,"overridden":bool,"max_bytes":int}`,
    where `enabled` is the workspace's effective value, `default_enabled` is the server
    configuration, `overridden` reports an explicit workspace row, and `max_bytes` is
    `MA_THINKING_CONTENT_MAX_BYTES`.
  - `PUT /v1/runtide/thinking-content` requires `workspace_write`, accepts
    `{"enabled": bool}` with unknown fields rejected (`deny_unknown_fields`; invalid bodies
    return the standard `400 invalid_request_error` envelope), upserts the workspace row with an
    audit record, and returns the same shape.
  - The route is a Runtide extension, not part of the Claude Managed Agents wire contract,
    OpenAPI schema, or worker protocol. It is not an admin route, follows the normal `/v1`
    Managed Agents beta-header requirement, accepts workspace API keys and OIDC principals with
    the required scopes/roles, and denies session and environment keys.
  - There is no per-session, per-agent, per-request, or model-request-field override.
- Configuration and overrides are read only at the server/control-plane boundary. Before each
  harness model step constructs its host, the server resolves the workspace override and builds
  one immutable `ThinkingContentPolicy { enabled, max_bytes }` snapshot with
  `enabled = override.unwrap_or(default_enabled)` and the deployment `max_bytes`, passing that
  snapshot to the host for preview emission and to the canonical model-output commit. A toggle
  applies to the next model step; the current attempt keeps its snapshot and persisted events
  are immutable. `ma-harness` and `ma-provider` do not read environment variables.
- When disabled, no `runtide.thinking` canonical events or preview frames are emitted. Existing
  official `agent.thinking` behavior and schemas are unchanged.
- Enabling the switch at the deployment or workspace level is an explicit operator/workspace
  acceptance that this deployment exposes an extension event surface and persists sensitive
  reasoning text.

### 2. Canonical extension event and commit semantics

- Do not change official `agent.thinking` and do not emit content deltas for it.
- Emit one persisted server-generated event per **completed readable reasoning block** in a
  **successfully completed model step**, in reasoning-block order:

```json
{
  "type": "runtide.thinking",
  "id": "sevt_...",
  "processed_at": "2026-01-01T00:00:00.000Z",
  "text": "Readable provider reasoning text",
  "truncated": false
}
```

- A readable block is one normalized `AssistantContentPart::Reasoning` with a non-empty
  `text` after non-displayable fields are ignored. Empty, encrypted-only, redacted, opaque, or
  native-metadata-only blocks produce no event. Do not fabricate placeholder text.
- Extension events are committed only with successful model output (`DriverStepOutcome::Completed`
  and the corresponding canonical output commit). Retryable attempts, terminal failed attempts,
  interrupted/aborted attempts, and incomplete blocks do not persist `runtide.thinking` events.
  Preview frames from those attempts are ephemeral and never become canonical events.
- In the successful model-output commit, every extension event is ordered after the official
  `agent.thinking` progress event (when one is emitted, at most one per assistant step) and before
  `agent.message` and tool-use events. Multiple readable blocks follow in their normalized block
  order. The extension event is written in the same commit/transaction as the official thinking,
  assistant message, tool-use, span end, and attempt completion records, with no separate write
  path that can duplicate or reorder it on retry.
- `runtide.thinking` events use the normal session-event `id`, thread id, workspace isolation,
  ordering, idempotency, retention, and replay behavior. They are server-generated only; the
  public session-event write API must reject client-submitted `runtide.thinking` events as an
  unsupported/user event type.
- `MA_THINKING_CONTENT_MAX_BYTES` is measured as UTF-8 bytes of normalized readable text. If the
  completed block exceeds the limit, persist the largest valid UTF-8 prefix within the limit and
  set `truncated: true`; otherwise persist the full text and set `truncated: false`. Never split a
  UTF-8 code point. The limit is deployment-wide; the workspace override controls only enablement.
- Extension extraction and truncation operate on copies. They must not mutate the normalized
  `AssistantContentPart::Reasoning` blocks, provider response, model context, retry/replay state,
  or compaction input; truncation applies only to `runtide.thinking` event payloads and preview
  deltas.
- The extension adds no model request parameters, extra model calls, tokens, or reasoning-budget
  changes. Provider invocation and output selection remain unchanged; providers that expose no
  readable reasoning text simply produce no extension events.
- No canonical `runtide.thinking` event is written per streamed delta. Only one event per completed
  block is written at the successful model-output commit; preview deltas are never persisted.
- The canonical event's `text` is authoritative and comes from the final normalized block text at
  successful commit, not from accumulated preview chunks. Preview deltas are provisional and may be
  dropped, truncated, reordered, or differ from canonical text; consumers must replace/reset any
  live preview state with the canonical event text when it settles.
- The per-step persisted extension payload is bounded by the number of completed readable blocks
  times `MA_THINKING_CONTENT_MAX_BYTES` (worst case `N × max_bytes`); there is no per-delta write,
  and the total still scales with the model output that produced the blocks.
- This first version preserves normalized reasoning-block order among extension events but does
  not reconstruct arbitrary interleaving of reasoning blocks with tool-use/message events beyond
  the existing canonical commit order. Live interleaving is preview-only; any future interleaved
  canonical placement needs a separate compatibility decision.
- Enabling the extension can produce successful steps whose only extension events are
  `runtide.thinking` (for example, a reasoning-only response with no final `agent.message`).
  Consumers must tolerate thinking-only steps; the harness's existing empty-response behavior is
  not changed by this ADR.

### 3. Normalized content boundary

- Extract readable text only from the normalized reasoning blocks already exposed by the
  model/driver boundary (`AssistantContentPart::Reasoning.text` / the normalized model output
  blocks), never by parsing raw provider JSON or provider-native fields.
- Ignore `encrypted`, `cache`, `native`, signatures, redacted/opaque blocks, provider headers,
  credentials, and raw provider message objects. Provider adapters must not place opaque tokens
  or redacted placeholders into the readable `.text` field.
- The contract applies to both server-driven `native@1` and ACP/local runner drivers that can
  produce reasoning parts. The driver/host boundary carries each readable block's normalized text
  and preallocated preview event id; the server/local commit path emits canonical events under the
  policy snapshot. This is an internal Rust harness boundary change, not a public wire or worker
  protocol change.
- The provider or ACP reasoning text may be a summary rather than a complete chain of thought;
  consumers must treat it as provider-provided readable content only. A future adapter may populate
  the same normalized text field; this ADR does not add or promise a provider adapter.
- Existing `agent.thinking` context/compaction handling remains unchanged. The official event
  continues to indicate that reasoning occurred without carrying its text.

### 4. Preview transport and `event_deltas[]` extension

Use the existing preview frame names and envelope; do not introduce custom frame names or a
sequence id:

- Start frame:

```json
{
  "type": "event_start",
  "event": {
    "id": "sevt_...",
    "type": "runtide.thinking"
  }
}
```

- Delta frame:

```json
{
  "type": "event_delta",
  "event_id": "sevt_...",
  "delta": {
    "type": "content_delta",
    "index": 0,
    "content": {
      "type": "thinking",
      "text": "chunk"
    }
  }
}
```

- Each readable reasoning block gets a preallocated preview event id that is reused by its
  canonical `runtide.thinking` event. Start the preview on the first readable text for that block
  (not for opaque-only blocks), stream only readable chunks up to the configured byte limit, and
  stop emitting extension deltas after that limit. The canonical event with the same id settles
  and clears the live preview through the existing `PreviewFilter`/`mark_canonical` behavior.
- Preview frames are emitted only while the attempt's policy snapshot is enabled. They remain
  best-effort and never enter the event log. If an attempt is retried, fails, or is interrupted,
  its previews may remain unresolved for live subscribers; consumers must treat preview frames as
  ephemeral and must not synthesize canonical events from them. Reconnect/replay uses persisted
  events only.
- Preview deltas carry only new incremental text chunks, not cumulative text, and stop at the
  configured byte limit. Preview fan-out is best-effort and coalescible; slow, disconnected, or
  saturated preview consumers must never apply backpressure to provider stream ingestion, model
  completion, canonical event commit, or tool dispatch. On preview overflow, frames may be
  dropped or coalesced while canonical commit still succeeds.
- Preview truncation/failure carries no separate flag or new frame shape; once the configured byte
  limit or attempt end is reached, extension deltas simply stop. Consumers cannot distinguish a
  naturally ended preview from a truncated/abandoned one; only the canonical event's `text` and
  `truncated` flag are authoritative.
- For every driver, official `agent.thinking` previews are start-only and never receive
  `event_delta` content frames. Fix the ACP mapping to stop emitting content deltas under
  `agent.thinking`; optionally emit extension previews under `runtide.thinking` only when the
  attempt policy is enabled. The server preview filter must enforce/validate the official
  start-only behavior for `agent.thinking` as a regression guard.
- Extend the stream-query `event_deltas[]` whitelist for both session and thread streams with the
  Runtide extension value `runtide.thinking`. Unknown values still fail with
  `400 invalid_request_error`. The value is recognized in query validation regardless of the
  switch; when the switch is disabled, no extension frames are produced. Official values
  `agent.message` and `agent.thinking` retain their current behavior, and a connection requesting
  only official values receives no extension frames.
- Do not modify the pinned Claude Managed Agents OpenAPI schema. Document the additive Runtide
  value and its opt-in behavior in `docs/compatibility.md`; strict consumers that only request
  official event types see no change.

### 5. Security, isolation, context exclusion, and public contract

- `runtide.thinking` is display/audit data only. It must be excluded from model-context
  projection, compaction summaries, retry/replay provider state, and from deriving additional
  budget/token accounting from the extension event. Existing provider usage accounting (including
  provider-reported reasoning tokens) is unchanged. Add an explicit negative check in
  context/compaction projection for the extension event type, and keep existing normalized
  provider-reasoning replay behavior separate.
- Never log readable thinking text in server tracing. Operational logs may include only metadata
  such as event id, block index, byte length, and truncation flag.
- Apply the same workspace RLS, thread visibility, retention, audit-export, replay, and access
  controls as other canonical session events. `runtide.thinking` is thread-local like
  `agent.message` and `agent.thinking`: a child-thread event appears in that thread's list/stream
  and is not cross-posted to the primary session stream. `runtide.thinking` is sensitive event
  data and is stored only when the operator enabled the switch; any event-export consumer receives
  it under the same access/retention rules as other session events.
- Canonical events use the existing session-event JSON payload storage. The only schema addition is
  the workspace-scoped `workspace_thinking_content` override table with forced workspace RLS and
  audit on update. No Environment Worker protocol, public Session/Thread/Agent field, OpenAPI
  schema, or official canonical event shape is changed. Enabling the extension is the
  compatibility note for the new `runtide.thinking` event type and `event_deltas[]` value plus the
  workspace-scoped `/v1/runtide/thinking-content` extension endpoint.

## Consequences

### Positive

- Operators can opt in to readable reasoning visibility without changing default Claude Managed
  Agents compatibility or the official `agent.thinking` schema, and can turn it on or off per
  workspace at runtime through an audited Runtide extension API without a server restart.
- Final thinking content is observable, replayable, auditable, and available to every event
  consumer that requests it while the extension is enabled.
- Provider signatures, encrypted state, redacted/opaque blocks, raw provider objects, headers, and
  credentials are excluded; opaque reasoning never becomes fabricated content.
- Successful-step atomic commit and preview-id correlation prevent retries or partial streams from
  writing speculative canonical events.
- All drivers, including ACP, return to the official start-only `agent.thinking` preview contract;
  live preview transport reuses existing frame names and behavior.

### Negative / risks

- Enabling the extension changes the event stream surface and persists sensitive provider
  reasoning text; retention, export, and access reviews are required. Larger event payloads can
  increase event-log/outbox storage, transaction payload size, and SSE replay/export network
  volume; worst case per successful step is
  `N completed readable blocks * MA_THINKING_CONTENT_MAX_BYTES`, bounded by the model output that
  produced it, not by extra model calls. Model reasoning quality,
  context, and token cost are unaffected only if the context/compaction exclusion and no-mutation
  rules above are enforced.
- Canonical extension ordering loses arbitrary reasoning/tool-use interleaving beyond the
  existing event commit order; consumers must rely on previews for live interleaving and on
  canonical events for final text. Preview deltas may differ from canonical text and have no
  truncation flag, so canonical text must replace, not be merged into, preview state.
- Thinking-enabled successful steps may contain only `runtide.thinking` extension events without an
  `agent.message`; consumers must handle this shape without assuming a final assistant message.
- Provider reasoning formats differ and may be summaries only; consumers must not treat the text
  as complete chain-of-thought.
- Live previews are best-effort and intentionally not replayable; a failed/retried attempt may
  produce previews that never settle.
- ACP drivers that omitted content-delta previews previously may lose those live deltas unless the
  extension is enabled; this is intentional to honor the official start-only contract.
- Disabling the switch preserves the existing official contract but does not remove previously
  persisted `runtide.thinking` events from sessions that already contain them.

### Compatibility

- Default (`false`, no workspace override): strict Claude Managed Agents compatibility is
  preserved; official `agent.thinking`, `agent.message`, and public Session/Thread API shapes are
  unchanged. An absent workspace row follows the deployment default.
- Enabled by deployment default or workspace override: new `runtide.thinking` canonical events and
  the `runtide.thinking` `event_deltas[]` value are documented as additive Runtide extension
  behavior in `docs/compatibility.md`. The workspace-scoped `GET/PUT
  /v1/runtide/thinking-content` extension is additive and outside the pinned Claude Managed Agents
  OpenAPI surface; official `agent.thinking` previews remain start-only, and no Environment Worker
  protocol change is required.

## Testing and acceptance

- Switch off: no `runtide.thinking` canonical events or preview frames; official event schema,
  compatibility, preview behavior, and existing tests remain unchanged.
- Switch on:
  - normalized extraction from native@1 and ACP/local runner reasoning parts produces one
    `runtide.thinking` event per completed readable block, in block order, only for successful
    model-output commits;
  - empty, encrypted-only, redacted/opaque, native-metadata-only, and placeholder-only blocks
    produce no extension event; signatures, encrypted payloads, headers, credentials, and raw
    provider objects never appear in event payloads or logs;
  - canonical event ordering is official `agent.thinking` first, then extension events, then
    `agent.message`/tool-use events; the event has the expected base fields, thread id, and
    `truncated` flag;
  - retryable, terminal-failed, interrupted, and aborted attempts persist no speculative
    `runtide.thinking` events; incomplete blocks produce no event;
  - truncation at `MA_THINKING_CONTENT_MAX_BYTES` preserves valid UTF-8 and sets `truncated: true`;
    exact-limit text has `truncated: false`, and truncation does not mutate the normalized model
    output/context copy;
  - enabling the extension does not change provider request parameters, model-call count, model
    context, compaction input, retry/replay state, or budget accounting; no canonical extension
    write occurs per streamed delta;
  - canonical text is authoritative over accumulated preview deltas, including a fixture where
    preview chunks differ from the final normalized block; interleaved reasoning/tool-use
    limitations and a thinking-only successful step are covered;
  - preview `event_start`/`event_delta` shapes, per-block ids, no sequence id, readable-only
    frames, incremental non-cumulative deltas, byte-limit behavior, no preview truncation flag,
    canonical-settle suppression, and retry/failure preview semantics match this decision; a slow
    or saturated preview sink does not delay model completion/canonical commit;
  - ACP and native previews emit no `event_delta` for official `agent.thinking`; requests for
    only official `event_deltas[]` values receive no extension frames;
  - session and thread stream query validation accepts `runtide.thinking` and still rejects
    unknown values with 400; disabled mode emits no extension frames.
- Persistence/security: RLS and workspace isolation, multiagent child-thread visibility, event
  replay, idempotency/dedupe, server-only event rejection from public event writes, and tracing
  contains no thinking text.
- Context/no-leak: `runtide.thinking` is excluded from model context projection, compaction
  summaries, retry/replay provider state, and budget calculations.
- Configuration: `MA_THINKING_CONTENT_ENABLED` (deployment default) and
  `MA_THINKING_CONTENT_MAX_BYTES` parsing, range validation, defaults, and `.env.example`
  documentation.
- Workspace override: `workspace_thinking_content` store get/upsert with audit, RLS and
  cross-workspace isolation; API GET/PUT contract (default value, deployment default, override
  flag, `max_bytes`), deny-unknown-fields/400 envelope validation, read/write scope and OIDC
  acceptance, session/environment key denial, beta-header requirement, cross-workspace isolation,
  and audit records.
- Effective runtime policy: workspace override wins over the deployment default (and explicit
  `false` wins over an enabled deployment default) for the next model step; one immutable policy
  snapshot drives both previews and canonical commit; toggling during a streaming attempt does
  not change that attempt's snapshot; disabled effective policy suppresses both extension events
  and previews.

## Rejected alternatives

- **Modify official `agent.thinking` payload or add content deltas under `agent.thinking`**:
  rejected; it breaks the documented progress-signal contract and strict SDK/schema expectations.
  Existing ACP content-delta behavior is corrected instead of treated as the contract.
- **Use custom SSE preview frame names (`runtide.thinking_stream_*`)**: rejected; preview
  transport is fixed to `event_start`/`event_delta`, and new frame names would force unnecessary
  consumer and filter changes. Carry the extension as a new previewable event type in the existing
  envelope instead.
- **Persist every streamed delta**: rejected; event-log growth and duplicate replay complexity.
- **Buffer/hold thinking deltas until the first text or tool call to make retries preview-safe**
  (minimax-style hold): rejected for this version; it delays live feedback, adds memory/latency
  machinery, and conflicts with the existing best-effort/lossy preview contract. A future opt-in
  transport policy can be considered separately without changing this ADR's canonical-event rule.
- **Persist partial/incomplete thinking text on failed, timed-out, or interrupted attempts**:
  rejected for the first version; partial provider streams do not establish a reliable completed
  block and would require mixing speculative failure data with canonical recovery. Previews cover
  live feedback; only completed readable blocks in a successful model step are persisted.
- **Live-only SSE content without persistence**: rejected as the default because thinking becomes
  unobservable after disconnect/reload and cannot be audited or replayed; only preview deltas
  remain non-persistent.
- **Forward raw provider blocks (including signatures/encrypted state)**: rejected; leaks
  non-displayable state and provider-specific internals.
- **Feed persisted thinking content back into model context or compaction**: rejected; it would
  change replay/provider semantics, duplicate sensitive data into summaries, and re-enter
  reasoning as model input.
- **Always-on thinking content**: rejected; it violates default compatibility and creates surprise
  sensitive-data persistence.
- **Per-agent, per-session, per-request, or public Managed Agents wire toggle**: rejected; the
  workspace-scoped Runtide extension endpoint (`/v1/runtide/thinking-content`) keeps the official
  Claude Managed Agents wire, OpenAPI schema, and worker protocol unchanged while providing a
  runtime workspace switch. A per-model request field or public Session/Agent field would change
  the compatibility surface.
- **Configuration-only switch requiring a restart**: rejected as the only control; the
  deployment configuration remains the default, and the persisted workspace override lets an
  operator switch a workspace at runtime with the change taking effect on the next model step.
- **Add a database migration or worker-protocol field to carry thinking content**: rejected;
  reasoning content is a server/control-plane extension stored in existing session-event payloads
  and never needs to be sent to environment workers. The separate `workspace_thinking_content`
  table stores only the boolean workspace override for this ADR.

## Amendment: unified workspace runtime settings (2026-12-23)

The implementation generalizes the workspace override from a single thinking-content boolean to a
unified workspace runtime settings API. This amendment supersedes the endpoint, request/response
shape, table, and `max_bytes` scoping details in section 1 and the compatibility/verification notes
above; the extension event, preview, truncation, privacy, and compatibility semantics for
`runtide.thinking` remain unchanged.

- `MA_THINKING_CONTENT_ENABLED` and `MA_THINKING_CONTENT_MAX_BYTES` remain the deployment defaults
  for `thinking_content_enabled` and `thinking_content_max_bytes`. Workspaces may override either
  key through `GET/PATCH /v1/runtide/runtime-settings`; the effective
  `thinking_content_max_bytes` drives both preview emission and canonical truncation.
- Overrides are stored in `workspace_runtime_settings` (`workspace_id` primary key referencing
  `workspaces`, `settings jsonb NOT NULL DEFAULT '{}'`, `updated_at timestamptz NOT NULL DEFAULT
  now()`, forced workspace RLS, audited updates). The endpoint exposes all 21 runtime-tunable
  deployment settings with `values` (effective), `defaults` (deployment), and `overrides`
  (explicit) objects; PATCH accepts a key subset, `null` clears a key, `{}` is a no-op, and
  unknown keys, wrong types, out-of-range values, invalid enums, or merged cross-field violations
  return the standard `400 invalid_request_error` envelope. Numeric keys carry inclusive per-key
  minimum and maximum bounds documented in [`docs/compatibility.md`](../compatibility.md).
- Migration `0053_workspace_runtime_settings.sql` creates the replacement table, copies legacy
  `workspace_thinking_content.enabled` rows into `{"thinking_content_enabled": ...}`, and verifies
  every copied row. Per ADR 0005 expand-contract, the legacy `workspace_thinking_content` table is
  retained for one release for rolling-upgrade safety and dropped in a later release; the legacy
  `/v1/runtide/thinking-content` route is removed in this release with no compatibility shim.
- The route remains a Runtide extension outside the pinned Claude Managed Agents OpenAPI surface
  and worker protocol, follows the normal `/v1` beta-header rule, accepts workspace API keys/OIDC,
  and denies session and environment keys. `ma-harness` and `ma-provider` still do not read
  environment variables.
