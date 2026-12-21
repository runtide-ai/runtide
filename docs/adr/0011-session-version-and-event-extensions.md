# ADR 0011: Session version, event IDs, and resource extensions

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0002](0002-wire-contract-and-conventions.md), [ADR 0004](0004-events-and-state.md), [ADR 0009](0009-provisioning-and-clarifications.md)
- **Amends**: [ADR 0002](0002-wire-contract-and-conventions.md) (`anthropic-version` acceptance)
- **Amended by**: [ADR 0020](0020-performance-fanout-notifications-and-previews.md) (in-process lossy `event_start`/`event_delta` preview frames implemented), [ADR 0045](0045-multiagent-coordinator-and-subagent-threads.md) (session thread list order becomes primary-first then spawn order for coordinator sessions; primary/cross-posted event projection)

## Context

Session acceptance runs the pinned official TypeScript SDK (`@anthropic-ai/sdk` 1.21.0) against the
local server. That SDK sends `anthropic-version: 2026-10-21`, while ADR 0002 only accepted
`2023-06-01`, so every official SDK request failed at the header gate before reaching a handler.
The pinned `EventParams` schema also has no client-supplied `id` field, while ADR 0004 requires
duplicate event IDs to be stored once. Finally, the roadmap requires session resource CRUD for
`file`, `memory_store`, and `github_repository`, although the pinned `AddSessionResourceParams`
oneOf only lists `file`, and the wire `memory_store` resource object has no `id`.

## Decision

- `anthropic-version` accepts both `2023-06-01` (legacy) and `2026-10-21` (pinned SDK 1.21.0
  default). Any other value returns `400 invalid_request_error`.
- Sendable event objects accept an optional caller-supplied `id` string (1-128 chars). It is used
  for per-session event deduplication; an already-stored `(session_id, id)` returns the original
  stored event without appending. Other unknown fields remain rejected. Requests using
  `Idempotency-Key` also derive deterministic event IDs per batch position, and middleware replay
  still returns the cached response.
- SSE resume (`?replay=1`, `Last-Event-ID: <seq>`) is enabled for session and thread streams.
  Streams default to tailing only events with `seq` greater than the maximum at open time. Events
  are delivered in `seq` order with `event: <type>`, `id: <seq>`, and `data: <event JSON>`.
  Postgres `LISTEN/NOTIFY` (`session_events` channel) wakes streams; a bounded poll by `seq`
  remains authoritative. `event_deltas[]` is accepted but no `event_start`/`event_delta` frames are
  emitted yet.
- Session resource add/get/delete/update accept `file`, `memory_store`, and `github_repository`.
  Update rotates only the GitHub token; other types return `400 invalid_request_error`. Memory
  store resources are addressed by `memory_store_id` in resource paths and omit `id` in the wire
  response (matching the pinned resource schema). GitHub authorization tokens are encrypted at
  rest with workspace-DEK AES-256-GCM and never returned.
- Sessions are created with a primary thread; thread list/get/archive, thread events, and thread
  stream are implemented. Session and thread list iteration order is deterministic by ID
  (UUIDv7 time-ordered), with cursor pagination.

## Consequences

- The pinned official TypeScript SDK can complete create-session → open-stream → send-event →
  receive-events without header overrides.
- Event-level deduplication works with or without an `Idempotency-Key`; deterministic IDs from
  idempotency keys additionally protect concurrent retries.
- Clients targeting hosted behavior can still send `2023-06-01`; future SDK version bumps require
  updating the accepted version list and contract tests.
- Event delta previews and non-`self_hosted` execution remain out of scope for the initial session event API.

## Rejected alternatives

- **Require SDK callers to override `anthropic-version` to 2023-06-01.** Breaks unmodified official
  SDK acceptance and contradicts the pinned SDK default.
- **Accept any date string for `anthropic-version`.** Loses the explicit contract boundary;
  only known supported versions are accepted.
- **Generate event IDs only from `Idempotency-Key`.** Cannot satisfy duplicate event-ID semantics
  for callers supplying explicit IDs or retries without the middleware header.
- **Add a separate resource ID to memory_store wire responses.** Violates the pinned schema's
  `additionalProperties: false`.
