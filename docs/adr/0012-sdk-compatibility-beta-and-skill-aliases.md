# ADR 0012: Official SDK beta headers and skill field aliases

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0002](0002-wire-contract-and-conventions.md), [ADR 0007](0007-compatibility-acceptance-and-release.md)
- **Amends**: [ADR 0002](0002-wire-contract-and-conventions.md) §3 strict beta header validation
- **Implementation note**: Route-family beta rules have expanded (for example tunnels, dreams, models, and user_profiles); the current behavior is documented in [`docs/compatibility.md`](../compatibility.md).

## Context

The pinned official TypeScript SDK (`@anthropic-ai/sdk` 1.21.0) does not send
`anthropic-beta: managed-agents-2026-04-01` on every beta resource:

- Files and Skills resources omit `anthropic-beta` by default.
- Memory-store resources send `agent-memory-2026-07-22` by default.
- The SDK serializes array multipart fields with a `[]` suffix (`files[]`) and sends
  `display_name` for skill creation; the pinned OpenAPI snapshot names the skill response fields
  `display_title` and `latest_version`, while the SDK consumes `display_name` and
  `latest_version_id`.

The existing global `managed-agents-2026-04-01` check rejected ordinary official SDK file, skill,
and memory calls, so the compatibility acceptance gate could not pass against the local server.

## Decision

1. Beta header validation is route-family specific:
   - Agents, environments, sessions, events, resources, threads, vaults, and credentials require
     `anthropic-beta` to contain `managed-agents-2026-04-01`.
   - Memory-store routes accept either `managed-agents-2026-04-01` or
     `agent-memory-2026-07-22`.
   - Files and Skills routes accept requests without `anthropic-beta`, matching the official SDK's
     default headers.
2. Skill multipart uploads accept both `files` and `files[]` and both `display_title` and
   `display_name`.
3. Skill responses include both the pinned-spec fields (`display_title`, `latest_version`) and the
   SDK-facing aliases (`display_name`, `latest_version_id`). These aliases carry the same values.

## Consequences

- The official TypeScript SDK compatibility smoke can exercise every implemented resource group
  without caller-side header workarounds.
- The Files/Skills beta header is optional; other Managed Agents routes remain strict.
- The dual skill field output is an explicit compatibility delta recorded in
  `docs/compatibility.md`; it must be removed when the pinned spec and SDK versions converge.
- The pinned OpenAPI surface check remains based on operation counts, not field-level schema drift;
  schema drift needs a separate follow-up as SDK and spec versions advance.

## Rejected alternatives

- **Require callers to pass `betas` explicitly.** Breaks unmodified official SDK usage, including
  the quickstart file upload path.
- **Drop beta-header validation globally.** Hides genuine wire drift on Managed Agents routes and
  violates ADR 0002 for those routes.
- **Accept only `files[]`/`display_name`.** Diverges from the pinned OpenAPI snapshot and existing
  clients using the spec field names.
