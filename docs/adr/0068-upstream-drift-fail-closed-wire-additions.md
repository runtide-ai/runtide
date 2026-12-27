# ADR 0068: Upstream Managed Agents fail-closed wire additions

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0002](0002-wire-contract-and-conventions.md), [ADR 0004](0004-events-and-state.md), [ADR 0044](0044-server-side-web-tools.md), [ADR 0045](0045-multiagent-coordinator-and-subagent-threads.md), [`docs/compatibility.md`](../compatibility.md), [`docs/roadmap.md`](../roadmap.md)
- **Amended by**: [ADR 0072](0072-multiagent-20261001-and-inline-subagents.md) (implements `multiagent_20261001` subagents and inline threads while keeping `workflows` and `advisor` fail-closed; tightens clause 4 so `web_search` path suffixes fail closed with `400` until path-prefix runtime enforcement is implemented)

## Context

The pinned Anthropic Managed Agents OpenAPI snapshot remains the wire baseline, while the current
public SDK and documentation have already added fields and events that are not present in that
snapshot. Clients built against the newer schema send these fields today. Rejecting them as generic
deserialization errors hides which upstream capability is unsupported, while accepting fields that
Runtide does not enforce would silently change runtime behavior.

The first upstream-alignment slice therefore needs explicit, reviewable behavior for additive wire
fields that can be supported without a schema migration, and explicit `400 invalid_request_error`
failures for newer variants that need larger runtime or storage work.

## Decision

Runtide accepts the following additive wire surface ahead of the next pinned snapshot update:

1. `GET /v1/sessions/{session_id}/threads` accepts repeated `statuses[]` filters for the existing
   thread statuses (`running`, `idle`, `rescheduling`, `terminated`). Empty, unknown, or duplicate
   query parameters are rejected with `400`.
2. Session and thread idle events can carry `stop_reason: {"type": "refusal"}` when the model
   finishes with a content-filter or explicit refusal finish. Budget-pause commits emit a
   `session.usage` event with the cumulative usage snapshot immediately before the session-level
   `session.status_idle`; single-agent commits place it before that idle event and multiagent
   commits place it after the primary thread's idle event so the aggregate idle follows it.
3. Agent and session responses expose the default `execution_identity: {"type": "service_account"}`
   and sessions expose `async_tools: {"type": "disabled"}`. Requests accept `service_account`
   and disabled async tools; `aws_role` execution identity and enabled async tools return a named
   `400 invalid_request_error` until their execution paths exist.
4. `agent_toolset_20260401` per-tool configs validate the newer typed web configuration: optional
   matching `type`, `allowed_domains` / `blocked_domains` (1-64 plain hostnames, 255 characters
   maximum, no scheme/port/wildcard/IP, no duplicates; `web_search` may carry a path suffix and
   `web_fetch` may not), `web_fetch.max_content_tokens` (positive integer or null), and
   `web_search.user_location` (`type: "approximate"`, at least one optional field, two-letter
   uppercase country code). Web fetch and search execution enforce the configured domain lists,
   including redirects.
5. Unsupported newer upstream variants fail closed with a named `400 invalid_request_error`:
   `permission_policy.type = "auto"`, `aws_agentcore_gateway` MCP servers, S3 skills/resources,
   and `max_uses` on web tools. Unknown fields retain the existing `... is not supported` shape.

The pinned OpenAPI snapshot, core `/v1/**` operations, the official worker protocol, and the
Environment Work contract are unchanged.

## Non-goals

- `memory_toolset_20261030`, session/deployment list-cost budgets, MCP elicitation,
  `multiagent_20261001` configuration/threads, advisor consultations, and dynamic workflow runs.
- Updating `spec/anthropic/openapi.json` or claiming that the pinned surface is the latest public
  schema.
- Implementing cloud-only execution identities, async tools, S3 mounts, or hosted MCP gateways.

These items remain in [`docs/roadmap.md`](../roadmap.md) and require their own ADRs, migrations,
and acceptance tests.

## Consequences

- SDK clients can send the additive fields that Runtide already enforces and receive precise
  validation errors for unsupported newer variants instead of generic unknown-field failures.
- The web tool domain validation and runtime filter are stricter than the previous permissive
  validation; invalid stored configurations fail closed at execution.
- The compatibility document and roadmap record the exact supported subset until the next spec pin
  update.
