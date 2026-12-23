# ADR 0029: Deployments, deployment runs, and models API

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0002](0002-wire-contract-and-conventions.md), [ADR 0004](0004-events-and-state.md), [ADR 0005](0005-storage-secrets-and-migrations.md), [ADR 0013](0013-mcp-and-resource-mounting.md), [ADR 0014](0014-pre-1.0-release-policy.md), [ADR 0016](0016-tenancy-identity-and-isolation.md)
- **Amended by**: [ADR 0057](0057-multi-provider-model-catalog.md) (Models API supports multiple configured provider profiles with typed protocol adapters, explicit model fallbacks, normalized response shaping, local pagination, and in-process caching; the decision body is unchanged)
- **Implementation note**: The 92 operations across 10 groups in Consequences is the decision-time count. The current implemented surface is 113 operations across 14 resource groups, with only the 8 `v1/messages` operations unimplemented; [`docs/compatibility.md`](../compatibility.md) is authoritative.

## Context

The pinned OpenAPI snapshot defines 10 deployment operations (8 under `/v1/deployments`, 2 under
`/v1/deployment_runs`) and 2 read-only model operations (`/v1/models`, `/v1/models/{model_id}`).
Open-managed-agents implements the deployment application semantics but has no scheduled cron
worker; orca-agent-engine has no deployment API. Runtide already has immutable agent versions,
environments, vaults, sessions, encrypted resource tokens, idempotency, workspace RLS, audit, and
background workers, so the new surface needs an explicit wire, storage, and scheduling contract.

## Decision

1. **Workspace-scoped deployment storage.** Migration `0019_deployments.sql` adds `deployments`,
   `deployment_resource_secrets`, and `deployment_runs`, plus a nullable indexed
   `sessions.deployment_id`. All three tables carry `workspace_id` and forced RLS policies.
   GitHub resource authorization tokens are encrypted in `deployment_resource_secrets` with the
   workspace DEK and never appear in deployment responses, events, or logs. DEK rotation covers
   the new ciphertext table.
2. **Strict deployment wire contract.** Create and update validate the pinned schemas: agent ID or
   pinned version, environment, up to 50 vaults, 1-50 initial events (`user.message`,
   `user.define_outcome`, `system.message` with existing sendable-event ordering), up to 500
   resources with write-only GitHub tokens stripped from responses, metadata limits, and cron
   schedule `{type:"cron", expression, timezone}` with a strict 5-field POSIX parser and IANA
   timezone validation. Unknown fields, including `budget`, return `400`. Archived deployments are
   read-only and conflict on mutation.
3. **Deployment state and rendering.** Deployments are `active` or `paused`; archived deployments
   report `status: "active"` with `archived_at` set and empty `upcoming_runs_at`, preserving
   `last_run_at`. `paused_reason` is non-null exactly when paused: manual pause uses
   `{type:"manual"}` and failed scheduled runs use `{type:"error", error:{type}}`. Replacing a
   schedule resets `last_run_at` and resets the schedule anchor; unrelated updates preserve it.
   Manual runs are synchronously admitted and executed: an active deployment creates a session
   with deployment metadata/events/resources and returns the completed `deployment_run` with
   `session_id`; session-creation failure returns a failed run with `error`. Paused or archived
   deployments reject manual runs with `409`.
4. **Restart-safe scheduled firing.** A `ma-server` background worker polls active scheduled
   deployments and claims each occurrence in a transaction. A partial unique index on
   `(workspace_id, deployment_id, scheduled_at)` deduplicates across replicas and restarts.
   Actual firing is offset by a deterministic 0-29 second per-occurrence jitter derived from
   `deployment_id` and the unjittered scheduled time; dedupe remains on the unjittered time.
   Claims advance `schedule_last_run_at`; abandoned pending runs older than 300 seconds resolve to
   `unknown_error`. Failed scheduled runs auto-pause the deployment for readiness and fatal
   errors, except `session_rate_limited_error` and `session_creation_rejected_error`. Graceful
   shutdown stops the worker.
5. **Models proxy.** `/v1/models` and `/v1/models/{model_id}` are a thin authenticated server proxy
   to the configured Anthropic-compatible provider using the existing
   `MA_MODEL_PROVIDER`/`MA_ANTHROPIC_API_KEY`/`MA_ANTHROPIC_BASE_URL` server configuration.
   Requests validate and forward `before_id`, `after_id`, `limit` (1-1000, default 20), and
   `beta=true`; successful provider cursor envelopes and model objects pass through unchanged.
   Redirects are disabled and provider failures map to the standard error envelope without leaking
   keys or internal URLs. The `anthropic-beta` header is optional on Models routes for official SDK
   compatibility; all other implemented Managed Agents routes keep their existing beta rules.
6. **Out of scope.** OpenAI Agents API compatibility, `/v1/messages`, `dreams`, `tunnels`,
   `user_profiles`, and `complete` remain unimplemented and tracked in `docs/roadmap.md`.

## Consequences

- The implemented OpenAPI surface increases from 80 operations across 7 groups to 92 operations
  across 10 groups; 29 operations in 5 groups remain.
- Deployments can launch sessions without a client request and survive server restarts and
  multiple replicas through database claims and dedupe.
- Deployment and run tables add to the RLS, retention, audit, and backup surface; session rows can
  reference a deployment and session lists accept `deployment_id`.
- Models availability follows the configured provider; an unconfigured provider returns a typed
  server error rather than a fabricated local catalog.

## Rejected alternatives

- **In-memory or per-replica cron scheduling.** Rejected: duplicate or lost fires across replicas
  and restarts. Database claims and a unique scheduled-time key make firing idempotent.
- **Returning archived deployments as `paused`.** Rejected: the pinned spec defines archived
  deployments as `active` with `archived_at` set and no further transitions.
- **A local static model catalog.** Rejected: it would drift from the configured provider and
  invent model metadata. A thin proxy preserves the provider's authoritative shape.
- **Accepting `budget` in deployment params.** Rejected: the pinned schema does not define it and
  Runtide rejects unknown fields rather than silently dropping them.
