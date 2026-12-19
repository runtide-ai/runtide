# ADR 0005: Storage, secrets, and migrations

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0002](0002-wire-contract-and-conventions.md), [ADR 0003](0003-tenancy-and-auth.md)
- **Amended by**: [ADR 0008](0008-auth-context-and-workspace-selection.md) (migration runner and `MA_AUTO_MIGRATE` gate), [ADR 0015](0015-key-management-and-envelope-format.md) (envelope metadata, KMS adapter, rotation), [ADR 0016](0016-tenancy-identity-and-isolation.md) (RLS and organization schema), [ADR 0017](0017-data-lifecycle-retention-and-backup.md) (retention, deletion, backup recovery)

## Context

Production deployments need horizontally scalable state, safe zero-downtime schema evolution, object
storage that survives instance loss, and credential encryption with manageable keys. These choices
determine schemas and data migrations, so they are fixed before core schema tables are written.

## Decision

### Relational layout

- Postgres is the only relational store. Every workspace-owned table has `workspace_id text not
  null`, prefixed text IDs, `timestamptz` timestamps, and constraints scoped to the workspace.
  Free-form configuration is `jsonb`, validated in the application layer before write.
- Session events, work items, and idempotency records are separate tables with explicit indexes for
  their access paths (`(session_id, seq)`, `(environment_id, state, created_at)`,
  `(workspace_id, key, method, path)`).

### Migrations

- Migrations live in `migrations/`, are append-only once committed, and are applied by a dedicated
  migration step (`sqlx migrate run`) before a rollout, never concurrently by every server
  instance. Servers verify the applied migration version at startup and fail readiness when behind.
- Zero-downtime changes use expand-contract: add nullable column/table, dual-write or backfill,
  switch reads, drop the old shape in a later release. Destructive changes never ship in the same
  release as the code that stops using the old shape.

### Blob storage

- Files, skill bundles, and session outputs live behind a `BlobStore` trait. Production uses an
  S3-compatible store; the local directory implementation is for development and tests only.
- Objects are content-addressed by SHA-256 under a workspace-scoped prefix. Uploads are bounded,
  streamed, and never buffered unbounded in memory; downloads verify size and content hash.
- Deletion follows resource retention rules; deleting a session removes its event log and owned
  blobs according to the configured retention policy.

### Credential encryption

- Vault credentials use envelope encryption: a per-workspace data encryption key (DEK) is wrapped
  by a KMS key-encryption key (KEK) and stored in Postgres; secret values are encrypted with
  AES-256-GCM under the DEK with random 96-bit nonces.
- Additional authenticated data binds `workspace_id`, record ID, and field name, so ciphertext
  cannot be transplanted between records or workspaces.
- The KMS boundary is a trait. A local file/environment master key implementation is allowed only
  for development and tests; production requires a KMS implementation. KEK rotation re-wraps DEKs
  without rewriting ciphertext; DEK rotation re-encrypts records on next write or a background
  job.
- Plaintext secrets are never returned by the API, never logged, and never placed in events or
  sandbox files. Event bodies and uploaded files are not application-encrypted; they rely on
  storage-layer encryption and access control.

### Audit

Administrative and credential-lifecycle actions append to an audit table (actor, workspace,
action, resource, outcome, request ID, timestamp). Audit rows are append-only.

## Consequences

- `ma-store` owns pool configuration and query modules; secrets encryption lives behind its own
  module and is the only code path that produces plaintext credentials for egress.
- Schema changes need an expand-contract plan in the PR and a test covering the transition.
- Running the server locally keeps automatic migration for developer convenience; production
  documentation uses the separate migration step.

## Rejected alternatives

- **Encrypting every credential with one global environment key.** Simple now, but no per-workspace
  blast-radius isolation and no clean rotation story.
- **Storing blobs on local disk in production.** Ties sessions to one instance and blocks
  horizontal scaling and failover.
- **Running migrations from every server replica at boot.** Causes lock contention and makes
  rolling deploys unsafe.
