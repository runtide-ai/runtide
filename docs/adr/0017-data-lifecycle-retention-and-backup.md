# ADR 0017: Data lifecycle, deletion, backup, and recovery targets

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0005](0005-storage-secrets-and-migrations.md), [ADR 0015](0015-key-management-and-envelope-format.md)
- **Amended by**: [ADR 0048](0048-session-deleted-event-and-stream-termination.md) (deletion emits a durable `session.deleted` sentinel before hard delete; bounded sentinel retention and restore cleanup)
- **Implementation note**: Retention automation for the files/blobs and revoked API/environment-key rows in the table above has not landed; remaining work is tracked in [`docs/roadmap.md`](../roadmap.md).

## Context

Agent sessions create durable events, tool outputs, files, memories, and audit records. Current
production retention and deletion automation are not implemented, and backup is only a manual
development runbook. Deleting data or losing keys is irreversible; backup deletion semantics and
retention must be decided before production writes customer data.

## Decision

### Default retention

Retention is configurable per workspace within deployment limits, but defaults are:

| Data | Default retention | Notes |
|---|---|---|
| Agent definitions, skill definitions, vault metadata | Until explicit deletion/workspace deletion | No automatic expiry |
| Session metadata | 90 days after terminal/archived state | Active sessions are not candidates |
| Session events and tool/execution logs | 30 days after terminal/archived state | Event deletion breaks replay/history; workspace may extend acceptable retention |
| Session files/artifacts and blobs | 30 days after owning resource deletion/terminal retention | Blob deletion only after reference checks |
| Audit logs | 180 days | Append-only during retention |
| Revoked API-key/environment-key metadata | 180 days | Key hashes/metadata; plaintext is never stored |

Retention default changes require a migration/policy update and an explicit warning that shortened
retention data cannot be recovered.

### Deletion workflow

- Deletion is logical first (`deleting` state/tombstones), then asynchronous physical cleanup with
  retries, idempotency, and audit records.
- Cleanup revokes credentials/tokens, removes provider/sandbox resources when supported, deletes
  event/output/blob data, removes metadata, and marks `deleted`.
- Deletion does not assume every external provider supports resource deletion; unsupported steps
  are recorded and handled by retention policy.
- Backup restoration reapplies deletion/tombstone records after restoring a snapshot so deleted
  data is not silently resurrected.

### Backup and recovery

- PostgreSQL uses automated base backups plus WAL/PITR; blob storage uses versioning or an
  independent backup copy; KMS key metadata and wrapped DEK records are backed up separately from
  the database.
- Initial production targets are **RPO 15 minutes** and **RTO 4 hours**. Targets are validated by
  an automated restore drill; configuring WAL alone does not claim achievement.
- Key destruction/crypto-shredding is a separate operator action from row deletion and requires
  explicit authorization and audit.

## Consequences

- Active sessions remain usable; terminal/archived sessions/events expire unless a workspace
  configures longer retention.
- Long-running replay/audit requirements must be expressed through retention overrides rather
  than relying on indefinite event retention.
- Delete/retention workers, tombstones, restore reconciliation, and a restore drill become production-hardening
  implementation requirements.
- Backup copies may temporarily contain deleted data until their configured expiry; operators and
  customers must be informed of this window.

## Rejected alternatives

- **Hard delete in one transaction.** Fails across blobs, provider resources, events, and backups,
  and cannot be retried safely.
- **Indefinite retention for everything.** Unbounded storage cost and compliance risk.
- **Ignoring backups during deletion.** Restoring a backup could resurrect deleted sessions/data.
