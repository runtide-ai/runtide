# ADR 0015: Key management, envelope format, and rotation

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0005](0005-storage-secrets-and-migrations.md)
- **Amended by**: [ADR 0033](0033-multiversion-dek-rotation-and-cache.md) (multi-version `workspace_data_key_versions` table, row-level `*_dek_version` tracking, two-phase `SKIP LOCKED` rotation, and bounded TTL zeroizing DEK cache)

## Context

Vault credentials and session resource tokens are encrypted today with a per-workspace
`workspace_data_keys.wrapped_dek` and AES-256-GCM field encryption. Production needs a
provider-neutral KMS boundary, versioned ciphertext metadata, and separate KEK/DEK rotation
without breaking existing ciphertext. Calling a KMS provider directly in each query would make
rotation and migrations expensive and lock the data format to one vendor.

## Decision

### Key hierarchy

- Platform KEK is held by an external KMS provider and never leaves that provider in plaintext.
- Each workspace has one active 256-bit DEK, wrapped by the platform KEK and stored in
  `workspace_data_keys` with metadata: `encryption_version`, `kek_id`, `kek_version`, `dek_version`,
  `wrapped_dek`, key status, and timestamps.
- Sensitive fields are encrypted with AES-256-GCM under the workspace DEK using a random 96-bit
  nonce and a 128-bit authentication tag. The nonce and ciphertext remain the only secret
  material in field rows.
- AAD binds the workspace, record, and field. Version 1 uses the existing
  `workspace_id:record_id:field` layout; every ciphertext row records its `encryption_version`.
  Any new AAD layout is a new version, decoded alongside version 1 and migrated explicitly; it is
  never silently applied to old ciphertext.

### KMS boundary and adapters

- `Kms` remains the provider-neutral unwrap/wrap boundary. KMS implementations are selected by
  deployment configuration, not by database schema.
- The first production adapter is HashiCorp Vault Transit because it fits self-hosted/BYOC
  deployments. AWS KMS, GCP KMS, Azure Key Vault, and PKCS#11 adapters may be added behind the
  same boundary without changing stored envelope metadata.
- `LocalKms` is development/test only. The production deployment profile must reject it.

### Rotation and recovery

- KEK rotation re-wraps workspace DEKs with the new KEK version. It must not rewrite credential
  ciphertext and must be idempotent and audited.
- DEK rotation creates a new `dek_version`, re-encrypts affected fields in a retriable operation
  (or on next write), and only retires the old version after no ciphertext references it.
- Rotation operations expose internal/admin commands and audit records; no plaintext key material
  is logged or returned.
- KMS key material and wrapped DEK metadata are included in backup and restore planning. Destroying
  a KEK/DEK without a backup copy is treated as irreversible crypto-shredding and requires explicit
  operator action.

## Consequences

- Existing v1 ciphertext remains readable; schema changes for metadata use expand/backfill/contract.
- Production credential encryption is not bound to a single KMS vendor.
- Key rotation has two distinct safe operations and requires migration tooling/tests for versioned
  envelopes.
- Local development cannot exercise production key-loss or rewrap scenarios; deployment-level
  integration tests are required before enabling production.

## Rejected alternatives

- **One global environment/static AES key for all workspaces.** No workspace blast-radius isolation,
  no clean rotation, and a single key compromise exposes all tenants.
- **Storing KMS-specific ciphertext blobs without metadata.** Prevents rewrap or migration between
  providers and makes rotated keys undecodable.
- **Changing AAD or algorithm in place.** Existing ciphertext would fail to decrypt; rejected in
  favor of explicit encryption versions and dual-read migration.
