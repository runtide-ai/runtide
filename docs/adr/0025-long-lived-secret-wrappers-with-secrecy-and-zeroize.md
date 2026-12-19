# ADR 0025: Long-lived secret wrappers with secrecy and zeroize

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0003](0003-tenancy-and-auth.md), [ADR 0005](0005-storage-secrets-and-migrations.md), [ADR 0015](0015-key-management-and-envelope-format.md)
- **Amended by**: [ADR 0027](0027-server-config-and-observability-secret-wrappers.md) (remaining server config, admin client, and observability tokens wrapped)

## Context

Several long-lived credentials were held as plain `String` values or raw key bytes after startup:
KMS master-derived keys, Vault Transit tokens, S3 secret access keys, provider API keys, worker
environment keys, session tokens, and Git credentials. Their `Debug` implementations manually
redacted them, but accidental formatting/copying could expose plaintext, and plain `String`
buffers were not explicitly wiped on drop.

## Decision

- `LocalKms.key` is stored as `zeroize::Zeroizing<[u8; 32]>`, so the derived KEK is wiped when the
  KMS value is dropped.
- Long-lived credential fields use `secrecy::SecretString` and expose plaintext only at the
  boundary that needs it (`X-Vault-Token` header, S3 builder argument, provider auth header, worker
  client auth, session/git request formatting, environment-key validation):
  - `VaultTransitConfig.token`
  - `S3Config.secret_access_key`
  - `ProviderConfig.anthropic_api_key` (stored as `Option<SecretString>`)
  - `WorkerConfig.environment_key`
  - `WorkItem.session_token`
  - `GitCredential.password`
- Constructors keep their existing `String`-based inputs and wrap the values internally.
- Manual `Debug` redaction and the structured-log redaction layer remain in place; `SecretString`
  complements them and is not a replacement for field-name logging redaction.

## Consequences

- Callers must call `ExposeSecret::expose_secret()` explicitly; secret values no longer flow
  implicitly through `String` formatting or clone helpers without an audit-visible call.
- `SecretString` implements neither `PartialEq` nor `Eq`; `WorkItem` and `GitCredential` no longer
  derive those traits. Internal code compares individual fields only after explicit exposure.
- `ma-server::Config` remains an environment-parsing handoff type with `String` fields and redacted
  `Debug`; values are wrapped when passed into KMS, blob, provider, and worker components. Migrating
  its public field types is deferred to a follow-up to avoid broad API churn in this pilot.
- Wipe-on-drop is enforced by the wrapper types; tests assert redaction and boundary behavior rather
  than trying to observe freed memory.

## Rejected alternatives

- **Rely only on manual `Debug` redaction.** Does not protect against accidental `Display`,
  formatting, or copies and does not wipe buffers on drop.
- **Migrate every transient string and request parameter.** Adds ceremony to short-lived HTTP
  inputs and response rendering without a meaningful exposure-lifetime reduction.
- **Use a secrets-management service for all wrappers.** The underlying secret sources remain
  environment/Vault/S3/provider configuration; this decision only hardens in-memory handling.
