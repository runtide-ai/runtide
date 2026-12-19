# ADR 0027: Server config and observability secret wrappers

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0025](0025-long-lived-secret-wrappers-with-secrecy-and-zeroize.md)

## Context

ADR 0025 intentionally left `ma-server::Config` as an environment-parsing handoff type with raw
`String` fields and left the admin CLI/observability boundaries as plain strings. That left the
longest-lived server process configuration outside the `SecretString` boundary and made dependency
and Debug-redaction conventions depend on each field's local implementation.

## Decision

- `ma-server::Config` stores secret-bearing values as `SecretString`:
  `database_url`, optional background/migration database URLs, `kms_master_key`, `vault_token`,
  `s3_secret_access_key`, `anthropic_api_key`, and `metrics_token`. Environment parsing and blank
  handling are unchanged; values are wrapped at the environment boundary.
- `background_database_url()`/`migration_database_url()` return the wrapped value; plaintext is
  exposed only when constructing `StoreConfig` or external client/KMS/S3/provider inputs.
- `startup::AdminCli.api_key` and `AdminClient.api_key` are `SecretString`, exposed only in the
  admin request header.
- `ObservabilitySettings.metrics_token` and the process-wide observability token are
  `SecretString`, exposed only inside constant-time `/metrics` authorization.
- `Config` and `AdminCli` no longer derive `PartialEq`/`Eq` because `SecretString` does not expose
  semantic comparisons; tests compare explicitly exposed values. Debug redaction remains.

## Consequences

- Server configuration no longer retains raw database passwords, KMS/Vault/S3/provider keys, or
  metrics tokens as plain `String` values after parsing.
- Public `Config`/`AdminCli` field types change to secret wrappers; callers must expose explicitly.
- `secrecy` is a regular dependency of `ma-server` again (its production code now uses it);
  `ring` remains test-only in that crate.
- `metrics::metrics_authorized` still accepts `Option<&str>` at its comparison boundary; callers
  expose the wrapped token immediately before the constant-time comparison.

## Rejected alternatives

- **Keep `Config` as raw strings.** Leaves server-lifetime credentials outside the wrapper boundary
  and requires every new field to remember manual redaction.
- **Wrap middleware request headers and short-lived body values too.** Adds ceremony without a
  meaningful reduction in lifetime or exposure; existing logging/redaction layers cover request
  paths.
