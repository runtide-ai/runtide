# ADR 0033: Multi-version workspace DEKs, two-phase rotation, and zeroizing DEK cache

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0005](0005-storage-secrets-and-migrations.md), [ADR 0015](0015-key-management-and-envelope-format.md), [ADR 0025](0025-long-lived-secret-wrappers-with-secrecy-and-zeroize.md), [ADR 0030](0030-mcp-oauth-refresh-and-live-validation.md)
- **Amended by**: none

## Context

[ADR 0015](0015-key-management-and-envelope-format.md) defined workspace DEK versioning and rotation semantics, where old versions remain readable until no ciphertext references them. The initial implementation stored only a single `wrapped_dek` row per workspace in `workspace_data_keys`, did not record `dek_version` on encrypted rows, and re-encrypted all four secret tables (`credentials`, `session_resources`, `deployment_resource_secrets`, `tunnels`) inside one `READ COMMITTED` transaction without row locks while calling external KMS HTTP endpoints inside that transaction.

That created four concrete production hazards:

1. **Undecryptable concurrent writes**: writers fetched the active DEK before opening their database transaction. A row written with `old_dek` that committed after `rotate_workspace_dek`'s `SELECT` was missed by re-encryption and became permanently undecryptable once `workspace_data_keys.wrapped_dek` was overwritten.
2. **Silent lost updates**: concurrent secret updates (such as MCP OAuth token refresh) that committed between `rotate_workspace_dek`'s `SELECT` and `UPDATE` were overwritten with stale pre-refresh plaintext.
3. **Database lock amplification and KMS latency**: `rotate_workspace_dek` and `rewrap_workspace_dek` held PostgreSQL row locks across external KMS HTTP calls; every secret encrypt/decrypt also incurred an uncached Postgres query plus KMS unwrap roundtrip.
4. **KMS client transport and zeroization edges**: `VaultTransitKms::new` accepted plaintext `http://` to non-loopback hosts, lacked bounded retry for transient 429/5xx failures, and unwrapped DEK/secret buffers were not consistently wrapped in `Zeroizing`.

## Decision

### Multi-version workspace DEK storage

1. `workspace_data_keys` remains the workspace's active key pointer and metadata table (preserving backward compatibility with existing queries and RLS policies).
2. Migration `0022_multiversion_dek.sql` adds `workspace_data_key_versions` keyed by `(workspace_id, dek_version)` with `wrapped_dek`, `encryption_version`, `kek_id`, `kek_version`, `status` (`active`, `decrypt_only`, `retired`), `created_at`, `updated_at`, and `retired_at`, with forced PostgreSQL RLS (`workspace_data_key_versions_workspace_isolation`). Existing `workspace_data_keys` rows are backfilled idempotently.
3. Every encrypted table records the DEK version used to seal its ciphertext (default `1`, backfilled from the workspace's current `workspace_data_keys.dek_version`):
   - `credentials.secret_dek_version`
   - `session_resources.token_dek_version`
   - `deployment_resource_secrets.token_dek_version`
   - `tunnels.token_dek_version`
4. The v1 AES-256-GCM AAD layout (`workspace_id:record_id:field`) is unchanged. Every write seals with the workspace's active DEK and stores its `dek_version`; every read decrypts with the key version recorded on the row, keeping `decrypt_only` versions readable until retired.
5. `get_or_create_active_dek` never falls back to returning an unpersisted random DEK if the post-insert read returns no row; it fails closed with `StoreError::Crypto`.

### Two-phase, race-free rotation and rewrap

1. **No KMS network I/O inside open database transactions.** `get_or_create_active_dek`, `rewrap_workspace_dek`, `begin_rotate_workspace_dek`, and `reencrypt_workspace_dek_batch` perform KMS wrap/unwrap outside open PostgreSQL transactions.
2. **Phase 1 — `begin_rotate_workspace_dek`**: wraps a fresh random 32-byte `Zeroizing<[u8; 32]>` DEK via KMS outside any transaction, then in one short transaction locks `workspace_data_keys FOR UPDATE`, demotes the previous active version in `workspace_data_key_versions` to `decrypt_only`, inserts `dek_version + 1` as `active`, and updates the `workspace_data_keys` pointer.
3. **Phase 2 — `reencrypt_workspace_dek_batch`**: re-encrypts bounded batches per table using `SELECT ... WHERE *_dek_version <> $target FOR UPDATE SKIP LOCKED LIMIT $batch_size`. For `credentials`, rows holding a live OAuth refresh lease (`oauth_refresh_lease_expires_at > now()`) are skipped so in-flight OAuth token refreshes are neither blocked nor forced into spurious CAS conflicts. Pre-loaded zeroizing DEKs from the cache/KMS are used inside each short batch transaction.
4. **Phase 3 — `retire_workspace_dek_version`**: explicitly transitions a non-active version to `retired` only after verifying zero rows across all four encrypted tables still reference that `dek_version`; otherwise returns `StoreError::Conflict`. Old versions are never deleted automatically at the end of a rotation loop.
5. `rotate_workspace_dek` remains as a convenience wrapper that runs `begin_rotate_workspace_dek` followed by bounded `reencrypt_workspace_dek_batch` passes until no unlocked/unleased rows remain on prior versions.
6. `rewrap_workspace_dek` unwraps and re-wraps outside any transaction and commits with a CAS check on `(dek_version, wrapped_dek)` across both `workspace_data_keys` and `workspace_data_key_versions`.

### Bounded TTL zeroizing DEK cache and KMS hardening

1. `Store` holds an in-process bounded TTL DEK cache (`max_entries = 4096`, default TTL `120s`, configurable via `StoreConfig.dek_cache_ttl` / `MA_DEK_CACHE_TTL_SECONDS`, with `0` disabling caching).
2. Versioned DEK entries are keyed by `(kms.cache_scope(), workspace_id, dek_version)` and store `Zeroizing<[u8; 32]>`. Eviction drops expired entries first and then the oldest entry; the cache never clears wholesale. Because `decrypt_only` versions remain readable in Postgres and every write tags its `dek_version`, brief active-version cache staleness across replicas during rotation is safe.
3. `Kms::cache_scope()` returns a non-secret scope string (`LocalKms` hashes its derived key with a domain separator; `VaultTransitKms` scopes by base URL, namespace, and transit key).
4. `VaultTransitKms::new` rejects plaintext `http://` for non-loopback hosts (matching `S3BlobStore`), retries transient transport/429/5xx failures with bounded backoff (up to 2 retries), and zeroizes decoded key payloads.
5. `update_credential` skips DEK resolution when `update.auth.is_none()`. Plaintext secret buffers in `vaults`, `sessions::resources`, `deployments`, `tunnels`, and `dek` are zeroized via `Zeroizing`.

## Consequences

- Concurrent writes during DEK rotation remain 100% decryptable, and concurrent OAuth refreshes can no longer be overwritten by stale rotation snapshots.
- External KMS latency is removed from PostgreSQL transactions, and steady-state credential/MCP decryption avoids per-request Vault roundtrips.
- Adding a fifth encrypted table in the future must include a `*_dek_version` column and participate in `reencrypt_workspace_dek_batch` and `retire_workspace_dek_version`.
- `MA_DEK_CACHE_TTL_SECONDS` is added to `ma-server::config`, `.env.example`, and `docs/architecture.md`.

## Rejected alternatives

- **Locking all four secret tables exclusively during single-transaction rotation.** Blocks all workspace writes and OAuth refreshes while holding locks across external Vault HTTP requests.
- **Clearing the entire DEK cache on overflow.** Creates thundering herds against Vault Transit under multi-tenant churn; bounded oldest-entry eviction keeps cache hit rates stable.
- **Changing the v1 AAD layout to include `dek_version`.** Would break decryption of all existing v1 ciphertexts; storing `dek_version` in a typed column preserves full v1 compatibility.
