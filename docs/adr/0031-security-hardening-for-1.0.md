# ADR 0031: Security hardening for the 1.0 production path

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0003](0003-tenancy-and-auth.md), [ADR 0005](0005-storage-secrets-and-migrations.md), [ADR 0006](0006-deployment-and-sandbox-isolation.md), [ADR 0008](0008-auth-context-and-workspace-selection.md), [ADR 0010](0010-credential-dispatch-and-idempotency.md), [ADR 0013](0013-mcp-and-resource-mounting.md), [ADR 0015](0015-key-management-and-envelope-format.md), [ADR 0016](0016-tenancy-identity-and-isolation.md), [ADR 0018](0018-region-deployment-and-sandbox-boundary.md), [ADR 0024](0024-container-sandbox-docker-api-with-bollard.md), [ADR 0030](0030-mcp-oauth-refresh-and-live-validation.md)

## Context

An internal security review of the pre-1.0 production path found gaps between the accepted
tenancy, credential, deployment, and sandbox ADRs and the code that runs under the `production`
deployment profile. The findings covered transport security checks, admin CLI credential handling,
cross-workspace OIDC subject mapping, owner-key revocation, RLS context during a background OAuth
lease renewal, unauthenticated request amplification, response caching, outbound URL IP
classification, and read-only mount aliasing in the container sandbox.

This review is an internal repository review. It is not an independent third-party security review
and does not replace the external review still required before 1.0. The findings and their test
coverage are recorded in [`docs/security-review.md`](../security-review.md).

## Decision

1. **Production transport guards.** The `production` deployment profile requires `https` for the
   server public base URL (`MA_SERVER_BASE_URL`, falling back to `MA_BASE_URL` when unset), OIDC
   issuer and JWKS URI, Vault address, S3 endpoint, and OTLP endpoint. OIDC issuer/JWKS values must
   be http(s) URLs; server base URL and S3 endpoint must be http(s) URLs without credentials, query,
   or fragment, and S3 plaintext `http` is accepted only for loopback development endpoints.
   Startup fails closed with a typed configuration error; the Helm chart mirrors the same checks at
   render time via `runtide.validateValues`. In non-production profiles, plaintext `http` for the
   server base URL is limited to loopback hosts.
2. **Admin CLI credential isolation.** `ma-server api-key`, `env-key`, and `workspace` (and the
   `admin` aliases) read credentials only from `--api-key`/`MA_API_KEY` and base URLs only from
   `--base-url`/`MA_BASE_URL`. They never fall back to `ANTHROPIC_BASE_URL`/`ANTHROPIC_API_KEY`,
   reject URLs containing credentials, queries, or fragments, require `https` for non-loopback
   hosts, and disable HTTP redirects so the admin key is not forwarded to another origin.
3. **Workspace-scoped OIDC identity.** Migration `0021_oidc_principal_workspace_scope.sql` replaces
   the global unique index on `(identity_provider, external_subject)` with
   `(workspace_id, identity_provider, external_subject)`. `runtide_oidc_principal` resolves and
   provisions mappings only inside the requested workspace, preserves existing mappings, starts new
   principals as read-only viewers, and retains its security-definer ACL. Admin-created identity
   mappings must name the configured OIDC issuer when one is configured, and identity
   provider/subject values are length- and control-character validated.
4. **Owner credential safeguards.** Revoking an API key that belongs to an owner principal requires
   `AssignOwner` permission, and the store refuses to remove the last enabled owner or the last
   owner credential. Principal-role revocation likewise rejects removing the last enabled owner.
5. **RLS context on background renewal.** The MCP OAuth refresh lease heartbeat re-enters the
   workspace RLS context inside its spawned task, because Tokio task-local context does not cross
   `tokio::spawn`. Lease renewal therefore matches rows under a restricted non-owner application
   role.
6. **Pre-authentication and response hardening.** A bounded per-client token bucket and global
   concurrent-attempt semaphore run before credential extraction and OIDC verification on all HTTP
   routes, configurable with `MA_AUTH_RATE_LIMIT_PER_MINUTE` (default 600) and
   `MA_AUTH_MAX_CONCURRENT` (default 128), returning `429` with `Retry-After`. Malformed
   `ma_key_`/`ma_env_`/`ma_st_` credential shapes are rejected before database lookup. Every `/v1`
   response carries `Cache-Control: no-store` and `Pragma: no-cache`; secret-issuance responses
   (tunnel token reveal/rotate, enrollment URLs, session-resource git credentials) also set
   `no-store`. OIDC JWKS fetches and MCP/OAuth outbound clients do not follow redirects.
7. **Shared outbound IP classification.** MCP and Git outbound guards use
   `ma_domain::net::is_global_ip`, which rejects non-global IPv4 ranges and IPv6 special-purpose,
   documentation, transition/NAT64/6to4/Teredo/ORCHID, link-local, site-local, unique-local, and
   multicast ranges, including IPv4-mapped addresses. Production MCP hosts must use HTTPS and
   pass DNS resolution plus the non-global guard unless explicitly allowlisted.
8. **Container read-only mount isolation.** The container sandbox copies registered read-only roots
   into a private sealed mirror outside the writable workdir and bind-mounts that mirror read-only.
   The writable `/workspace` bind therefore never contains sealed inodes, so hard links, renames,
   chmod, or writes from the writable bind cannot alias or alter read-only resources. The mirror is
   removed on sandbox cleanup and refuses path separators/ambiguous bind paths.

## Consequences

- Production configuration errors that previously reached runtime now fail server startup and
  Helm rendering with explicit messages.
- Existing OIDC mappings remain valid; mappings are isolated per workspace, and cross-workspace
  subject collisions no longer block or resolve logins.
- Operators using the admin CLI with `ANTHROPIC_*` variables must switch to `MA_BASE_URL` and
  `MA_API_KEY`, and non-loopback admin endpoints require HTTPS.
- Background OAuth lease renewals work under the non-owner RLS application role, and unauthenticated
  request floods are bounded before database or JWKS work.
- The security decision is enforced by tests in `crates/ma-server/src/config/tests.rs`,
  `crates/ma-server/src/middleware/tests.rs`, `crates/ma-server/tests/identity_rbac.rs`,
  `crates/ma-store/tests/oidc_identity_scope.rs`, `crates/ma-store/tests/blob_http_policy.rs`,
  `crates/ma-server/tests/mcp_oauth_validate.rs`, `crates/ma-domain/tests/ip_global.rs`,
  `crates/ma-worker/src/resources/git/tests.rs`, and
  `crates/ma-worker/src/sandbox/container/tests.rs`.
- [`docs/security-review.md`](../security-review.md) records the internal findings and fixes, and
  states that an external third-party security review is still required before 1.0.

## Rejected alternatives

- **Permit plaintext HTTP for internal production endpoints.** Rejected: bearer credentials,
  secrets, and admin keys traverse these connections; internal network position is not a
  confidentiality boundary.
- **Keep `ANTHROPIC_*` fallback in admin CLI commands.** Rejected: model-provider credentials and
  Runtide admin keys have different trust domains; implicit reuse risks sending the wrong secret or
  the admin key to a provider URL.
- **Keep global OIDC subject uniqueness.** Rejected: one workspace could pre-create another
  workspace's IdP subject mapping and deny or influence that user's login.
- **Allow owner-key revocation with ordinary admin permission.** Rejected: workspace owners are the
  recovery boundary; revoking the last owner credential can lock out administration.
- **Rely on handler-local cache headers.** Rejected: a centralized `/v1` pipeline is easier to audit
  and prevents new secret-bearing endpoints from omitting `no-store`.
- **Mount read-only resources directly from inside the writable workdir.** Rejected: shared
  filesystem inode semantics allow hard-link/rename/chmod aliasing even with a read-only bind mount.
- **Keep separate IPv4/IPv6 classifiers in MCP and Git.** Rejected: duplicated guards drift; a shared
  pure classifier is tested across IPv6 transition and special-purpose ranges.
