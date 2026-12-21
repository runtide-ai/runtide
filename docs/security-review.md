# Internal security review

## Scope and status

- **Review type**: Internal repository security review.
- **Scope**: Repository-level security review covering server configuration and request
  authentication pipeline, admin CLI, OIDC/RBAC/RLS boundaries, MCP OAuth refresh/validation,
  worker outbound Git guards, container and Kubernetes sandbox isolation, secret issuance, and
  deployment/Helm configuration. Environment-specific controls (target Vault Transit policies,
  external IdP claims, cluster CNI NetworkPolicy, and ingress TLS) are verified per deployment
  using [`production-validation.md`](production-validation.md).
- **P0 findings**: None.
- **Compliance & deployment scope**: This document records the repository-level internal security
  review. Organizations deploying Runtide into regulated environments should conduct any
  independent security or compliance assessment required by their own policies.

Architecture decisions for the fixes are recorded in
[ADR 0031](adr/0031-security-hardening-for-1.0.md). The existing credential, tenancy, deployment,
and sandbox contracts are in ADRs 0003, 0005, 0006, 0008, 0010, 0013, 0015, 0016, 0018, 0024, and
0030.

## Findings and fix status

All listed findings have been fixed and covered by automated regression tests. Severity is assigned by the internal review
(P1 = high-impact prerequisite for production hardening; P2 = defense-in-depth or hardening gap).

| ID | Severity | Area | Finding | Fix and status |
| --- | --- | --- | --- | --- |
| F-01 | P1 | Production transport | Production profile accepted non-https OIDC issuer/JWKS, S3, OTLP, and server public base URLs; S3 client could use plaintext HTTP to non-loopback endpoints; Helm rendered these values without rejection. | **Fixed.** Production startup requires https for `MA_SERVER_BASE_URL` (and fallback `MA_BASE_URL`), `MA_OIDC_ISSUER`/`MA_OIDC_JWKS_URI`, `MA_VAULT_ADDR`, `MA_S3_ENDPOINT`, and `MA_OTEL_EXPORTER_OTLP_ENDPOINT`; OIDC issuer/JWKS must be http(s) URLs; server base URL and S3 endpoint reject credentials/query/fragment; S3 plaintext http is limited to loopback development endpoints; chart `runtide.validateValues` mirrors the production checks. Tests: `crates/ma-server/src/config/tests.rs` (`production_profile_rejects_insecure_endpoints`, `development_profile_allows_loopback_http_endpoints`, `rejects_invalid_oidc_issuer_and_s3_endpoint_urls`), `crates/ma-store/tests/blob_http_policy.rs`. |
| F-02 | P1 | Admin CLI | Admin HTTP commands accepted `ANTHROPIC_BASE_URL`/`ANTHROPIC_API_KEY` fallback, allowed non-loopback plaintext HTTP, and followed redirects, risking credential misuse or forwarding the admin key to another origin. | **Fixed.** Admin CLI uses only `MA_BASE_URL`/`MA_API_KEY` or explicit flags, rejects URL credentials/query/fragment, requires https for non-loopback hosts, and disables redirects. Tests: `crates/ma-server/src/config/tests.rs` (`admin_cli_defaults_ignore_model_provider_variables`), `crates/ma-server/src/startup/tests.rs` (`admin_cli_resolution_prefers_flags_then_defaults`). |
| F-03 | P1 | OIDC identity isolation | Global unique `(identity_provider, external_subject)` allowed one workspace to pre-create a mapping for another workspace's IdP subject and block or influence that login; identity resolution was not workspace-scoped. | **Fixed.** Migration `0021_oidc_principal_workspace_scope.sql` adds a workspace-scoped unique index and replaces `runtide_oidc_principal` with workspace-scoped lookup/provisioning that preserves existing mappings, starts new principals as viewers, retains `SECURITY DEFINER` ACL, and validates provider/subject inputs. Admin-created identity mappings must match the configured OIDC issuer; a single trailing-slash difference is tolerated, and the stored value is canonicalized to the configured issuer. Tests: `crates/ma-store/tests/oidc_identity_scope.rs` (`migration_0021_preserves_existing_mappings_and_scopes_lookup_by_workspace`), `crates/ma-server/tests/identity_rbac.rs` (`oidc_subject_mappings_are_workspace_scoped`). |
| F-04 | P1 | Owner credentials | Revoking an owner API key did not require owner-level permission and could leave the workspace without an enabled owner credential; principal-role revocation could remove the last owner. | **Fixed.** Owner-key revocation requires `AssignOwner` permission and the store preserves at least one enabled owner/owner credential; owner role revocation rejects removing the last enabled owner. Tests: `crates/ma-server/tests/identity_rbac.rs` (`admin_cannot_revoke_owner_keys_and_last_owner_credential_is_preserved`), `crates/ma-store/src/principal.rs`. |
| F-05 | P1 | Container sandbox read-only mounts | Read-only resources were bind-mounted from paths inside the writable workdir, allowing hard links, renames, chmod, or writes through the writable bind to alias or alter sealed content. | **Fixed.** Registered read-only roots are copied to a private sealed mirror outside the writable workdir, bind-mounted read-only, excluded from symlink following, cleaned on sandbox cleanup, and validated to reject ambiguous paths. Tests: `crates/ma-worker/src/sandbox/container/tests.rs` (`read_only_mounts_are_sealed_and_recreate_container_when_added`, `container_sandbox_validates_inputs_and_mount_helpers`), `crates/ma-worker/src/sandbox/container/tests/plan_contract.rs` (`maps_api_config_and_cli_args_to_the_same_hardening_contract`, `api_config_and_args_reject_invalid_mounts_and_names`), and the production validation harness in `crates/ma-worker/tests/production_sandbox_validation.rs`. |
| F-06 | P1 | RLS context in background work | MCP OAuth refresh lease heartbeat ran in a spawned task without re-entering the workspace RLS context, so renewal could fail to match rows under the non-owner application role. | **Fixed.** The heartbeat wraps lease renewal in `ma_store::rls::with_workspace_context`. Test: `crates/ma-server/tests/mcp_oauth_validate.rs` (`refresh_heartbeat_extends_lease_under_workspace_rls_context`). |
| F-07 | P1 | Outbound SSRF guards | MCP and Git guards maintained separate IP classifiers; IPv6 special-purpose/transition ranges (for example ORCHID, Teredo, benchmarking, 6to4-adjacent ranges) could diverge or be missed. | **Fixed.** Both use shared `ma_domain::net::is_global_ip`, rejecting non-global IPv4 and IPv6 special-purpose/transition/doc/multicast ranges including IPv4-mapped addresses; production MCP still requires HTTPS and DNS-safe addresses unless allowlisted. Tests: `crates/ma-domain/tests/ip_global.rs`, `crates/ma-worker/src/resources/git/tests.rs` (`validate_git_url_rejects_ipv6_transition_prefixes`, `ip_global_validation_rejects_special_ranges_and_accepts_public`), `crates/ma-harness/src/tests.rs`. |
| F-08 | P2 | Unauthenticated request handling | Unauthenticated traffic could spend database/OIDC work without a bounded per-client/global budget, and malformed key shapes still reached credential lookup. | **Fixed.** `PreAuthLimiter` enforces `MA_AUTH_RATE_LIMIT_PER_MINUTE` and `MA_AUTH_MAX_CONCURRENT` before credential extraction on `/v1/**` routes (leaving `/healthz`, `/readyz`, and `/metrics` exempt from probe 429s) with `429`/`Retry-After`, keying buckets per TCP peer IP (`ConnectInfo`) while ignoring `X-Forwarded-For` (behind ingress/SNAT all clients share one peer bucket, so size for aggregate traffic; tracked client buckets are bounded by `MAX_TRACKED_CLIENTS=4096` using bounded per-entry eviction that sweeps idle refilled buckets first and then evicts the least-depleted bucket rather than clearing all active buckets), and malformed `ma_key_`/`ma_env_`/`ma_st_` shapes are rejected before database lookup. Tests: `crates/ma-server/src/middleware/tests.rs` (`preauth_limiter_bounds_rate_and_concurrency`, `preauth_limiter_ignores_forwarded_for_and_keys_on_peer_ip`, `preauth_limiter_evicts_without_clearing_throttled_clients`, `credential_shapes_are_checked_before_database_lookup`). |
| F-09 | P2 | Response caching | `/v1` responses lacked a centralized no-store policy, risking caching of credentials and user data in proxies/browsers. | **Fixed.** Every `/v1` response receives `Cache-Control: no-store` and `Pragma: no-cache`; tunnel token reveal/rotate and user-profile enrollment responses also set `no-store`. Tests: `crates/ma-server/src/router/tests.rs` (`malformed_credentials_skip_database_and_api_responses_disable_caching`), `crates/ma-server/tests/extended_resources.rs`, `crates/ma-server/src/middleware/tests.rs`. |
| F-10 | P2 | OIDC/JWKS and secret issuance edges | JWKS verification accepted redirects; tunnel connector tokens and enrollment URLs required explicit at-rest/no-store handling across the extended deployment, tunnel, and user-profile endpoints. | **Fixed.** JWKS fetches reject redirects; tunnel connector tokens are encrypted at rest with workspace DEK/AAD and revealed only with `no-store`; enrollment URLs use a 256-bit token stored as SHA-256 with 24-hour expiry and `no-store`; tunnel certs validate a single PEM X.509 certificate and reject private-key material. Tests: `crates/ma-server/src/middleware/tests.rs` (`oidc_verifier_does_not_follow_jwks_redirects`), `crates/ma-api/tests/extended_resources_validation.rs`, `crates/ma-server/tests/extended_resources.rs`. |

## Verification links

- Configuration/transport: `crates/ma-server/src/config/tests.rs`,
  `crates/ma-store/tests/blob_http_policy.rs`.
- HTTP auth/headers/rate limiting/JWKS: `crates/ma-server/src/middleware/tests.rs`,
  `crates/ma-server/src/router/tests.rs`.
- RBAC/OIDC/RLS: `crates/ma-server/tests/identity_rbac.rs`,
  `crates/ma-store/tests/oidc_identity_scope.rs`, `crates/ma-store/tests/rls_pool_hooks.rs`.
- MCP/OAuth egress and RLS heartbeat: `crates/ma-server/tests/mcp_oauth_validate.rs`,
  `crates/ma-store/tests/vaults_oauth.rs`.
- Outbound IP classification and Git guards: `crates/ma-domain/tests/ip_global.rs`,
  `crates/ma-worker/src/resources/git/tests.rs`, `crates/ma-harness/src/tests.rs`.
- Container sandbox isolation: `crates/ma-worker/src/sandbox/container/tests.rs`,
  `crates/ma-worker/tests/sandbox_conformance.rs`,
  `crates/ma-worker/tests/production_sandbox_validation.rs` (target-runtime evidence required).
- Extended API secret-bearing surfaces: `crates/ma-api/tests/extended_resources_validation.rs`,
  `crates/ma-server/tests/extended_resources.rs`.

## Operator deployment responsibilities

- Operators should validate their target topology before serving production traffic: deployment
  configuration, multi-replica upgrade/rollback, backup/PITR restore drills, and target-runtime
  sandbox isolation ([`release-checklist.md`](release-checklist.md),
  [`production-validation.md`](production-validation.md),
  [`production-sandbox-validation.md`](production-sandbox-validation.md), [`backup-restore.md`](backup-restore.md)).
- Penetration testing, IdP-specific configuration review, and target gateway/ingress security
  review depend on the deployed environment and are the operator's responsibility.
