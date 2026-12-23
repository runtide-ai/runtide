# ADR 0023: OIDC JWT verification backed by jsonwebtoken

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0003](0003-tenancy-and-auth.md), [ADR 0008](0008-auth-context-and-workspace-selection.md), [ADR 0016](0016-tenancy-identity-and-isolation.md)
- **Amended by**: [ADR 0060](0060-workspace-membership-and-workspace-lifecycle.md) (ASCII issuer normalization and user-level/context scope without a workspace claim)

## Context

The OIDC bearer-token path in `ma-server/src/middleware.rs` parsed JWT segments manually, verified
RS256 signatures with `ring`'s RSA primitives, and enforced standard claims before mapping custom
workspace and role claims. The code needed to maintain the JWKS parser, key selection, rotation
cooldown, signature verification, and claim checks itself.

`jsonwebtoken` 12 provides JWT header parsing, signature verification, and standard claim validation.
Using its RustCrypto backend avoids introducing a second native crypto stack or `aws-lc-rs`.

## Decision

- `OidcVerifier` uses `jsonwebtoken::decode_header` and `jsonwebtoken::decode` with
  `DecodingKey::from_rsa_raw_components`; only `RS256` is accepted.
- Validation keeps the previous OIDC contract: issuer and audience matched, `exp` required, `nbf`
  checked when present, zero leeway, and the existing JWKS filtering (RSA, `alg` absent or `RS256`,
  `use` absent or `sig`), cache TTL, refresh cooldown, and unknown-`kid` refresh behavior.
- RSA moduli remain restricted to the former `ring` key window of 2048–8192 bits (256–1024 raw
  bytes); out-of-window keys are skipped at verification time so cache and cooldown behavior is
  unchanged.
- `validate_claims` remains authoritative for the final `exp` boundary, issuer/audience shape,
  subject, workspace claim, roles, and display name; the public `OidcClaims`, `OidcError`,
  `OidcConfig`, and `OidcVerifier` interfaces are unchanged. Verification failures still map to
  the generic bearer-token authentication error.
- Hand-written segment parsing and RSA signature verification are removed. Focused tests cover
  malformed tokens, unsupported algorithms, RSA modulus bounds, and existing claim/debug behavior.

## Consequences

- Runtide delegates JWT parsing and standard claim validation to a maintained library while keeping
  OIDC claim mapping and workspace principal provisioning local.
- `jsonwebtoken` adds RustCrypto transitive dependencies (`rsa`, ECDSA crates, `ed25519-dalek`, and
  related crates) under the `rust_crypto` feature; dependency and advisory checks must include them.
- Standard-claim failures now surface generic internal error text in debug logs, while clients still
  receive the same `401` error envelope. Tokens carrying unsupported JWS critical headers are
  rejected by the library.
- The `ring` TLS provider installation remains required for `reqwest` JWKS fetching, but JWT
  signature verification no longer calls `ring` directly.

## Rejected alternatives

- **Keep custom JWT verification.** Leaves parsing, signature verification, and standard-claim
  validation as security-sensitive Runtide-owned code.
- **Use `openidconnect`.** It adds discovery/OAuth client flows and HTTP middleware that the
  single configured JWKS verifier does not need.
- **Use `jsonwebtoken` with `aws_lc_rs`.** Introduces a second native crypto provider stack alongside
  the workspace's `ring` baseline.
- **Use `josekit`.** Broader JOSE surface than the RS256/JWKS verifier requires.
