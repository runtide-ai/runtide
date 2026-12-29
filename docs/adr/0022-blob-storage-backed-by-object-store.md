# ADR 0022: Blob storage backed by object_store

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0005](0005-storage-secrets-and-migrations.md)
- **Amended by**: [ADR 0026](0026-local-blob-io-error-classification.md) (local object_store IO failures surface as `BlobError::Io`), [ADR 0031](0031-security-hardening-for-1.0.md) (plaintext HTTP endpoint access limited to loopback development endpoints)
- **Implementation note**: S3 stores enable bounded retries (3 retries within a 45-second retry timeout) for idempotent blob operations while keeping the 5-second connect and 30-second request timeouts and disabled bulk delete; the decision body above is retained as accepted history.

## Context

`ma-store` previously implemented local blob storage with direct filesystem writes and S3-compatible
storage with a hand-written SigV4 signer. The local implementation used one shared `path.tmp` file
before rename, so concurrent puts to the same key could race; the S3 implementation had no retries,
multipart support, or conditional operations, and every signature helper and request path was
Runtide-owned code.

`object_store` 0.14.3 is the Apache Arrow object store implementation. It supports local filesystems
and S3-compatible endpoints behind one interface and allows Runtide to keep its existing
`BlobStore` trait, key validation, error envelope, and HTTP handlers unchanged.

## Decision

- `LocalBlobStore` and `S3BlobStore` are backed by `object_store` while preserving the public
  `BlobStore`, `LocalBlobStore`, `S3BlobStore`, `S3Config`, and `BlobError` API.
- Local storage uses `LocalFileSystem`; a missing root behaves as an empty store until the first put
  materializes it. Object-store staging files make concurrent puts to one key atomic.
- S3-compatible storage uses `AmazonS3` with explicit endpoint, bucket, region, access key, secret
  key, path-style addressing, HTTP allowed, endpoint base paths preserved beneath the bucket, and
  the existing 5 second connect and 30 second request timeouts. Retries and bulk delete stay disabled
  to preserve the previous single-request behavior.
- Keys still reject empty values, leading `/`, `..`, backslash, and control characters before
  reaching storage. Missing objects map to `BlobError::NotFound` (except idempotent delete), and
  SDK/transport failures map to `BlobError::Http` without exposing credentials.
- The hand-written SigV4 signer, its HMAC helper dependency, and tests that only verified internal
  signing helpers are removed. Behavior tests cover local concurrency, missing roots, path-style S3
  requests, endpoint prefixes, key escaping, status mapping, idempotent delete, and credential
  redaction.

## Consequences

- Runtide no longer owns an S3 signer or local staging-file implementation; upstream handles
  signing, uploads, and filesystem atomicity.
- object_store requires S3 PUT responses to include an `ETag` and sends `x-amz-checksum-crc32`;
  real S3 and MinIO satisfy this, while unusual S3-compatible proxies may not.
- Local object-store error details other than not-found surface as `BlobError::Http` instead of
  `BlobError::Io`; callers map both to server errors.
- object_store's local filesystem rejects keys whose final path segment looks like its temporary-file
  marker (`#<digits>`); generated blob keys do not use that form.
- The workspace adds the `object_store` dependency and its transitive crates; dependency reviews must
  keep the feature set minimal (`fs`, `aws-base`, `reqwest`, `ring`) and verify the deny/license gate.

## Rejected alternatives

- **Keep the hand-written local/SigV4 implementation.** Retains the concurrent temporary-file race
  and leaves retries, multipart support, and S3 compatibility behavior to custom code.
- **Use `aws-sdk-s3`.** Much larger dependency and runtime footprint for one path-style
  S3-compatible backend.
- **Use object_store's default `aws` feature.** It selects `aws-lc-rs` for TLS/signing, while the
  workspace already standardizes on `ring`; `aws-base` + `reqwest` + `ring` avoids adding a second
  crypto provider stack.
