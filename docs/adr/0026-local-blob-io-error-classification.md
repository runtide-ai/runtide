# ADR 0026: Local blob IO error classification

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0022](0022-blob-storage-backed-by-object-store.md)

## Context

ADR 0022 replaced the hand-written blob implementation with `object_store`. Its first
implementation mapped every backend failure except not-found and invalid keys to
`BlobError::Http`, which made the `BlobError::Io` variant nearly dead and left local filesystem
failures indistinguishable from S3/network failures. `ma-server` treats both as internal server
errors, but the storage error contract and Debug diagnostics were misleading.

## Decision

- `map_store_error` keeps `NotFound` -> `BlobError::NotFound(key)` and routes local
  `object_store::Error::Generic` failures from `LocalFileSystem` whose source chain contains a
  `std::io::Error` to `BlobError::Io`, reconstructing the error kind and context.
- S3/HTTP/transport failures, generic backend failures without an IO source, and non-IO local
  backend failures continue to map to `BlobError::Http`.
- Local filesystem setup errors (`new_with_prefix`, directory creation) use the same classifier;
  invalid keys remain `BlobError::InvalidKey`. `ma-server` keeps mapping `Io` and `Http` to its
  internal storage error response.

## Consequences

- Local storage failures are observable as `BlobError::Io` without misclassifying S3 transport
  errors that happen to wrap an IO error in their source chain.
- The `BlobError::Io` documentation and behavior now agree; no wire response changes.
- The public enum variants remain unchanged.

## Rejected alternatives

- **Keep all non-not-found failures as `BlobError::Http`.** Hides local filesystem failures and
  leaves a misleading dead error variant.
- **Map every error with an IO source to `BlobError::Io`.** Could misclassify S3/HTTP transport
  layers that wrap socket/IO failures; the store-tag guard keeps local and remote boundaries clear.
