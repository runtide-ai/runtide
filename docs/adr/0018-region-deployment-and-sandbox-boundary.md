# ADR 0018: Region-aware data model, deployment posture, and sandbox boundary

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0006](0006-deployment-and-sandbox-isolation.md), [ADR 0016](0016-tenancy-identity-and-isolation.md)

## Context

Production deployment needs a concrete region and isolation posture. Multi-region replication,
per-tenant clusters, and a BYOC control plane are expensive and unnecessary before the first
production release; however, storing customer data without region intent makes later compliance
and relocation expensive. Untrusted tool code must not execute in the Rust API process.

## Decision

### Region

- The first production target is a **single region**, with region-aware fields reserved in the
  workspace model: `workspace_id`, `home_region`, and `storage_region`.
- `home_region` is selected at workspace creation and is not freely mutable. Moving a workspace
  requires an audited migration job and explicit operator approval.
- API, PostgreSQL, blob storage, and worker placements should be region-local. Model-provider data
  processing may occur in a different jurisdiction; `home_region` is not a claim of complete
  provider data residency.
- Multi-region replication, active-active control planes, database-cluster routing, and BYOC
  control plane are deferred; KMS, BlobStore, Postgres, and Sandbox interfaces must allow
  replacement.

### Deployment and sandbox boundary

- Production runs container-per-work isolation through a provider-neutral `SandboxFactory`
  backed by an OCI/container runtime as the first production provider. Kubernetes/Helm is the
  primary production deployment target; Docker Compose remains the local/small development path.
- Sandboxed tools execute in external worker processes/containers, never in the API server
  process. The server/worker protocol remains ADR 0001 compatible.
- Every provider must pass the public sandbox conformance suite and declare capabilities
  (isolation, read-only mounts, resource limits, egress control, process-tree cleanup). Production
  admission rejects providers that do not satisfy `SandboxCapabilities::is_production_ready()`.
- Production defaults deny untrusted sandbox egress unless explicitly allowlisted/proxied. Read-only
  mounts, resource limits, process-tree teardown, and no-ambient-secret rules are enforced at the
  provider boundary. MicroVM/external providers can be added later behind the same contract.

## Consequences

- Region fields exist before customer data is written, enabling future workspace relocation.
- The first production provider is container-based; stronger isolation providers can be added
  without changing control-plane storage or the worker protocol.
- Deployment still needs production KMS, Blob/Postgres configuration, network policy, and repair/
  recovery procedures; this ADR does not claim multi-region availability.
- Multi-region/BYOC remain explicit future work with their own ADR.

## Rejected alternatives

- **Multi-region from day one.** Excessive control-plane, data migration, and consistency cost for
  the initial product.
- **Execution in the API process.** Violates the host isolation boundary and makes untrusted tool
  code part of the control-plane process.
- **Baking Kubernetes/container details into persisted resource models.** Prevents later microVM or
  external-provider adoption.
