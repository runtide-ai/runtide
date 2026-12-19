# ADR 0006: Deployment topology and sandbox isolation boundary

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0001](0001-official-worker-compatibility.md), [ADR 0004](0004-events-and-state.md)
- **Amended by**: [ADR 0009](0009-provisioning-and-clarifications.md) (strict sandbox admission, no warning override), [ADR 0018](0018-region-deployment-and-sandbox-boundary.md) (single-region model, production deployment and container sandbox boundary)

## Context

A production service must survive instance loss, deploy without downtime, and not expose hosts or
credentials to agent-executed code. The local development sandbox is convenient but is not a
security boundary.

## Decision

### Server topology

- `ma-server` is stateless: all durable state is in Postgres and the blob store. Any instance can
  serve any request; SSE fan-out uses Postgres `LISTEN/NOTIFY` with a bounded polling fallback.
- Production runs at least two replicas behind a load balancer, with migrations executed as a
  separate pre-deploy step and readiness failing while the schema is behind or the database is
  unreachable.
- Background work (lease reclamation, idempotency expiry, outbox dispatch) uses Postgres advisory
  locks or row-level lease claims so multiple replicas are safe.
- Graceful shutdown stops accepting connections, drains in-flight requests and SSE streams within a
  bounded window, and releases claims.
- Backups use Postgres point-in-time recovery plus blob-store versioning; restore procedures are
  documented and tested before 1.0.

### Sandbox isolation

- The `Sandbox` trait lives on the worker side. The **local subprocess sandbox is a development and
  test implementation only** and must be rejected for production deployment unless explicitly
  acknowledged in configuration with a warning. *(Superseded by ADR 0009: there is no warning
  override; production always refuses the local sandbox and it is allowed only under the explicit
  development deployment profile.)*
- Production workers use an isolation provider that enforces: filesystem confinement to the
  session workspace, process-group kill and timeouts, CPU/memory/disk limits, no inherited
  credentials or host sockets, and an egress policy (default deny, or explicit allowlist/proxy).
  Acceptable implementations include container isolation with seccomp/namespaces, microVMs or
  gVisor-class runtimes, or a managed sandbox provider.
- Vault and model credentials never enter the sandbox. Tool API traffic leaves through the worker
  or an egress gateway that resolves credentials outside the sandbox; model calls originate from
  the server harness.
- A worker cleans up its workspace and mounted skills/memory copies when a session ends, the work
  item stops, or its lease is lost.

## Consequences

- Worker configuration declares its sandbox provider and isolation level; capabilities are exposed
  to operators and checked at admission for calls that require them.
- Security tests cover path traversal, timeout/process-tree kill, symlink escapes, and egress
  denial before 1.0.
- Single-instance docker compose remains the developer path; Kubernetes/Helm manifests are a
  delivery artifact, not an architectural requirement.

## Rejected alternatives

- **Local subprocess sandbox as the default production sandbox.** No isolation boundary; unsafe
  for untrusted model-generated commands.
- **In-memory session or SSE state.** Blocks horizontal scaling and loses streams on restart.
- **Automatic migrations on every replica start.** Races during rolling deploys.
