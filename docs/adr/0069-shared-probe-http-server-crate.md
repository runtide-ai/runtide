# ADR 0069: Shared probe HTTP server leaf crate

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0028](0028-shared-crypto-provider-initialization-crate.md), [ADR 0067](0067-environment-worker-auto-launch.md), [`docs/architecture.md`](../architecture.md)

## Context

`ma-worker` and `ma-worker-launcher` each expose a lightweight unauthenticated HTTP/1.1 listener
for liveness, readiness, and Prometheus metrics. Both listeners implement the same bounded request
reader (4096-byte header limit), request/response timeouts (5 seconds), connection cap (64
concurrent connections), GET/HEAD method handling with `405` and `Allow: GET, HEAD`, `400`/`408`
error responses, and `Connection: close` response framing. The implementations drifted: the worker
readiness state is a `watch::Receiver<bool>` that keeps the listener open while draining and flips
`/readyz` to `503` with `runtide_worker_active 0`, while the launcher reads an
`Arc<AtomicBool>` scheduling flag for `/healthz` and stops the listener by aborting the task on
drop.

Duplicating the HTTP server loop across crates makes framing, limits, timeout, and shutdown fixes
easy to apply to one binary and miss the other. The crate boundary also needs explicit ownership:
the server mechanics have no dependency on wire types, domain state, or provider code. Both crates
already depend on leaf crates such as `ma-tls`.

## Decision

- Add a leaf workspace crate `ma-probe` that owns the shared HTTP/1.1 probe server mechanics:
  request reading with the 4096-byte limit, request and response timeouts, the connection semaphore
  and 64-connection limit, GET/HEAD validation with `405` and `Allow`, response framing
  (`Content-Type`, `Content-Length`, `Connection: close`, blank-line separator, HEAD body
  suppression), and listener task shutdown by aborting on `ProbeHandle` drop.
- Callers provide route payloads through a `ProbeHandler::respond(path)` callback returning a
  `ProbeResponse` (status, reason, content type, body). The shared server strips the query string
  and validates the method before dispatch. Crate-specific metadata, metrics rendering, route
  selection, and readiness state remain in `ma-worker` and `ma-worker-launcher`.
- `ma-worker` keeps `MA_WORKER_PROBE_ADDR` parsing and its bind error message, and supplies a
  handler that reads its shutdown watch: `/healthz` is `200 ok`, `/readyz` is `503 shutting down`
  while draining, and `/metrics` renders with `active = 0` while draining. The listener remains
  open until the handle is dropped.
- `ma-worker-launcher` keeps its bind error message and supplies a handler that reads the shared
  scheduling flag for `/healthz` (`503 not scheduling` when inactive), serves `/metrics`
  independently of scheduling, and has no `/readyz` route.
- `ma-probe` depends only on `tokio`, `thiserror`, and `tracing`; it does not depend on `ma-api`,
  `ma-domain`, `ma-tls`, or any runtime crate. `ma-worker` and `ma-worker-launcher` may depend on
  `ma-probe`; no reverse edge or server dependency is added.
- The fail-closed dependency matrix in `scripts/check-dependency-hygiene.py` registers `ma-probe` as
  a leaf and permits only `ma-worker` and `ma-worker-launcher` to depend on it.

## Invariants and non-goals

- The observable HTTP behavior of both probe listeners is unchanged: routes, status codes, headers,
  content types, response bodies, metrics text, request-size and connection limits, timeout
  behavior, HEAD/405 semantics, and unready `503` behavior remain identical.
- Metrics text and protocol field names stay identical; no new public API route, authentication
  change, or Environment Worker protocol change is introduced.
- The probe server does not add TLS, keep-alive, HTTP/2, request-body support, routing frameworks,
  or shared metrics registries. It remains a small bounded operational listener.

## Consequences

- One implementation owns probe framing, limits, timeouts, and task shutdown, so fixes and tests
  apply to both binaries.
- `ma-probe` becomes a fourth dependency-free leaf crate and is added to the workspace member list,
  architecture dependency documentation, coverage ratchet, and dependency hygiene matrix.
- Worker and launcher probe modules shrink to configuration parsing, probe metadata, route payload
  callbacks, and bind error mapping.
- The shared crate tests framing, HEAD/405, malformed/oversize/timeout requests, connection limits,
  and shutdown; per-crate tests keep endpoint payload and metrics coverage.

## Rejected alternatives

- **Keep two copies with synchronized edits.** Accepts repeated framing and timeout code and the
  drift already observed between watch-based readiness and atomic-flag scheduling.
- **Put the probe server in `ma-api` or `ma-domain`.** Those are pure wire/domain leaves without
  async or socket dependencies.
- **Share a generic HTTP framework or introduce axum in the worker crates.** Adds a larger runtime
  dependency and framework behavior to a deliberately small unauthenticated listener.
