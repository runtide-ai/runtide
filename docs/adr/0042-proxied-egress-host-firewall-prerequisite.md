# ADR 0042: Proxied egress host/network firewall prerequisite and fixed proxy port

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0040](0040-session-containers-and-egress-proxy.md), [ADR 0006](0006-deployment-and-sandbox-isolation.md), [sandbox and egress threat model](../threat-model-sandbox-egress.md)
- **Supersedes**: [ADR 0040](0040-session-containers-and-egress-proxy.md) §3 assumption that a Docker internal network alone prevents sandbox-to-host access

## Context

ADR 0040 requires that a proxied session container cannot reach the host, the control plane,
Postgres/KMS, cloud metadata, or other tenants except through the per-session egress proxy. A
Docker `internal` network removes the sandbox container's default external route, but Docker
still creates a bridge gateway IP on the host for the internal network, and the sandbox can
reach host listeners and host services reachable through that gateway IP. The worker cannot
silently repair this: it has no host `TCP/UDP` firewall or `CAP_NET_ADMIN` authority, and its
process/user boundary does not change Docker's bridge forwarding behavior.

Independent review also found that binding the proxy to an ephemeral port makes a host firewall
rule impossible to express narrowly: an operator cannot permit only the proxy listener while
denying every other host port. ADR 0040's "internal network isolation" must therefore be
stated as a deployment precondition, not as a guarantee enforced by the worker alone.

## Decision

Proxied session egress is allowed only when the deployment enforces a host/network firewall
policy for every worker host and pod:

1. Traffic from each sandbox container subnet to the host bridge gateway IP and to host
   addresses (Postgres, KMS, control plane, metadata `169.254.169.254`, etc.) is dropped,
   except TCP to the fixed per-session egress proxy port on the session network gateway.
2. UDP, QUIC, raw TCP, SSH, ICMP, and every non-proxy TCP port toward the host remain blocked;
   the sandbox has no direct internet route and no fallback when the proxy is unavailable.
3. The proxy listens only on the session network gateway IP at
   `MA_SANDBOX_CONTAINER_EGRESS_PROXY_PORT` (default `3128`, worker config requires a fixed
   port `>= 1024`; `0` is accepted only by the library seam for tests). The default bind is
   never `0.0.0.0` and never a public interface.
4. Session containers pin DNS to `127.0.0.1` via `--dns`/`HostConfig.Dns`, so name resolution
   cannot use a host-provided DNS forwarder to reach the host or bypass the proxy.
5. `ma-worker` refuses to start in `proxied` mode unless
   `MA_SANDBOX_CONTAINER_EGRESS_HOST_GATEWAY_FIREWALL_ACKNOWLEDGED=true`. Helm renders fail
   unless `worker.sandbox.container.egressHostGatewayFirewallAcknowledged=true` is explicitly
   set. The acknowledgement records operator responsibility; it is not automated proof that a
   firewall rule exists.
6. The ignored/manual Docker acceptance gate probes a non-proxy host gateway port and a
   non-allowlisted host from inside the sandbox and fails closed when either is reachable. A
   release deployment must run this gate on its target host/network policy before claiming
   proxied egress support.
7. Threat-model and operator documentation state the residual risk: if the host firewall rule
   is missing or misconfigured, the sandbox may reach host gateway listeners even though the
   proxy and allowlist still block direct external egress. Fixing that misconfiguration is an
   operator incident, not a worker feature.

## Consequences

- The worker, proxy, CA/credential injection, allowlist, and fail-closed data plane are
  implemented without requiring host `CAP_NET_ADMIN` or a privileged sidecar.
- Deployments that enable `proxied` must configure and test the host/network firewall
  prerequisite and set the acknowledgement; default `none` behavior is unchanged.
- The proxy port is fixed (default `3128`) and bounded; per-session Docker networks use distinct
  gateway IPs, so bindings do not collide on one host.
- Per-session sidecar/process network namespaces that enforce host isolation without a host
  firewall rule are out of scope for this ADR; adopting them requires a new ADR and evidence.
- ADR 0040 remains in force for credential injection, TLS interception, allowlist, DNS pinning,
  lifecycle, and fail-closed defaults; only its claim that Docker internal networking alone
  isolates the sandbox from the host is superseded here.

## Rejected alternatives

- **Rely on Docker `--internal` networking alone.** Rejected because the host bridge gateway
  remains reachable and worker configuration cannot block it.
- **Keep an ephemeral proxy port.** Rejected because the host firewall prerequisite cannot
  permit a dynamic port without opening a broad host port range.
- **Grant the worker host firewall or `CAP_NET_ADMIN` control.** Rejected for the current
  release because it expands the worker's blast radius and deployment privileges; silent
  host-level mutation is outside the worker contract.
- **Add a privileged sidecar or shared host network namespace now.** Rejected as a larger
  isolation change that needs its own design evidence, image/runtime work, and review.
- **Treat the acknowledgement flag as enforcement.** Rejected: a flag that only records intent
  must be paired with the documented firewall rule and manual gate evidence.
