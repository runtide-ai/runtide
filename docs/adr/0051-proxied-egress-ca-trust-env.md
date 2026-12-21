# ADR 0051: Proxied-egress container CA trust environment variables

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0040](0040-session-containers-and-egress-proxy.md), [ADR 0042](0042-proxied-egress-host-firewall-prerequisite.md), [sandbox and egress threat model](../threat-model-sandbox-egress.md)
- **Amends**: [ADR 0040](0040-session-containers-and-egress-proxy.md) §3 "Network mode and isolation" (TLS interception for credential injection) and §4 "Credential injection protocol" item 1 "Request path" (expands the proxy public CA trust environment to standard Node, Python, curl, and pip variables; system trust store remains unchanged)

## Context

ADR 0040 gives each proxied session container only the public certificate of the ephemeral
per-session egress CA through a read-only mounted file (`/run/runtide/ca.pem`) and injects only
`SSL_CERT_FILE` and `GIT_SSL_CAINFO` for trusting it. That covers OpenSSL-based clients and Git,
but common package and HTTP clients ignore both variables and instead read their own trust
variables:

- Node.js and npm read `NODE_EXTRA_CA_CERTS`;
- Python `requests` and pip read `REQUESTS_CA_BUNDLE`, and pip also reads `PIP_CERT`;
- curl and libcurl read `CURL_CA_BUNDLE`.

Without those variables, `npm install`, `pip install`, and curl requests inside a proxied
container fail TLS verification against the proxy's ephemeral certificate even though the proxy
and allowlist are functioning as designed. The container has a read-only root filesystem and the
ephemeral CA lives only for the session, so updating the container's system trust store
(`/etc/ssl/certs` and similar distro paths) is neither safe nor portable.

## Decision

1. **Expanded standard CA trust environment.** A proxied-egress session container receives the
   following environment entries in addition to the proxy URL variables:
   - `SSL_CERT_FILE=/run/runtide/ca.pem`
   - `GIT_SSL_CAINFO=/run/runtide/ca.pem`
   - `NODE_EXTRA_CA_CERTS=/run/runtide/ca.pem`
   - `REQUESTS_CA_BUNDLE=/run/runtide/ca.pem`
   - `CURL_CA_BUNDLE=/run/runtide/ca.pem`
   - `PIP_CERT=/run/runtide/ca.pem`

   All six point at the same read-only mounted public CA certificate. `HTTPS_PROXY` and
   `https_proxy` remain set; `HTTP_PROXY`/`http_proxy` remain gated on the development-only
   plaintext HTTP opt-in (`MA_SANDBOX_CONTAINER_EGRESS_ALLOW_HTTP`).

2. **Proxied path only.** These proxy URL and CA trust variables are injected only when egress is
   `proxied`. The `none` egress container keeps the fixed baseline environment and never receives
   a proxy URL, CA path, or trust variable.

3. **Trust boundary unchanged.** Only the public CA certificate path is exposed; the CA private
   key remains in host-side proxy memory and is destroyed with the container/proxy. No
   certificate-verification-disabling variable (such as `NODE_TLS_REJECT_UNAUTHORIZED=0`) is
   injected, and no real upstream credential enters the container environment.

4. **System trust store is not modified.** The container root filesystem stays read-only; the
   ephemeral per-session CA is not installed into `/etc/ssl/certs` or any distro system store.
   Clients that support one of the variables above trust the proxy CA; clients that ignore all of
   them and consult only the system trust store continue to fail TLS verification against the
   proxy. This is a documented limitation, not a claimed capability.

5. **No configuration or contract change.** No new worker setting, dependency, database
   migration, API wire type, or worker protocol change is introduced. Existing proxy allowlist,
   SSRF, TLS interception, firewall acknowledgement, and cleanup controls remain in force.

## Consequences

- Node/npm, Python requests/pip, curl, Git, and OpenSSL-based clients in proxied containers trust
  the ephemeral proxy CA through standard environment variables; unit and conformance tests pin
  the injected variable set and the `/run/runtide/ca.pem` path.
- `none` egress behavior is unchanged and tests assert it receives no proxy or CA trust variables.
- Clients that only read the system trust store still fail against the proxied CA; the container
  image and system trust store are not modified.
- ADR 0040 remains in force for the proxy, TLS interception, credential boundary, allowlist,
  lifecycle, and fail-closed defaults; its accepted body is unchanged and this ADR is recorded via
  its `Amended by` metadata line.

## Rejected alternatives

- **Update the container system trust store at session start.** The container root filesystem is
  read-only, the CA is ephemeral per session, and distro trust-store update paths and tooling vary;
  mutating the image or requiring writable system paths would widen the sandbox and leave stale
  CA entries.
- **Bind-mount the CA over the system CA bundle file.** It hides the image's normal public roots,
  is distro-path dependent, and still fails for clients that read a per-tool bundle path or other
  store; it also conflicts with the read-only hardening contract.
- **Disable TLS verification in clients.** Setting variables such as
  `NODE_TLS_REJECT_UNAUTHORIZED=0` or per-tool `--insecure` defaults breaks the ADR 0040 TLS
  boundary and is never injected.
- **Write per-tool configuration files (`.npmrc`, `pip.conf`, `.curlrc`) into the workspace.**
  It mutates the user workspace, must be duplicated per tool, and overrides user configuration
  where standard environment variables already cover the clients.
- **Inject CA variables for `none` egress or all containers.** It would advertise a trust file
  that does not exist in `none` mode and couple unproxied containers to proxy configuration.
