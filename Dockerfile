# SPDX-License-Identifier: Apache-2.0
#
# Multi-stage image for the Runtide control plane (ma-server), reference
# environment worker (ma-worker), and worker launcher (ma-worker-launcher).
# Build from a tagged/committed tree with:
#
#   docker build \
#     --build-arg VERSION=0.1.0 \
#     --build-arg REVISION=$(git rev-parse HEAD) \
#     --build-arg SOURCE=$(git remote get-url origin) \
#     -t runtide:0.1.0 .
#
# The image entrypoint defaults to ma-server. Commands can be selected with:
#   docker run runtide:0.1.0 migrate
#   docker run runtide:0.1.0 ma-worker --base-url ... --environment-id ...
#   docker run runtide:0.1.0 ma-worker-launcher --config /etc/runtide/launcher.toml
#   docker run --entrypoint /usr/local/bin/ma-worker runtide:0.1.0 ...

ARG RUST_IMAGE_TAG=1.100.1-bookworm
ARG RUNTIME_IMAGE_TAG=bookworm-slim

FROM rust:${RUST_IMAGE_TAG} AS builder

ARG SOURCE_DATE_EPOCH=0
ARG VERSION=0.0.0-dev
ARG REVISION=unknown
ARG SOURCE=https://github.com/runtide-ai/runtide

# Reproducible release build: locked dependency graph, no incremental state,
# stripped symbols, and remapped Cargo registry paths.
ENV CARGO_INCREMENTAL=0 \
    CARGO_PROFILE_RELEASE_STRIP=symbols \
    CARGO_TERM_COLOR=never \
    RUSTFLAGS="--remap-path-prefix=/usr/local/cargo=/cargo --remap-path-prefix=/build=/build" \
    SOURCE_DATE_EPOCH=${SOURCE_DATE_EPOCH}

WORKDIR /build

# Build inputs only. No target directory, VCS data, or local .env is copied.
COPY Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY .cargo ./.cargo
COPY crates ./crates
COPY migrations ./migrations

RUN cargo build --locked --release --bin ma-server --bin ma-worker --bin ma-worker-launcher

FROM debian:${RUNTIME_IMAGE_TAG} AS runtime

ARG VERSION=0.0.0-dev
ARG REVISION=unknown
ARG SOURCE=https://github.com/runtide-ai/runtide
ARG CREATED=1970-01-01T00:00:00Z

LABEL org.opencontainers.image.title="runtide" \
      org.opencontainers.image.description="Runtide Managed Agents API control plane, reference environment worker, and worker launcher" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.revision="${REVISION}" \
      org.opencontainers.image.source="${SOURCE}" \
      org.opencontainers.image.created="${CREATED}" \
      org.opencontainers.image.licenses="Apache-2.0"

# Runtime needs CA certificates (rustls, no OpenSSL) and git >= 2.37 for
# github_repository hydration in ma-worker. The container sandbox provider uses
# the Docker API socket for the default `docker` runtime; `podman` or
# absolute-path runtimes require a host runtime CLI supplied by the deployment
# (see docs/helm.md).
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates git procps \
    && rm -rf /var/lib/apt/lists/* \
    && git --version \
    && groupadd --system --gid 10001 runtide \
    && useradd --system --uid 10001 --gid 10001 --home-dir /app --shell /usr/sbin/nologin runtide

COPY --from=builder --chown=10001:10001 /build/target/release/ma-server /usr/local/bin/ma-server
COPY --from=builder --chown=10001:10001 /build/target/release/ma-worker /usr/local/bin/ma-worker
COPY --from=builder --chown=10001:10001 /build/target/release/ma-worker-launcher /usr/local/bin/ma-worker-launcher
COPY --chown=10001:10001 scripts/docker-entrypoint.sh /usr/local/bin/runtide-entrypoint
RUN chmod 0755 /usr/local/bin/runtide-entrypoint \
    && mkdir -p /app/data/blobs \
    && mkdir -p /var/lib/runtide/launcher \
    && mkdir -p /etc/runtide/launcher-secret \
    && chown -R 10001:10001 /app /var/lib/runtide /etc/runtide
# The worker launcher's default work root is /var/lib/runtide/launcher. Its
# per-launch credential/provider/state files must be writable by UID 10001;
# mount an emptyDir/PVC at the configured work root when readOnlyRootFilesystem
# is enabled (the Helm chart does this). The worker work root is mounted by the
# deployment at /var/lib/runtide/work.

WORKDIR /app
USER 10001:10001

EXPOSE 8080

ENTRYPOINT ["/usr/local/bin/runtide-entrypoint"]
CMD []
