# SPDX-License-Identifier: Apache-2.0
#
# Backup/PITR/drill job image for the manifests in deploy/backup/.
# Build from the repository root, baking the repository commit so backup jobs
# record the commit they ran from:
#   docker build -f deploy/backup/Dockerfile \
#     --build-arg RUNTIDE_COMMIT="$(git rev-parse HEAD)" \
#     -t runtide-backup:1.0 .
#
# Includes the PostgreSQL server/client tools (same major version as the
# server), bash, python3, tar, gzip, openssl, findutils, and coreutils needed
# by scripts/*backup* and scripts/*pitr*.

FROM postgres:17-bookworm

# Repository commit whose scripts are copied below. Omitted builds leave it
# empty, and the backup CronJobs then fail fast instead of recording a set
# whose commit identity is unknown. The image contains no git metadata.
ARG RUNTIDE_COMMIT=""
ENV RUNTIDE_COMMIT="${RUNTIDE_COMMIT}"

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates python3 \
       openssl gzip findutils \
    && rm -rf /var/lib/apt/lists/*

COPY scripts/backup-lib.sh \
     scripts/backup-postgres.sh \
     scripts/backup-prune.sh \
     scripts/backup-set.sh \
     scripts/verify-backup-set.sh \
     scripts/restore-postgres.sh \
     scripts/restore-drill.sh \
     scripts/pitr-archive.sh \
     scripts/pitr-basebackup.sh \
     scripts/pitr-restore.sh \
     scripts/pitr-restore-drill.sh \
     /opt/runtide/scripts/
RUN chmod 0755 /opt/runtide/scripts/*.sh \
    && chown -R postgres:postgres /opt/runtide/scripts

USER postgres
WORKDIR /opt/runtide
