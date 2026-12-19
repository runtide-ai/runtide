#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
cd "$(dirname "$0")"

if [[ -z "${RUNTIDE_API_KEY:-}" ]]; then
  echo "RUNTIDE_API_KEY is required" >&2
  exit 2
fi
export RUNTIDE_BASE_URL="${RUNTIDE_BASE_URL:-http://127.0.0.1:8080}"

mvn -q -B compile exec:java
