#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# One-command local stack for Runtide:
#   postgres + local blob storage + migrations + ma-server + workspace bootstrap +
#   self-hosted environment/key + local ma-worker.
#
# Requires Docker with Compose v2 and curl. Development profile only.

set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$repo_root"

if ! command -v docker >/dev/null 2>&1; then
  echo "quickstart: docker is required" >&2
  exit 1
fi
if ! docker compose version >/dev/null 2>&1; then
  echo "quickstart: docker compose v2 is required" >&2
  exit 1
fi
if ! command -v curl >/dev/null 2>&1; then
  echo "quickstart: curl is required" >&2
  exit 1
fi
if ! command -v python3 >/dev/null 2>&1; then
  echo "quickstart: python3 is required for JSON parsing" >&2
  exit 1
fi

base_url="${RUNTIDE_BASE_URL:-http://127.0.0.1:8080}"
base_url="${base_url%/}"
workspace_name="${RUNTIDE_QUICKSTART_WORKSPACE:-quickstart}"

echo "quickstart: starting Postgres"
docker compose --profile app up -d --build --wait postgres

echo "quickstart: applying database migrations"
docker compose --profile app run --rm --no-deps migrate >/dev/null

echo "quickstart: bootstrapping workspace '$workspace_name'"
bootstrap_output=$(docker compose --profile app run --rm --no-deps server \
  bootstrap --workspace-name "$workspace_name" --admin)
api_key=$(printf '%s\n' "$bootstrap_output" | sed -n 's/^api_key=//p')
if [ -z "$api_key" ]; then
  echo "quickstart: bootstrap did not return an api_key" >&2
  exit 1
fi

echo "quickstart: starting ma-server"
docker compose --profile app up -d --build server
for _ in $(seq 1 60); do
  if curl -fsS "$base_url/readyz" >/dev/null 2>&1; then
    break
  fi
  sleep 0.5
done
if ! curl -fsS "$base_url/readyz" >/dev/null 2>&1; then
  echo "quickstart: ma-server did not become ready at $base_url" >&2
  docker compose --profile app logs server >&2 || true
  exit 1
fi

common_headers=(
  -H "x-api-key: $api_key"
  -H "anthropic-beta: managed-agents-2026-04-01"
  -H "anthropic-version: 2023-06-01"
  -H "content-type: application/json"
)

environment_json=$(curl -fsS -X POST "$base_url/v1/environments" \
  "${common_headers[@]}" \
  -d "{\"name\":\"${workspace_name}-environment\",\"config\":{\"type\":\"self_hosted\"}}")
environment_id=$(printf '%s' "$environment_json" | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])')

env_key_json=$(curl -fsS -X POST "$base_url/v1/runtide/admin/environments/${environment_id}/keys" \
  "${common_headers[@]}" -d '{}')
environment_key=$(printf '%s' "$env_key_json" | python3 -c 'import json,sys; print(json.load(sys.stdin)["key"])')

echo "quickstart: starting local ma-worker"
MA_WORKER_ENVIRONMENT_ID="$environment_id" \
MA_WORKER_ENVIRONMENT_KEY="$environment_key" \
  docker compose --profile app --profile worker up -d --build worker

cat <<EOF

Runtide quickstart is running.

  Base URL:        $base_url
  Workspace key:   $api_key
  Environment id:  $environment_id
  Environment key: (issued; passed to the local worker container)

Try it:

  export RUNTIDE_BASE_URL=$base_url
  export RUNTIDE_API_KEY=$api_key
  python3 examples/starter-kits/python/hello_session.py

  # or inspect the health endpoints
  curl -fsS $base_url/healthz
  curl -fsS $base_url/readyz

Stop the stack with:

  docker compose --profile app --profile worker down

Notes:
  - The local worker uses MA_SANDBOX_PROVIDER=local and is development-only.
  - Model turns require MA_ANTHROPIC_API_KEY (and optionally
    MA_ANTHROPIC_BASE_URL) to be set before running this script; no mock model
    provider is started, so turns fail until a provider is configured.
EOF
