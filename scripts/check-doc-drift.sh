#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
cd "$(dirname "$0")/.."

# Documentation drift gate: README.md and the current-state docs under docs/ must not
# describe superseded behavior. docs/adr/ records decision history and docs/roadmap.md
# records planned phases, so both are intentionally excluded.
stale_phrases=(
  'S3 SigV4'
  'path-style SigV4'
  'shells out to the configured runtime CLI'
  'must provide a runtime CLI and socket'
  'local `Sandbox`'
  'runs each sandbox through `docker`/`podman`'
  'requires a runtime CLI and socket'
)

files=$(
  {
    printf '%s\n' README.md AGENTS.md CONTRIBUTING.md deploy/backup/README.md
    find docs -type f -name '*.md' \
      -not -path 'docs/adr/*' \
      -not -path 'docs/roadmap.md'
  } | sort
)

status=0
while IFS= read -r file; do
  [ -z "$file" ] && continue
  if [ ! -f "$file" ]; then
    echo "documentation drift scan target missing: $file" >&2
    status=1
    continue
  fi
  for phrase in "${stale_phrases[@]}"; do
    matches=$(grep -nF -- "$phrase" "$file" || true)
    if [ -n "$matches" ]; then
      while IFS= read -r match; do
        echo "${file}:${match}: stale documentation phrase: ${phrase}" >&2
      done <<< "$matches"
      status=1
    fi
  done
done <<< "$files"

# Keep the agent repo map in sync with the actual workspace members.
if [ -f Cargo.toml ] && [ -f AGENTS.md ]; then
  while IFS= read -r member; do
    [ -z "$member" ] && continue
    if ! grep -Fq -- "${member}/" AGENTS.md; then
      echo "AGENTS.md repo map is missing workspace member: ${member}/" >&2
      status=1
    fi
  done < <(sed -n '/^members = \[/,/^\]/p' Cargo.toml | sed -nE 's/^[[:space:]]*"([^"]+)",?$/\1/p')
fi

exit "$status"
