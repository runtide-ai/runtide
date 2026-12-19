#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
cd "$(dirname "$0")/.."

# Every environment variable read by Rust code must be documented in .env.example:
# MA_* and ANTHROPIC_* string literals, direct std::env::var("NAME") calls, and
# typed ENV_ constants declared as `const ENV_...: &str = "NAME"`.
vars=$(
  {
    find crates -name '*.rs' -not -path '*/target/*' \
      -exec grep -hoE '"(MA_|ANTHROPIC_)[A-Z0-9_]+"' {} + | tr -d '"'
    find crates -name '*.rs' -not -path '*/target/*' \
      -exec grep -hoE 'std::env::var\("[A-Z0-9_]+"\)' {} + \
      | sed -E 's/.*"([A-Z0-9_]+)".*/\1/'
    find crates -name '*.rs' -not -path '*/target/*' \
      -exec grep -hoE 'const ENV_[A-Z0-9_]+: &str = "[A-Z0-9_]+"' {} + \
      | sed -E 's/.*"([A-Z0-9_]+)".*/\1/'
  } | sort -u
)

status=0
while IFS= read -r var; do
  [ -z "$var" ] && continue
  if ! grep -qE "^${var}=" .env.example; then
    echo "environment variable ${var} is read by code but missing from .env.example" >&2
    status=1
  fi
done <<< "$vars"

exit "$status"
