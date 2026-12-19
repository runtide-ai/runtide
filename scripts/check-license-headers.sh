#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
cd "$(dirname "$0")/.."

status=0
check_file() {
  if ! head -n 2 "$1" | grep -q 'SPDX-License-Identifier: Apache-2.0'; then
    echo "missing license header: $1" >&2
    status=1
  fi
}

while IFS= read -r file; do
  check_file "$file"
done < <(find crates -name '*.rs' -not -path '*/target/*' | sort)

for pattern in 'scripts/*.sh' 'scripts/*.py' '.githooks/*' '.github/workflows/*.yml' '.github/dependabot.yml' 'migrations/*.sql' 'crates/*/Cargo.toml' '.env.example' 'compat/*/*.py' 'compat/*/*.mjs' 'compat/*/*.go' 'compat/*/*.sh' 'compat/*/*/*.py' 'compat/*/*/*.mjs' 'compat/*/*/*.go' 'compat/*/src/main/java/*.java'; do
  for file in $pattern; do
    if [ -f "$file" ]; then
      check_file "$file"
    fi
  done
done

exit "$status"
