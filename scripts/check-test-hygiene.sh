#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
cd "$(dirname "$0")/.."

# Test hygiene gate:
# - CREATE DATABASE / DROP DATABASE are only allowed in shared helpers under tests/support/**;
# - fixed sleeps are not allowed in test files or inline #[cfg(test)] regions
#   (tests must wait on observable state);
# - inline #[cfg(test)] code may not grow beyond scripts/inline-test-baseline.json.
status=0

test_dirs=()
for dir in crates/*/tests tests; do
  if [ -d "$dir" ]; then
    test_dirs+=("$dir")
  fi
done

if [ "${#test_dirs[@]}" -eq 0 ]; then
  echo "test hygiene gate: no test directories found to scan" >&2
  exit 1
fi

files=$(
  for dir in "${test_dirs[@]}"; do
    find "$dir" -type f -name '*.rs'
  done | sort
)

check_database_prefix() {
  local file=$1
  case "$file" in
    tests/support/*|*/tests/support/*)
      ;;
    *)
      local matches
      matches=$(grep -nE '(^|[^A-Za-z0-9_])(CREATE|DROP)[[:space:]]+DATABASE([^A-Za-z0-9_]|$)' "$file" || true)
      if [ -n "$matches" ]; then
        while IFS= read -r match; do
          echo "${file}:${match}: CREATE/DROP DATABASE is only allowed under tests/support/" >&2
        done <<< "$matches"
        status=1
      fi
      ;;
  esac
}

# Reads "lineno:text" lines on stdin and rejects fixed sleeps and grouped sleep imports.
check_sleeps() {
  local file=$1
  local lineno text
  while IFS=: read -r lineno text; do
    [ -z "$lineno" ] && continue
    if [[ "$text" == *"tokio::time::sleep"* || "$text" == *"std::thread::sleep"* ]]; then
      echo "${file}:${lineno}:${text}: fixed sleep is not allowed in tests" >&2
      status=1
    fi
    if [[ "$text" =~ (tokio::time|std::thread)::\{[^}]*sleep[^A-Za-z0-9_] ]]; then
      echo "${file}:${lineno}:${text}: fixed sleep import is not allowed in tests" >&2
      status=1
    fi
  done
}

# Emits every line that belongs to a #[cfg(test)] item/block with its 1-based line number.
emit_cfg_test_lines() {
  awk '
    function strip(line,   s) {
      s = line
      sub(/\/\/.*$/, "", s)
      gsub(/"[^"]*"/, "", s)
      return s
    }
    function brace_delta(line,   s, o, c) {
      s = strip(line)
      o = gsub(/\{/, "{", s)
      s = strip(line)
      c = gsub(/\}/, "}", s)
      return o - c
    }
    BEGIN { active = 0; depth = 0; expect_item = 0 }
    {
      if (!active) {
        if ($0 ~ /^[[:space:]]*#\[cfg\(test\)\]/) {
          active = 1
          depth = 0
          expect_item = 1
          print NR ":" $0
          s = strip($0)
          sub(/^[[:space:]]*#\[cfg\(test\)\][[:space:]]*/, "", s)
          if (s != "" && s ~ /;$/ && index(s, "{") == 0) {
            active = 0
          } else if (s ~ /\{/ && brace_delta(s) <= 0) {
            active = 0
          }
        }
        next
      }
      print NR ":" $0
      delta = brace_delta($0)
      depth += delta
      if (depth == 0) {
        if (index($0, "{") > 0 || (expect_item && strip($0) ~ /;/)) {
          active = 0
        }
      }
      if (index($0, "{") > 0) {
        expect_item = 0
      }
    }
  ' "$1"
}

is_inline_src_test_file() {
  case "$1" in
    */src/tests.rs|*/src/*/tests.rs|*/src/tests/*.rs|*/src/*/tests/*.rs) return 0 ;;
    *) return 1 ;;
  esac
}

while IFS= read -r file; do
  [ -z "$file" ] && continue
  check_database_prefix "$file"
  check_sleeps "$file" < <(awk '{ printf "%d:%s\n", NR, $0 }' "$file")
done <<< "$files"

# Inline test modules under crates/*/src.
while IFS= read -r file; do
  [ -z "$file" ] && continue
  if is_inline_src_test_file "$file"; then
    check_database_prefix "$file"
    check_sleeps "$file" < <(awk '{ printf "%d:%s\n", NR, $0 }' "$file")
  else
    check_sleeps "$file" < <(emit_cfg_test_lines "$file")
  fi
done < <(find crates -type f -path '*/src/*' -name '*.rs' 2>/dev/null | sort)

if ! python3 scripts/check-inline-tests.py; then
  status=1
fi

exit "$status"
