#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Generates SHA256SUMS for release artifacts and signs them when a signer is
# configured. Signing is opt-in through environment variables so local/unsigned
# runs are explicit about whether signing was skipped:
#
#   COSIGN_KEY=/path/to/cosign.key   sign blobs with cosign and a key
#   SIGN_KEYLESS=true                sign blobs with cosign keyless OIDC
#   GPG_KEY_ID=<fingerprint>         create armored detached GPG signatures
#   REQUIRE_SIGNING=true             fail when no signer is configured
#
# A configured signer whose binary or key is missing is always a hard error.
# With no signer configured the script prints a clear "signing skipped"
# message and exits 0 unless REQUIRE_SIGNING=true.
#
# Usage:
#   scripts/release-sign.sh --output-dir dist dist/sbom.cdx.json dist/SHA256SUMS...
#   REQUIRE_SIGNING=true scripts/release-sign.sh --output-dir dist dist/artifact

set -euo pipefail

output_dir="."
require_signing="${REQUIRE_SIGNING:-false}"
files=()

while [ "$#" -gt 0 ]; do
  case "$1" in
    --output-dir)
      [ "$#" -ge 2 ] || { echo "--output-dir requires a value" >&2; exit 2; }
      output_dir="$2"
      shift 2
      ;;
    --require-signing)
      require_signing="true"
      shift
      ;;
    -h|--help)
      sed -n '2,24p' "$0"
      exit 0
      ;;
    --)
      shift
      files+=("$@")
      break
      ;;
    -*)
      echo "unknown option: $1" >&2
      exit 2
      ;;
    *)
      files+=("$1")
      shift
      ;;
  esac
done

if [ "${#files[@]}" -eq 0 ]; then
  echo "usage: $0 [--output-dir DIR] [--require-signing] FILE..." >&2
  exit 2
fi

mkdir -p "$output_dir"

sha256_file() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$1" | awk '{print $1}'
  else
    echo "no SHA-256 tool found (need sha256sum or shasum)" >&2
    exit 1
  fi
}

# Validate inputs and ensure basenames are unique in the manifest.
manifest="$output_dir/SHA256SUMS"
manifest_lines="$(mktemp)"
manifest_tmp=""
trap 'rm -f "$manifest_lines" "$manifest_tmp"' EXIT
: > "$manifest_lines"
for file in "${files[@]}"; do
  if [ ! -f "$file" ]; then
    echo "artifact not found: $file" >&2
    exit 1
  fi
  base="$(basename "$file")"
  if cut -d' ' -f3- "$manifest_lines" | grep -qxF "$base"; then
    echo "duplicate artifact basename in checksum manifest: $base" >&2
    exit 1
  fi
  hash="$(sha256_file "$file")"
  printf '%s  %s\n' "$hash" "$base" >> "$manifest_lines"
done

manifest_tmp="${output_dir}/.SHA256SUMS.tmp.$$"
sort -k2 "$manifest_lines" > "$manifest_tmp"
mv "$manifest_tmp" "$manifest"
manifest_tmp=""
echo "wrote $manifest (${#files[@]} artifacts)"

sign_files=("${files[@]}" "$manifest")

cosign_configured=false
if [ -n "${COSIGN_KEY:-}" ]; then
  cosign_configured=true
fi
if [ "${SIGN_KEYLESS:-false}" = "true" ]; then
  cosign_configured=true
fi
gpg_configured=false
if [ -n "${GPG_KEY_ID:-}" ]; then
  gpg_configured=true
fi

if [ "$cosign_configured" = true ]; then
  if ! command -v cosign >/dev/null 2>&1; then
    echo "cosign signing requested via COSIGN_KEY/SIGN_KEYLESS but cosign is not installed" >&2
    exit 1
  fi
  if [ -n "${COSIGN_KEY:-}" ] && [ ! -f "${COSIGN_KEY}" ] && [[ "${COSIGN_KEY}" != *://* ]]; then
    echo "COSIGN_KEY does not exist or is not a readable file: ${COSIGN_KEY}" >&2
    exit 1
  fi
  for file in "${sign_files[@]}"; do
    sig="$file.sig"
    rm -f "$sig" "$file.pem"
    if [ "${SIGN_KEYLESS:-false}" = "true" ]; then
      cosign sign-blob --yes \
        --output-signature "$sig" \
        --output-certificate "$file.pem" \
        "$file"
    else
      cosign sign-blob --yes \
        --key "$COSIGN_KEY" \
        --output-signature "$sig" \
        "$file"
    fi
    if [ ! -s "$sig" ]; then
      echo "cosign did not produce a signature for $file" >&2
      exit 1
    fi
    echo "signed $file with cosign ($sig)"
  done
fi

if [ "$gpg_configured" = true ]; then
  if ! command -v gpg >/dev/null 2>&1; then
    echo "GPG signing requested via GPG_KEY_ID but gpg is not installed" >&2
    exit 1
  fi
  for file in "${sign_files[@]}"; do
    asc="$file.asc"
    rm -f "$asc"
    gpg --batch --yes --armor --detach-sign \
      --local-user "$GPG_KEY_ID" \
      --output "$asc" \
      "$file"
    if [ ! -s "$asc" ]; then
      echo "gpg did not produce a signature for $file" >&2
      exit 1
    fi
    echo "signed $file with gpg ($asc)"
  done
fi

if [ "$cosign_configured" = false ] && [ "$gpg_configured" = false ]; then
  if [ "$require_signing" = true ]; then
    echo "signing required but no signer is configured (set COSIGN_KEY, SIGN_KEYLESS=true, or GPG_KEY_ID)" >&2
    exit 1
  fi
  echo "signing skipped: no COSIGN_KEY, SIGN_KEYLESS=true, or GPG_KEY_ID configured"
fi

if [ "$require_signing" = true ]; then
  echo "release artifacts signed as requested"
fi
