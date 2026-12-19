#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
cd "$(dirname "$0")/.."

version="${1:-}"
if [ -z "$version" ]; then
  echo "usage: $0 <workspace-version>" >&2
  exit 2
fi

chart_version=$(sed -nE 's/^version:[[:space:]]*"?([^"[:space:]]+)"?[[:space:]]*$/\1/p' charts/runtide/Chart.yaml | head -n 1)
chart_app_version=$(sed -nE 's/^appVersion:[[:space:]]*"?([^"[:space:]]+)"?[[:space:]]*$/\1/p' charts/runtide/Chart.yaml | head -n 1)
if [ "$chart_version" != "$version" ]; then
  echo "Chart.yaml version ${chart_version:-<missing>} does not match workspace version $version" >&2
  exit 1
fi
if [ "$chart_app_version" != "$version" ]; then
  echo "Chart.yaml appVersion ${chart_app_version:-<missing>} does not match workspace version $version" >&2
  exit 1
fi

image_tag=$(awk '
  /^image:/ { in_image=1; next }
  in_image && /^[^[:space:]]/ { exit }
  in_image && /^[[:space:]]+tag:/ {
    value=$0
    sub(/^[[:space:]]+tag:[[:space:]]*/, "", value)
    gsub(/^"|"$/, "", value)
    print value
    exit
  }
' charts/runtide/values.yaml)
if [ -n "$image_tag" ] && [ "$image_tag" != "$version" ]; then
  echo "editing values.yaml image.tag ${image_tag} does not match workspace version $version" >&2
  exit 1
fi

echo "release metadata matches workspace version $version (Chart.yaml and image tag)"
