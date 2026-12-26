#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
set -eu

if [ "$#" -gt 0 ]; then
  case "$1" in
    ma-server)
      shift
      exec /usr/local/bin/ma-server "$@"
      ;;
    ma-worker)
      shift
      exec /usr/local/bin/ma-worker "$@"
      ;;
    ma-worker-launcher)
      shift
      exec /usr/local/bin/ma-worker-launcher "$@"
      ;;
  esac
fi

# Default command (and server subcommands such as `migrate`) is ma-server.
exec /usr/local/bin/ma-server "$@"
