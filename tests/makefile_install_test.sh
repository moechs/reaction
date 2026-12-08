#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
DESTDIR=$(mktemp -d)
trap 'rm -rf "$DESTDIR"' EXIT

CARGO_TERM_QUIET=true make -C "$ROOT" install_all DESTDIR="$DESTDIR" PREFIX=/usr >/dev/null

binaries=(
  reaction
  reaction-plugin-cluster
  reaction-plugin-container
  reaction-plugin-file
  reaction-plugin-hostfw
  reaction-plugin-httpban
  reaction-plugin-ipset
  reaction-plugin-nftables
  reaction-plugin-notify
  reaction-plugin-syslog
  reaction-plugin-virtual
)

expected=$(printf '%s\n' "${binaries[@]}" | sort)
actual=$(find "$DESTDIR/usr/bin" -maxdepth 1 -type f -printf '%f\n' | sort)
if [[ "$actual" != "$expected" ]]; then
  echo "install_all installed an unexpected binary set" >&2
  diff -u <(printf '%s\n' "$expected") <(printf '%s\n' "$actual") >&2 || true
  exit 1
fi

for binary in "${binaries[@]}"; do
  if [[ ! -x "$DESTDIR/usr/bin/$binary" ]]; then
    echo "install_all did not install an executable $binary" >&2
    exit 1
  fi
done
