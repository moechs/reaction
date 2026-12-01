#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

cp -R "$ROOT/tests/differential/fixtures/." "$TMP/"
mkdir -p "$TMP/B01/expected"
printf 'deliberately wrong golden output\n' > "$TMP/B01/expected/actions.txt"

set +e
"$ROOT/tests/differential/run.sh" --no-build --fixtures "$TMP" --only B01
status=$?
set -e

if [[ $status -eq 0 ]]; then
  echo "negative test failed: harness accepted a changed golden fixture" >&2
  exit 1
fi

echo "negative test passed: harness rejected a changed golden fixture"
