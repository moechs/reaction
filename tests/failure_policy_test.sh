#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
REACTION="$ROOT/target/release/reaction"

if [[ ! -x "$REACTION" ]]; then
  echo "release binary is missing; run cargo build --locked --release --workspace first" >&2
  exit 2
fi

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cd "$work"

cat >config.json <<'EOF'
{
  "state_directory": ".",
  "runtime_directory": ".",
  "patterns": { "ip": { "type": "ip" } },
  "streams": {
    "s1": {
      "cmd": ["sh", "-c", "sleep 30"],
      "filters": {
        "f1": {
          "regex": ["^<ip>$"],
          "actions": {
            "a": { "cmd": ["sh", "-c", "true"], "after": "1h" }
          }
        }
      }
    }
  }
}
EOF
chmod 600 config.json

python3 - <<'PY'
import json
import time

record = {
    "t": 0,
    "k": 1,
    "v": "filter_triggers_s1.f1",
    "e": 0,
}
bad = {
    "t": 1,
    "k": {"m": ["7.7.7.7"], "t": str(int(time.time() * 1_000_000_000))},
    "v": "not-a-number",
    "e": int((time.time() + 3600) * 1000),
}
with open("reaction.db", "w") as handle:
    for entry in (record, bad):
        handle.write(json.dumps(entry, separators=(",", ":")) + "\n")
PY

set +e
"$REACTION" start -c config.json -s ./reaction.sock >combined.txt 2>&1
code=$?
set -e

if [[ $code -ne 1 ]]; then
  echo "startup abort expected, got exit code $code" >&2
  cat combined.txt >&2
  exit 1
fi

if ! grep -q 'v3::persistence::typed_tree_conversion_failed' combined.txt; then
  echo "missing typed_tree_conversion_failed event" >&2
  cat combined.txt >&2
  exit 1
fi
if ! grep -q 'filter=s1.f1' combined.txt; then
  echo "missing filter field" >&2
  cat combined.txt >&2
  exit 1
fi
if ! grep -q 'error=' combined.txt; then
  echo "missing error field" >&2
  cat combined.txt >&2
  exit 1
fi
