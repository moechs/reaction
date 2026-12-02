#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
V2="$ROOT/target/diff/v2-reaction"
V3="$ROOT/target/diff/v3-reaction"

if [[ ! -x "$V2" || ! -x "$V3" ]]; then
  echo "differential binaries are missing; run tests/differential/run.sh first" >&2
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
            "a": { "cmd": ["sh", "-c", "echo <ip> >> actions.txt"], "after": "1h" }
          }
        }
      }
    }
  }
}
EOF
: >actions.txt
chmod 600 config.json

python3 - <<'PY'
import json
import time

trigger_ns = int((time.time() - 30) * 1_000_000_000)
expiry_ms = int((time.time() + 3600) * 1000)
records = [
    {"t": 0, "k": 1, "v": "filter_triggers_s1.f1", "e": 0},
    {
        "t": 1,
        "k": {"m": ["7.7.7.7"], "t": str(trigger_ns)},
        "v": 1,
        "e": expiry_ms,
    },
]
with open("reaction.db", "w") as handle:
    for record in records:
        handle.write(json.dumps(record, separators=(",", ":")) + "\n")
PY

wait_for_socket() {
  for _ in $(seq 1 100); do
    [[ -S ./reaction.sock ]] && return
    sleep 0.05
  done
  echo "socket did not appear" >&2
  cat ./*.stderr >&2 2>/dev/null || true
  return 1
}

run_flush() {
  local binary=$1 label=$2
  "$binary" start -c config.json -s ./reaction.sock >"$label.stdout" 2>"$label.stderr" &
  local pid=$!
  wait_for_socket
  "$binary" flush -s ./reaction.sock -f json ip=7.7.7.7 >"$label.flush.json"
  kill -TERM "$pid" 2>/dev/null || true
  wait "$pid" || true
}

run_flush "$V3" v3
run_flush "$V2" v2

if [[ $(wc -l <actions.txt) -ne 1 ]]; then
  echo "rollback replayed a consumed trigger" >&2
  cat actions.txt >&2
  exit 1
fi
