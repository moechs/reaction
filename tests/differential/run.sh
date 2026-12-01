#!/usr/bin/env bash
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
DIFF_DIR="$ROOT/target/diff"
BASELINE_COMMIT=${BASELINE_COMMIT:-b68ade84d73a3d1af088565d2af42fd6d4db8a83}
FIXTURES="$ROOT/tests/differential/fixtures"
RECORD=0
NO_BUILD=0
ONLY=""

usage() {
  cat <<'EOF'
Usage: tests/differential/run.sh [options]

Options:
  --record              Write v2 outputs into the fixtures' expected/ directories.
  --no-build            Reuse binaries already built in target/diff/.
  --only ID             Run only one fixture id (for example B14).
  --fixtures PATH       Use an alternate fixtures directory.
  -h, --help            Show this help.
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --record) RECORD=1; shift ;;
    --no-build) NO_BUILD=1; shift ;;
    --only) ONLY=${2:?missing fixture id}; shift 2 ;;
    --fixtures) FIXTURES=${2:?missing fixtures path}; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown option: $1" >&2; usage >&2; exit 2 ;;
  esac
done

V2="$DIFF_DIR/v2-reaction"
V3="$DIFF_DIR/v3-reaction"
V2_PLUGIN="$DIFF_DIR/v2-reaction-plugin-virtual"
V3_PLUGIN="$DIFF_DIR/v3-reaction-plugin-virtual"
BASE_SRC="$DIFF_DIR/baseline-src"
BASE_TARGET="$DIFF_DIR/baseline-target"

build_baseline() {
  if [[ -x "$V2" && -x "$V2_PLUGIN" ]]; then
    return
  fi
  mkdir -p "$DIFF_DIR"
  if [[ -d "$BASE_SRC" ]]; then
    git -C "$ROOT" worktree remove --force "$BASE_SRC" 2>/dev/null || rm -rf "$BASE_SRC"
  fi
  git -C "$ROOT" worktree add --detach "$BASE_SRC" "$BASELINE_COMMIT"
  cargo build --locked --release \
    --manifest-path "$BASE_SRC/Cargo.toml" \
    --target-dir "$BASE_TARGET" \
    -p reaction -p reaction-plugin-virtual
  cp "$BASE_TARGET/release/reaction" "$V2"
  cp "$BASE_TARGET/release/reaction-plugin-virtual" "$V2_PLUGIN"
  git -C "$ROOT" worktree remove --force "$BASE_SRC"
}

build_current() {
  cargo build --locked --release --manifest-path "$ROOT/Cargo.toml" -p reaction -p reaction-plugin-virtual
  cp "$ROOT/target/release/reaction" "$V3"
  cp "$ROOT/target/release/reaction-plugin-virtual" "$V3_PLUGIN"
}

if [[ $NO_BUILD -eq 0 ]]; then
  build_baseline
  build_current
fi

if [[ ! -x "$V2" || ! -x "$V3" || ! -x "$V2_PLUGIN" || ! -x "$V3_PLUGIN" ]]; then
  echo "differential binaries are missing; rerun without --no-build" >&2
  exit 2
fi

case_meta() {
  python3 -c 'import json,sys; print(json.load(open("case.json"))[sys.argv[1]])' "$1"
}

case_expected() {
  python3 -c 'import json,sys; print("\n".join(json.load(open("case.json"))["expected"]))'
}

wait_for_socket() {
  local elapsed=0
  while [[ ! -S ./reaction.sock ]]; do
    sleep 0.05
    elapsed=$((elapsed + 1))
    if [[ $elapsed -gt 100 ]]; then
      echo "socket did not appear" >&2
      return 1
    fi
  done
}

run_workload() {
  local version=$1 case_id=$2
  local reaction plugin
  if [[ $version == v2 ]]; then
    reaction=$V2
    plugin=$V2_PLUGIN
  else
    reaction=$V3
    plugin=$V3_PLUGIN
  fi

  local work="$DIFF_DIR/runs/$case_id/$version"
  rm -rf "$work"
  mkdir -p "$work"
  python3 "$ROOT/tests/differential/render_case.py" \
    "$FIXTURES/manifest.toml" "$case_id" "$work" "$plugin"
  cd "$work"

  local mode config local_command client expected_exit
  mode=$(case_meta mode)
  config=$(case_meta config)
  local_command=$(case_meta local_command)
  client=$(case_meta client)
  expected_exit=$(case_meta expected_exit)

  set +e
  case "$mode" in
    local)
      V3_DIFF_PASS=passed bash -c "$local_command" >stdout.txt 2>stderr.txt
      echo $? >exit_code
      ;;
    exit)
      "$reaction" start -c "$config" -s ./reaction.sock >stdout.txt 2>stderr.txt
      echo $? >exit_code
      ;;
    two-exit)
      : >stdout.txt
      : >stderr.txt
      "$reaction" start -c "$config" -s ./reaction.sock >>stdout.txt 2>>stderr.txt
      first=$?
      "$reaction" start -c "$config" -s ./reaction.sock >>stdout.txt 2>>stderr.txt
      second=$?
      echo "$second" >exit_code
      echo "$first" >first_exit_code
      ;;
    client)
      local runs client_stops
      runs=$(case_meta runs)
      client_stops=$(case_meta client_stops_daemon)
      : >stdout.txt
      : >stderr.txt
      for ((run_number = 1; run_number <= runs; run_number++)); do
        echo "$run_number" >run_number
        "$reaction" start -c "$config" -s ./reaction.sock >>stdout.txt 2>>stderr.txt &
        daemon_pid=$!
        wait_for_socket
        export REACTION=$reaction SOCKET=./reaction.sock DAEMON_PID=$daemon_pid RUN_NUMBER=$run_number V3_DIFF_PASS=passed
        bash -c "$client"
        client_code=$?
        if [[ $client_stops != True ]]; then
          kill -TERM "$daemon_pid" 2>/dev/null || true
        fi
        wait "$daemon_pid"
        daemon_code=$?
      done
      if [[ $client_code -ne 0 ]]; then
        echo "$client_code" >exit_code
      else
        echo "$daemon_code" >exit_code
      fi
      ;;
    *)
      echo "unknown mode: $mode" >&2
      exit 2
      ;;
  esac
  set -e

  if [[ $expected_exit != None && $(cat exit_code) != "$expected_exit" ]]; then
    echo "$case_id/$version: exit code $(cat exit_code), expected $expected_exit" >&2
    cat stderr.txt >&2
    return 1
  fi
}

compare_workload() {
  local case_id=$1
  local fixture="$FIXTURES/$case_id"
  local v2="$DIFF_DIR/runs/$case_id/v2"
  local v3="$DIFF_DIR/runs/$case_id/v3"
  local failed=0

  if ! diff -u "$v2/exit_code" "$v3/exit_code"; then
    echo "$case_id: exit_code differs between v2 and v3" >&2
    failed=1
  fi

  while IFS= read -r file; do
    [[ -n "$file" ]] || continue
    if [[ ! -f "$v2/$file" || ! -f "$v3/$file" ]]; then
      echo "$case_id: expected output file $file is missing" >&2
      failed=1
      continue
    fi
    if [[ $RECORD -eq 1 ]]; then
      mkdir -p "$fixture/expected"
      cp "$v2/$file" "$fixture/expected/$file"
    else
      if [[ ! -f "$fixture/expected/$file" ]]; then
        echo "$case_id: golden file expected/$file is missing" >&2
        failed=1
        continue
      fi
      if ! diff -u "$fixture/expected/$file" "$v2/$file"; then
        echo "$case_id: v2 output $file differs from golden" >&2
        failed=1
      fi
      if ! diff -u "$v2/$file" "$v3/$file"; then
        echo "$case_id: output $file differs between v2 and v3" >&2
        failed=1
      fi
    fi
  done < <(cd "$v2" && case_expected)

  return "$failed"
}

mapfile -t CASES < <(python3 -c '
import pathlib, tomllib, sys
with open(sys.argv[1], "rb") as handle:
    data = tomllib.load(handle)
for case in data["cases"]:
    print(case["id"])
' "$FIXTURES/manifest.toml")

failed=0
ran=0
for case_id in "${CASES[@]}"; do
  if [[ -n "$ONLY" && "$ONLY" != "$case_id" ]]; then
    continue
  fi
  ran=$((ran + 1))
  echo "== $case_id =="
  if ! run_workload v2 "$case_id"; then
    failed=1
    continue
  fi
  if ! run_workload v3 "$case_id"; then
    failed=1
    continue
  fi
  if ! compare_workload "$case_id"; then
    failed=1
  fi
done

if [[ $ran -eq 0 ]]; then
  echo "no fixture matched" >&2
  exit 2
fi

if [[ $failed -ne 0 ]]; then
  echo "differential suite failed" >&2
  exit 1
fi

echo "differential suite passed ($ran fixtures)"
