#!/usr/bin/env python3
import json
import pathlib
import sys
import time
import tomllib


def substitutions(plugin):
    now = time.time_ns()
    return {
        "@PLUGIN@": plugin,
        "@NOW_NANOS@": str(now),
        "@PAST_NANOS@": str(now - 60_000_000_000),
        "@TRIGGER_NANOS@": str(now - 30_000_000_000),
        "@FUTURE_NANOS@": str(now + 3_600_000_000_000),
        "@PAST_MILLIS@": str((now - 60_000_000_000) // 1_000_000),
        "@TRIGGER_MILLIS@": str((now - 30_000_000_000) // 1_000_000),
        "@FUTURE_MILLIS@": str((now + 3_600_000_000_000) // 1_000_000),
    }


def render(text, plugin):
    for needle, value in substitutions(plugin).items():
        text = text.replace(needle, value)
    return text


def main():
    manifest_path = pathlib.Path(sys.argv[1])
    case_id = sys.argv[2]
    workdir = pathlib.Path(sys.argv[3])
    plugin = sys.argv[4]

    with manifest_path.open("rb") as handle:
        manifest = tomllib.load(handle)

    case = next(item for item in manifest["cases"] if item["id"] == case_id)
    workdir.mkdir(parents=True, exist_ok=True)

    for item in case.get("files", []):
        path = workdir / item["path"]
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(render(item["content"], plugin))
        path.chmod(0o600)

    for item in case.get("db_files", []):
        path = workdir / item["path"]
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(render(item["content"], plugin))
        path.chmod(0o600)

    for directory in case.get("directories", []):
        (workdir / directory).mkdir(parents=True, exist_ok=True)
        (workdir / directory).chmod(0o700)

    metadata = {
        "id": case["id"],
        "mode": case.get("mode", "exit"),
        "config": case.get("config", "config.json"),
        "expected": case.get("expected", []),
        "expected_exit": case.get("expected_exit"),
        "local_command": case.get("local_command", ""),
        "client": case.get("client", ""),
        "client_stops_daemon": case.get("client_stops_daemon", False),
        "runs": case.get("runs", 1),
    }
    (workdir / "case.json").write_text(json.dumps(metadata))


if __name__ == "__main__":
    main()
