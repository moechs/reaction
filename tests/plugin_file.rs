use std::{
    fs::File,
    process::{Command as StdCommand, Stdio},
    thread::sleep,
    time::{Duration, Instant},
};

use assert_cmd::{Command, cargo::cargo_bin};
use assert_fs::prelude::*;

mod common;

#[test]
fn plugin_file_emits_lines_from_text_file() {
    Command::new("cargo")
        .args(["build", "--locked", "-p", "reaction-plugin-file"])
        .unwrap();

    let tmp_dir = assert_fs::TempDir::new().unwrap();
    let template = std::fs::read_to_string("tests/test-conf/test-file.jsonnet").unwrap();
    let app_log = tmp_dir.path().join("app.log");
    let config = template.replace("__APP_LOG__", &app_log.to_string_lossy());
    tmp_dir.child("config.jsonnet").write_str(&config).unwrap();
    common::restrict_configs(tmp_dir.path()).unwrap();

    // The plugin binary belongs to another package, so Cargo does not expose a
    // CARGO_BIN_EXE_* variable for it. Resolve it next to the reaction binary.
    let reaction_bin = cargo_bin("reaction");
    let plugin_bin = reaction_bin.parent().unwrap().join(format!(
        "reaction-plugin-file{}",
        std::env::consts::EXE_SUFFIX
    ));
    tmp_dir
        .child("./target/debug/reaction-plugin-file")
        .write_file(&plugin_bin)
        .unwrap();

    let daemon_err = tmp_dir.child("daemon.err");
    let stderr = File::create(daemon_err.path()).unwrap();

    let mut child = StdCommand::new(reaction_bin)
        .args(["start", "--socket", "./s", "--config", "./config.jsonnet"])
        .current_dir(tmp_dir.path())
        .stdout(Stdio::null())
        .stderr(Stdio::from(stderr))
        .spawn()
        .unwrap();

    let marker = tmp_dir.child("triggered");
    let deadline = Instant::now() + Duration::from_secs(10);
    while !marker.path().exists() && Instant::now() < deadline {
        sleep(Duration::from_millis(50));
    }

    let triggered = marker.path().exists();
    let _ = child.kill();
    let _ = child.wait();

    let daemon_log = std::fs::read_to_string(daemon_err.path()).unwrap_or_default();
    assert!(
        triggered,
        "file plugin did not trigger the configured action\n{daemon_log}"
    );
}
