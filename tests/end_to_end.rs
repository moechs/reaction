use std::{
    error::Error,
    path::Path,
    process::{Command, Stdio},
    thread::sleep,
    time::{Duration, Instant},
};

use assert_cmd::cargo::cargo_bin_cmd;
use assert_fs::{TempDir, prelude::*};
use predicates::prelude::predicate;

mod common;

#[test]
fn non_utf8_is_stripped() -> Result<(), Box<dyn Error>> {
    let tmp_dir = TempDir::new()?;

    tmp_dir
        .child("config.jsonnet")
        .write_file(Path::new("tests/test-conf/test-binary-input.jsonnet"))?;
    common::restrict_configs(tmp_dir.path())?;

    let mut cmd = cargo_bin_cmd!("reaction");
    cmd.args(["start", "--config", "config.jsonnet"]);
    cmd.current_dir(tmp_dir.path());
    cmd.timeout(Duration::from_secs(1));
    // Expect exit code 1: all streams exited
    cmd.assert().code(predicate::eq(1));

    let expected = "received \"\x1babc \x05\"\n".repeat(3);
    tmp_dir.child("log").assert(&expected);

    Ok(())
}

#[test]
fn capture_streams_stderr() -> Result<(), Box<dyn Error>> {
    let tmp_dir = TempDir::new()?;

    tmp_dir
        .child("config.jsonnet")
        .write_file(Path::new("tests/test-conf/test-stream-stderr.jsonnet"))?;
    common::restrict_configs(tmp_dir.path())?;

    let mut cmd = cargo_bin_cmd!("reaction");
    cmd.args(["start", "--config", "config.jsonnet"]);
    cmd.current_dir(tmp_dir.path());
    cmd.timeout(Duration::from_secs(1));
    // Expect exit code 1: all streams exited
    cmd.assert().code(predicate::eq(1));

    let mut expected = String::new();
    for n in 1..=5 {
        expected += &format!("{n}\n");
    }
    tmp_dir.child("log").assert(&expected);

    Ok(())
}

#[test]
fn manually_trigger_filter() -> Result<(), Box<dyn Error>> {
    let tmp_dir = TempDir::new()?;

    tmp_dir
        .child("config.jsonnet")
        .write_file(Path::new("tests/test-conf/test-trigger.jsonnet"))?;
    common::restrict_configs(tmp_dir.path())?;

    // start daemon
    let cmd = cargo_bin_cmd!("reaction");
    let program = cmd.get_program();
    let mut cmd = Command::new(program);
    cmd.args(["start", "--config", "config.jsonnet"]);
    cmd.current_dir(tmp_dir.path());
    cmd.stdin(Stdio::null());
    let mut daemon = cmd.spawn()?;
    let start = Instant::now();

    // wait for socket to be created
    loop {
        sleep(Duration::from_millis(10));

        let c = tmp_dir.child("reaction.sock");
        if c.exists() {
            break;
        }

        let elapsed = Instant::now() - start;
        if elapsed > Duration::from_secs(1) {
            let _ = daemon.kill();
            let _ = daemon.wait();
            panic!("Daemon did not create socket");
        }
    }

    let socket = tmp_dir.child("reaction.sock");
    let socket_path = socket.path().to_str().unwrap();

    // trigger event manually
    let mut cmd_trigger = cargo_bin_cmd!("reaction");
    cmd_trigger.current_dir(tmp_dir.path());
    cmd_trigger.args(["trigger", "--socket", socket_path, "s1.f1", "num=95"]);
    cmd_trigger.timeout(Duration::from_secs(1));
    cmd_trigger.assert().success();

    // wait for daemon exit
    loop {
        sleep(Duration::from_millis(100));

        if let Some(res) = daemon.try_wait()? {
            assert_eq!(
                res.code(),
                Some(1),
                "Expect exit code 1: All streams exited"
            );
            break;
        }

        let elapsed = Instant::now() - start;
        if elapsed > Duration::from_secs(2) {
            let _ = daemon.kill();
            let _ = daemon.wait();
            panic!("Daemon did not exit");
        }
    }

    tmp_dir.child("log").assert("95\n");

    Ok(())
}

#[test]
fn filter_regex_match_eol() -> Result<(), Box<dyn Error>> {
    let tmp_dir = TempDir::new()?;

    tmp_dir
        .child("config.jsonnet")
        .write_file(Path::new("tests/test-conf/test-eol-match.jsonnet"))?;
    common::restrict_configs(tmp_dir.path())?;

    let mut cmd = cargo_bin_cmd!("reaction");
    cmd.args(["start", "--config", "config.jsonnet"]);
    cmd.current_dir(tmp_dir.path());
    cmd.timeout(Duration::from_secs(1));
    // Expect exit code 1: all streams exited
    cmd.assert().code(predicate::eq(1));

    let mut expected = String::new();
    for i in 1..=5 {
        expected += &format!("{i}\n");
    }
    tmp_dir.child("log").assert(&expected);

    Ok(())
}
