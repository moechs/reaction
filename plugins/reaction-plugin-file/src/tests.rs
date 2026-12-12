use std::{
    collections::BTreeSet,
    fs::OpenOptions,
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use reaction_plugin::{Line, Value, shutdown::ShutdownController};
use remoc::rch::mpsc;
use tempfile::TempDir;
use tokio::{
    sync::{mpsc as tokio_mpsc, watch},
    task::JoinHandle,
    time::timeout,
};
use tokio_util::sync::CancellationToken;

use crate::{
    backend::{PollingWatcher, glob_base_dir, wait_wakeup},
    clock::StreamClock,
    config::{PluginOptions, Start, StreamOptions, TruncateDetection},
    follower::{Follower, FollowerRuntime},
    log::LogThrottle,
    plugin::Sink,
    template,
};

fn plugin_options() -> PluginOptions {
    PluginOptions {
        poll_interval: Duration::from_millis(10),
        retry_delay: Duration::from_millis(10),
        wait_for_file: true,
    }
}

fn stream_options(path: &Path, start: Start) -> StreamOptions {
    StreamOptions {
        path: Some(path.to_string_lossy().into_owned()),
        start,
        ..StreamOptions::default()
    }
}

fn write_file(path: &Path, contents: &[u8]) {
    std::fs::write(path, contents).unwrap();
}

fn append_file(path: &Path, contents: &str) {
    let mut file = OpenOptions::new().append(true).open(path).unwrap();
    file.write_all(contents.as_bytes()).unwrap();
}

struct FollowerHarness {
    handle: JoinHandle<()>,
    rx: mpsc::Receiver<Line>,
    controller: ShutdownController,
    stop: CancellationToken,
}

async fn spawn_follower(
    path: &Path,
    options: StreamOptions,
    plugin_options: PluginOptions,
) -> FollowerHarness {
    spawn_follower_with_capacity(path, options, plugin_options, 64).await
}

async fn spawn_follower_with_capacity(
    path: &Path,
    options: StreamOptions,
    plugin_options: PluginOptions,
    capacity: usize,
) -> FollowerHarness {
    let controller = ShutdownController::new();
    let (tx, rx) = mpsc::with_local_buffer(capacity);
    let stop = CancellationToken::new();
    let stream_stop = CancellationToken::new();
    let follower = Follower::new(
        path.to_path_buf(),
        options,
        FollowerRuntime {
            tx,
            clock: StreamClock::default(),
            throttle: Arc::new(LogThrottle::default()),
            shutdown: controller.token(),
            stop: stop.clone(),
            stream_stop: stream_stop.clone(),
            plugin_options,
            initial: true,
            wake_rx: watch::channel(0).1,
        },
    )
    .await
    .unwrap();
    let handle = tokio::spawn(async move { follower.run().await });
    FollowerHarness {
        handle,
        rx,
        controller,
        stop,
    }
}

async fn recv_line(rx: &mut mpsc::Receiver<Line>) -> Line {
    timeout(Duration::from_secs(1), rx.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

async fn no_line(rx: &mut mpsc::Receiver<Line>) {
    assert!(
        timeout(Duration::from_millis(100), rx.recv())
            .await
            .is_err()
    );
}

fn json_value(value: serde_json::Value) -> Value {
    value.into()
}

#[test]
fn config_rejects_unknown_stream_fields() {
    let value = json_value(serde_json::json!({
        "path": "/tmp/app.log",
        "unexpected": true,
    }));
    assert!(StreamOptions::parse("app", value).is_err());
}

#[test]
fn config_requires_exactly_one_path_selector() {
    let none = json_value(serde_json::json!({}));
    assert!(StreamOptions::parse("app", none).is_err());

    let both = json_value(serde_json::json!({
        "path": "/tmp/app.log",
        "glob": "/tmp/*.log",
    }));
    assert!(StreamOptions::parse("app", both).is_err());
}

#[test]
fn config_accepts_prefix_options() {
    let prefix = json_value(serde_json::json!({
        "path": "/tmp/app.log",
        "prefix": "{file_name}: ",
        "truncate_detection": "size+mtime",
    }));
    assert!(StreamOptions::parse("app", prefix).is_ok());
}

#[test]
fn config_defaults_to_five_second_poll_interval() {
    assert_eq!(
        PluginOptions::default().poll_interval,
        Duration::from_secs(5)
    );
}

#[tokio::test]
async fn closed_wakeup_channel_is_not_treated_as_an_event() {
    let (tx, rx) = tokio_mpsc::channel(1);
    drop(tx);
    let mut receiver = Some(rx);
    assert!(!wait_wakeup(&mut receiver).await);
}

#[test]
fn literal_glob_watches_parent_directory() {
    assert_eq!(
        glob_base_dir("/var/log/app.log"),
        Some(PathBuf::from("/var/log"))
    );
    assert_eq!(
        glob_base_dir("/var/log/app-*.log"),
        Some(PathBuf::from("/var/log"))
    );
}

#[test]
fn config_rejects_invalid_prefix_templates() {
    for prefix in ["{unknown}", "{path", "path}", "{{}"] {
        let value = json_value(serde_json::json!({
            "path": "/tmp/app.log",
            "prefix": prefix,
        }));
        assert!(StreamOptions::parse("app", value).is_err());
    }

    let long = "x".repeat(4097);
    let value = json_value(serde_json::json!({
        "path": "/tmp/app.log",
        "prefix": long,
    }));
    assert!(StreamOptions::parse("app", value).is_err());
}

#[tokio::test]
async fn appended_lines_are_emitted_after_start() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("app.log");
    write_file(&path, b"old\n");

    let mut harness =
        spawn_follower(&path, stream_options(&path, Start::End), plugin_options()).await;
    no_line(&mut harness.rx).await;

    append_file(&path, "new\n");
    let line = recv_line(&mut harness.rx).await;
    assert_eq!(line.0, "new");

    harness.controller.ask_shutdown();
    let _ = harness.handle.await;
}

#[tokio::test]
async fn starting_at_beginning_emits_existing_lines() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("app.log");
    write_file(&path, b"first\nsecond\n");

    let mut harness = spawn_follower(
        &path,
        stream_options(&path, Start::Beginning),
        plugin_options(),
    )
    .await;

    assert_eq!(recv_line(&mut harness.rx).await.0, "first");
    assert_eq!(recv_line(&mut harness.rx).await.0, "second");

    harness.controller.ask_shutdown();
    let _ = harness.handle.await;
}

#[tokio::test]
async fn rename_create_rotation_drains_old_file_then_reads_new_file() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("app.log");
    let rotated = dir.path().join("app.log.1");
    write_file(&path, b"old\n");

    let mut harness =
        spawn_follower(&path, stream_options(&path, Start::End), plugin_options()).await;

    append_file(&path, "old-tail\n");
    assert_eq!(recv_line(&mut harness.rx).await.0, "old-tail");

    std::fs::rename(&path, &rotated).unwrap();
    write_file(&path, b"new\n");

    assert_eq!(recv_line(&mut harness.rx).await.0, "new");

    harness.controller.ask_shutdown();
    let _ = harness.handle.await;
}

#[tokio::test]
async fn copytruncate_resets_offset() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("app.log");
    write_file(&path, b"before\n");

    let mut harness = spawn_follower(
        &path,
        stream_options(&path, Start::Beginning),
        plugin_options(),
    )
    .await;
    assert_eq!(recv_line(&mut harness.rx).await.0, "before");

    append_file(&path, "still-before\n");
    assert_eq!(recv_line(&mut harness.rx).await.0, "still-before");

    write_file(&path, b"after\n");
    assert_eq!(recv_line(&mut harness.rx).await.0, "after");

    harness.controller.ask_shutdown();
    let _ = harness.handle.await;
}

#[tokio::test]
async fn deleted_and_recreated_file_is_reattached() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("app.log");
    write_file(&path, b"old\n");

    let mut harness =
        spawn_follower(&path, stream_options(&path, Start::End), plugin_options()).await;

    append_file(&path, "before-delete\n");
    assert_eq!(recv_line(&mut harness.rx).await.0, "before-delete");

    std::fs::remove_file(&path).unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    write_file(&path, b"after-recreate\n");

    assert_eq!(recv_line(&mut harness.rx).await.0, "after-recreate");

    harness.controller.ask_shutdown();
    let _ = harness.handle.await;
}

#[tokio::test]
async fn partial_line_is_emitted_only_after_newline() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("app.log");
    write_file(&path, b"partial");

    let mut harness = spawn_follower(
        &path,
        stream_options(&path, Start::Beginning),
        plugin_options(),
    )
    .await;
    no_line(&mut harness.rx).await;

    append_file(&path, "-line\n");
    assert_eq!(recv_line(&mut harness.rx).await.0, "partial-line");

    harness.controller.ask_shutdown();
    let _ = harness.handle.await;
}

#[tokio::test]
async fn truncation_discards_partial_line() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("app.log");
    write_file(&path, b"partial");

    let mut harness = spawn_follower(
        &path,
        stream_options(&path, Start::Beginning),
        plugin_options(),
    )
    .await;
    no_line(&mut harness.rx).await;

    write_file(&path, b"fresh\n");
    assert_eq!(recv_line(&mut harness.rx).await.0, "fresh");

    harness.controller.ask_shutdown();
    let _ = harness.handle.await;
}

#[tokio::test]
async fn crlf_invalid_utf8_and_ansi_escapes_are_normalized() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("app.log");
    write_file(&path, b"bad\xff\x1b[31mred\x1b[0m\r\n");

    let mut options = stream_options(&path, Start::Beginning);
    options.strip_ansi = true;
    options.strip_cr = true;

    let mut harness = spawn_follower(&path, options, plugin_options()).await;
    assert_eq!(recv_line(&mut harness.rx).await.0, "badred");

    harness.controller.ask_shutdown();
    let _ = harness.handle.await;
}

#[tokio::test]
async fn max_line_bytes_truncates_on_character_boundary() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("app.log");
    write_file(&path, "éééé\n".as_bytes());

    let mut options = stream_options(&path, Start::Beginning);
    options.max_line_bytes = 5;

    let mut harness = spawn_follower(&path, options, plugin_options()).await;
    assert_eq!(recv_line(&mut harness.rx).await.0, "éé");

    harness.controller.ask_shutdown();
    let _ = harness.handle.await;
}

#[tokio::test]
async fn glob_discovers_new_files_and_retires_removed_files() {
    let dir = TempDir::new().unwrap();
    let first = dir.path().join("a.log");
    let second = dir.path().join("b.log");
    write_file(&first, b"a\n");

    let sink = Sink {
        stream_name: "app".into(),
        options: StreamOptions {
            glob: Some(format!("{}/*.log", dir.path().display())),
            ..StreamOptions::default()
        },
        tx: mpsc::with_local_buffer(4).0,
        clock: StreamClock::default(),
        stream_stop: CancellationToken::new(),
    };
    let controller = ShutdownController::new();
    let watcher = PollingWatcher::new(
        sink,
        plugin_options(),
        Arc::new(LogThrottle::default()),
        controller.token(),
    )
    .unwrap();

    let discovered = watcher.discover().await.unwrap();
    assert_eq!(discovered, BTreeSet::from([first.clone()]));

    write_file(&second, b"b\n");
    let discovered = watcher.discover().await.unwrap();
    assert_eq!(discovered, BTreeSet::from([first.clone(), second.clone()]));

    std::fs::remove_file(&first).unwrap();
    let discovered = watcher.discover().await.unwrap();
    assert_eq!(discovered, BTreeSet::from([second]));
}

#[test]
fn receive_timestamps_are_non_decreasing() {
    let clock = StreamClock::default();
    let first = clock.now();
    let second = clock.now();
    assert!(second >= first);
}

#[tokio::test]
async fn shutdown_stops_follower() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("app.log");
    write_file(&path, b"line\n");

    let harness = spawn_follower(&path, stream_options(&path, Start::End), plugin_options()).await;

    harness.controller.ask_shutdown();
    timeout(Duration::from_secs(1), harness.handle)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn stop_cancellation_drains_remaining_complete_lines() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("app.log");
    write_file(&path, b"first\n");

    let mut harness =
        spawn_follower(&path, stream_options(&path, Start::End), plugin_options()).await;

    append_file(&path, "second\n");
    tokio::time::sleep(Duration::from_millis(20)).await;
    harness.stop.cancel();
    let _ = harness.handle.await;

    let mut emitted = Vec::new();
    while let Ok(received) = timeout(Duration::from_millis(50), harness.rx.recv()).await {
        match received {
            Ok(Some(line)) => emitted.push(line.0),
            Ok(None) | Err(_) => break,
        }
    }
    assert!(emitted.contains(&"second".to_string()));
}

#[tokio::test]
async fn shutdown_interrupts_a_stalled_rotation_drain() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("app.log");
    write_file(&path, b"first\n");

    // Two slots, one of which is already used below, so the drain fills the
    // stream and then waits out the send timeout for every chunk.
    let harness = spawn_follower_with_capacity(
        &path,
        stream_options(&path, Start::End),
        plugin_options(),
        2,
    )
    .await;

    append_file(&path, "second\n");
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Appending and rotating without yielding keeps the follower from reading
    // the old descriptor before it is rotated.
    append_file(&path, &"old line\n".repeat(64 * 1024));
    std::fs::rename(&path, dir.path().join("app.log.1")).unwrap();
    write_file(&path, b"new\n");
    tokio::time::sleep(Duration::from_millis(50)).await;

    harness.controller.ask_shutdown();
    timeout(Duration::from_secs(1), harness.handle)
        .await
        .expect("shutdown must not wait for a stalled drain")
        .unwrap();
}

#[tokio::test]
async fn missing_file_is_retried_when_waiting_is_enabled() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("app.log");

    let mut harness =
        spawn_follower(&path, stream_options(&path, Start::End), plugin_options()).await;
    no_line(&mut harness.rx).await;

    write_file(&path, b"appeared\n");
    assert_eq!(recv_line(&mut harness.rx).await.0, "appeared");

    harness.controller.ask_shutdown();
    let _ = harness.handle.await;
}

#[tokio::test]
async fn missing_file_fails_when_waiting_is_disabled() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("app.log");
    let mut options = plugin_options();
    options.wait_for_file = false;

    let result = Follower::new(
        path.clone(),
        stream_options(&path, Start::End),
        FollowerRuntime {
            tx: mpsc::with_local_buffer(4).0,
            clock: StreamClock::default(),
            throttle: Arc::new(LogThrottle::default()),
            shutdown: ShutdownController::new().token(),
            stop: CancellationToken::new(),
            stream_stop: CancellationToken::new(),
            plugin_options: options,
            initial: true,
            wake_rx: watch::channel(0).1,
        },
    )
    .await;

    assert!(result.is_err());
}

#[tokio::test]
async fn backpressure_does_not_drop_lines() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("app.log");
    write_file(&path, b"a\nb\nc\n");

    let mut harness = spawn_follower_with_capacity(
        &path,
        stream_options(&path, Start::Beginning),
        plugin_options(),
        1,
    )
    .await;

    assert_eq!(recv_line(&mut harness.rx).await.0, "a");
    assert_eq!(recv_line(&mut harness.rx).await.0, "b");
    assert_eq!(recv_line(&mut harness.rx).await.0, "c");

    harness.controller.ask_shutdown();
    let _ = harness.handle.await;
}

#[test]
fn config_rejects_empty_selectors_and_invalid_values() {
    for config in [
        serde_json::json!({ "path": "" }),
        serde_json::json!({ "glob": "" }),
        serde_json::json!({ "path": "/tmp/a.log", "exclude": ["*.gz"] }),
        serde_json::json!({ "path": "/tmp/a.log", "start": "middle" }),
        serde_json::json!({ "path": "/tmp/a.log", "timestamp": "message" }),
        serde_json::json!({ "path": "/tmp/a.log", "max_line_bytes": 0 }),
        serde_json::json!({ "path": "/tmp/a.log", "max_line_bytes": 1048577 }),
        serde_json::json!({ "glob": "[" }),
        serde_json::json!({ "glob": "/tmp/*.log", "exclude": ["["] }),
        serde_json::json!({ "path": "/tmp/a.log", "truncate_detection": "unknown" }),
    ] {
        assert!(StreamOptions::parse("app", json_value(config)).is_err());
    }

    assert!(
        PluginOptions::parse(vec![json_value(serde_json::json!({
            "poll_interval": "not-a-duration"
        }))])
        .is_err()
    );
    assert!(
        PluginOptions::parse(vec![json_value(serde_json::json!({
            "poll_interval": "1ms"
        }))])
        .is_err()
    );
}

#[tokio::test]
async fn cr_and_ansi_are_preserved_when_disabled() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("app.log");
    write_file(&path, b"keep\r\x1b[31mred\x1b[0m\n");

    let mut options = stream_options(&path, Start::Beginning);
    options.strip_cr = false;
    options.strip_ansi = false;

    let mut harness = spawn_follower(&path, options, plugin_options()).await;
    assert_eq!(
        recv_line(&mut harness.rx).await.0,
        "keep\r\x1b[31mred\x1b[0m"
    );

    harness.controller.ask_shutdown();
    let _ = harness.handle.await;
}

#[tokio::test]
async fn runtime_glob_files_are_read_from_start_when_start_is_end() {
    let dir = TempDir::new().unwrap();
    let (tx, mut rx) = mpsc::with_local_buffer(8);
    let sink = Sink {
        stream_name: "app".into(),
        options: StreamOptions {
            glob: Some(format!("{}/*.log", dir.path().display())),
            start: Start::End,
            ..StreamOptions::default()
        },
        tx,
        clock: StreamClock::default(),
        stream_stop: CancellationToken::new(),
    };
    let controller = ShutdownController::new();
    let mut watcher = PollingWatcher::new(
        sink,
        plugin_options(),
        Arc::new(LogThrottle::default()),
        controller.token(),
    )
    .unwrap();
    watcher.start().await.unwrap();
    let manager = tokio::spawn(async move { watcher.manager().await });

    write_file(&dir.path().join("late.log"), b"late1\nlate2\n");
    assert_eq!(recv_line(&mut rx).await.0, "late1");
    assert_eq!(recv_line(&mut rx).await.0, "late2");

    controller.ask_shutdown();
    let _ = manager.await;
}

#[tokio::test]
async fn closed_stream_stops_only_its_follower() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("app.log");
    write_file(&path, b"line\n");

    let controller = ShutdownController::new();
    let global_token = controller.token();
    let (tx, rx) = mpsc::with_local_buffer(8);
    drop(rx);
    let stream_stop = CancellationToken::new();
    let follower = Follower::new(
        path.clone(),
        stream_options(&path, Start::Beginning),
        FollowerRuntime {
            tx,
            clock: StreamClock::default(),
            throttle: Arc::new(LogThrottle::default()),
            shutdown: global_token.clone(),
            stop: CancellationToken::new(),
            stream_stop: stream_stop.clone(),
            plugin_options: plugin_options(),
            initial: true,
            wake_rx: watch::channel(0).1,
        },
    )
    .await
    .unwrap();
    let handle = tokio::spawn(async move { follower.run().await });

    timeout(Duration::from_secs(1), async {
        while !stream_stop.is_cancelled() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    timeout(Duration::from_secs(1), handle)
        .await
        .unwrap()
        .unwrap();

    assert!(!global_token.is_shutdown());
}

#[tokio::test]
async fn stop_cancellation_interrupts_backpressure() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("app.log");
    write_file(&path, b"a\nb\nc\n");

    let harness = spawn_follower_with_capacity(
        &path,
        stream_options(&path, Start::Beginning),
        plugin_options(),
        1,
    )
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    harness.stop.cancel();

    timeout(Duration::from_secs(1), harness.handle)
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn concurrent_clock_reads_are_non_decreasing() {
    let clock = StreamClock::default();
    let (tx, mut rx) = tokio_mpsc::unbounded_channel();
    let tasks: Vec<_> = (0..4)
        .map(|_| {
            let clock = clock.clone();
            let tx = tx.clone();
            tokio::spawn(async move {
                for _ in 0..100 {
                    tx.send(clock.now()).unwrap();
                }
            })
        })
        .collect();
    drop(tx);
    for task in tasks {
        task.await.unwrap();
    }

    let mut timestamps = Vec::new();
    while let Some(timestamp) = rx.recv().await {
        timestamps.push(timestamp);
    }
    assert_eq!(timestamps.len(), 400);
    assert!(timestamps.windows(2).all(|pair| pair[1] >= pair[0]));
}

#[tokio::test]
async fn non_regular_files_are_rejected() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().to_path_buf();
    let controller = ShutdownController::new();

    let result = Follower::new(
        path,
        stream_options(&dir.path().join("unused"), Start::End),
        FollowerRuntime {
            tx: mpsc::with_local_buffer(4).0,
            clock: StreamClock::default(),
            throttle: Arc::new(LogThrottle::default()),
            shutdown: controller.token(),
            stop: CancellationToken::new(),
            stream_stop: CancellationToken::new(),
            plugin_options: plugin_options(),
            initial: true,
            wake_rx: watch::channel(0).1,
        },
    )
    .await;

    assert!(result.is_err());
}

#[test]
fn prefix_template_renders_path_and_file_name() {
    let path = Path::new("/var/log/app.log");
    assert_eq!(
        template::render("{file_name}: {path}", path),
        "app.log: /var/log/app.log"
    );
    assert_eq!(
        template::render("{{literal}} {file_name}", path),
        "{literal} app.log"
    );
}

#[tokio::test]
async fn prefix_is_prepended_to_emitted_lines() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("app.log");
    write_file(&path, b"line\n");

    let mut options = stream_options(&path, Start::Beginning);
    options.prefix = "{file_name}: ".into();

    let mut harness = spawn_follower(&path, options, plugin_options()).await;
    assert_eq!(recv_line(&mut harness.rx).await.0, "app.log: line");

    harness.controller.ask_shutdown();
    let _ = harness.handle.await;
}

#[tokio::test]
async fn mtime_detection_rereads_same_size_rewrite() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("app.log");
    write_file(&path, b"aaaa\n");

    let mut options = stream_options(&path, Start::Beginning);
    options.truncate_detection = TruncateDetection::SizeMtime;
    let mut harness = spawn_follower(&path, options, plugin_options()).await;
    assert_eq!(recv_line(&mut harness.rx).await.0, "aaaa");

    tokio::time::sleep(Duration::from_millis(20)).await;
    write_file(&path, b"bbbb\n");
    assert_eq!(recv_line(&mut harness.rx).await.0, "bbbb");

    harness.controller.ask_shutdown();
    let _ = harness.handle.await;
}

#[tokio::test]
async fn hardlinks_are_deduplicated() {
    let dir = TempDir::new().unwrap();
    let first = dir.path().join("a.log");
    let second = dir.path().join("b.log");
    write_file(&first, b"line\n");
    std::fs::hard_link(&first, &second).unwrap();

    let sink = Sink {
        stream_name: "app".into(),
        options: StreamOptions {
            glob: Some(format!("{}/*.log", dir.path().display())),
            ..StreamOptions::default()
        },
        tx: mpsc::with_local_buffer(4).0,
        clock: StreamClock::default(),
        stream_stop: CancellationToken::new(),
    };
    let controller = ShutdownController::new();
    let watcher = PollingWatcher::new(
        sink,
        plugin_options(),
        Arc::new(LogThrottle::default()),
        controller.token(),
    )
    .unwrap();

    assert_eq!(watcher.discover().await.unwrap().len(), 1);
}

#[tokio::test]
async fn stopping_under_backpressure_does_not_resend_queued_lines() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("app.log");
    write_file(&path, b"a\nb\nc\n");

    let harness = spawn_follower_with_capacity(
        &path,
        stream_options(&path, Start::Beginning),
        plugin_options(),
        1,
    )
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    harness.stop.cancel();
    let mut rx = harness.rx;
    timeout(Duration::from_secs(1), harness.handle)
        .await
        .unwrap()
        .unwrap();

    let first = recv_line(&mut rx).await.0;
    assert_eq!(first, "a");
    let mut emitted = vec![first];
    while let Ok(received) = timeout(Duration::from_millis(50), rx.recv()).await {
        match received {
            Ok(Some(line)) => emitted.push(line.0),
            Ok(None) | Err(_) => break,
        }
    }
    assert_eq!(emitted.iter().filter(|line| **line == "a").count(), 1);
}

#[tokio::test]
async fn prefix_control_characters_are_removed_from_expanded_paths() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("bad\nname.log");
    write_file(&path, b"line\n");

    let mut options = stream_options(&path, Start::Beginning);
    options.prefix = "{file_name}: ".into();

    let mut harness = spawn_follower(&path, options, plugin_options()).await;
    let line = recv_line(&mut harness.rx).await.0;
    assert_eq!(line, "badname.log: line");

    harness.controller.ask_shutdown();
    let _ = harness.handle.await;
}

#[tokio::test]
async fn prefix_is_included_in_line_length_budget() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("app.log");
    write_file(&path, b"abcdefghij\n");

    let mut options = stream_options(&path, Start::Beginning);
    options.prefix = "{file_name}: ".into();
    options.max_line_bytes = 10;

    let mut harness = spawn_follower(&path, options, plugin_options()).await;
    let line = recv_line(&mut harness.rx).await.0;
    assert!(line.len() <= 10);
    assert!(line.starts_with("app.log: "));

    harness.controller.ask_shutdown();
    let _ = harness.handle.await;
}

#[tokio::test]
async fn events_wake_watcher_before_poll_interval() {
    let dir = TempDir::new().unwrap();
    let (tx, mut rx) = mpsc::with_local_buffer(8);
    let sink = Sink {
        stream_name: "app".into(),
        options: StreamOptions {
            glob: Some(format!("{}/*.log", dir.path().display())),
            start: Start::End,
            ..StreamOptions::default()
        },
        tx,
        clock: StreamClock::default(),
        stream_stop: CancellationToken::new(),
    };
    let mut options = plugin_options();
    options.poll_interval = Duration::from_secs(5);
    let controller = ShutdownController::new();
    let mut watcher = PollingWatcher::new(
        sink,
        options,
        Arc::new(LogThrottle::default()),
        controller.token(),
    )
    .unwrap();
    watcher.start().await.unwrap();
    let manager = tokio::spawn(async move { watcher.manager().await });

    let path = dir.path().join("late.log");
    write_file(&path, b"event\n");
    assert_eq!(recv_line(&mut rx).await.0, "event");

    append_file(&path, "appended\n");
    assert_eq!(recv_line(&mut rx).await.0, "appended");

    controller.ask_shutdown();
    let _ = manager.await;
}

#[tokio::test]
async fn mtime_detection_does_not_reset_on_normal_append() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("app.log");
    write_file(&path, b"first\n");

    let mut options = stream_options(&path, Start::Beginning);
    options.truncate_detection = TruncateDetection::SizeMtime;
    let mut harness = spawn_follower(&path, options, plugin_options()).await;
    assert_eq!(recv_line(&mut harness.rx).await.0, "first");

    tokio::time::sleep(Duration::from_millis(20)).await;
    append_file(&path, "second\n");
    assert_eq!(recv_line(&mut harness.rx).await.0, "second");

    harness.controller.ask_shutdown();
    let _ = harness.handle.await;
}

#[tokio::test]
async fn unterminated_long_line_is_bounded_then_emitted_truncated() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("app.log");
    write_file(&path, b"a".repeat(100_000).as_slice());

    let mut options = stream_options(&path, Start::Beginning);
    options.max_line_bytes = 100;

    let mut harness = spawn_follower(&path, options, plugin_options()).await;
    // Let the follower read and bound the unterminated line, then terminate it.
    tokio::time::sleep(Duration::from_millis(50)).await;
    append_file(&path, "\n");

    assert_eq!(recv_line(&mut harness.rx).await.0, "a".repeat(100));

    harness.controller.ask_shutdown();
    let _ = harness.handle.await;
}
