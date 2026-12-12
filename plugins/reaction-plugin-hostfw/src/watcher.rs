use std::{
    fs,
    io::ErrorKind,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::Duration,
};

use notify::{
    Event, EventKind, RecursiveMode, Watcher,
    event::{AccessKind, AccessMode, CreateKind, ModifyKind, RenameMode},
};
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
    time::Instant,
};

use crate::{config::WatchOptions, control::ControlMessage};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChangeSignal {
    Complete,
    Delayed,
    Ignore,
}

fn classify_event(target: &Path, event: &Event) -> ChangeSignal {
    if !event.paths.iter().any(|path| path == target) {
        return ChangeSignal::Ignore;
    }

    match event.kind {
        EventKind::Access(AccessKind::Close(AccessMode::Write)) => ChangeSignal::Complete,
        EventKind::Modify(ModifyKind::Name(RenameMode::To)) => ChangeSignal::Complete,
        EventKind::Create(CreateKind::File | CreateKind::Any)
        | EventKind::Remove(_)
        | EventKind::Modify(ModifyKind::Name(RenameMode::From | RenameMode::Both)) => {
            ChangeSignal::Delayed
        }
        _ => ChangeSignal::Ignore,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FileSignature {
    dev: u64,
    ino: u64,
    size: u64,
    mtime_sec: i64,
    mtime_ns: i64,
}

pub(crate) fn current_signature(path: &Path) -> Result<Option<FileSignature>, String> {
    match fs::metadata(path) {
        Ok(metadata) => Ok(Some(FileSignature {
            dev: metadata.dev(),
            ino: metadata.ino(),
            size: metadata.len(),
            mtime_sec: metadata.mtime(),
            mtime_ns: metadata.mtime_nsec(),
        })),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(format!("cannot stat {}: {error}", path.display())),
    }
}

#[derive(Debug, Default)]
struct PendingReload {
    deadline: Option<Instant>,
}

impl PendingReload {
    fn schedule(&mut self, now: Instant, debounce: Duration) {
        self.deadline = Some(now + debounce);
    }

    fn schedule_if_idle(&mut self, now: Instant, debounce: Duration) {
        if self.deadline.is_none() {
            self.schedule(now, debounce);
        }
    }

    fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    fn take_due(&mut self, now: Instant) -> bool {
        match self.deadline {
            Some(deadline) if now >= deadline => {
                self.deadline = None;
                true
            }
            _ => false,
        }
    }
}

pub fn spawn_watcher(
    logical_name: String,
    path: PathBuf,
    options: WatchOptions,
    baseline: Option<FileSignature>,
    control_tx: mpsc::Sender<ControlMessage>,
    stop: watch::Receiver<bool>,
) -> Result<Option<JoinHandle<()>>, String> {
    spawn_watcher_inner(
        logical_name,
        path,
        options,
        baseline,
        control_tx,
        stop,
        true,
    )
}

#[cfg(test)]
fn spawn_polling_watcher(
    logical_name: String,
    path: PathBuf,
    options: WatchOptions,
    baseline: Option<FileSignature>,
    control_tx: mpsc::Sender<ControlMessage>,
    stop: watch::Receiver<bool>,
) -> Result<Option<JoinHandle<()>>, String> {
    spawn_watcher_inner(
        logical_name,
        path,
        options,
        baseline,
        control_tx,
        stop,
        false,
    )
}

fn spawn_watcher_inner(
    logical_name: String,
    path: PathBuf,
    options: WatchOptions,
    baseline: Option<FileSignature>,
    control_tx: mpsc::Sender<ControlMessage>,
    mut stop: watch::Receiver<bool>,
    use_events: bool,
) -> Result<Option<JoinHandle<()>>, String> {
    let Some(parent) = path.parent() else {
        eprintln!(
            "WARN hostfw: set {logical_name}: list file {} has no parent directory; not watching",
            path.display()
        );
        return Ok(None);
    };
    let Some(file_name) = path.file_name() else {
        eprintln!(
            "WARN hostfw: set {logical_name}: list file {} has no file name; not watching",
            path.display()
        );
        return Ok(None);
    };
    if !parent.as_os_str().is_empty() && !parent.exists() && !options.wait_for_file {
        eprintln!(
            "WARN hostfw: set {logical_name}: parent directory {} does not exist; not watching",
            parent.display()
        );
        return Ok(None);
    }

    let canonical_parent = parent
        .canonicalize()
        .unwrap_or_else(|_| parent.to_path_buf());
    let target = canonical_parent.join(file_name);
    let (event_tx, mut event_rx) = mpsc::unbounded_channel();
    let mut watcher = None;

    if use_events && parent.exists() {
        let watcher_tx = event_tx.clone();
        match notify::recommended_watcher(move |result| {
            let _ = watcher_tx.send(result);
        }) {
            Ok(mut candidate) => {
                match candidate.watch(&canonical_parent, RecursiveMode::NonRecursive) {
                    Ok(()) => watcher = Some(candidate),
                    Err(error) => eprintln!(
                        "WARN hostfw: set {logical_name}: cannot watch {}: {error}; using polling only",
                        canonical_parent.display()
                    ),
                }
            }
            Err(error) => eprintln!(
                "WARN hostfw: set {logical_name}: cannot create file watcher: {error}; using polling only"
            ),
        }
    }

    let startup_signature = current_signature(&target).ok().flatten();
    let startup_changed = startup_signature != baseline;

    Ok(Some(tokio::spawn(async move {
        let _watcher = watcher;
        let _event_tx = event_tx;
        let mut pending = PendingReload::default();
        if startup_changed {
            pending.schedule(Instant::now(), options.debounce);
        }
        let mut poll = tokio::time::interval(options.poll_interval);
        let mut last_poll_signature = baseline;

        loop {
            // A stop signalled inside wait_until_stable/sleep_checked may have
            // already consumed the watch version. Check the current value first
            // so the watcher still exits even though changed() won't fire again.
            if *stop.borrow() {
                break;
            }
            let deadline = pending
                .deadline()
                .unwrap_or_else(|| Instant::now() + Duration::from_secs(3600));
            let deadline_sleep = tokio::time::sleep_until(deadline);

            tokio::select! {
                _ = stop.changed() => break,
                event = event_rx.recv() => {
                    let Some(event) = event else {
                        continue;
                    };
                    match event {
                        Ok(event) => match classify_event(&target, &event) {
                            ChangeSignal::Complete => {
                                pending.schedule(Instant::now(), options.debounce);
                            }
                            ChangeSignal::Delayed => {
                                pending.schedule_if_idle(Instant::now(), options.debounce);
                            }
                            ChangeSignal::Ignore => {}
                        },
                        Err(error) => {
                            eprintln!("WARN hostfw: set {logical_name}: watcher event error: {error}");
                        }
                    }
                }
                _ = poll.tick() => {
                    let signature = current_signature(&target).ok().flatten();
                    if signature != last_poll_signature {
                        pending.schedule_if_idle(Instant::now(), options.debounce);
                        last_poll_signature = signature;
                    }
                }
                _ = deadline_sleep => {
                    if !pending.take_due(Instant::now()) {
                        continue;
                    }
                    let Some(signature) = wait_until_stable(&target, &options, &mut stop).await else {
                        eprintln!(
                            "WARN hostfw: set {logical_name}: list file did not stabilize; keeping last-known-good"
                        );
                        // A stop signalled while settling is caught by the
                        // loop-top check above; otherwise keep watching.
                        continue;
                    };

                    last_poll_signature = Some(signature);
                    if control_tx
                        .send(ControlMessage::Reload {
                            logical_name: logical_name.clone(),
                            reply: None,
                        })
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            }
        }
    })))
}

async fn wait_until_stable(
    path: &Path,
    options: &WatchOptions,
    stop: &mut watch::Receiver<bool>,
) -> Option<FileSignature> {
    loop {
        let first = current_signature(path).ok().flatten()?;
        if !sleep_checked(options.settle_delay, stop).await {
            return None;
        }

        let second = current_signature(path).ok().flatten();
        if second == Some(first) {
            return Some(first);
        }
        if !sleep_checked(options.retry_delay, stop).await {
            return None;
        }
    }
}

async fn sleep_checked(duration: Duration, stop: &mut watch::Receiver<bool>) -> bool {
    // Check before waiting: a prior changed() poll may have marked the current
    // version as seen, so changed() would block even though stop is already set.
    if *stop.borrow() {
        return false;
    }
    tokio::select! {
        _ = stop.changed() => false,
        _ = tokio::time::sleep(duration) => !*stop.borrow(),
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use notify::event::Event;

    use super::*;

    #[test]
    fn save_complete_events_are_distinguished_from_intermediate_events() {
        let target = PathBuf::from("/etc/reaction/lists/lan.list");
        let other = PathBuf::from("/etc/reaction/lists/.lan.list.swp");

        let close_write = Event::new(EventKind::Access(AccessKind::Close(AccessMode::Write)))
            .add_path(target.clone());
        let moved_to = Event::new(EventKind::Modify(ModifyKind::Name(RenameMode::To)))
            .add_path(target.clone());
        let modify = Event::new(EventKind::Modify(ModifyKind::Data(
            notify::event::DataChange::Content,
        )))
        .add_path(target.clone());
        let create = Event::new(EventKind::Create(CreateKind::File)).add_path(target.clone());
        let swap = Event::new(EventKind::Modify(ModifyKind::Data(
            notify::event::DataChange::Content,
        )))
        .add_path(other);

        assert_eq!(
            classify_event(&target, &close_write),
            ChangeSignal::Complete
        );
        assert_eq!(classify_event(&target, &moved_to), ChangeSignal::Complete);
        assert_eq!(classify_event(&target, &modify), ChangeSignal::Ignore);
        assert_eq!(classify_event(&target, &create), ChangeSignal::Delayed);
        assert_eq!(classify_event(&target, &swap), ChangeSignal::Ignore);
    }

    #[test]
    fn newer_save_completed_events_reset_the_debounce_window() {
        let now = Instant::now();
        let mut pending = PendingReload::default();
        let debounce = Duration::from_millis(100);

        pending.schedule(now, debounce);
        pending.schedule(now + Duration::from_millis(80), debounce);

        assert_eq!(pending.deadline(), Some(now + Duration::from_millis(180)));
        assert!(!pending.take_due(now + Duration::from_millis(100)));
        assert!(pending.take_due(now + Duration::from_millis(180)));
        assert_eq!(pending.deadline(), None);
    }

    #[test]
    fn delayed_events_do_not_reset_an_existing_debounce_window() {
        let now = Instant::now();
        let mut pending = PendingReload::default();

        pending.schedule(now, Duration::from_millis(100));
        pending.schedule_if_idle(now + Duration::from_millis(10), Duration::from_millis(100));

        assert_eq!(pending.deadline(), Some(now + Duration::from_millis(100)));
    }

    #[test]
    fn file_signature_includes_mtime_seconds() {
        use std::{
            fs::{self, OpenOptions},
            sync::atomic::{AtomicUsize, Ordering},
            time::{Duration, UNIX_EPOCH},
        };

        static NEXT_DIR: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "reaction-hostfw-signature-{}-{}",
            std::process::id(),
            NEXT_DIR.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("lan.list");
        fs::write(&path, "192.0.2.1\n").unwrap();
        let file = OpenOptions::new().write(true).open(&path).unwrap();

        file.set_modified(UNIX_EPOCH + Duration::from_secs(2_000_000_000))
            .unwrap();
        let first = current_signature(&path).unwrap().unwrap();
        file.set_modified(UNIX_EPOCH + Duration::from_secs(2_000_000_001))
            .unwrap();
        let second = current_signature(&path).unwrap().unwrap();

        assert_ne!(first, second);
        fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn baseline_signature_change_schedules_reload_on_startup() {
        use std::{
            fs,
            sync::atomic::{AtomicUsize, Ordering},
            time::{Duration, SystemTime, UNIX_EPOCH},
        };

        static NEXT_DIR: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "reaction-hostfw-baseline-{}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            NEXT_DIR.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("lan.list");
        fs::write(&path, "192.0.2.1\n").unwrap();
        let baseline = current_signature(&path).unwrap();
        fs::write(&path, "192.0.2.2\n").unwrap();

        let options = crate::config::WatchOptions {
            debounce: Duration::from_millis(10),
            settle_delay: Duration::from_millis(10),
            poll_interval: Duration::from_secs(60),
            retry_delay: Duration::from_millis(10),
            wait_for_file: true,
        };
        let (control_tx, mut control_rx) = mpsc::channel(4);
        let (_stop_tx, stop_rx) = watch::channel(false);
        let _task = spawn_polling_watcher(
            "lan".to_owned(),
            path,
            options,
            baseline,
            control_tx,
            stop_rx,
        )
        .unwrap()
        .unwrap();

        let message = tokio::time::timeout(Duration::from_secs(2), control_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            message,
            ControlMessage::Reload { logical_name, .. } if logical_name == "lan"
        ));
        fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn polling_fallback_detects_file_changes_without_events() {
        use std::{
            fs,
            sync::atomic::{AtomicUsize, Ordering},
            time::{SystemTime, UNIX_EPOCH},
        };

        static NEXT_DIR: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "reaction-hostfw-poll-{}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            NEXT_DIR.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("lan.list");
        fs::write(&path, "192.0.2.1\n").unwrap();

        let options = crate::config::WatchOptions {
            debounce: Duration::from_millis(10),
            settle_delay: Duration::from_millis(10),
            poll_interval: Duration::from_millis(10),
            retry_delay: Duration::from_millis(10),
            wait_for_file: true,
        };
        let (control_tx, mut control_rx) = mpsc::channel(4);
        let (stop_tx, stop_rx) = watch::channel(false);
        let task = spawn_polling_watcher(
            "lan".to_owned(),
            path.clone(),
            options,
            None,
            control_tx,
            stop_rx,
        )
        .unwrap()
        .unwrap();

        tokio::time::sleep(Duration::from_millis(40)).await;
        fs::write(&path, "192.0.2.2\n").unwrap();

        let message = tokio::time::timeout(Duration::from_secs(2), control_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            message,
            ControlMessage::Reload { logical_name, .. } if logical_name == "lan"
        ));

        let _ = stop_tx.send(true);
        let _ = task.await;
        fs::remove_dir_all(&dir).unwrap();
    }
}
