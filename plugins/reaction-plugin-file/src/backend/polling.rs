use std::{
    collections::{BTreeSet, HashMap, HashSet},
    os::unix::fs::MetadataExt,
    path::{Component, Path, PathBuf},
    sync::Arc,
};

use glob::{Pattern, glob};
use notify::{RecommendedWatcher, RecursiveMode, Watcher};
use reaction_plugin::shutdown::ShutdownToken;
use tokio::{
    fs,
    sync::{mpsc as tokio_mpsc, watch},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;

use crate::{
    config::PluginOptions,
    follower::{Follower, FollowerRuntime},
    log::LogThrottle,
    plugin::Sink,
};

pub struct PollingWatcher {
    sink: Sink,
    path: Option<PathBuf>,
    glob: Option<Pattern>,
    exclude: Vec<Pattern>,
    plugin_options: PluginOptions,
    throttle: Arc<LogThrottle>,
    shutdown: ShutdownToken,
    stream_stop: CancellationToken,
    glob_pattern: Option<String>,
    event_tx: watch::Sender<u64>,
    event_rx: watch::Receiver<u64>,
    wakeup_rx: Option<tokio_mpsc::Receiver<()>>,
    notify_watcher: Option<RecommendedWatcher>,
    watched: HashSet<PathBuf>,
    followers: HashMap<PathBuf, (CancellationToken, JoinHandle<()>)>,
}

impl PollingWatcher {
    pub fn new(
        sink: Sink,
        plugin_options: PluginOptions,
        throttle: Arc<LogThrottle>,
        shutdown: ShutdownToken,
    ) -> Result<Self, String> {
        let path = sink.options.path.as_deref().map(normalize_path);
        let glob = sink
            .options
            .glob
            .as_deref()
            .map(Pattern::new)
            .transpose()
            .map_err(|err| format!("stream {}: invalid glob: {err}", sink.stream_name))?;
        let exclude = sink
            .options
            .exclude
            .iter()
            .map(|pattern| {
                Pattern::new(pattern).map_err(|err| {
                    format!(
                        "stream {}: invalid exclude glob {pattern:?}: {err}",
                        sink.stream_name
                    )
                })
            })
            .collect::<Result<Vec<_>, _>>()?;

        let stream_stop = sink.stream_stop.clone();
        let glob_pattern = sink.options.glob.clone();
        let (wakeup_tx, wakeup_rx) = tokio_mpsc::channel(1);
        let (event_tx, event_rx) = watch::channel(0u64);
        let notify_watcher =
            match notify::recommended_watcher(move |event: Result<notify::Event, notify::Error>| {
                if event.is_ok() {
                    let _ = wakeup_tx.try_send(());
                }
            }) {
                Ok(watcher) => Some(watcher),
                Err(err) => {
                    throttle.warn(
                        format!("{}:notify", sink.stream_name),
                        format!(
                            "stream {}: event watcher unavailable: {err}",
                            sink.stream_name
                        ),
                    );
                    None
                }
            };
        let wakeup_rx = if notify_watcher.is_some() {
            Some(wakeup_rx)
        } else {
            None
        };

        Ok(Self {
            sink,
            path,
            glob,
            exclude,
            plugin_options,
            throttle,
            shutdown,
            stream_stop,
            glob_pattern,
            event_tx,
            event_rx,
            wakeup_rx,
            notify_watcher,
            watched: HashSet::new(),
            followers: HashMap::new(),
        })
    }

    pub async fn start(&mut self) -> Result<(), String> {
        self.reconcile(true).await
    }

    pub async fn manager(mut self) {
        let mut wakeup_rx = self.wakeup_rx.take();
        loop {
            tokio::select! {
                _ = self.shutdown.wait() => break,
                _ = self.stream_stop.cancelled() => break,
                woke = wait_wakeup(&mut wakeup_rx) => {
                    if !woke {
                        wakeup_rx = None;
                        continue;
                    }
                    while wakeup_rx.as_mut().and_then(|receiver| receiver.try_recv().ok()).is_some() {}
                    let reconcile = self.reconcile(false).await;
                    self.event_tx.send_modify(|generation| *generation += 1);
                    if let Err(err) = reconcile {
                        self.throttle.warn(
                            format!("{}:reconcile", self.sink.stream_name),
                            format!("stream {}: {err}", self.sink.stream_name),
                        );
                    }
                }
                _ = tokio::time::sleep(self.plugin_options.poll_interval) => {
                    if let Err(err) = self.reconcile(false).await {
                        self.throttle.warn(
                            format!("{}:reconcile", self.sink.stream_name),
                            format!("stream {}: {err}", self.sink.stream_name),
                        );
                    }
                }
            }
        }
        self.stop_all().await;
    }

    pub(crate) async fn discover(&self) -> Result<BTreeSet<PathBuf>, String> {
        let mut paths = BTreeSet::new();

        if let Some(path) = &self.path {
            paths.insert(path.clone());
            return Ok(paths);
        } else if let Some(pattern) = &self.glob {
            for entry in
                glob(pattern.as_str()).map_err(|err| format!("invalid glob pattern: {err}"))?
            {
                let path = entry.map_err(|err| format!("cannot read glob match: {err}"))?;
                if self
                    .exclude
                    .iter()
                    .any(|pattern| pattern.matches_path(&path))
                {
                    continue;
                }
                paths.insert(normalize_path(&path));
            }
        }

        Ok(dedupe_by_inode(paths).await)
    }

    async fn reconcile(&mut self, strict: bool) -> Result<(), String> {
        let paths = self.discover().await?;

        if strict && !self.plugin_options.wait_for_file && paths.is_empty() {
            return Err(format!("stream {}: no file matched", self.sink.stream_name));
        }

        let stale: Vec<PathBuf> = self
            .followers
            .keys()
            .filter(|path| !paths.contains(*path))
            .cloned()
            .collect();
        for path in stale {
            self.stop_follower(&path).await;
        }

        for path in &paths {
            if self.followers.contains_key(path) {
                continue;
            }
            if let Err(err) = self.spawn_follower(path.clone(), strict).await {
                if strict && !self.plugin_options.wait_for_file {
                    return Err(err);
                }
                self.throttle.warn(
                    format!("{}:spawn", path.display()),
                    format!("stream {}: {err}", self.sink.stream_name),
                );
            }
        }
        self.register_watch_paths(&paths);

        Ok(())
    }

    async fn spawn_follower(&mut self, path: PathBuf, initial: bool) -> Result<(), String> {
        let stop = CancellationToken::new();
        let follower = Follower::new(
            path.clone(),
            self.sink.options.clone(),
            FollowerRuntime {
                tx: self.sink.tx.clone(),
                clock: self.sink.clock.clone(),
                throttle: self.throttle.clone(),
                shutdown: self.shutdown.clone(),
                stop: stop.clone(),
                stream_stop: self.stream_stop.clone(),
                plugin_options: self.plugin_options.clone(),
                initial,
                wake_rx: self.event_rx.clone(),
            },
        )
        .await?;
        let handle = tokio::spawn(async move { follower.run().await });
        self.followers.insert(path, (stop, handle));
        Ok(())
    }

    async fn stop_follower(&mut self, path: &Path) {
        if let Some((stop, handle)) = self.followers.remove(path) {
            stop.cancel();
            let _ = handle.await;
        }
    }

    async fn stop_all(&mut self) {
        let followers: Vec<_> = self.followers.drain().collect();
        for (_, (stop, _)) in &followers {
            stop.cancel();
        }
        for (_, (_, handle)) in followers {
            let _ = handle.await;
        }
    }
}

impl PollingWatcher {
    fn register_watch_paths(&mut self, paths: &BTreeSet<PathBuf>) {
        let mut targets = BTreeSet::new();
        for path in paths {
            if let Some(parent) = path.parent() {
                targets.insert(parent.to_path_buf());
            }
        }
        if let Some(pattern) = &self.glob_pattern
            && let Some(base) = glob_base_dir(pattern)
        {
            targets.insert(base.clone());
            if let Some(parent) = base.parent() {
                targets.insert(parent.to_path_buf());
            }
        }

        let stale: Vec<PathBuf> = self
            .watched
            .iter()
            .filter(|path| !targets.contains(*path))
            .cloned()
            .collect();
        for target in stale {
            if let Some(watcher) = self.notify_watcher.as_mut()
                && let Err(err) = watcher.unwatch(&target)
            {
                self.throttle
                    .debug(format!("cannot unwatch {}: {err}", target.display()));
            }
            self.watched.remove(&target);
        }

        let new_targets: Vec<PathBuf> = targets
            .iter()
            .filter(|path| !self.watched.contains(*path))
            .cloned()
            .collect();
        for target in new_targets {
            let result = match self.notify_watcher.as_mut() {
                Some(watcher) => watcher.watch(&target, RecursiveMode::NonRecursive),
                None => continue,
            };
            match result {
                Ok(()) => {
                    self.watched.insert(target);
                }
                Err(err) => self.throttle.warn(
                    format!("{}:notify_watch", target.display()),
                    format!("cannot watch {}: {err}", target.display()),
                ),
            }
        }
    }
}

pub(crate) async fn wait_wakeup(receiver: &mut Option<tokio_mpsc::Receiver<()>>) -> bool {
    match receiver {
        Some(receiver) => matches!(receiver.recv().await, Some(())),
        None => std::future::pending::<bool>().await,
    }
}

pub(crate) fn glob_base_dir(pattern: &str) -> Option<PathBuf> {
    let mut base = PathBuf::new();
    let mut has_wildcard = false;
    for component in Path::new(pattern).components() {
        let text = component.as_os_str().to_string_lossy();
        if text.contains(['*', '?', '[']) {
            has_wildcard = true;
            break;
        }
        base.push(component.as_os_str());
    }
    if !has_wildcard {
        base.pop();
    }
    if base.as_os_str().is_empty() {
        Some(PathBuf::from("."))
    } else {
        Some(base)
    }
}

async fn dedupe_by_inode(paths: BTreeSet<PathBuf>) -> BTreeSet<PathBuf> {
    let mut seen = HashSet::new();
    let mut result = BTreeSet::new();
    for path in paths {
        match fs::metadata(&path).await {
            Ok(metadata) => {
                if seen.insert((metadata.dev(), metadata.ino())) {
                    result.insert(path);
                }
            }
            Err(_) => {
                result.insert(path);
            }
        }
    }
    result
}

fn normalize_path(path: impl AsRef<Path>) -> PathBuf {
    let path = path.as_ref();
    let mut normalized = PathBuf::new();
    for component in path.components() {
        if component != Component::CurDir {
            normalized.push(component.as_os_str());
        }
    }
    if normalized.as_os_str().is_empty() {
        path.to_path_buf()
    } else {
        normalized
    }
}
