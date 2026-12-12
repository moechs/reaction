use std::{
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime},
};

use reaction_plugin::{Line, shutdown::ShutdownToken};
use remoc::rch::mpsc;
use tokio::{
    fs::File,
    io::{AsyncReadExt, AsyncSeekExt, SeekFrom},
    sync::watch,
};
use tokio_util::sync::CancellationToken;

use crate::{
    clock::StreamClock,
    config::{PluginOptions, Start, StreamOptions, TruncateDetection},
    lines,
    log::LogThrottle,
    template,
};

const READ_BUFFER_SIZE: usize = 8192;
const MAX_READ_BYTES_PER_STEP: u64 = 1024 * 1024;
/// Upper bound for draining a rotated/removed descriptor. Draining normally
/// keeps `pending` near one chunk because lines are emitted while reading; this
/// caps memory if the reaction stream stays full during a drain.
const MAX_DRAIN_BYTES: u64 = 64 * 1024 * 1024;

pub struct Follower {
    path: PathBuf,
    options: StreamOptions,
    tx: mpsc::Sender<Line>,
    clock: StreamClock,
    throttle: Arc<LogThrottle>,
    shutdown: ShutdownToken,
    stop: CancellationToken,
    stream_stop: CancellationToken,
    poll_interval: Duration,
    retry_delay: Duration,
    file: Option<File>,
    dev: Option<u64>,
    ino: Option<u64>,
    read_offset: u64,
    pending: Vec<u8>,
    last_mtime: Option<SystemTime>,
    wake_rx: Option<watch::Receiver<u64>>,
}

pub struct FollowerRuntime {
    pub tx: mpsc::Sender<Line>,
    pub clock: StreamClock,
    pub throttle: Arc<LogThrottle>,
    pub shutdown: ShutdownToken,
    pub stop: CancellationToken,
    pub stream_stop: CancellationToken,
    pub plugin_options: PluginOptions,
    pub initial: bool,
    pub wake_rx: watch::Receiver<u64>,
}

impl Follower {
    pub async fn new(
        path: PathBuf,
        options: StreamOptions,
        runtime: FollowerRuntime,
    ) -> Result<Self, String> {
        let FollowerRuntime {
            tx,
            clock,
            throttle,
            shutdown,
            stop,
            stream_stop,
            plugin_options,
            initial,
            wake_rx,
        } = runtime;

        let metadata = match tokio::fs::metadata(&path).await {
            Ok(metadata) => Some(metadata),
            Err(err) => {
                if plugin_options.wait_for_file {
                    None
                } else {
                    return Err(format!("cannot stat {}: {err}", path.display()));
                }
            }
        };

        if let Some(metadata) = &metadata
            && !metadata.file_type().is_file()
        {
            return Err(format!("{} is not a regular file", path.display()));
        }

        let (read_offset, dev, ino) = match &metadata {
            Some(metadata) => {
                let offset = if !initial || options.start == Start::Beginning {
                    0
                } else {
                    metadata.len()
                };
                (offset, Some(metadata.dev()), Some(metadata.ino()))
            }
            None => (0, None, None),
        };

        let last_mtime = metadata
            .as_ref()
            .and_then(|metadata| metadata.modified().ok());
        let file = match &metadata {
            Some(_) => Some(Self::open_file(&path, read_offset).await?),
            None => None,
        };

        Ok(Self {
            path,
            options,
            tx,
            clock,
            throttle,
            shutdown,
            stop,
            stream_stop,
            poll_interval: plugin_options.poll_interval,
            retry_delay: plugin_options.retry_delay,
            file,
            dev,
            ino,
            read_offset,
            pending: Vec::new(),
            last_mtime,
            wake_rx: Some(wake_rx),
        })
    }

    pub async fn run(mut self) {
        let mut delay = Duration::ZERO;
        loop {
            if self.tx.is_closed() {
                self.stream_stop.cancel();
                break;
            }
            if self.shutdown.is_shutdown()
                || self.stop.is_cancelled()
                || self.stream_stop.is_cancelled()
            {
                break;
            }

            if !delay.is_zero() {
                let wake = async {
                    match &mut self.wake_rx {
                        Some(receiver) => receiver.changed().await.is_ok(),
                        None => std::future::pending().await,
                    }
                };
                tokio::select! {
                    _ = self.shutdown.wait() => break,
                    _ = self.stop.cancelled() => break,
                    _ = self.stream_stop.cancelled() => break,
                    woke = wake => {
                        if !woke {
                            self.wake_rx = None;
                        }
                    }
                    _ = tokio::time::sleep(delay) => {}
                }
            }

            match self.step().await {
                Ok(next_delay) => delay = next_delay,
                Err(err) => {
                    self.throttle.warn(
                        self.log_key("io"),
                        format!("{}: {err}", self.path.display()),
                    );
                    self.file = None;
                    self.dev = None;
                    self.ino = None;
                    delay = self.retry_delay;
                }
            }
        }

        let emit_drained_lines = self.stop.is_cancelled()
            && !self.shutdown.is_shutdown()
            && !self.stream_stop.is_cancelled();
        self.drain_and_detach(emit_drained_lines).await;
    }

    async fn step(&mut self) -> Result<Duration, String> {
        let metadata = match tokio::fs::metadata(&self.path).await {
            Ok(metadata) => metadata,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                self.drain_and_detach(true).await;
                self.reset_to_start().await?;
                return Ok(self.retry_delay);
            }
            Err(err) => return Err(format!("cannot stat {}: {err}", self.path.display())),
        };

        let dev = metadata.dev();
        let ino = metadata.ino();
        let modified = metadata.modified().ok();

        if self.file.is_none() {
            self.attach(dev, ino).await?;
        } else if self.dev != Some(dev) || self.ino != Some(ino) {
            self.drain_and_detach(true).await;
            self.reset_to_start().await?;
            self.attach(dev, ino).await?;
        } else if metadata.len() < self.read_offset {
            self.throttle
                .debug(format!("{}: truncation detected", self.path.display()));
            self.reset_to_start().await?;
        } else if self.options.truncate_detection == TruncateDetection::SizeMtime
            && metadata.len() == self.read_offset
            && matches!((self.last_mtime, modified), (Some(last), Some(current)) if current != last)
        {
            self.throttle.warn(
                self.log_key("mtime_truncation"),
                format!(
                    "{}: same-size rewrite detected via mtime",
                    self.path.display()
                ),
            );
            self.reset_to_start().await?;
        }

        let bytes_read = self.read_new_bytes().await?;
        self.emit_complete_lines().await?;
        if bytes_read > 0
            && self.options.truncate_detection == TruncateDetection::SizeMtime
            && let Ok(fresh) = tokio::fs::metadata(&self.path).await
        {
            self.last_mtime = fresh.modified().ok();
        }
        Ok(self.poll_interval)
    }

    async fn attach(&mut self, dev: u64, ino: u64) -> Result<(), String> {
        let file = Self::open_file(&self.path, self.read_offset).await?;
        self.file = Some(file);
        self.dev = Some(dev);
        self.ino = Some(ino);
        Ok(())
    }

    async fn reset_to_start(&mut self) -> Result<(), String> {
        self.pending.clear();
        self.read_offset = 0;
        if let Some(file) = self.file.as_mut() {
            file.seek(SeekFrom::Start(0))
                .await
                .map_err(|err| format!("cannot seek {}: {err}", self.path.display()))?;
        }
        Ok(())
    }

    async fn open_file(path: &Path, offset: u64) -> Result<File, String> {
        let mut file = File::open(path)
            .await
            .map_err(|err| format!("cannot open {}: {err}", path.display()))?;
        file.seek(SeekFrom::Start(offset))
            .await
            .map_err(|err| format!("cannot seek {}: {err}", path.display()))?;
        Ok(file)
    }

    async fn read_new_bytes(&mut self) -> Result<u64, String> {
        let Some(file) = self.file.as_mut() else {
            return Ok(0);
        };

        let mut buffer = [0u8; READ_BUFFER_SIZE];
        let mut total = 0u64;
        loop {
            if total >= MAX_READ_BYTES_PER_STEP {
                break;
            }
            let read = file
                .read(&mut buffer)
                .await
                .map_err(|err| format!("cannot read {}: {err}", self.path.display()))?;
            if read == 0 {
                break;
            }
            self.pending.extend_from_slice(&buffer[..read]);
            self.read_offset += read as u64;
            total += read as u64;
        }
        // Bound the trailing incomplete line once per step, after the file
        // borrow ends. Excess bytes would be truncated at emit time anyway.
        if total > 0 {
            self.bound_pending();
        }
        Ok(total)
    }

    async fn drain_and_detach(&mut self, emit: bool) {
        if let Some(mut file) = self.file.take() {
            let mut buffer = [0u8; READ_BUFFER_SIZE];
            // Drain to true EOF. Rotation/removal must not silently discard
            // buffered log lines just because there is more than one step's
            // worth of data left on the old descriptor. Completed lines are
            // emitted while reading so `pending` stays close to one chunk.
            let mut drained = 0u64;
            loop {
                // Shutdown or a closed stream ends delivery: stop instead of
                // spending one send timeout per chunk on a stream that will
                // not accept more lines.
                if self.shutdown.is_shutdown() || self.stream_stop.is_cancelled() {
                    break;
                }
                if drained >= MAX_DRAIN_BYTES {
                    self.throttle.warn(
                        self.log_key("drain_limit"),
                        format!(
                            "{}: stopped draining after {drained} bytes; remaining lines on the old file are dropped",
                            self.path.display()
                        ),
                    );
                    break;
                }
                match file.read(&mut buffer).await {
                    Ok(0) => break,
                    Ok(read) => {
                        self.pending.extend_from_slice(&buffer[..read]);
                        self.read_offset += read as u64;
                        drained += read as u64;
                        self.bound_pending();
                        if emit && let Err(err) = self.emit_complete_lines_inner(false).await {
                            self.throttle.warn(
                                self.log_key("emit"),
                                format!(
                                    "cannot emit drained lines from {}: {err}",
                                    self.path.display()
                                ),
                            );
                            break;
                        }
                    }
                    Err(err) => {
                        self.throttle.warn(
                            self.log_key("drain"),
                            format!("cannot drain {}: {err}", self.path.display()),
                        );
                        break;
                    }
                }
            }

            let interrupted = self.shutdown.is_shutdown() || self.stream_stop.is_cancelled();
            if emit
                && !interrupted
                && let Err(err) = self.emit_complete_lines_inner(false).await
            {
                self.throttle.warn(
                    self.log_key("emit"),
                    format!(
                        "cannot emit drained lines from {}: {err}",
                        self.path.display()
                    ),
                );
            }
            self.pending.clear();
        }

        self.dev = None;
        self.ino = None;
    }

    async fn emit_complete_lines(&mut self) -> Result<(), String> {
        self.emit_complete_lines_inner(true).await
    }

    async fn emit_complete_lines_inner(&mut self, honor_stop: bool) -> Result<(), String> {
        let mut consumed = 0usize;
        let mut start = 0usize;
        let prefix = if self.options.prefix.is_empty() {
            String::new()
        } else {
            truncate_str(
                &template::render(&self.options.prefix, &self.path),
                self.options.max_line_bytes.saturating_sub(1),
            )
        };
        let line_budget = self.options.max_line_bytes - prefix.len();

        while let Some(relative_end) = self.pending[start..].iter().position(|byte| *byte == b'\n')
        {
            let end = start + relative_end;
            let line_bytes = &self.pending[start..end];
            let normalized = lines::normalize(
                line_bytes,
                line_budget,
                self.options.strip_cr,
                self.options.strip_ansi,
            );

            if normalized.truncated {
                self.throttle.warn(
                    self.log_key("long_line"),
                    format!(
                        "{}: line truncated to {} bytes",
                        self.path.display(),
                        line_budget
                    ),
                );
            }

            let text = format!("{prefix}{}", normalized.text);
            let timestamp = self.clock.now();
            let send_result = if honor_stop {
                tokio::select! {
                    result = self.tx.send((text, timestamp)) => result,
                    _ = self.shutdown.wait() => {
                        self.drain_consumed(consumed);
                        return Ok(());
                    }
                    _ = self.stop.cancelled() => {
                        self.drain_consumed(consumed);
                        return Ok(());
                    }
                    _ = self.stream_stop.cancelled() => {
                        self.drain_consumed(consumed);
                        return Ok(());
                    }
                }
            } else {
                match tokio::time::timeout(
                    Duration::from_millis(100),
                    self.tx.send((text, timestamp)),
                )
                .await
                {
                    Ok(result) => result,
                    Err(_) => {
                        self.throttle.warn(
                            self.log_key("drain_full"),
                            format!(
                                "{}: dropping drained line, reaction stream is full",
                                self.path.display()
                            ),
                        );
                        self.drain_consumed(consumed);
                        return Ok(());
                    }
                }
            };

            if send_result.is_err() {
                self.throttle.error(
                    self.log_key("closed"),
                    format!("{}: reaction stream closed", self.path.display()),
                );
                self.stream_stop.cancel();
                self.drain_consumed(consumed);
                return Ok(());
            }

            let line_len = end - start + 1;
            consumed += line_len;
            start = end + 1;
        }

        self.drain_consumed(consumed);
        Ok(())
    }

    fn drain_consumed(&mut self, consumed: usize) {
        if consumed > 0 {
            self.pending.drain(..consumed);
        }
    }

    fn bound_pending(&mut self) {
        let limit = self.options.max_line_bytes;
        let dropped = bound_incomplete_line(&mut self.pending, limit);
        if dropped > 0 {
            self.throttle.warn(
                self.log_key("long_line"),
                format!(
                    "{}: incomplete line exceeded {limit} bytes; dropped {dropped} unnewline-terminated bytes",
                    self.path.display()
                ),
            );
        }
    }

    fn log_key(&self, reason: &str) -> String {
        format!("{}:{reason}", self.path.display())
    }
}

/// Drop bytes from a trailing incomplete line that exceeds `limit`, keeping
/// the leading bytes that line truncation at emit time would retain. Returns
/// the number of bytes dropped. Complete lines before the last newline are
/// never touched.
fn bound_incomplete_line(pending: &mut Vec<u8>, limit: usize) -> usize {
    let line_start = pending
        .iter()
        .rposition(|byte| *byte == b'\n')
        .map_or(0, |pos| pos + 1);
    let incomplete_len = pending.len() - line_start;
    if incomplete_len <= limit {
        return 0;
    }
    let keep_end = line_start + limit;
    let dropped = incomplete_len - limit;
    pending.drain(keep_end..);
    dropped
}

fn truncate_str(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_string();
    }
    let mut end = max_bytes;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_string()
}

#[cfg(test)]
mod tests {
    use super::bound_incomplete_line;

    #[test]
    fn incomplete_line_is_bounded_without_touching_complete_lines() {
        let mut pending = b"first\nsecond\nabcdefghij".to_vec();
        let dropped = bound_incomplete_line(&mut pending, 4);

        assert_eq!(dropped, 6);
        assert_eq!(pending, b"first\nsecond\nabcd");
    }

    #[test]
    fn short_incomplete_line_is_left_untouched() {
        let mut pending = b"first\nabc".to_vec();
        let dropped = bound_incomplete_line(&mut pending, 16);

        assert_eq!(dropped, 0);
        assert_eq!(pending, b"first\nabc");
    }

    #[test]
    fn repeated_appends_keep_pending_bounded() {
        let mut pending = Vec::new();
        for _ in 0..100 {
            pending.extend_from_slice(b"x".repeat(4096).as_slice());
            bound_incomplete_line(&mut pending, 1024);
        }

        assert_eq!(pending.len(), 1024);
    }
}
