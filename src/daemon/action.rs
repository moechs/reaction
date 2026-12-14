use std::{
    collections::{BTreeMap, HashMap},
    process::{Output, Stdio},
    sync::Arc,
};

use reaction_plugin::{ActionImpl, shutdown::ShutdownToken};
use regex::Regex;
use tokio::{
    process::Command,
    sync::{Semaphore, mpsc, oneshot},
};
use tracing::{Level, debug, enabled, error, info};

use crate::concepts::{Action, Filter, Match, Pattern, Time};

use super::{
    filter::owner::{OwnerMessage, OwnerSender},
    time::{TimeSource, Timer},
};

const SCHEDULER_CHANNEL_CAPACITY: usize = 256;

#[derive(Clone)]
pub(crate) struct ActionSchedulerHandle {
    tx: mpsc::Sender<SchedulerMessage>,
}

enum SchedulerMessage {
    Schedule {
        action: &'static Action,
        m: Match,
        t: Time,
        now: Time,
        owner_tx: OwnerSender,
        shutdown: ShutdownToken,
    },
    Execute {
        action: &'static Action,
        m: Match,
        t: Time,
        shutdown: ShutdownToken,
    },
    Flush {
        filter: &'static Filter,
        patterns: BTreeMap<Arc<Pattern>, Regex>,
    },
    CancelOnShutdown,
    Shutdown,
    TimerFinished {
        label: String,
        id: u64,
    },
    #[cfg(test)]
    Now {
        response: oneshot::Sender<Time>,
    },
}

struct PendingTimer {
    id: u64,
    on_exit: bool,
    match_: Match,
    cancel: oneshot::Sender<()>,
}

impl ActionSchedulerHandle {
    pub(crate) async fn schedule(
        &self,
        action: &'static Action,
        m: Match,
        t: Time,
        now: Time,
        owner_tx: OwnerSender,
        shutdown: ShutdownToken,
    ) {
        if let Err(err) = self
            .tx
            .send(SchedulerMessage::Schedule {
                action,
                m,
                t,
                now,
                owner_tx,
                shutdown,
            })
            .await
        {
            error!("action scheduler stopped: {err}");
        }
    }

    pub(crate) async fn execute(
        &self,
        action: &'static Action,
        m: Match,
        t: Time,
        shutdown: ShutdownToken,
    ) {
        if let Err(err) = self
            .tx
            .send(SchedulerMessage::Execute {
                action,
                m,
                t,
                shutdown,
            })
            .await
        {
            error!("action scheduler stopped: {err}");
        }
    }

    pub(crate) async fn flush(
        &self,
        filter: &'static Filter,
        patterns: &BTreeMap<Arc<Pattern>, Regex>,
    ) {
        let _ = self
            .tx
            .send(SchedulerMessage::Flush {
                filter,
                patterns: patterns.clone(),
            })
            .await;
    }

    pub(crate) async fn cancel_on_shutdown(&self) {
        let _ = self.tx.send(SchedulerMessage::CancelOnShutdown).await;
    }

    pub(crate) async fn shutdown(&self) {
        let _ = self.tx.send(SchedulerMessage::Shutdown).await;
    }

    #[cfg(test)]
    pub(crate) async fn now(&self) -> Time {
        let (response, rx) = oneshot::channel();
        self.tx
            .send(SchedulerMessage::Now { response })
            .await
            .expect("scheduler is alive");
        rx.await.expect("scheduler answered")
    }
}

struct ActionScheduler {
    exec_limit: Option<Arc<Semaphore>>,
    #[allow(dead_code)] // Injected at the scheduler boundary and used by scheduler-boundary tests.
    time_source: TimeSource,
    timer: Timer,
    action_plugins: BTreeMap<String, ActionImpl>,
    pending: HashMap<String, Vec<PendingTimer>>,
    tx: mpsc::Sender<SchedulerMessage>,
    next_timer_id: u64,
    shutting_down: bool,
    rx: mpsc::Receiver<SchedulerMessage>,
}

impl ActionScheduler {
    async fn run(mut self) {
        while let Some(message) = self.rx.recv().await {
            match message {
                SchedulerMessage::Schedule {
                    action,
                    m,
                    t,
                    now,
                    owner_tx,
                    shutdown,
                } => self.schedule(action, m, t, now, owner_tx, shutdown),
                SchedulerMessage::Execute {
                    action,
                    m,
                    t,
                    shutdown,
                } => self.execute(action, m, t, shutdown),
                SchedulerMessage::Flush { filter, patterns } => self.flush(filter, &patterns),
                SchedulerMessage::CancelOnShutdown => self.cancel_non_onexit_timers(),
                SchedulerMessage::Shutdown => {
                    self.shutting_down = true;
                    self.cancel_non_onexit_timers();
                }
                SchedulerMessage::TimerFinished { label, id } => {
                    if let Some(timers) = self.pending.get_mut(&label) {
                        timers.retain(|timer| timer.id != id);
                    }
                }
                #[cfg(test)]
                SchedulerMessage::Now { response } => {
                    let _ = response.send(self.time_source.now());
                }
            }
        }
    }

    fn schedule(
        &mut self,
        action: &'static Action,
        m: Match,
        t: Time,
        now: Time,
        owner_tx: OwnerSender,
        shutdown: ShutdownToken,
    ) {
        let exec_time = t + action.after.unwrap_or_default();
        if exec_time <= now {
            self.execute(action, m, t, shutdown);
            return;
        }
        if self.shutting_down && !action.on_exit {
            return;
        }

        let label = action_label(action);
        let id = self.next_timer_id;
        self.next_timer_id += 1;
        let (cancel_tx, cancel_rx) = oneshot::channel();
        self.pending
            .entry(label.clone())
            .or_default()
            .push(PendingTimer {
                id,
                on_exit: action.on_exit,
                match_: m.clone(),
                cancel: cancel_tx,
            });

        let timer = self.timer.clone();
        let scheduler_tx = self.tx.clone();
        tokio::spawn(async move {
            enum Outcome {
                Fired { exiting: bool },
                Cancelled,
            }

            let outcome = tokio::select! {
                _ = timer.sleep_until((exec_time - now).into()) => Outcome::Fired { exiting: false },
                _ = shutdown.wait() => Outcome::Fired { exiting: true },
                _ = cancel_rx => Outcome::Cancelled,
            };

            let _ = scheduler_tx
                .send(SchedulerMessage::TimerFinished {
                    label: label.clone(),
                    id,
                })
                .await;

            if let Outcome::Fired { exiting } = outcome
                && (!exiting || action.on_exit)
            {
                let _ = owner_tx
                    .send(OwnerMessage::TimerExpired {
                        action,
                        m,
                        t,
                        exiting,
                    })
                    .await;
            }
        });
    }

    fn execute(&self, action: &'static Action, m: Match, t: Time, shutdown: ShutdownToken) {
        let action_impl = self.action_plugins.get(&action.to_string()).cloned();
        exec_now(self.exec_limit.clone(), shutdown, action, action_impl, m, t);
    }

    fn flush(&mut self, filter: &'static Filter, patterns: &BTreeMap<Arc<Pattern>, Regex>) {
        let label = format!("{}.{}", filter.stream_name, filter.name);
        let Some(timers) = self.pending.get_mut(&label) else {
            return;
        };

        let cancelled: Vec<_> = timers
            .iter()
            .enumerate()
            .filter_map(|(index, timer)| {
                match_matches_patterns(&timer.match_, filter, patterns).then_some(index)
            })
            .collect();
        for index in cancelled.into_iter().rev() {
            drop(timers.remove(index).cancel);
        }
    }

    fn cancel_non_onexit_timers(&mut self) {
        for timers in self.pending.values_mut() {
            timers.retain(|timer| timer.on_exit);
        }
    }
}

pub(crate) fn match_matches_patterns(
    m: &Match,
    filter: &Filter,
    patterns: &BTreeMap<Arc<Pattern>, Regex>,
) -> bool {
    m.iter()
        .zip(filter.patterns.as_ref())
        .filter_map(|(value, pattern)| patterns.get(pattern.as_ref()).map(|regex| (value, regex)))
        .all(|(value, regex)| regex.is_match(value))
}

fn action_label(action: &Action) -> String {
    format!("{}.{}", action.stream_name, action.filter_name)
}

pub(crate) fn spawn_action_scheduler(
    exec_limit: Option<Arc<Semaphore>>,
    time_source: TimeSource,
    timer: Timer,
    action_plugins: BTreeMap<String, ActionImpl>,
) -> ActionSchedulerHandle {
    let (tx, rx) = mpsc::channel(SCHEDULER_CHANNEL_CAPACITY);
    let scheduler = ActionScheduler {
        exec_limit,
        time_source,
        timer,
        action_plugins,
        pending: HashMap::new(),
        tx: tx.clone(),
        next_timer_id: 0,
        shutting_down: false,
        rx,
    };
    tokio::spawn(async move { scheduler.run().await });
    ActionSchedulerHandle { tx }
}

fn exec_now(
    exec_limit: Option<Arc<Semaphore>>,
    shutdown: ShutdownToken,
    action: &'static Action,
    action_impl: Option<ActionImpl>,
    m: Match,
    t: Time,
) {
    tokio::spawn(async move {
        // Move ShutdownToken in task
        let _shutdown = shutdown;

        if m.len() != action.patterns.len() {
            error!(
                target: "v3::action",
                event = "v3::action::match_pattern_mismatch",
                filter = %action.filter_name,
                action = %action.name,
                match_values = m.len(),
                pattern_count = action.patterns.len(),
                "skipping action with incompatible persisted match"
            );
            return;
        }

        match action_impl {
            Some(action_impl) => {
                info!(
                    "{action}: run {} {:?}",
                    action.action_type.clone().unwrap_or_default(),
                    &m,
                );

                if let Err(err) = action_impl
                    .tx
                    .send(reaction_plugin::Exec {
                        match_: m,
                        time: t.into(),
                    })
                    .await
                {
                    error!("{action}: communication with plugin failed: {err}");
                }
            }
            None => {
                let _permit = match exec_limit {
                    #[allow(clippy::unwrap_used)] // We know the semaphore is not closed
                    Some(semaphore) => Some(semaphore.acquire_owned().await.unwrap()),
                    None => None,
                };

                let mut command = action.exec(&m);
                command.stdin(Stdio::null());

                let capture_output = enabled!(Level::DEBUG);
                info!("{action}: run {command}");

                match run_command(&mut command, capture_output).await {
                    Err(err) => error!("{action}: run {command}, {err}"),
                    Ok(output) => {
                        if !output.status.success() {
                            if let Some(code) = output.status.code() {
                                error!("{action}: run {command}, code {code}");
                            } else {
                                error!("{action}: run {command}, terminated by signal");
                            }
                            if capture_output {
                                if !output.stdout.is_empty() {
                                    debug!(
                                        "{action}:     {command}, stdout: \"{}\"",
                                        String::from_utf8_lossy(output.stdout.trim_ascii())
                                    );
                                }
                                if !output.stderr.is_empty() {
                                    debug!(
                                        "{action}:     {command}, stderr: \"{}\"",
                                        String::from_utf8_lossy(output.stderr.trim_ascii())
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }
    });
}

/// Spawn a command and wait for it, draining stdout/stderr while it runs.
///
/// `wait_with_output` reads both pipes concurrently with the child's execution,
/// so capturing output cannot deadlock on a full pipe buffer. When output is
/// not captured it is discarded, which keeps the normal (non-DEBUG) path lean.
async fn run_command(command: &mut Command, capture_output: bool) -> std::io::Result<Output> {
    if capture_output {
        command.stderr(Stdio::piped()).stdout(Stdio::piped());
    } else {
        command.stderr(Stdio::null()).stdout(Stdio::null());
    }
    command.spawn()?.wait_with_output().await
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use reaction_plugin::shutdown::ShutdownController;
    use regex::Regex;
    use tokio::{
        sync::watch,
        time::{sleep, timeout},
    };

    use crate::{
        concepts::{Action, Filter, Pattern},
        daemon::{
            filter::owner::owner_channel,
            time::{TimeSource, Timer},
        },
    };

    use super::*;

    #[tokio::test]
    async fn capturing_large_output_does_not_deadlock() {
        let mut command = Command::new("sh");
        // Write well over a 64 KiB pipe buffer to both stdout and stderr.
        command.arg("-c").arg(
            "head -c 300000 /dev/zero | tr '\\0' A; head -c 300000 /dev/zero | tr '\\0' B 1>&2",
        );

        let output = timeout(Duration::from_secs(5), run_command(&mut command, true))
            .await
            .expect("capturing action output must not deadlock")
            .expect("command should run");

        assert!(output.status.success());
        assert_eq!(output.stdout.len(), 300_000);
        assert_eq!(output.stderr.len(), 300_000);
    }

    fn test_filter() -> &'static Filter {
        Box::leak(Box::new(Filter {
            stream_name: "s1".into(),
            name: "f1".into(),
            ..Default::default()
        }))
    }

    fn patterned_filter() -> (&'static Filter, Arc<Pattern>) {
        let pattern = Arc::new(Pattern::new("az", "[a-z]+").unwrap());
        let filter = Box::leak(Box::new(Filter::from_name_and_patterns(
            "s1",
            "f1",
            vec![pattern.as_ref().clone()],
        )));
        (filter, pattern)
    }

    fn delayed_action() -> &'static Action {
        let patterns = Pattern::new_map("az", "[a-z]+").unwrap();
        Box::leak(Box::new(Action::new(
            vec!["true"],
            Some("1h"),
            false,
            "s1",
            "f1",
            "later",
            &patterns,
            0,
        )))
    }

    #[tokio::test]
    async fn scheduler_uses_injected_time_source() {
        let scheduler = spawn_action_scheduler(
            None,
            TimeSource::with(|| Time::from_nanos(42)),
            Timer::default(),
            BTreeMap::new(),
        );
        assert_eq!(scheduler.now().await, Time::from_nanos(42));
        scheduler.shutdown().await;
    }

    #[tokio::test]
    async fn flush_without_patterns_cancels_all_pending_timers() {
        let filter = test_filter();
        let action = delayed_action();
        let (owner_tx, mut owner_rx) = owner_channel();
        let scheduler = spawn_action_scheduler(
            None,
            TimeSource::default(),
            Timer::with(|_| Box::pin(std::future::pending())),
            BTreeMap::new(),
        );
        let shutdown = ShutdownController::new();

        let now = Time::from_nanos(1);
        scheduler
            .schedule(
                action,
                vec!["one".into()],
                now,
                now,
                owner_tx,
                shutdown.token(),
            )
            .await;
        scheduler.flush(filter, &BTreeMap::new()).await;

        let result = timeout(Duration::from_millis(20), owner_rx.recv()).await;
        assert!(matches!(result, Err(_) | Ok(None)));
    }

    #[tokio::test]
    async fn flush_cancels_only_timers_matching_requested_patterns() {
        let (filter, pattern) = patterned_filter();
        let action = delayed_action();
        let (fire_tx, fire_rx) = watch::channel(false);
        let timer = Timer::with(move |_| {
            let mut fire_rx = fire_rx.clone();
            Box::pin(async move {
                loop {
                    if *fire_rx.borrow() {
                        break;
                    }
                    fire_rx.changed().await.expect("timer gate stays open");
                }
            })
        });
        let (owner_tx, mut owner_rx) = owner_channel();
        let scheduler = spawn_action_scheduler(None, TimeSource::default(), timer, BTreeMap::new());
        let shutdown = ShutdownController::new();

        let now = Time::from_nanos(1);
        for value in ["one", "two"] {
            scheduler
                .schedule(
                    action,
                    vec![value.into()],
                    now,
                    now,
                    owner_tx.clone(),
                    shutdown.token(),
                )
                .await;
        }

        let patterns = BTreeMap::from([(pattern, Regex::new("^one$").unwrap())]);
        scheduler.flush(filter, &patterns).await;
        scheduler.now().await;
        fire_tx.send(true).unwrap();

        let message = timeout(Duration::from_millis(50), owner_rx.recv())
            .await
            .expect("unrelated timer fires")
            .expect("owner channel stays open");
        assert!(
            matches!(&message, OwnerMessage::TimerExpired { m, .. } if m == &vec!["two".to_string()])
        );
        assert!(matches!(
            timeout(Duration::from_millis(20), owner_rx.recv()).await,
            Err(_) | Ok(None)
        ));
    }

    #[tokio::test]
    async fn exec_now_skips_match_with_wrong_pattern_count() {
        let dir = tempfile::TempDir::new().unwrap();
        let out = dir.path().join("out.txt");
        let patterns = Pattern::new_map("az", "[a-z]+").unwrap();
        let action: &'static Action = Box::leak(Box::new(Action::new(
            vec!["sh", "-c", &format!("echo ran >> {}", out.display())],
            None,
            false,
            "s1",
            "f1",
            "a1",
            &patterns,
            0,
        )));

        exec_now(
            None,
            ShutdownController::new().token(),
            action,
            None,
            vec!["one".into(), "two".into()],
            Time::from_nanos(1),
        );
        sleep(Duration::from_millis(50)).await;

        assert!(!out.exists());
    }
}
