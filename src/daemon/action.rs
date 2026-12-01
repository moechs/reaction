use std::{collections::BTreeMap, process::Stdio, sync::Arc};

use reaction_plugin::{ActionImpl, shutdown::ShutdownToken};
use tokio::sync::{Semaphore, mpsc};
use tracing::{Level, debug, enabled, error, info};

use crate::concepts::{Action, Match, Time};

use super::{
    filter::owner::{OwnerMessage, OwnerSender},
    time::Timer,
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
}

struct ActionScheduler {
    exec_limit: Option<Arc<Semaphore>>,
    timer: Timer,
    action_plugins: BTreeMap<String, ActionImpl>,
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
            }
        }
    }

    fn schedule(
        &self,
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

        let timer = self.timer.clone();
        tokio::spawn(async move {
            let dur = exec_time - now;
            let exiting = tokio::select! {
                _ = timer.sleep(dur.into()) => false,
                _ = shutdown.wait() => true,
            };
            if !exiting || action.on_exit {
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
}

pub(crate) fn spawn_action_scheduler(
    exec_limit: Option<Arc<Semaphore>>,
    timer: Timer,
    action_plugins: BTreeMap<String, ActionImpl>,
) -> ActionSchedulerHandle {
    let (tx, rx) = mpsc::channel(SCHEDULER_CHANNEL_CAPACITY);
    let scheduler = ActionScheduler {
        exec_limit,
        timer,
        action_plugins,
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

                if enabled!(Level::DEBUG) {
                    command.stderr(Stdio::piped()).stdout(Stdio::piped());
                } else {
                    command.stderr(Stdio::null()).stdout(Stdio::null());
                }

                info!("{action}: run {command}");

                match command.spawn() {
                    Err(err) => error!("{action}: run {command}, {err}"),
                    Ok(mut child) => match child.wait().await {
                        Err(err) => error!("{action}: run {command}, {err}"),
                        Ok(exit) => {
                            if !exit.success() {
                                if let Some(code) = exit.code() {
                                    error!("{action}: run {command}, code {code}");
                                } else {
                                    error!("{action}: run {command}, terminated by signal");
                                }
                                if enabled!(Level::DEBUG) {
                                    match child.wait_with_output().await {
                                        Err(err) => debug!(
                                            "{action}: run {command}, could not read output: {err}",
                                        ),
                                        Ok(output) => {
                                            if !output.stdout.is_empty() {
                                                debug!(
                                                    "{action}:     {command}, stdout: \"{}\"",
                                                    String::from_utf8_lossy(
                                                        output.stdout.trim_ascii()
                                                    )
                                                );
                                            }
                                            if !output.stderr.is_empty() {
                                                debug!(
                                                    "{action}:     {command}, stderr: \"{}\"",
                                                    String::from_utf8_lossy(
                                                        output.stderr.trim_ascii()
                                                    )
                                                );
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    },
                }
            }
        }
    });
}
