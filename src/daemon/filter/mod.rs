#[cfg(test)]
pub mod tests;

mod owner;
pub(crate) mod state;

use std::{collections::BTreeMap, process::Stdio, sync::Arc};

use reaction_plugin::{ActionImpl, shutdown::ShutdownToken};
use regex::Regex;
use tokio::sync::{Semaphore, oneshot};
use tracing::{Level, debug, enabled, error, info};

use crate::{
    concepts::{Action, Filter, LineContext, Match, Pattern, Time},
    daemon::{persistence::PersistenceHandle, plugin::Plugins, time::Timer},
    protocol::{Order, PatternStatus},
};

#[cfg(test)]
pub use owner::StateSnapshot;
use owner::{FilterStateOwner, OwnerMessage, OwnerSender, owner_channel};
use state::State;

/// Handle to the task that solely owns a filter's runtime state.
#[derive(Clone)]
pub struct FilterManager {
    filter: &'static Filter,
    tx: OwnerSender,
}

/// The react to a line handling.
#[derive(Debug, PartialEq, Eq)]
pub enum React {
    /// This line doesn't match
    NoMatch,
    /// This line matches, but no execution is triggered
    Match,
    /// This line matches, and an execution is triggered
    Trigger,
}

const OWNER_STOPPED: &str = "filter state owner stopped";

impl FilterManager {
    pub(crate) async fn new(
        filter: &'static Filter,
        exec_limit: Option<Arc<Semaphore>>,
        shutdown: ShutdownToken,
        timer: Timer,
        persistence: &PersistenceHandle,
        plugins: &mut Plugins,
        now: Time,
    ) -> Result<Self, String> {
        let mut action_plugins = BTreeMap::default();
        for (action_name, action) in filter.actions.iter().filter(|action| action.1.is_plugin()) {
            action_plugins.insert(
                action_name,
                plugins.get_action_impl(action.to_string()).ok_or_else(|| {
                    format!("action {action} doesn't load a plugin. this is a bug!")
                })?,
            );
        }

        let state = State::new(filter, persistence, now).await?;
        let (tx, rx) = owner_channel();
        let owner = FilterStateOwner::new(
            filter,
            state,
            exec_limit,
            shutdown,
            timer,
            action_plugins,
            rx,
        );
        tokio::spawn(async move { owner.run().await });

        Ok(Self { filter, tx })
    }

    async fn request<T>(
        &self,
        build: impl FnOnce(OwnerSender, oneshot::Sender<T>) -> OwnerMessage,
    ) -> Option<T> {
        let (response, rx) = oneshot::channel();
        self.tx.send(build(self.tx.clone(), response)).await.ok()?;
        rx.await.ok()
    }

    pub async fn handle_line<'a>(
        &self,
        line: &'a str,
        time: Time,
        _context: &mut LineContext<'a>,
    ) -> React {
        self.request(|owner_tx, response| OwnerMessage::Line {
            line: line.to_string(),
            time,
            owner_tx,
            response,
        })
        .await
        .unwrap_or(React::NoMatch)
    }

    pub async fn handle_trigger(
        &self,
        patterns: BTreeMap<Arc<Pattern>, String>,
        time: Time,
    ) -> Result<(), String> {
        self.request(|owner_tx, response| OwnerMessage::Trigger {
            patterns,
            time,
            owner_tx,
            response,
        })
        .await
        .unwrap_or_else(|| Err(OWNER_STOPPED.into()))
    }

    pub async fn handle_order(
        &self,
        patterns: &BTreeMap<Arc<Pattern>, Regex>,
        order: Order,
        time: Time,
    ) -> BTreeMap<String, PatternStatus> {
        self.request(|owner_tx, response| OwnerMessage::Order {
            patterns: patterns.clone(),
            order,
            time,
            owner_tx,
            response,
        })
        .await
        .unwrap_or_default()
    }

    pub async fn start(&self, time: Time) {
        let _ = self
            .request(|owner_tx, response| OwnerMessage::Start {
                time,
                owner_tx,
                response,
            })
            .await;
    }

    #[cfg(test)]
    pub async fn state_snapshot(&self) -> StateSnapshot {
        self.request(|_, response| OwnerMessage::Snapshot { response })
            .await
            .unwrap_or_default()
    }
}

pub(super) fn exec_now(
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

impl PartialEq for FilterManager {
    fn eq(&self, other: &Self) -> bool {
        self.filter == other.filter
    }
}
impl Eq for FilterManager {}

impl Ord for FilterManager {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.filter.cmp(other.filter)
    }
}
impl PartialOrd for FilterManager {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
