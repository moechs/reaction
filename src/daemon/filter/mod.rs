#[cfg(test)]
pub mod tests;

pub(crate) mod owner;
pub(crate) mod state;

use std::{collections::BTreeMap, sync::Arc};

use reaction_plugin::shutdown::ShutdownToken;
use regex::Regex;
use tokio::sync::oneshot;

use crate::{
    concepts::{Filter, LineContext, Pattern, Time},
    daemon::{action::ActionSchedulerHandle, persistence::PersistenceHandle, time::TimeSource},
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
        persistence: &PersistenceHandle,
        scheduler: &ActionSchedulerHandle,
        time_source: TimeSource,
        shutdown: ShutdownToken,
        now: Time,
    ) -> Result<Self, String> {
        let state = State::new(filter, persistence, now).await?;
        let (tx, rx) = owner_channel();
        let owner =
            FilterStateOwner::new(filter, state, time_source, scheduler.clone(), shutdown, rx);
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

    pub async fn shutdown(&self) {
        let _ = self.tx.send(OwnerMessage::Shutdown).await;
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

    #[cfg(test)]
    pub async fn now(&self) -> Time {
        self.request(|_, response| OwnerMessage::Now { response })
            .await
            .unwrap_or_else(|| Time::from_nanos(0))
    }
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
