use std::{collections::BTreeMap, sync::Arc};

#[cfg(test)]
use std::{collections::BTreeSet, ops::Deref};

use reaction_plugin::{ActionImpl, shutdown::ShutdownToken};
use regex::Regex;
use tokio::sync::{mpsc, oneshot};
use tracing::{error, info};

use crate::{
    concepts::{Action, Duplicate, Filter, LineContext, Match, Pattern, Time},
    daemon::time::Timer,
    protocol::{Order, PatternStatus},
};

use super::{React, state::State};

const OWNER_CHANNEL_CAPACITY: usize = 256;

#[cfg(test)]
#[derive(Debug, PartialEq, Eq)]
pub struct TreeSnapshot<K, V>(BTreeMap<K, V>);

#[cfg(test)]
impl<K, V> Default for TreeSnapshot<K, V> {
    fn default() -> Self {
        Self(BTreeMap::new())
    }
}

#[cfg(test)]
impl<K, V> TreeSnapshot<K, V> {
    pub fn tree(&self) -> &BTreeMap<K, V> {
        &self.0
    }
}

#[cfg(test)]
impl<K, V> Deref for TreeSnapshot<K, V> {
    type Target = BTreeMap<K, V>;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[cfg(test)]
#[derive(Debug, Default, PartialEq, Eq)]
pub struct StateSnapshot {
    pub matches: BTreeMap<Match, BTreeSet<Time>>,
    pub ordered_times: TreeSnapshot<Time, Match>,
    pub triggers: TreeSnapshot<Match, BTreeMap<Time, u64>>,
}

pub type OwnerSender = mpsc::Sender<OwnerMessage>;

pub enum OwnerMessage {
    Line {
        line: String,
        time: Time,
        owner_tx: OwnerSender,
        response: oneshot::Sender<React>,
    },
    Trigger {
        patterns: BTreeMap<Arc<Pattern>, String>,
        time: Time,
        owner_tx: OwnerSender,
        response: oneshot::Sender<Result<(), String>>,
    },
    Order {
        patterns: BTreeMap<Arc<Pattern>, Regex>,
        order: Order,
        time: Time,
        owner_tx: OwnerSender,
        response: oneshot::Sender<BTreeMap<String, PatternStatus>>,
    },
    Start {
        time: Time,
        owner_tx: OwnerSender,
        response: oneshot::Sender<()>,
    },
    TimerExpired {
        action: &'static Action,
        m: Match,
        t: Time,
        exiting: bool,
    },
    #[cfg(test)]
    Snapshot {
        response: oneshot::Sender<StateSnapshot>,
    },
}

pub fn owner_channel() -> (OwnerSender, mpsc::Receiver<OwnerMessage>) {
    mpsc::channel(OWNER_CHANNEL_CAPACITY)
}

/// Sole owner of one filter's runtime state.
///
/// Stream, socket and timer tasks reach the state through [`OwnerMessage`]
/// instead of sharing a lock.
pub struct FilterStateOwner {
    filter: &'static Filter,
    state: State,
    exec_limit: Option<Arc<tokio::sync::Semaphore>>,
    shutdown: ShutdownToken,
    timer: Timer,
    action_plugins: BTreeMap<&'static String, ActionImpl>,
    rx: mpsc::Receiver<OwnerMessage>,
}

impl FilterStateOwner {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        filter: &'static Filter,
        state: State,
        exec_limit: Option<Arc<tokio::sync::Semaphore>>,
        shutdown: ShutdownToken,
        timer: Timer,
        action_plugins: BTreeMap<&'static String, ActionImpl>,
        rx: mpsc::Receiver<OwnerMessage>,
    ) -> Self {
        Self {
            filter,
            state,
            exec_limit,
            shutdown,
            timer,
            action_plugins,
            rx,
        }
    }

    pub async fn run(mut self) {
        while let Some(message) = self.rx.recv().await {
            self.handle(message).await;
        }
    }

    async fn handle(&mut self, message: OwnerMessage) {
        match message {
            OwnerMessage::Line {
                line,
                time,
                owner_tx,
                response,
            } => {
                let result = self.handle_line(&line, time, &owner_tx).await;
                let _ = response.send(result);
            }
            OwnerMessage::Trigger {
                patterns,
                time,
                owner_tx,
                response,
            } => {
                let result = self.handle_trigger(patterns, time, &owner_tx).await;
                let _ = response.send(result);
            }
            OwnerMessage::Order {
                patterns,
                order,
                time,
                owner_tx,
                response,
            } => {
                let result = self.handle_order(&patterns, order, time, &owner_tx).await;
                let _ = response.send(result);
            }
            OwnerMessage::Start {
                time,
                owner_tx,
                response,
            } => {
                self.start(time, &owner_tx).await;
                let _ = response.send(());
            }
            OwnerMessage::TimerExpired {
                action,
                m,
                t,
                exiting,
            } => {
                if self.state.decrement_trigger(&m, t, exiting).await {
                    self.exec_now(action, m, t);
                }
            }
            #[cfg(test)]
            OwnerMessage::Snapshot { response } => {
                let _ = response.send(self.snapshot());
            }
        }
    }

    async fn handle_line(&mut self, line: &str, time: Time, owner_tx: &OwnerSender) -> React {
        let mut context = LineContext::default();
        match self.filter.get_match(line, &mut context, true) {
            Ok(Some(match_)) => {
                if self.handle_match(match_, time, owner_tx).await {
                    React::Trigger
                } else {
                    React::Match
                }
            }
            Ok(None) => React::NoMatch,
            Err(err) => {
                error!("{}: {err}", self.filter);
                React::NoMatch
            }
        }
    }

    async fn handle_match(&mut self, m: Match, now: Time, owner_tx: &OwnerSender) -> bool {
        self.state.clear_past_matches(now).await;

        // if Duplicate::Ignore and already triggered, skip
        if self.state.triggers.contains_key(&m) && Duplicate::Ignore == self.filter.duplicate {
            return false;
        }

        info!("{}: match {:?}", self.filter, &m);

        let trigger = match self.filter.retry {
            None => true,
            Some(retry) => {
                self.state.add_match(m.clone(), now).await;
                self.state.get_times(&m).await >= retry as usize
            }
        };

        if trigger {
            self.state.remove_match(&m).await;
            let actions_left = if Duplicate::Extend == self.filter.duplicate {
                self.state
                    .remove_trigger(&m)
                    .await
                    .and_then(|map| map.first_key_value().map(|(_, n)| *n))
            } else {
                None
            };
            self.state.add_trigger(m.clone(), now, actions_left).await;
            self.schedule_exec(m, now, now, owner_tx, false, actions_left)
                .await;
        }

        trigger
    }

    async fn handle_trigger(
        &mut self,
        patterns: BTreeMap<Arc<Pattern>, String>,
        now: Time,
        owner_tx: &OwnerSender,
    ) -> Result<(), String> {
        let match_ = self.filter.get_match_from_patterns(patterns)?;

        self.state.remove_match(&match_).await;
        self.state.add_trigger(match_.clone(), now, None).await;
        self.schedule_exec(match_, now, now, owner_tx, false, None)
            .await;

        Ok(())
    }

    async fn handle_order(
        &mut self,
        patterns: &BTreeMap<Arc<Pattern>, Regex>,
        order: Order,
        now: Time,
        owner_tx: &OwnerSender,
    ) -> BTreeMap<String, PatternStatus> {
        let filter = self.filter;
        let is_match = |match_: &Match| {
            match_
                .iter()
                .zip(filter.patterns.as_ref())
                .filter_map(|(a_match, pattern)| {
                    patterns.get(pattern.as_ref()).map(|regex| (a_match, regex))
                })
                .all(|(a_match, regex)| regex.is_match(a_match))
        };

        let mut cs: BTreeMap<_, _> = {
            let cloned_matches = self
                .state
                .matches
                .keys()
                .filter(|match_| is_match(match_))
                .cloned()
                .collect::<Vec<_>>();

            let mut cs = BTreeMap::new();
            for match_ in cloned_matches {
                let matches = self
                    .state
                    .matches
                    .get(&match_)
                    .map(|times| times.len())
                    .unwrap_or(0);

                if let Order::Flush = order {
                    self.state.remove_match(&match_).await;
                }

                cs.insert(
                    match_,
                    PatternStatus {
                        matches,
                        ..Default::default()
                    },
                );
            }
            cs
        };

        let cloned_triggers = self
            .state
            .triggers
            .keys()
            .filter(|match_| is_match(match_))
            .cloned()
            .collect::<Vec<_>>();

        for m in cloned_triggers.into_iter() {
            #[allow(clippy::unwrap_used)]
            let map = self.state.triggers.get(&m).unwrap().clone();

            if let Order::Flush = order {
                self.state.remove_trigger(&m).await;
            }

            for (t, remaining) in map {
                if remaining > 0 {
                    let pattern_status = cs.entry(m.clone()).or_default();

                    for action in filter.filtered_actions_from_match(&m) {
                        let action_time = t + action.after.unwrap_or_default();
                        if action_time > now {
                            pattern_status
                                .actions
                                .entry(action.name.clone())
                                .or_default()
                                .push(action_time.pretty());

                            if let Order::Flush = order {
                                self.exec_now(action, m.clone(), t);
                            }
                        }
                    }
                }
            }
        }

        let _ = owner_tx;
        cs.into_iter().map(|(k, v)| (k.join(" "), v)).collect()
    }

    /// Schedule execution for a given Match.
    async fn schedule_exec(
        &mut self,
        m: Match,
        t: Time,
        now: Time,
        owner_tx: &OwnerSender,
        startup: bool,
        actions_left: Option<u64>,
    ) {
        let actions = self
            .filter
            .filtered_actions_from_match(&m)
            .into_iter()
            .filter(|action| !startup || !action.oneshot)
            .skip(match actions_left {
                Some(actions_left) => {
                    self.filter.filtered_actions_from_match(&m).len() - actions_left as usize
                }
                None => 0,
            });

        for action in actions {
            let exec_time = t + action.after.unwrap_or_default();
            let m = m.clone();

            if exec_time <= now {
                if self.state.decrement_trigger(&m, t, false).await {
                    self.exec_now(action, m, t);
                }
            } else {
                let tx = owner_tx.clone();
                let timer = self.timer.clone();
                let shutdown = self.shutdown.clone();
                tokio::spawn(async move {
                    let dur = exec_time - now;
                    let exiting = tokio::select! {
                        _ = timer.sleep(dur.into()) => false,
                        _ = shutdown.wait() => true,
                    };
                    if !exiting || action.on_exit {
                        let _ = tx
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
        }
    }

    /// Clear past triggers and schedule future actions.
    async fn start(&mut self, now: Time, owner_tx: &OwnerSender) {
        let longuest_action_duration = self.filter.longuest_action_duration;
        let number_of_actions = self
            .filter
            .actions
            .values()
            .filter(|action| !action.oneshot)
            .count() as u64;

        let cloned_triggers = self
            .state
            .triggers
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect::<Vec<_>>();

        for (m, map) in cloned_triggers.into_iter() {
            let map: BTreeMap<_, _> = map
                .into_iter()
                .filter(|(t, remaining)| *remaining > 0 && *t + longuest_action_duration > now)
                .map(|(t, _)| (t, number_of_actions))
                .collect();

            if map.is_empty() {
                self.state.triggers.remove(&m).await;
            } else {
                #[allow(clippy::unwrap_used)]
                let map = match self.filter.duplicate {
                    Duplicate::Extend => BTreeMap::from([map.into_iter().next_back().unwrap()]),
                    Duplicate::Ignore => BTreeMap::from([map.into_iter().next().unwrap()]),
                    Duplicate::Rerun => map,
                };
                self.state.triggers.insert(m.clone(), map.clone()).await;
                for (t, _) in map {
                    self.schedule_exec(m.clone(), t, now, owner_tx, true, None)
                        .await;
                }
            }
        }
    }

    fn exec_now(&self, action: &'static Action, m: Match, t: Time) {
        let action_impl = self.action_plugins.get(&action.name).cloned();
        super::exec_now(
            self.exec_limit.clone(),
            self.shutdown.clone(),
            action,
            action_impl,
            m,
            t,
        );
    }

    #[cfg(test)]
    fn snapshot(&self) -> StateSnapshot {
        StateSnapshot {
            matches: self.state.matches.clone(),
            ordered_times: TreeSnapshot(self.state.ordered_times.tree().clone()),
            triggers: TreeSnapshot(self.state.triggers.tree().clone()),
        }
    }
}
