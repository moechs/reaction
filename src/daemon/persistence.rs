use std::{
    collections::{BTreeMap, HashMap},
    ops::Deref,
};

use tokio::sync::{mpsc, oneshot};
use tracing::{error, warn};
use treedb::{Database, DatabaseRotate, Tree, helpers::*};

use crate::concepts::{Filter, Match, Time};

use super::filter::state::{
    filter_ordered_times_db_name, filter_triggers_db_name, filter_triggers_old_db_name,
    to_matchtime,
};

const PERSISTENCE_CHANNEL_CAPACITY: usize = 1000;

type OrderedTimesDbTree = Tree<Time, Match>;
type TriggersDbTree = Tree<Match, BTreeMap<Time, u64>>;

#[derive(Clone)]
pub(crate) struct PersistenceHandle {
    tx: mpsc::Sender<PersistenceMessage>,
}

enum PersistenceMessage {
    OpenFilter {
        filter: &'static Filter,
        tx: mpsc::Sender<PersistenceMessage>,
        response: oneshot::Sender<Result<(OrderedTimesTree, TriggersTree), String>>,
    },
    Migrate {
        filter: &'static Filter,
        response: oneshot::Sender<Result<(), String>>,
    },
    Write(WriteOp),
    Rotate {
        response: oneshot::Sender<Result<(), String>>,
    },
    Shutdown,
    #[cfg(test)]
    FailMigration {
        filter: &'static Filter,
        response: oneshot::Sender<()>,
    },
}

enum WriteOp {
    OrderedTimesSet {
        tree: String,
        key: Time,
        value: Option<Match>,
    },
    TriggersSet {
        tree: String,
        key: Match,
        value: Option<BTreeMap<Time, u64>>,
    },
}

#[derive(Clone)]
pub(crate) struct OrderedTimesTree {
    tree: String,
    filter: String,
    tx: mpsc::Sender<PersistenceMessage>,
    values: BTreeMap<Time, Match>,
}

impl Deref for OrderedTimesTree {
    type Target = BTreeMap<Time, Match>;

    fn deref(&self) -> &Self::Target {
        &self.values
    }
}

impl OrderedTimesTree {
    #[cfg(test)]
    pub fn tree(&self) -> &BTreeMap<Time, Match> {
        &self.values
    }

    pub async fn insert(&mut self, key: Time, value: Match) -> Option<Match> {
        self.set(key, Some(value)).await
    }

    pub async fn remove(&mut self, key: &Time) -> Option<Match> {
        self.set(*key, None).await
    }

    async fn set(&mut self, key: Time, value: Option<Match>) -> Option<Match> {
        if let Err(err) = self
            .tx
            .send(PersistenceMessage::Write(WriteOp::OrderedTimesSet {
                tree: self.tree.clone(),
                key,
                value: value.clone(),
            }))
            .await
        {
            warn!(
                target: "v3::persistence",
                event = "v3::persistence::write_send_failed",
                filter = %self.filter,
                error = %err,
                "dropping ordered-times write"
            );
        }
        match value {
            Some(value) => self.values.insert(key, value),
            None => self.values.remove(&key),
        }
    }
}

#[derive(Clone)]
pub(crate) struct TriggersTree {
    tree: String,
    filter: String,
    tx: mpsc::Sender<PersistenceMessage>,
    values: BTreeMap<Match, BTreeMap<Time, u64>>,
}

impl Deref for TriggersTree {
    type Target = BTreeMap<Match, BTreeMap<Time, u64>>;

    fn deref(&self) -> &Self::Target {
        &self.values
    }
}

impl TriggersTree {
    #[cfg(test)]
    pub fn tree(&self) -> &BTreeMap<Match, BTreeMap<Time, u64>> {
        &self.values
    }

    pub async fn insert(
        &mut self,
        key: Match,
        value: BTreeMap<Time, u64>,
    ) -> Option<BTreeMap<Time, u64>> {
        self.set(key, Some(value)).await
    }

    pub async fn remove(&mut self, key: &Match) -> Option<BTreeMap<Time, u64>> {
        self.set(key.clone(), None).await
    }

    pub async fn fetch_update<F>(&mut self, key: Match, mut f: F) -> Option<BTreeMap<Time, u64>>
    where
        F: FnMut(Option<BTreeMap<Time, u64>>) -> Option<BTreeMap<Time, u64>>,
    {
        let old = self.values.get(&key).cloned();
        let new = f(old.clone());
        self.set(key, new).await;
        old
    }

    async fn set(
        &mut self,
        key: Match,
        value: Option<BTreeMap<Time, u64>>,
    ) -> Option<BTreeMap<Time, u64>> {
        if let Err(err) = self
            .tx
            .send(PersistenceMessage::Write(WriteOp::TriggersSet {
                tree: self.tree.clone(),
                key: key.clone(),
                value: value.clone(),
            }))
            .await
        {
            warn!(
                target: "v3::persistence",
                event = "v3::persistence::write_send_failed",
                filter = %self.filter,
                error = %err,
                "dropping trigger write"
            );
        }
        match value {
            Some(value) => self.values.insert(key, value),
            None => self.values.remove(&key),
        }
    }
}

impl PersistenceHandle {
    pub(crate) async fn open_filter(
        &self,
        filter: &'static Filter,
    ) -> Result<(OrderedTimesTree, TriggersTree), String> {
        let (response, rx) = oneshot::channel();
        self.tx
            .send(PersistenceMessage::OpenFilter {
                filter,
                tx: self.tx.clone(),
                response,
            })
            .await
            .map_err(|_| "PersistenceActor did not answer".to_string())?;
        rx.await
            .map_err(|_| "PersistenceActor did not answer".to_string())?
    }

    pub(crate) async fn migrate_filter(&self, filter: &'static Filter) -> Result<(), String> {
        let (response, rx) = oneshot::channel();
        self.tx
            .send(PersistenceMessage::Migrate { filter, response })
            .await
            .map_err(|_| "PersistenceActor did not answer".to_string())?;
        rx.await
            .map_err(|_| "PersistenceActor did not answer".to_string())?
    }

    pub(crate) async fn rotate(&self) -> Result<(), String> {
        let (response, rx) = oneshot::channel();
        if let Err(err) = self.tx.send(PersistenceMessage::Rotate { response }).await {
            warn!(
                target: "v3::persistence",
                event = "v3::persistence::rotate_enqueue_failed",
                filter = "daemon",
                error = %err,
                "rotate request was not enqueued"
            );
            return Err("Database did not answer".into());
        }
        rx.await
            .map_err(|_| "Database did not answer".to_string())?
    }

    pub(crate) async fn shutdown(&self) {
        let _ = self.tx.send(PersistenceMessage::Shutdown).await;
    }

    #[cfg(test)]
    pub(crate) async fn fail_migration(&self, filter: &'static Filter) {
        let (response, rx) = oneshot::channel();
        let _ = self
            .tx
            .send(PersistenceMessage::FailMigration { filter, response })
            .await;
        let _ = rx.await;
    }
}

struct PersistenceActor {
    db: Database,
    rotate: DatabaseRotate,
    ordered_times: HashMap<String, OrderedTimesDbTree>,
    triggers: HashMap<String, TriggersDbTree>,
    fail_migration: Option<String>,
    shutting_down: bool,
    rx: mpsc::Receiver<PersistenceMessage>,
}

impl PersistenceActor {
    fn new(db: Database, rx: mpsc::Receiver<PersistenceMessage>) -> Result<Self, String> {
        let rotate = db.get_rotate()?;
        Ok(Self {
            db,
            rotate,
            ordered_times: HashMap::new(),
            triggers: HashMap::new(),
            fail_migration: None,
            shutting_down: false,
            rx,
        })
    }

    async fn run(mut self) {
        while let Some(message) = self.rx.recv().await {
            match message {
                PersistenceMessage::Shutdown => self.shutting_down = true,
                PersistenceMessage::OpenFilter {
                    filter,
                    tx,
                    response,
                } => {
                    let result = self.open_filter(filter, tx).await;
                    let _ = response.send(result);
                }
                PersistenceMessage::Migrate { filter, response } => {
                    let result = self.migrate(filter).await;
                    let _ = response.send(result);
                }
                PersistenceMessage::Write(op) => self.write(op).await,
                PersistenceMessage::Rotate { response } => {
                    let result = self.rotate.rotate().await;
                    let _ = response.send(result);
                }
                #[cfg(test)]
                PersistenceMessage::FailMigration { filter, response } => {
                    self.fail_migration = Some(filter_label(filter));
                    let _ = response.send(());
                }
            }

            if self.shutting_down && self.rx.is_empty() {
                break;
            }
        }
    }

    async fn open_filter(
        &mut self,
        filter: &'static Filter,
        tx: mpsc::Sender<PersistenceMessage>,
    ) -> Result<(OrderedTimesTree, TriggersTree), String> {
        let ordered_name = filter_ordered_times_db_name(filter);
        let triggers_name = filter_triggers_db_name(filter);
        let label = filter_label(filter);

        if !self.ordered_times.contains_key(&ordered_name) {
            let ordered = self
                .db
                .open_tree(
                    ordered_name.clone(),
                    filter.retry_period.unwrap_or_default(),
                    |(key, value)| Ok((to_time(&key)?, to_match(&value)?)),
                )
                .await
                .inspect_err(|err| log_conversion_error(&label, err))?;
            self.ordered_times.insert(ordered_name.clone(), ordered);
        }
        if !self.triggers.contains_key(&triggers_name) {
            let triggers = self
                .db
                .open_tree(
                    triggers_name.clone(),
                    filter.longuest_action_duration,
                    |(key, value)| Ok((to_match(&key)?, to_timemap(&value)?)),
                )
                .await
                .inspect_err(|err| log_conversion_error(&label, err))?;
            self.triggers.insert(triggers_name.clone(), triggers);
        }

        #[allow(clippy::unwrap_used)] // The trees were just ensured above.
        let ordered_values = self
            .ordered_times
            .get(&ordered_name)
            .unwrap()
            .iter()
            .map(|(time, m)| (*time, m.clone()))
            .collect();
        #[allow(clippy::unwrap_used)] // The trees were just ensured above.
        let trigger_values = self
            .triggers
            .get(&triggers_name)
            .unwrap()
            .iter()
            .map(|(m, map)| (m.clone(), map.clone()))
            .collect();

        Ok((
            OrderedTimesTree {
                tree: ordered_name,
                filter: label.clone(),
                tx: tx.clone(),
                values: ordered_values,
            },
            TriggersTree {
                tree: triggers_name,
                filter: label,
                tx,
                values: trigger_values,
            },
        ))
    }

    async fn migrate(&mut self, filter: &'static Filter) -> Result<(), String> {
        let label = filter_label(filter);
        if self.fail_migration.as_deref() == Some(label.as_str()) {
            let err = format!("migration of {label} failed by injection");
            log_migration_error(&label, &err);
            return Err(err);
        }
        let old_name = filter_triggers_old_db_name(filter);
        let new_name = filter_triggers_db_name(filter);

        if !self.triggers.contains_key(&new_name) {
            let new = self
                .db
                .open_tree(
                    new_name.clone(),
                    filter.longuest_action_duration,
                    |(key, value)| Ok((to_match(&key)?, to_timemap(&value)?)),
                )
                .await
                .inspect_err(|err| log_conversion_error(&label, err))?;
            self.triggers.insert(new_name.clone(), new);
        }

        let mut old = self
            .db
            .open_tree(old_name, filter.longuest_action_duration, |(key, value)| {
                Ok((to_matchtime(&key)?, to_u64(&value)?))
            })
            .await
            .inspect_err(|err| log_conversion_error(&label, err))?;
        let records = old
            .iter()
            .map(|(mt, n)| (mt.clone(), *n))
            .collect::<Vec<_>>();
        let new = match self.triggers.get_mut(&new_name) {
            Some(tree) => tree,
            None => {
                let err = format!("trigger tree {new_name} was not opened");
                log_migration_error(&label, &err);
                return Err(err);
            }
        };

        for (mt, count) in records {
            if count == 0 {
                continue;
            }
            new.fetch_update(mt.m.clone(), |map| {
                Some(match map {
                    None => [(mt.t, count)].into(),
                    Some(mut map) => {
                        let current = map.get(&mt.t).copied().unwrap_or(0);
                        if current < count {
                            map.insert(mt.t, count);
                        }
                        map
                    }
                })
            })
            .await;
            let migrated = new
                .get(&mt.m)
                .and_then(|map| map.get(&mt.t))
                .copied()
                .unwrap_or(0);
            if migrated < count {
                let err = format!(
                    "migration of {label} did not store count {count} for {:?}",
                    mt.m
                );
                log_migration_error(&label, &err);
                return Err(err);
            }
            old.fetch_update(mt.clone(), |_| Some(0)).await;
            if old.get(&mt).copied() != Some(0) {
                let err = format!("migration of {label} could not tombstone {:?}", mt);
                log_migration_error(&label, &err);
                return Err(err);
            }
        }
        Ok(())
    }

    async fn write(&mut self, op: WriteOp) {
        match op {
            WriteOp::OrderedTimesSet { tree, key, value } => {
                if let Some(handle) = self.ordered_times.get_mut(&tree) {
                    handle.fetch_update(key, |_| value.clone()).await;
                }
            }
            WriteOp::TriggersSet { tree, key, value } => {
                if let Some(handle) = self.triggers.get_mut(&tree) {
                    handle.fetch_update(key, |_| value.clone()).await;
                }
            }
        }
    }
}

fn filter_label(filter: &Filter) -> String {
    format!("{}.{}", filter.stream_name, filter.name)
}

fn log_conversion_error(filter: &str, err: &str) {
    error!(
        target: "v3::persistence",
        event = "v3::persistence::typed_tree_conversion_failed",
        filter = %filter,
        error = %err,
        "could not convert persisted entry"
    );
}

fn log_migration_error(filter: &str, err: &str) {
    error!(
        target: "v3::persistence",
        event = "v3::persistence::migration_failed",
        filter = %filter,
        error = %err,
        "database migration failed"
    );
}

pub(crate) fn spawn_persistence_actor(db: Database) -> Result<PersistenceHandle, String> {
    let (tx, rx) = mpsc::channel(PERSISTENCE_CHANNEL_CAPACITY);
    let actor = PersistenceActor::new(db, rx)?;
    tokio::spawn(async move { actor.run().await });
    Ok(PersistenceHandle { tx })
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        sync::{Arc, Mutex},
        time::Duration,
    };

    use serde_json::json;
    use tokio::time::sleep;
    use tracing::{
        Event,
        field::{Field, Visit},
    };
    use tracing_subscriber::{
        Registry,
        layer::{Context, Layer, SubscriberExt},
    };

    use crate::{
        concepts::{Filter, MatchTime, Time},
        daemon::filter::state::filter_triggers_old_db_name,
        tests::TempDatabase,
    };

    use super::*;

    #[derive(Clone, Default)]
    struct EventCollector(Arc<Mutex<Vec<String>>>);

    impl EventCollector {
        fn contains(&self, needle: &str) -> bool {
            self.0
                .lock()
                .expect("event collector poisoned")
                .iter()
                .any(|event| event.contains(needle))
        }
    }

    impl<S: tracing::Subscriber> Layer<S> for EventCollector {
        fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
            struct Visitor(String);
            impl Visit for Visitor {
                fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
                    self.0.push_str(&format!(" {}={:?}", field.name(), value));
                }
            }

            let mut visitor = Visitor(format!("{:?}", event.metadata().level()));
            event.record(&mut visitor);
            self.0
                .lock()
                .expect("event collector poisoned")
                .push(visitor.0);
        }
    }

    fn test_filter() -> &'static Filter {
        Box::leak(Box::new(Filter {
            stream_name: "s1".into(),
            name: "f1".into(),
            longuest_action_duration: Duration::from_secs(3600),
            ..Default::default()
        }))
    }

    #[tokio::test]
    async fn migration_moves_old_triggers_to_new_tree() {
        let filter = test_filter();
        let t = Time::from_nanos(123456789);
        let mt = MatchTime {
            m: vec!["one".into()],
            t,
        };
        let loaded = HashMap::from([(
            filter_triggers_old_db_name(filter),
            HashMap::from([(json!(mt), json!(1))]),
        )]);
        let db = TempDatabase::from_loaded_db(loaded).await;
        let handle = spawn_persistence_actor(db.into_inner()).unwrap();

        handle.migrate_filter(filter).await.unwrap();
        let (_, triggers) = handle.open_filter(filter).await.unwrap();

        assert_eq!(triggers.get(&vec!["one".into()]).unwrap().get(&t), Some(&1));
        handle.shutdown().await;
    }

    #[tokio::test]
    async fn interrupted_migration_resumes_without_duplicate_or_replay() {
        let filter = test_filter();
        let t = Time::from_nanos(987654321);
        let m = vec!["one".into()];
        let mt = MatchTime { m: m.clone(), t };
        let loaded = HashMap::from([
            (
                filter_triggers_old_db_name(filter),
                HashMap::from([(json!(mt.clone()), json!(2))]),
            ),
            (
                filter_triggers_db_name(filter),
                HashMap::from([(json!(m.clone()), json!({ t.as_nanos().to_string(): 1 }))]),
            ),
        ]);
        let db = TempDatabase::from_loaded_db(loaded).await;
        let path = db.path().to_owned();
        let (db, _tempdir) = db.into_database_and_tempdir();
        let handle = spawn_persistence_actor(db).unwrap();

        handle.migrate_filter(filter).await.unwrap();
        handle.migrate_filter(filter).await.unwrap();
        let (_, triggers) = handle.open_filter(filter).await.unwrap();

        assert_eq!(triggers.get(&m).unwrap().get(&t), Some(&2));
        handle.rotate().await.unwrap();
        handle.shutdown().await;
        sleep(Duration::from_millis(20)).await;

        std::fs::File::create(path.join("reaction.lock")).unwrap();
        let mut reopened = Database::from_dir(path, None).await.unwrap();
        let old = reopened
            .open_tree(
                filter_triggers_old_db_name(filter),
                filter.longuest_action_duration,
                |(key, value)| Ok((to_matchtime(&key)?, to_u64(&value)?)),
            )
            .await
            .unwrap();
        assert_eq!(old.get(&mt).copied(), Some(0));
    }

    #[tokio::test]
    async fn rotate_send_failure_logs_contract_event() {
        let collector = EventCollector::default();
        let subscriber = Registry::default().with(collector.clone());
        let guard = tracing::subscriber::set_default(subscriber);

        let db = TempDatabase::default().await;
        let handle = spawn_persistence_actor(db.into_inner()).unwrap();
        handle.shutdown().await;
        sleep(Duration::from_millis(20)).await;
        let result = handle.rotate().await;
        drop(guard);

        assert_eq!(result, Err("Database did not answer".to_string()));
        assert!(collector.contains("Level(Warn)"));
        assert!(collector.contains("v3::persistence::rotate_enqueue_failed"));
        assert!(collector.contains("filter="));
        assert!(collector.contains("error="));
    }

    #[tokio::test]
    async fn write_send_failure_logs_contract_event() {
        let collector = EventCollector::default();
        let subscriber = Registry::default().with(collector.clone());
        let guard = tracing::subscriber::set_default(subscriber);

        let filter = test_filter();
        let db = TempDatabase::default().await;
        let handle = spawn_persistence_actor(db.into_inner()).unwrap();
        handle.migrate_filter(filter).await.unwrap();
        let (_, mut triggers) = handle.open_filter(filter).await.unwrap();
        handle.shutdown().await;
        sleep(Duration::from_millis(20)).await;
        triggers.insert(vec!["one".into()], BTreeMap::new()).await;
        drop(guard);

        assert!(collector.contains("Level(Warn)"));
        assert!(collector.contains("v3::persistence::write_send_failed"));
        assert!(collector.contains("filter="));
        assert!(collector.contains("error="));
    }

    #[tokio::test]
    async fn migration_failure_logs_error_and_aborts_startup_path() {
        let collector = EventCollector::default();
        let subscriber = Registry::default().with(collector.clone());
        let guard = tracing::subscriber::set_default(subscriber);

        let filter = test_filter();
        let db = TempDatabase::default().await;
        let handle = spawn_persistence_actor(db.into_inner()).unwrap();
        handle.fail_migration(filter).await;
        let result = handle.migrate_filter(filter).await;
        drop(guard);

        assert!(result.is_err());
        assert!(collector.contains("Level(Error)"));
        assert!(collector.contains("v3::persistence::migration_failed"));
        assert!(collector.contains("filter=s1.f1"));
        assert!(collector.contains("error="));
        handle.shutdown().await;
    }

    #[tokio::test]
    async fn typed_tree_conversion_failure_logs_error_and_aborts_migration() {
        let collector = EventCollector::default();
        let subscriber = Registry::default().with(collector.clone());
        let guard = tracing::subscriber::set_default(subscriber);

        let filter = test_filter();
        let mt = MatchTime {
            m: vec!["one".into()],
            t: Time::from_nanos(1),
        };
        let loaded = HashMap::from([(
            filter_triggers_old_db_name(filter),
            HashMap::from([(json!(mt), json!("not-a-number"))]),
        )]);
        let db = TempDatabase::from_loaded_db(loaded).await;
        let handle = spawn_persistence_actor(db.into_inner()).unwrap();
        let result = handle.migrate_filter(filter).await;
        drop(guard);

        assert!(result.is_err());
        assert!(collector.contains("Level(Error)"));
        assert!(collector.contains("v3::persistence::typed_tree_conversion_failed"));
        assert!(collector.contains("filter=s1.f1"));
        assert!(collector.contains("error="));
        handle.shutdown().await;
    }

    #[tokio::test]
    async fn rollback_to_v2_ignores_tombstones_and_does_not_replay() {
        let filter = test_filter();
        let mt = MatchTime {
            m: vec!["one".into()],
            t: Time::from_nanos(1),
        };
        let loaded = HashMap::from([(
            filter_triggers_old_db_name(filter),
            HashMap::from([(json!(mt), json!(0))]),
        )]);
        let db = TempDatabase::from_loaded_db(loaded).await;
        let handle = spawn_persistence_actor(db.into_inner()).unwrap();

        handle.migrate_filter(filter).await.unwrap();
        let (_, triggers) = handle.open_filter(filter).await.unwrap();

        assert!(triggers.is_empty());
        handle.shutdown().await;
    }

    #[tokio::test]
    async fn rotate_after_shutdown_returns_v2_error() {
        let db = TempDatabase::default().await;
        let handle = spawn_persistence_actor(db.into_inner()).unwrap();
        handle.shutdown().await;
        sleep(Duration::from_millis(50)).await;
        assert_eq!(
            handle.rotate().await,
            Err("Database did not answer".to_string())
        );
    }
}
