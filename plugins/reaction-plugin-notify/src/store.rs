use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::event::{MergeKey, MergeScope, event_key, event_source};

/// Compact the delivery log once it holds this many records.
const COMPACT_MIN_RECORDS: usize = 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingEntry {
    pub key: MergeKey,
    pub values: BTreeMap<String, String>,
    pub stream: String,
    pub filter: String,
    pub action: String,
    pub sources: Vec<String>,
    pub count: u32,
    pub first_seen: DateTime<Utc>,
    pub last_seen: DateTime<Utc>,
    pub trigger_time: DateTime<Utc>,
    #[serde(
        deserialize_with = "reaction_plugin::time::deser_duration",
        serialize_with = "reaction_plugin::time::ser_duration"
    )]
    pub merge_window: Duration,
    pub receivers: Vec<String>,
    pub title: Option<String>,
    pub message: Option<String>,
    pub merge_scope: MergeScope,
    #[serde(default)]
    pub event_keys: BTreeSet<String>,
}

impl PendingEntry {
    pub fn deadline(&self) -> Instant {
        let elapsed = Utc::now()
            .signed_duration_since(self.first_seen)
            .to_std()
            .unwrap_or(Duration::ZERO);
        Instant::now() + self.merge_window.saturating_sub(elapsed)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Delivery {
    pub id: String,
    pub receiver: String,
    pub notification: serde_json::Value,
    pub title: String,
    pub message: String,
    pub attempts: u32,
    #[serde(default)]
    pub event_keys: BTreeSet<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "lowercase")]
enum DeliveryRecord {
    Add {
        delivery: Delivery,
    },
    Attempt {
        id: String,
        attempts: u32,
    },
    Done {
        id: String,
        #[serde(default)]
        event_keys: Vec<String>,
        #[serde(default)]
        recorded_at: Option<DateTime<Utc>>,
    },
    Failed {
        id: String,
        #[serde(default)]
        event_keys: Vec<String>,
        #[serde(default)]
        recorded_at: Option<DateTime<Utc>>,
    },
    Seen {
        key: String,
        recorded_at: DateTime<Utc>,
    },
    SeenDelivery {
        id: String,
        recorded_at: DateTime<Utc>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum EventState {
    Pending(MergeKey),
    Delivering(String),
    Terminal,
}

pub struct Store {
    pending_path: PathBuf,
    deliveries_path: PathBuf,
    pending: BTreeMap<MergeKey, PendingEntry>,
    deliveries: BTreeMap<String, Delivery>,
    terminal: BTreeMap<String, DateTime<Utc>>,
    finished: BTreeMap<String, DateTime<Utc>>,
    index: BTreeMap<String, EventState>,
    dedup_window: Duration,
    records: usize,
    compact_min_records: usize,
}

impl Store {
    pub fn open(directory: &Path, dedup_window: Duration) -> Result<Self, String> {
        fs::create_dir_all(directory)
            .map_err(|err| format!("creating plugin state directory: {err}"))?;
        let pending_path = directory.join("pending.json");
        let deliveries_path = directory.join("deliveries.jsonl");

        let mut pending = match fs::read_to_string(&pending_path) {
            Ok(content) if content.trim().is_empty() => BTreeMap::new(),
            Ok(content) => match serde_json::from_str::<Vec<PendingEntry>>(&content) {
                Ok(entries) => entries
                    .into_iter()
                    .map(|mut entry| {
                        // Entries written before stream-scoped keys existed
                        // carry no stream component; restore it from the entry
                        // so new events still merge into them.
                        if entry.key.scope == MergeScope::Stream && entry.key.scope_value.is_none()
                        {
                            entry.key.scope_value = Some(entry.stream.clone());
                        }
                        (entry.key.clone(), entry)
                    })
                    .collect(),
                Err(err) => {
                    eprintln!("ERROR notify: pending.json is unreadable: {err}");
                    quarantine(&pending_path);
                    BTreeMap::new()
                }
            },
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => BTreeMap::new(),
            Err(err) => return Err(format!("reading pending.json: {err}")),
        };

        let mut deliveries = BTreeMap::new();
        let mut terminal = BTreeMap::new();
        let mut finished: BTreeMap<String, DateTime<Utc>> = BTreeMap::new();
        let mut records = 0;
        match fs::read_to_string(&deliveries_path) {
            Ok(content) => {
                for (index, line) in content.lines().enumerate() {
                    if line.trim().is_empty() {
                        continue;
                    }
                    let Ok(record) = serde_json::from_str::<DeliveryRecord>(line) else {
                        // A crash between write and fsync can leave a truncated line.
                        eprintln!(
                            "WARN notify: skipping unreadable deliveries.jsonl line {}",
                            index + 1
                        );
                        continue;
                    };
                    records += 1;
                    match record {
                        DeliveryRecord::Add { mut delivery } => {
                            if delivery.event_keys.is_empty() {
                                delivery.event_keys = delivery_event_keys(&delivery.notification);
                            }
                            deliveries.insert(delivery.id.clone(), delivery);
                        }
                        DeliveryRecord::Attempt { id, attempts } => {
                            if let Some(delivery) = deliveries.get_mut(&id) {
                                delivery.attempts = attempts;
                            }
                        }
                        DeliveryRecord::Done {
                            id,
                            event_keys,
                            recorded_at,
                        }
                        | DeliveryRecord::Failed {
                            id,
                            event_keys,
                            recorded_at,
                        } => {
                            let keys = if event_keys.is_empty() {
                                deliveries
                                    .remove(&id)
                                    .map(|delivery| delivery.event_keys)
                                    .unwrap_or_default()
                            } else {
                                deliveries.remove(&id);
                                event_keys.into_iter().collect()
                            };
                            let at = recorded_at.unwrap_or_else(|| dedup_cutoff(dedup_window));
                            record_terminal(&mut terminal, keys, at);
                            finished
                                .entry(id)
                                .and_modify(|old| *old = (*old).max(at))
                                .or_insert(at);
                        }
                        DeliveryRecord::Seen { key, recorded_at } => {
                            terminal
                                .entry(key)
                                .and_modify(|at| *at = (*at).max(recorded_at))
                                .or_insert(recorded_at);
                        }
                        DeliveryRecord::SeenDelivery { id, recorded_at } => {
                            finished
                                .entry(id)
                                .and_modify(|at| *at = (*at).max(recorded_at))
                                .or_insert(recorded_at);
                        }
                    }
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => (),
            Err(err) => return Err(format!("reading deliveries.jsonl: {err}")),
        }

        for entry in pending.values_mut() {
            if entry.event_keys.is_empty() {
                entry.event_keys.insert(pending_event_key(entry));
            }
        }

        let mut store = Self {
            pending_path,
            deliveries_path,
            pending,
            deliveries,
            terminal,
            finished,
            index: BTreeMap::new(),
            dedup_window,
            records,
            compact_min_records: COMPACT_MIN_RECORDS,
        };
        store.prune_terminal();
        store.rebuild_index();
        if store.records > store.deliveries.len() + store.terminal.len() + store.finished.len()
            && let Err(err) = store.compact()
        {
            eprintln!("WARN notify: could not compact deliveries.jsonl: {err}");
        }
        Ok(store)
    }

    pub fn pending(&self) -> &BTreeMap<MergeKey, PendingEntry> {
        &self.pending
    }

    pub fn pending_mut(&mut self) -> &mut BTreeMap<MergeKey, PendingEntry> {
        &mut self.pending
    }

    pub fn deliveries(&self) -> impl Iterator<Item = &Delivery> {
        self.deliveries.values()
    }

    pub fn contains_event_key(&self, key: &str) -> bool {
        self.index.contains_key(key)
    }

    pub fn prune_expired(&mut self) {
        self.prune_terminal();
    }

    /// Adds one contributing trigger to an existing pending entry and indexes it.
    pub fn add_pending_event_key(&mut self, merge_key: &MergeKey, event_key: String) {
        let Some(entry) = self.pending.get_mut(merge_key) else {
            return;
        };
        if entry.event_keys.insert(event_key.clone()) {
            self.index
                .insert(event_key, EventState::Pending(merge_key.clone()));
        }
    }

    pub fn insert_pending(&mut self, entry: PendingEntry) {
        if let Some(old) = self.pending.get(&entry.key) {
            for key in &old.event_keys {
                if matches!(self.index.get(key), Some(EventState::Pending(pending)) if pending == &entry.key)
                {
                    self.index.remove(key);
                }
            }
        }
        for key in &entry.event_keys {
            self.index
                .insert(key.clone(), EventState::Pending(entry.key.clone()));
        }
        self.pending.insert(entry.key.clone(), entry);
    }

    pub fn take_pending(&mut self, key: &MergeKey) -> Option<PendingEntry> {
        let entry = self.pending.remove(key)?;
        for event_key in &entry.event_keys {
            if matches!(self.index.get(event_key), Some(EventState::Pending(pending)) if pending == key)
            {
                self.index.remove(event_key);
            }
        }
        Some(entry)
    }

    pub fn save_pending(&self) -> Result<(), String> {
        let entries: Vec<&PendingEntry> = self.pending.values().collect();
        let content = serde_json::to_string_pretty(&entries)
            .map_err(|err| format!("serializing pending.json: {err}"))?;
        let tmp = self.pending_path.with_extension("json.tmp");
        fs::write(&tmp, content).map_err(|err| format!("writing pending.json.tmp: {err}"))?;
        let file = File::open(&tmp).map_err(|err| format!("opening pending.json.tmp: {err}"))?;
        let _ = file.sync_all();
        fs::rename(&tmp, &self.pending_path)
            .map_err(|err| format!("renaming pending.json.tmp: {err}"))?;
        sync_directory(&self.pending_path);
        Ok(())
    }

    /// Adds one delivery unless the same delivery id is already known.
    ///
    /// Replayed event keys are suppressed by `Manager` before a delivery is
    /// created. Several receivers of one event intentionally share the same
    /// event keys, so those keys cannot be used as a delivery-level guard.
    pub fn add_delivery(&mut self, delivery: Delivery) -> Result<bool, String> {
        if self.deliveries.contains_key(&delivery.id) || self.finished.contains_key(&delivery.id) {
            return Ok(false);
        }
        self.append(&DeliveryRecord::Add {
            delivery: delivery.clone(),
        })?;
        for key in &delivery.event_keys {
            self.index
                .insert(key.clone(), EventState::Delivering(delivery.id.clone()));
        }
        self.deliveries.insert(delivery.id.clone(), delivery);
        self.maybe_compact();
        Ok(true)
    }

    pub fn increment_attempts(&mut self, id: &str) -> Result<(), String> {
        let Some(delivery) = self.deliveries.get_mut(id) else {
            return Ok(());
        };
        delivery.attempts += 1;
        let attempts = delivery.attempts;
        self.append(&DeliveryRecord::Attempt {
            id: id.into(),
            attempts,
        })?;
        self.maybe_compact();
        Ok(())
    }

    pub fn mark_done(&mut self, id: &str, event_keys: &BTreeSet<String>) -> Result<(), String> {
        let at = Utc::now();
        self.finish_delivery(
            DeliveryRecord::Done {
                id: id.into(),
                event_keys: event_keys.iter().cloned().collect(),
                recorded_at: Some(at),
            },
            at,
        )
    }

    pub fn mark_failed(&mut self, id: &str, event_keys: &BTreeSet<String>) -> Result<(), String> {
        let at = Utc::now();
        self.finish_delivery(
            DeliveryRecord::Failed {
                id: id.into(),
                event_keys: event_keys.iter().cloned().collect(),
                recorded_at: Some(at),
            },
            at,
        )
    }

    fn finish_delivery(&mut self, record: DeliveryRecord, at: DateTime<Utc>) -> Result<(), String> {
        let id = match &record {
            DeliveryRecord::Done { id, .. } | DeliveryRecord::Failed { id, .. } => id.clone(),
            _ => return Ok(()),
        };
        if !self.deliveries.contains_key(&id) {
            return Ok(());
        }
        let keys = match &record {
            DeliveryRecord::Done { event_keys, .. } | DeliveryRecord::Failed { event_keys, .. }
                if !event_keys.is_empty() =>
            {
                event_keys.iter().cloned().collect()
            }
            _ => self
                .deliveries
                .get(&id)
                .map(|delivery| delivery.event_keys.clone())
                .unwrap_or_default(),
        };
        self.append(&record)?;
        self.deliveries.remove(&id);
        record_terminal(&mut self.terminal, keys, at);
        self.finished
            .entry(id)
            .and_modify(|old| *old = (*old).max(at))
            .or_insert(at);
        self.prune_terminal();
        self.maybe_compact();
        Ok(())
    }

    /// Appends one record without compacting: callers apply their in-memory
    /// change first, so a compaction can never disagree with memory.
    fn append(&mut self, record: &DeliveryRecord) -> Result<(), String> {
        let line = serde_json::to_string(record)
            .map_err(|err| format!("serializing delivery record: {err}"))?;
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.deliveries_path)
            .map_err(|err| format!("opening deliveries.jsonl: {err}"))?;
        writeln!(file, "{line}").map_err(|err| format!("writing deliveries.jsonl: {err}"))?;
        file.sync_all()
            .map_err(|err| format!("syncing deliveries.jsonl: {err}"))?;
        self.records += 1;
        Ok(())
    }

    /// A failed compaction never invalidates an already applied state change.
    fn maybe_compact(&mut self) {
        if self.records < self.compact_min_records
            || self.records <= self.deliveries.len() + self.terminal.len() + self.finished.len()
        {
            return;
        }
        if let Err(err) = self.compact() {
            eprintln!("WARN notify: could not compact deliveries.jsonl: {err}");
        }
    }

    /// Rewrites the delivery log with one record per live delivery and one
    /// record per retained terminal event key.
    fn compact(&mut self) -> Result<(), String> {
        self.prune_terminal();
        let mut content = String::new();
        for delivery in self.deliveries.values() {
            let record = DeliveryRecord::Add {
                delivery: delivery.clone(),
            };
            content.push_str(
                &serde_json::to_string(&record)
                    .map_err(|err| format!("serializing delivery record: {err}"))?,
            );
            content.push('\n');
        }
        for (key, recorded_at) in &self.terminal {
            let record = DeliveryRecord::Seen {
                key: key.clone(),
                recorded_at: *recorded_at,
            };
            content.push_str(
                &serde_json::to_string(&record)
                    .map_err(|err| format!("serializing delivery record: {err}"))?,
            );
            content.push('\n');
        }
        for (id, recorded_at) in &self.finished {
            let record = DeliveryRecord::SeenDelivery {
                id: id.clone(),
                recorded_at: *recorded_at,
            };
            content.push_str(
                &serde_json::to_string(&record)
                    .map_err(|err| format!("serializing delivery record: {err}"))?,
            );
            content.push('\n');
        }
        let tmp = self.deliveries_path.with_extension("jsonl.tmp");
        fs::write(&tmp, content).map_err(|err| format!("writing deliveries.jsonl.tmp: {err}"))?;
        let file =
            File::open(&tmp).map_err(|err| format!("opening deliveries.jsonl.tmp: {err}"))?;
        let _ = file.sync_all();
        fs::rename(&tmp, &self.deliveries_path)
            .map_err(|err| format!("renaming deliveries.jsonl.tmp: {err}"))?;
        sync_directory(&self.deliveries_path);
        self.records = self.deliveries.len() + self.terminal.len() + self.finished.len();
        self.rebuild_index();
        Ok(())
    }

    fn prune_terminal(&mut self) {
        let cutoff = dedup_cutoff(self.dedup_window);
        self.terminal.retain(|_, at| *at > cutoff);
        self.finished.retain(|_, at| *at > cutoff);
        self.rebuild_index();
    }

    fn rebuild_index(&mut self) {
        self.index.clear();
        for (merge_key, entry) in &self.pending {
            for key in &entry.event_keys {
                self.index
                    .insert(key.clone(), EventState::Pending(merge_key.clone()));
            }
        }
        for delivery in self.deliveries.values() {
            for key in &delivery.event_keys {
                self.index
                    .insert(key.clone(), EventState::Delivering(delivery.id.clone()));
            }
        }
        for key in self.terminal.keys() {
            self.index.insert(key.clone(), EventState::Terminal);
        }
    }

    #[cfg(test)]
    fn set_compact_threshold(&mut self, records: usize) {
        self.compact_min_records = records.max(1);
    }
}

fn dedup_cutoff(window: Duration) -> DateTime<Utc> {
    let window =
        chrono::Duration::from_std(window).unwrap_or_else(|_| chrono::Duration::days(365 * 100));
    Utc::now() - window
}

fn pending_event_key(entry: &PendingEntry) -> String {
    let source = event_source(&entry.stream, &entry.filter, &entry.action);
    event_key(&source, &entry.values, &entry.trigger_time)
}

fn delivery_event_keys(notification: &serde_json::Value) -> BTreeSet<String> {
    let Some(values) = notification.get("values") else {
        return BTreeSet::new();
    };
    let Ok(values) = serde_json::from_value::<BTreeMap<String, String>>(values.clone()) else {
        return BTreeSet::new();
    };
    let field = |name: &str| notification.get(name).and_then(|value| value.as_str());
    let (Some(stream), Some(filter), Some(action), Some(trigger_time)) = (
        field("stream"),
        field("filter"),
        field("action"),
        field("trigger_time"),
    ) else {
        return BTreeSet::new();
    };
    let Ok(trigger_time) = DateTime::parse_from_rfc3339(trigger_time) else {
        return BTreeSet::new();
    };
    let source = event_source(stream, filter, action);
    BTreeSet::from([event_key(
        &source,
        &values,
        &trigger_time.with_timezone(&Utc),
    )])
}

fn record_terminal(
    terminal: &mut BTreeMap<String, DateTime<Utc>>,
    keys: BTreeSet<String>,
    at: DateTime<Utc>,
) {
    for key in keys {
        terminal
            .entry(key)
            .and_modify(|current| *current = (*current).max(at))
            .or_insert(at);
    }
}

/// Persists the directory entry created by `rename`.
fn sync_directory(path: &Path) {
    if let Some(parent) = path.parent()
        && let Ok(directory) = File::open(parent)
    {
        let _ = directory.sync_all();
    }
}

/// Keeps an unreadable state file for inspection instead of blocking startup.
fn quarantine(path: &Path) {
    let target = path.with_extension("json.corrupt");
    match fs::rename(path, &target) {
        Ok(()) => eprintln!("WARN notify: moved to {}", target.display()),
        Err(err) => eprintln!(
            "WARN notify: could not move {} aside: {err}",
            path.display()
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn open(dir: &Path) -> Store {
        Store::open(dir, Duration::from_secs(3600)).expect("open")
    }

    fn entry(key: &str) -> PendingEntry {
        let now = Utc::now();
        let values = BTreeMap::from([("ip".into(), key.into())]);
        let source = event_source("ssh", "f", "a");
        PendingEntry {
            key: MergeKey::new(MergeScope::Stream, Some("ssh".into()), values.clone()),
            values,
            stream: "ssh".into(),
            filter: "f".into(),
            action: "a".into(),
            sources: vec!["ssh.f.a".into()],
            count: 1,
            first_seen: now,
            last_seen: now,
            trigger_time: now,
            merge_window: Duration::from_secs(60),
            receivers: vec!["web".into()],
            title: None,
            message: None,
            merge_scope: MergeScope::Stream,
            event_keys: BTreeSet::from([event_key(
                &source,
                &BTreeMap::from([("ip".into(), key.into())]),
                &now,
            )]),
        }
    }

    fn delivery(id: &str) -> Delivery {
        Delivery {
            id: id.into(),
            receiver: "web".into(),
            notification: serde_json::json!({"event_id": id}),
            title: "reaction: ssh alert".into(),
            message: "hello".into(),
            attempts: 0,
            event_keys: BTreeSet::from([id.into()]),
        }
    }

    #[test]
    fn pending_survives_reopen() {
        let dir = tempdir().expect("tempdir");
        let entry = entry("192.0.2.1");
        {
            let mut store = open(dir.path());
            store.insert_pending(entry.clone());
            store.save_pending().expect("save");
        }
        let store = open(dir.path());
        assert_eq!(store.pending().len(), 1);
        assert_eq!(store.pending()[&entry.key].values["ip"], "192.0.2.1");
    }

    #[test]
    fn legacy_pending_entries_keep_their_stream_scope() {
        let dir = tempdir().expect("tempdir");
        let entry = entry("192.0.2.1");
        let mut legacy = serde_json::to_value([&entry]).expect("serialize");
        legacy[0]["key"]
            .as_object_mut()
            .expect("key is an object")
            .remove("scope_value");
        fs::write(
            dir.path().join("pending.json"),
            serde_json::to_vec(&legacy).expect("json"),
        )
        .expect("write pending");

        let store = open(dir.path());
        let expected = MergeKey::new(
            MergeScope::Stream,
            Some("ssh".into()),
            BTreeMap::from([("ip".into(), "192.0.2.1".into())]),
        );
        assert_eq!(store.pending().len(), 1);
        assert!(
            store.pending().contains_key(&expected),
            "an entry without a stored scope value must be looked up by its stream"
        );
    }

    #[test]
    fn delivery_log_replays_pending_and_done() {
        let dir = tempdir().expect("tempdir");
        {
            let mut store = open(dir.path());
            assert!(store.add_delivery(delivery("abc")).expect("add"));
        }
        {
            let mut store = open(dir.path());
            assert_eq!(store.deliveries().count(), 1);
            let keys = BTreeSet::from(["abc".to_string()]);
            store.mark_done("abc", &keys).expect("done");
        }
        let store = open(dir.path());
        assert_eq!(store.deliveries().count(), 0);
    }

    #[test]
    fn attempts_survive_reopen() {
        let dir = tempdir().expect("tempdir");
        {
            let mut store = open(dir.path());
            assert!(store.add_delivery(delivery("abc")).expect("add"));
            store.increment_attempts("abc").expect("first attempt");
            store.increment_attempts("abc").expect("second attempt");
        }
        let store = open(dir.path());
        assert_eq!(store.deliveries().next().expect("delivery").attempts, 2);
    }

    #[test]
    fn completed_records_are_compacted_on_open() {
        let dir = tempdir().expect("tempdir");
        {
            let mut store = open(dir.path());
            assert!(store.add_delivery(delivery("a")).expect("add a"));
            assert!(store.add_delivery(delivery("b")).expect("add b"));
            let keys = BTreeSet::from(["a".to_string()]);
            store.mark_done("a", &keys).expect("done a");
        }
        let log = fs::read_to_string(dir.path().join("deliveries.jsonl")).expect("read log");
        assert_eq!(log.lines().count(), 3);
        let store = open(dir.path());
        assert_eq!(store.deliveries().count(), 1);
        let log = fs::read_to_string(dir.path().join("deliveries.jsonl")).expect("read log");
        assert!(log.lines().count() <= 3);
        assert!(log.contains("\"b\""));
    }

    #[test]
    fn runtime_compaction_keeps_finished_deliveries_finished() {
        let dir = tempdir().expect("tempdir");
        {
            let mut store = open(dir.path());
            store.set_compact_threshold(1);
            assert!(store.add_delivery(delivery("a")).expect("add a"));
            assert!(store.add_delivery(delivery("b")).expect("add b"));
            let a = BTreeSet::from(["a".to_string()]);
            let b = BTreeSet::from(["b".to_string()]);
            store.mark_done("a", &a).expect("done a");
            store.mark_failed("b", &b).expect("failed b");
            assert!(store.add_delivery(delivery("c")).expect("add c"));
        }
        let store = open(dir.path());
        let ids: Vec<String> = store.deliveries().map(|item| item.id.clone()).collect();
        assert_eq!(ids, vec!["c".to_string()]);
    }

    #[test]
    fn runtime_compaction_keeps_attempts_and_live_deliveries() {
        let dir = tempdir().expect("tempdir");
        {
            let mut store = open(dir.path());
            store.set_compact_threshold(1);
            assert!(store.add_delivery(delivery("a")).expect("add a"));
            store.increment_attempts("a").expect("attempt 1");
            store.increment_attempts("a").expect("attempt 2");
            let unknown = BTreeSet::from(["unknown".to_string()]);
            store
                .mark_done("unknown", &unknown)
                .expect("unknown id is ignored");
        }
        let store = open(dir.path());
        let delivery = store.deliveries().next().expect("delivery");
        assert_eq!(delivery.id, "a");
        assert_eq!(delivery.attempts, 2);
    }

    #[test]
    fn truncated_delivery_line_does_not_block_startup() {
        let dir = tempdir().expect("tempdir");
        {
            let mut store = open(dir.path());
            assert!(store.add_delivery(delivery("a")).expect("add a"));
        }
        let path = dir.path().join("deliveries.jsonl");
        let mut content = fs::read_to_string(&path).expect("read log");
        content.push_str("{\"op\":\"add\",\"delivery\":{\"id\":\"b\"");
        fs::write(&path, content).expect("write truncated log");

        let store = open(dir.path());
        let ids: Vec<String> = store.deliveries().map(|item| item.id.clone()).collect();
        assert_eq!(ids, vec!["a".to_string()]);
    }

    #[test]
    fn unreadable_pending_file_is_quarantined() {
        let dir = tempdir().expect("tempdir");
        fs::write(dir.path().join("pending.json"), "{not json").expect("write pending");

        let store = open(dir.path());
        assert!(store.pending().is_empty());
        assert!(dir.path().join("pending.json.corrupt").exists());
        assert!(!dir.path().join("pending.json").exists());
    }

    #[test]
    fn event_keys_survive_reopen_and_duplicate_id_is_ignored() {
        let dir = tempdir().expect("tempdir");
        {
            let mut store = open(dir.path());
            let mut item = delivery("first");
            item.event_keys = BTreeSet::from(["key-a".into()]);
            assert!(store.add_delivery(item.clone()).expect("add"));
            let mut duplicate = delivery("first");
            duplicate.event_keys = BTreeSet::from(["key-b".into()]);
            assert!(!store.add_delivery(duplicate).expect("duplicate id"));
        }
        let mut store = open(dir.path());
        assert!(store.contains_event_key("key-a"));
        assert_eq!(store.deliveries().count(), 1);
        let keys = BTreeSet::from(["key-a".into()]);
        store.mark_done("first", &keys).expect("done");
        let store = open(dir.path());
        assert!(store.contains_event_key("key-a"));
    }

    #[test]
    fn stale_pending_is_retained_and_existing_delivery_is_not_duplicated() {
        let dir = tempdir().expect("tempdir");
        {
            let mut store = open(dir.path());
            let mut pending = entry("192.0.2.7");
            pending.event_keys = BTreeSet::from(["key-stale".into()]);
            store.insert_pending(pending.clone());
            store.save_pending().expect("save pending before emit");
            store.take_pending(&pending.key).expect("take pending");
            let mut item = delivery("delivery-stale");
            item.event_keys = BTreeSet::from(["key-stale".into()]);
            assert!(store.add_delivery(item).expect("add"));
        }
        let mut store = open(dir.path());
        assert_eq!(store.pending().len(), 1);
        assert_eq!(store.deliveries().count(), 1);
        let mut duplicate = delivery("delivery-stale");
        duplicate.event_keys = BTreeSet::from(["key-stale".into()]);
        assert!(!store.add_delivery(duplicate).expect("duplicate id"));
    }

    #[test]
    fn finished_delivery_id_is_not_recreated_after_reopen() {
        let dir = tempdir().expect("tempdir");
        {
            let mut store = open(dir.path());
            let mut item = delivery("finished");
            item.event_keys = BTreeSet::from(["key-finished".into()]);
            assert!(store.add_delivery(item).expect("add"));
            let keys = BTreeSet::from(["key-finished".into()]);
            store.mark_done("finished", &keys).expect("done");
        }
        let mut store = open(dir.path());
        let mut replay = delivery("finished");
        replay.event_keys = BTreeSet::from(["key-finished".into()]);
        assert!(!store.add_delivery(replay).expect("finished id"));
    }

    #[test]
    fn stale_pending_can_add_missing_receiver_deliveries() {
        let dir = tempdir().expect("tempdir");
        {
            let mut store = open(dir.path());
            let mut pending = entry("192.0.2.9");
            pending.receivers = vec!["a".into(), "b".into()];
            pending.event_keys = BTreeSet::from(["key-partial".into()]);
            store.insert_pending(pending.clone());
            store.save_pending().expect("save pending before emit");
            store.take_pending(&pending.key).expect("take pending");
            let mut first = delivery("event-a");
            first.event_keys = BTreeSet::from(["key-partial".into()]);
            assert!(store.add_delivery(first).expect("add first"));
        }
        let mut store = open(dir.path());
        assert_eq!(store.pending().len(), 1);
        let mut first = delivery("event-a");
        first.event_keys = BTreeSet::from(["key-partial".into()]);
        assert!(!store.add_delivery(first).expect("first already exists"));
        let mut second = delivery("event-b");
        second.event_keys = BTreeSet::from(["key-partial".into()]);
        assert!(store.add_delivery(second).expect("add missing receiver"));
    }

    #[test]
    fn mark_done_for_unknown_delivery_does_not_mark_event_key_terminal() {
        let dir = tempdir().expect("tempdir");
        let mut store = open(dir.path());
        let keys = BTreeSet::from(["key-unknown".into()]);
        store.mark_done("missing", &keys).expect("unknown id");
        assert!(!store.contains_event_key("key-unknown"));
    }

    #[test]
    fn legacy_terminal_records_do_not_reset_their_expiry_on_every_reopen() {
        let dir = tempdir().expect("tempdir");
        let trigger_time = "2026-01-01T00:00:00Z";
        let add = serde_json::json!({
            "op": "add",
            "delivery": {
                "id": "legacy",
                "receiver": "web",
                "notification": {
                    "stream": "ssh",
                    "filter": "failedlogin",
                    "action": "alert",
                    "values": {"ip": "192.0.2.40"},
                    "trigger_time": trigger_time
                },
                "title": "title",
                "message": "message",
                "attempts": 1
            }
        });
        let done = serde_json::json!({"op": "done", "id": "legacy"});
        fs::write(
            dir.path().join("deliveries.jsonl"),
            format!("{add}\n{done}\n"),
        )
        .expect("write legacy log");

        let store = open(dir.path());
        assert!(store.deliveries().next().is_none());
        assert!(store.pending().is_empty());
        let key = event_key(
            &event_source("ssh", "failedlogin", "alert"),
            &BTreeMap::from([("ip".into(), "192.0.2.40".into())]),
            &DateTime::parse_from_rfc3339(trigger_time)
                .expect("time")
                .with_timezone(&Utc),
        );
        assert!(!store.contains_event_key(&key));
        let log = fs::read_to_string(dir.path().join("deliveries.jsonl")).expect("read log");
        assert!(log.trim().is_empty());
    }

    #[test]
    fn terminal_keys_expire_after_dedup_window() {
        let dir = tempdir().expect("tempdir");
        {
            let mut store = Store::open(dir.path(), Duration::from_secs(1)).expect("open");
            let mut item = delivery("old");
            item.event_keys = BTreeSet::from(["key-old".into()]);
            assert!(store.add_delivery(item).expect("add"));
            let keys = BTreeSet::from(["key-old".into()]);
            store.mark_done("old", &keys).expect("done");
        }
        std::thread::sleep(Duration::from_millis(1100));
        let store = Store::open(dir.path(), Duration::from_secs(1)).expect("reopen");
        assert!(!store.contains_event_key("key-old"));
    }

    #[test]
    fn expired_terminal_keys_leave_the_index_without_reopening() {
        let dir = tempdir().expect("tempdir");
        let mut store = Store::open(dir.path(), Duration::from_secs(1)).expect("open");
        let mut old = delivery("old");
        old.event_keys = BTreeSet::from(["key-old".into()]);
        assert!(store.add_delivery(old).expect("add old"));
        let old_keys = BTreeSet::from(["key-old".into()]);
        store.mark_done("old", &old_keys).expect("done old");
        assert!(store.contains_event_key("key-old"));

        std::thread::sleep(Duration::from_millis(1100));
        let mut next = delivery("next");
        next.event_keys = BTreeSet::from(["key-next".into()]);
        assert!(store.add_delivery(next).expect("add next"));
        let next_keys = BTreeSet::from(["key-next".into()]);
        store.mark_done("next", &next_keys).expect("done next");

        assert!(!store.contains_event_key("key-old"));
        assert!(store.contains_event_key("key-next"));
    }

    #[test]
    fn adding_event_key_to_pending_updates_the_index() {
        let dir = tempdir().expect("tempdir");
        let mut store = open(dir.path());
        let pending = entry("192.0.2.8");
        store.insert_pending(pending.clone());
        assert!(!store.contains_event_key("key-added"));

        store.add_pending_event_key(&pending.key, "key-added".into());
        assert!(store.contains_event_key("key-added"));
        assert!(
            store.pending()[&pending.key]
                .event_keys
                .contains("key-added")
        );
    }

    #[test]
    fn prune_expired_removes_terminal_key_without_new_deliveries() {
        let dir = tempdir().expect("tempdir");
        let mut store = Store::open(dir.path(), Duration::from_secs(1)).expect("open");
        let mut item = delivery("old");
        item.event_keys = BTreeSet::from(["key-expire".into()]);
        assert!(store.add_delivery(item).expect("add"));
        let keys = BTreeSet::from(["key-expire".into()]);
        store.mark_done("old", &keys).expect("done");
        assert!(store.contains_event_key("key-expire"));

        std::thread::sleep(Duration::from_millis(1100));
        store.prune_expired();
        assert!(!store.contains_event_key("key-expire"));
    }
}
