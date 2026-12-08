use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::Write,
    path::Path,
    time::{Duration, Instant},
};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::event::{MergeKey, MergeScope};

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
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "lowercase")]
enum DeliveryRecord {
    Add { delivery: Delivery },
    Attempt { id: String, attempts: u32 },
    Done { id: String },
    Failed { id: String },
}

pub struct Store {
    pending_path: std::path::PathBuf,
    deliveries_path: std::path::PathBuf,
    pending: BTreeMap<MergeKey, PendingEntry>,
    deliveries: BTreeMap<String, Delivery>,
    records: usize,
}

impl Store {
    pub fn open(directory: &Path) -> Result<Self, String> {
        fs::create_dir_all(directory)
            .map_err(|err| format!("creating plugin state directory: {err}"))?;
        let pending_path = directory.join("pending.json");
        let deliveries_path = directory.join("deliveries.jsonl");

        let pending = match fs::read_to_string(&pending_path) {
            Ok(content) if content.trim().is_empty() => BTreeMap::new(),
            Ok(content) => serde_json::from_str::<Vec<PendingEntry>>(&content)
                .map_err(|err| format!("reading pending.json: {err}"))?
                .into_iter()
                .map(|entry| (entry.key.clone(), entry))
                .collect(),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => BTreeMap::new(),
            Err(err) => return Err(format!("reading pending.json: {err}")),
        };

        let mut deliveries = BTreeMap::new();
        let mut records = 0;
        match fs::read_to_string(&deliveries_path) {
            Ok(content) => {
                for (index, line) in content.lines().enumerate() {
                    if line.trim().is_empty() {
                        continue;
                    }
                    let record: DeliveryRecord = serde_json::from_str(line).map_err(|err| {
                        format!("reading deliveries.jsonl line {}: {err}", index + 1)
                    })?;
                    records += 1;
                    match record {
                        DeliveryRecord::Add { delivery } => {
                            deliveries.insert(delivery.id.clone(), delivery);
                        }
                        DeliveryRecord::Attempt { id, attempts } => {
                            if let Some(delivery) = deliveries.get_mut(&id) {
                                delivery.attempts = attempts;
                            }
                        }
                        DeliveryRecord::Done { id } | DeliveryRecord::Failed { id } => {
                            deliveries.remove(&id);
                        }
                    }
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => (),
            Err(err) => return Err(format!("reading deliveries.jsonl: {err}")),
        }

        let mut store = Self {
            pending_path,
            deliveries_path,
            pending,
            deliveries,
            records,
        };
        if store.records > store.deliveries.len() {
            store
                .compact()
                .map_err(|err| format!("compacting deliveries.jsonl: {err}"))?;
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
        Ok(())
    }

    pub fn add_delivery(&mut self, delivery: Delivery) -> Result<(), String> {
        self.append(&DeliveryRecord::Add {
            delivery: delivery.clone(),
        })?;
        self.deliveries.insert(delivery.id.clone(), delivery);
        Ok(())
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
        })
    }

    pub fn mark_done(&mut self, id: &str) -> Result<(), String> {
        self.append(&DeliveryRecord::Done { id: id.into() })?;
        self.deliveries.remove(id);
        Ok(())
    }

    pub fn mark_failed(&mut self, id: &str) -> Result<(), String> {
        self.append(&DeliveryRecord::Failed { id: id.into() })?;
        self.deliveries.remove(id);
        Ok(())
    }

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
        if self.records >= COMPACT_MIN_RECORDS
            && self.records > self.deliveries.len().saturating_mul(2)
        {
            self.compact()?;
        }
        Ok(())
    }

    /// Rewrites the delivery log with one `add` record per live delivery.
    fn compact(&mut self) -> Result<(), String> {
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
        let tmp = self.deliveries_path.with_extension("jsonl.tmp");
        fs::write(&tmp, content).map_err(|err| format!("writing deliveries.jsonl.tmp: {err}"))?;
        let file =
            File::open(&tmp).map_err(|err| format!("opening deliveries.jsonl.tmp: {err}"))?;
        let _ = file.sync_all();
        fs::rename(&tmp, &self.deliveries_path)
            .map_err(|err| format!("renaming deliveries.jsonl.tmp: {err}"))?;
        self.records = self.deliveries.len();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn entry(key: &str) -> PendingEntry {
        let now = Utc::now();
        PendingEntry {
            key: MergeKey::new(
                MergeScope::Stream,
                BTreeMap::from([("ip".into(), key.into())]),
            ),
            values: BTreeMap::from([("ip".into(), key.into())]),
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
        }
    }

    #[test]
    fn pending_survives_reopen() {
        let dir = tempdir().expect("tempdir");
        let entry = entry("192.0.2.1");
        {
            let mut store = Store::open(dir.path()).expect("open");
            store.pending_mut().insert(entry.key.clone(), entry.clone());
            store.save_pending().expect("save");
        }
        let store = Store::open(dir.path()).expect("reopen");
        assert_eq!(store.pending().len(), 1);
        assert_eq!(store.pending()[&entry.key].values["ip"], "192.0.2.1");
    }

    #[test]
    fn delivery_log_replays_pending_and_done() {
        let dir = tempdir().expect("tempdir");
        {
            let mut store = Store::open(dir.path()).expect("open");
            store.add_delivery(delivery("abc")).expect("add");
        }
        {
            let mut store = Store::open(dir.path()).expect("reopen");
            assert_eq!(store.deliveries().count(), 1);
            store.mark_done("abc").expect("done");
        }
        let store = Store::open(dir.path()).expect("reopen again");
        assert_eq!(store.deliveries().count(), 0);
    }

    #[test]
    fn attempts_survive_reopen() {
        let dir = tempdir().expect("tempdir");
        {
            let mut store = Store::open(dir.path()).expect("open");
            store.add_delivery(delivery("abc")).expect("add");
            store.increment_attempts("abc").expect("first attempt");
            store.increment_attempts("abc").expect("second attempt");
        }
        let store = Store::open(dir.path()).expect("reopen");
        assert_eq!(store.deliveries().next().expect("delivery").attempts, 2);
    }

    #[test]
    fn completed_records_are_compacted_on_open() {
        let dir = tempdir().expect("tempdir");
        {
            let mut store = Store::open(dir.path()).expect("open");
            store.add_delivery(delivery("a")).expect("add a");
            store.add_delivery(delivery("b")).expect("add b");
            store.mark_done("a").expect("done a");
        }
        let log = fs::read_to_string(dir.path().join("deliveries.jsonl")).expect("read log");
        assert_eq!(log.lines().count(), 3);
        let store = Store::open(dir.path()).expect("reopen");
        assert_eq!(store.deliveries().count(), 1);
        let log = fs::read_to_string(dir.path().join("deliveries.jsonl")).expect("read log");
        assert_eq!(log.lines().count(), 1);
        assert!(log.contains("\"b\""));
    }
}
