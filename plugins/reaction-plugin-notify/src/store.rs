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
    Done { id: String },
    Failed { id: String },
}

pub struct Store {
    pending_path: std::path::PathBuf,
    deliveries_path: std::path::PathBuf,
    pending: BTreeMap<MergeKey, PendingEntry>,
    deliveries: BTreeMap<String, Delivery>,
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
        match fs::read_to_string(&deliveries_path) {
            Ok(content) => {
                for (index, line) in content.lines().enumerate() {
                    if line.trim().is_empty() {
                        continue;
                    }
                    let record: DeliveryRecord = serde_json::from_str(line).map_err(|err| {
                        format!("reading deliveries.jsonl line {}: {err}", index + 1)
                    })?;
                    match record {
                        DeliveryRecord::Add { delivery } => {
                            deliveries.insert(delivery.id.clone(), delivery);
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

        Ok(Self {
            pending_path,
            deliveries_path,
            pending,
            deliveries,
        })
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
        if let Some(delivery) = self.deliveries.get_mut(id) {
            delivery.attempts += 1;
        }
        Ok(())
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

    fn append(&self, record: &DeliveryRecord) -> Result<(), String> {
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
        let delivery = Delivery {
            id: "abc".into(),
            receiver: "web".into(),
            notification: serde_json::json!({"event_id":"abc"}),
            title: "reaction: ssh alert".into(),
            message: "hello".into(),
            attempts: 0,
        };
        {
            let mut store = Store::open(dir.path()).expect("open");
            store.add_delivery(delivery.clone()).expect("add");
        }
        {
            let mut store = Store::open(dir.path()).expect("reopen");
            assert_eq!(store.deliveries().count(), 1);
            store.mark_done("abc").expect("done");
        }
        let store = Store::open(dir.path()).expect("reopen again");
        assert_eq!(store.deliveries().count(), 0);
    }
}
