use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::{Duration, Instant},
};

use chrono::{DateTime, Utc};
use reaction_plugin::shutdown::ShutdownToken;
use tokio::sync::{Mutex, mpsc};
use tokio::time::{MissedTickBehavior, interval};

use crate::{
    config::{ActionSettings, Config},
    dispatch::DispatchHub,
    event::{MergeKey, RenderContext, RenderInput},
    store::{Delivery, PendingEntry, Store},
};

const INGEST_QUEUE_SIZE: usize = 1024;
const TICK_INTERVAL: Duration = Duration::from_millis(500);

#[derive(Debug)]
pub struct IngestEvent {
    pub event_key: String,
    pub values: BTreeMap<String, String>,
    pub source: String,
    pub stream: String,
    pub filter: String,
    pub action: String,
    pub trigger_time: DateTime<Utc>,
    pub received_at: DateTime<Utc>,
    pub settings: ActionSettings,
}

pub fn ingest_channel() -> (mpsc::Sender<IngestEvent>, mpsc::Receiver<IngestEvent>) {
    mpsc::channel(INGEST_QUEUE_SIZE)
}

pub struct Manager {
    config: Arc<Config>,
    store: Arc<Mutex<Store>>,
    hub: DispatchHub,
    rx: mpsc::Receiver<IngestEvent>,
    shutdown: ShutdownToken,
    dirty: bool,
}

impl Manager {
    pub fn spawn(
        config: Arc<Config>,
        store: Arc<Mutex<Store>>,
        hub: DispatchHub,
        rx: mpsc::Receiver<IngestEvent>,
        shutdown: ShutdownToken,
    ) {
        let manager = Self {
            config,
            store,
            hub,
            rx,
            shutdown,
            dirty: false,
        };
        tokio::spawn(async move { manager.run().await });
    }

    async fn run(mut self) {
        let mut tick = interval(TICK_INTERVAL);
        tick.set_missed_tick_behavior(MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                biased;
                _ = self.shutdown.wait() => {
                    // Flush every pending notification into the dispatch queues
                    // before closing them, so workers can drain and deliver
                    // everything that was already ingested.
                    self.flush_all().await;
                    self.hub.close();
                    break;
                }
                _ = tick.tick() => {
                    {
                        let mut store = self.store.lock().await;
                        store.prune_expired();
                    }
                    self.save_pending().await;
                    self.dispatch_due().await;
                    self.retry_pending_deliveries().await;
                    self.save_pending().await;
                }
                Some(event) = self.rx.recv() => {
                    self.ingest(event).await;
                }
            }
        }
    }

    async fn ingest(&mut self, event: IngestEvent) {
        if self
            .config
            .ignore
            .iter()
            .any(|rule| rule.matches(&event.stream, &event.values))
        {
            eprintln!("DEBUG notify: ignoring event from {}", event.source);
            return;
        }

        let mut selected = BTreeMap::new();
        for pattern in &event.settings.key_patterns {
            match event.values.get(pattern) {
                Some(value) => {
                    selected.insert(pattern.clone(), value.clone());
                }
                None => {
                    eprintln!(
                        "WARN notify: event from {} has no pattern {pattern}",
                        event.source
                    );
                    return;
                }
            }
        }
        let scope_value = match event.settings.merge_scope {
            crate::event::MergeScope::Stream => Some(event.stream.clone()),
            crate::event::MergeScope::Global => None,
        };
        let key = MergeKey::new(event.settings.merge_scope, scope_value, selected);
        let mut store = self.store.lock().await;

        if store.contains_event_key(&event.event_key) {
            eprintln!(
                "DEBUG notify: suppressing replayed event {} from {}",
                event.event_key, event.source
            );
            return;
        }

        if store.pending().contains_key(&key) {
            store.add_pending_event_key(&key, event.event_key.clone());
            let entry = store
                .pending_mut()
                .get_mut(&key)
                .expect("pending entry was checked");
            entry.count = entry.count.saturating_add(1);
            entry.last_seen = entry.last_seen.max(event.received_at);
            entry.merge_window = entry.merge_window.min(event.settings.merge_window);
            entry.sources.push(event.source);
            entry.sources.sort();
            entry.sources.dedup();
            for receiver in &event.settings.receivers {
                if !entry.receivers.contains(receiver) {
                    entry.receivers.push(receiver.clone());
                }
            }
            entry.receivers.sort();
            if entry.title.is_none() {
                entry.title = event.settings.title.clone();
            }
            if entry.message.is_none() {
                entry.message = event.settings.message.clone();
            }
        } else {
            let mut receivers = event.settings.receivers;
            receivers.sort();
            receivers.dedup();
            store.insert_pending(PendingEntry {
                key,
                values: event.values,
                stream: event.stream,
                filter: event.filter,
                action: event.action,
                sources: vec![event.source],
                count: 1,
                first_seen: event.received_at,
                last_seen: event.received_at,
                trigger_time: event.trigger_time,
                merge_window: event.settings.merge_window,
                receivers,
                title: event.settings.title,
                message: event.settings.message,
                merge_scope: event.settings.merge_scope,
                event_keys: BTreeSet::from([event.event_key]),
            });
        }
        drop(store);
        self.dirty = true;
    }

    async fn dispatch_due(&mut self) {
        let due: Vec<MergeKey> = {
            let store = self.store.lock().await;
            store
                .pending()
                .iter()
                .filter(|(_, entry)| entry.deadline() <= Instant::now())
                .map(|(key, _)| key.clone())
                .collect()
        };
        for key in due {
            let entry = {
                let mut store = self.store.lock().await;
                store.take_pending(&key)
            };
            if let Some(entry) = entry {
                self.emit(entry).await;
                self.dirty = true;
            }
        }
    }

    async fn flush_all(&mut self) {
        let entries: Vec<PendingEntry> = {
            let mut store = self.store.lock().await;
            let keys: Vec<MergeKey> = store.pending().keys().cloned().collect();
            keys.iter()
                .filter_map(|key| store.take_pending(key))
                .collect()
        };
        for entry in entries {
            self.emit(entry).await;
        }
        self.retry_pending_deliveries().await;
        self.save_pending().await;
    }

    async fn emit(&self, entry: PendingEntry) {
        let context = RenderContext::new(RenderInput {
            key: entry.key.clone(),
            values: entry.values.clone(),
            stream: entry.stream.clone(),
            filter: entry.filter.clone(),
            action: entry.action.clone(),
            sources: entry.sources.clone(),
            count: entry.count,
            first_seen: entry.first_seen,
            last_seen: entry.last_seen,
            trigger_time: entry.trigger_time,
        });

        for receiver_name in &entry.receivers {
            let Some(receiver) = self.config.receivers.get(receiver_name) else {
                eprintln!("WARN notify: receiver {receiver_name} is no longer configured");
                continue;
            };
            let title_template = receiver
                .common()
                .title
                .as_deref()
                .or(entry.title.as_deref());
            let title = match title_template {
                Some(template) => context.render(template),
                None => context.default_title(),
            };
            let message_template = receiver
                .common()
                .message
                .as_deref()
                .or(entry.message.as_deref());
            let message = match message_template {
                Some(template) => context.render(template),
                None => context.default_message(),
            };
            let delivery = Delivery {
                id: format!("{}-{}", context.event_id, receiver_name),
                receiver: receiver_name.clone(),
                notification: context.notification(&title, &message),
                title,
                message,
                attempts: 0,
                event_keys: entry.event_keys.clone(),
            };

            match self.store.lock().await.add_delivery(delivery.clone()) {
                Ok(true) => self.hub.enqueue(delivery),
                Ok(false) => {
                    eprintln!(
                        "DEBUG notify: delivery {} was already recorded",
                        delivery.id
                    );
                }
                Err(err) => {
                    eprintln!("ERROR notify: could not persist delivery: {err}");
                }
            }
        }

        eprintln!("INFO notify: emitted event {}", context.event_id);
    }

    async fn retry_pending_deliveries(&self) {
        let deliveries: Vec<Delivery> = self
            .store
            .lock()
            .await
            .deliveries()
            .filter(|delivery| !self.hub.is_in_flight(&delivery.id))
            .cloned()
            .collect();
        for delivery in deliveries {
            self.hub.enqueue(delivery);
        }
    }

    async fn save_pending(&mut self) {
        if !self.dirty {
            return;
        }
        if let Err(err) = self.store.lock().await.save_pending() {
            eprintln!("WARN notify: could not save pending events: {err}");
        } else {
            self.dirty = false;
        }
    }
}
