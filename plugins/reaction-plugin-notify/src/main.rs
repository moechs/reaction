mod config;
mod dispatch;
mod event;
mod integrations;
mod manager;
mod store;
#[cfg(test)]
mod tests;

use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, UNIX_EPOCH},
};

use chrono::{DateTime, Utc};
use reaction_plugin::{
    ActionConfig, ActionImpl, Hello, Manifest, PluginInfo, RemoteResult, StreamConfig, StreamImpl,
    Value, shutdown::ShutdownController,
};
use remoc::{rch, rtc};
use tokio::sync::{Mutex, mpsc};

use crate::{
    config::{ActionSettings, Config},
    dispatch::{DispatchHub, Dispatcher},
    event::{event_key, event_source},
    manager::{IngestEvent, Manager, ingest_channel},
    store::Store,
};

#[tokio::main]
async fn main() {
    let plugin = Plugin::default();
    reaction_plugin::main_loop(plugin).await;
}

#[derive(Default)]
struct Plugin {
    shutdown: ShutdownController,
    config: Option<Arc<Config>>,
    manager_tx: Option<mpsc::Sender<IngestEvent>>,
    manager_rx: Option<mpsc::Receiver<IngestEvent>>,
    action_tasks: Vec<ActionTask>,
}

struct ActionTask {
    rx: rch::mpsc::Receiver<reaction_plugin::Exec>,
    action: ActionConfig,
    settings: ActionSettings,
}

impl ActionTask {
    async fn run(mut self, tx: mpsc::Sender<IngestEvent>) {
        let source = event_source(
            &self.action.stream_name,
            &self.action.filter_name,
            &self.action.action_name,
        );
        let mut dropped = 0u64;
        while let Ok(Some(exec)) = self.rx.recv().await {
            if exec.match_.len() != self.action.patterns.len() {
                eprintln!(
                    "WARN notify: {source} received {} values for {} patterns",
                    exec.match_.len(),
                    self.action.patterns.len()
                );
            }
            let values: BTreeMap<String, String> = self
                .action
                .patterns
                .iter()
                .cloned()
                .zip(exec.match_)
                .collect();

            let trigger_time = DateTime::<Utc>::from(UNIX_EPOCH + exec.time);
            let key = event_key(&source, &values, &trigger_time);
            let event = IngestEvent {
                event_key: key,
                values,
                source: source.clone(),
                stream: self.action.stream_name.clone(),
                filter: self.action.filter_name.clone(),
                action: self.action.action_name.clone(),
                trigger_time,
                received_at: Utc::now(),
                settings: self.settings.clone(),
            };
            if tx.try_send(event).is_err() {
                dropped += 1;
                if dropped == 1 || dropped.is_multiple_of(100) {
                    eprintln!(
                        "WARN notify: ingest queue full, dropped {dropped} events from {source}"
                    );
                }
            }
        }
    }
}

impl PluginInfo for Plugin {
    async fn manifest(&mut self) -> Result<Manifest, rtc::CallError> {
        Ok(Manifest {
            hello: Hello::new(),
            streams: Default::default(),
            actions: std::collections::BTreeSet::from(["notify".into()]),
        })
    }

    async fn load_config(
        &mut self,
        streams: Vec<StreamConfig>,
        actions: Vec<ActionConfig>,
        options: Vec<Value>,
    ) -> RemoteResult<(Vec<StreamImpl>, Vec<ActionImpl>)> {
        if !streams.is_empty() {
            return Err("notify plugin does not provide streams".into());
        }

        let config = Arc::new(Config::parse(options)?);
        let mut ret_actions = Vec::with_capacity(actions.len());
        let mut tasks = Vec::with_capacity(actions.len());

        for action in actions {
            if action.action_type != "notify" {
                return Err(format!(
                    "notify plugin cannot handle action type {}",
                    action.action_type
                )
                .into());
            }
            let settings = config.action_settings(&action)?;
            let (tx, rx) = rch::mpsc::with_local_buffer(1);
            ret_actions.push(ActionImpl { tx });
            tasks.push(ActionTask {
                rx,
                action,
                settings,
            });
        }

        let (manager_tx, manager_rx) = ingest_channel();
        self.config = Some(config);
        self.manager_tx = Some(manager_tx);
        self.manager_rx = Some(manager_rx);
        self.action_tasks = tasks;

        Ok((vec![], ret_actions))
    }

    async fn start(&mut self) -> RemoteResult<()> {
        let config = self
            .config
            .take()
            .ok_or("notify plugin has not been configured")?;
        let manager_rx = self
            .manager_rx
            .take()
            .ok_or("notify plugin ingest channel is missing")?;
        let manager_tx = self
            .manager_tx
            .clone()
            .ok_or("notify plugin ingest sender is missing")?;

        let directory = config.state_directory();
        let dedup_window = config.dedup_window;
        let store = Arc::new(Mutex::new(Store::open(&directory, dedup_window).map_err(
            |err| format!("opening notify state in {}: {err}", directory.display()),
        )?));
        let (hub, queues) = DispatchHub::new(&config.receivers);

        Dispatcher::spawn_all(
            config.clone(),
            store.clone(),
            hub.clone(),
            queues,
            self.shutdown.clone(),
        );
        Manager::spawn(
            config,
            store.clone(),
            hub.clone(),
            manager_rx,
            self.shutdown.token(),
        );

        for task in self.action_tasks.drain(..) {
            let tx = manager_tx.clone();
            tokio::spawn(async move { task.run(tx).await });
        }

        Ok(())
    }

    async fn close(self) -> RemoteResult<()> {
        self.shutdown.ask_shutdown();
        match tokio::time::timeout(
            Duration::from_secs(10),
            self.shutdown.wait_all_task_shutdown(),
        )
        .await
        {
            Ok(()) => Ok(()),
            Err(_) => {
                eprintln!("WARN notify: shutdown timed out after 10s");
                Ok(())
            }
        }
    }
}
