use std::{collections::BTreeSet, sync::Arc};

use reaction_plugin::{
    ActionConfig, ActionImpl, Hello, Manifest, PluginInfo, RemoteError, RemoteResult, StreamConfig,
    StreamImpl, Value,
};
use remoc::{rch::mpsc, rtc};
use tokio::{
    sync::{mpsc as tokio_mpsc, watch},
    task::JoinHandle,
};

use crate::{
    action::ActionRuntime,
    backend::{Backend, RenderedRuleset, VerifyError, default_backend, render::family_name},
    config::{ActionOptions, FailOpen, RootOptions},
    control::{self, ControlMessage, ControlState},
    sets::load_initial_sets,
    watcher,
};

pub struct HostFw {
    config: Option<RootOptions>,
    actions: Vec<ActionRuntime>,
    backend: Arc<dyn Backend>,
    started: bool,
    rendered: Option<RenderedRuleset>,
    control_tx: Option<tokio_mpsc::Sender<ControlMessage>>,
    watch_stop_tx: Option<watch::Sender<bool>>,
    tasks: Vec<JoinHandle<()>>,
}

impl Default for HostFw {
    fn default() -> Self {
        Self::with_backend(default_backend())
    }
}

impl HostFw {
    pub(crate) fn with_backend(backend: Arc<dyn Backend>) -> Self {
        Self {
            config: None,
            actions: Vec::new(),
            backend,
            started: false,
            rendered: None,
            control_tx: None,
            watch_stop_tx: None,
            tasks: Vec::new(),
        }
    }
}

impl PluginInfo for HostFw {
    async fn manifest(&mut self) -> Result<Manifest, rtc::CallError> {
        Ok(Manifest {
            hello: Hello::new(),
            streams: BTreeSet::new(),
            actions: BTreeSet::from(["hostfw".to_owned()]),
        })
    }

    async fn load_config(
        &mut self,
        streams: Vec<StreamConfig>,
        actions: Vec<ActionConfig>,
        options: Vec<Value>,
    ) -> RemoteResult<(Vec<StreamImpl>, Vec<ActionImpl>)> {
        if !streams.is_empty() {
            return Err("hostfw plugin does not provide any stream type".into());
        }

        let config = RootOptions::from_values(options)?;
        config.validate_base()?;

        let mut action_impls = Vec::with_capacity(actions.len());
        let mut runtimes = Vec::with_capacity(actions.len());

        for action in actions {
            let ActionConfig {
                stream_name,
                filter_name,
                action_name,
                action_type,
                config: action_config,
                patterns,
            } = action;

            if action_type != "hostfw" {
                return Err(
                    format!("hostfw plugin cannot handle action type {action_type}").into(),
                );
            }

            let action_options = if matches!(action_config, Value::Null) {
                ActionOptions::default()
            } else {
                serde_json::from_value(action_config.into()).map_err(|err| {
                    format!(
                        "invalid options for action {stream_name}.{filter_name}.{action_name}: {err}"
                    )
                })?
            };

            let label = format!("{stream_name}.{filter_name}.{action_name}");
            config.validate_action(&action_options, &label, &patterns)?;

            let (tx, rx) = mpsc::with_local_buffer(1);
            action_impls.push(ActionImpl { tx });
            runtimes.push(ActionRuntime::new(
                label,
                action_options,
                patterns,
                config.clone(),
                rx,
            ));
        }

        self.config = Some(config);
        self.actions = runtimes;

        Ok((Vec::new(), action_impls))
    }

    async fn start(&mut self) -> RemoteResult<()> {
        if self.started {
            return Ok(());
        }

        let config = self
            .config
            .clone()
            .ok_or_else(|| RemoteError::Plugin("hostfw plugin was not configured".to_owned()))?;
        let backend = Arc::clone(&self.backend);

        let info = backend.preflight()?;
        if !info.is_supported() {
            let reason = match info.legacy_iptables {
                Some(legacy) => {
                    format!("legacy iptables detected: {legacy}")
                }
                None => "nftables kernel backend is unavailable".to_owned(),
            };
            return Err(RemoteError::Plugin(format!(
                "hostfw requires the nftables backend: {reason}"
            )));
        }

        let loaded = load_initial_sets(&config)?;
        let table_exists = backend.table_exists(config.table.family, &config.table.name)?;
        let rendered = if config.force_overwrite && table_exists {
            RenderedRuleset::render_with_replacement(&config, &loaded.elements, true)?
        } else {
            RenderedRuleset::render(&config, &loaded.elements)?
        };

        if table_exists && !config.force_overwrite {
            eprintln!(
                "INFO hostfw: table {} {} already exists; adopting it without overwrite",
                family_name(rendered.family),
                config.table.name
            );
            if let Err(error) = backend.verify_structure(&rendered) {
                return Err(RemoteError::Plugin(format!(
                    "existing table {} is not compatible with hostfw config: {error}; set force_overwrite: true to replace it",
                    config.table.name
                )));
            }
            let updates: Vec<_> = loaded
                .elements
                .iter()
                .map(|(name, entries)| (name.as_str(), entries.as_slice()))
                .collect();
            if !updates.is_empty() {
                backend.load_sets(&rendered, &updates).map_err(|error| {
                    RemoteError::Plugin(format!(
                        "cannot synchronize file-backed sets in existing table {}: {error}",
                        config.table.name
                    ))
                })?;
            }
        } else {
            backend.validate(&rendered)?;
            backend.apply(&rendered)?;

            if let Err(error) = backend.verify(&rendered) {
                match error {
                    VerifyError::Read(read_error) => {
                        return Err(RemoteError::Plugin(format!(
                            "hostfw post-apply verification could not read nftables state: {read_error}"
                        )));
                    }
                    VerifyError::Mismatch(mismatch) => {
                        eprintln!("ERROR hostfw: post-apply verification failed: {mismatch}");
                        let cleanup_failure = if config.fail_open == FailOpen::DeleteTable {
                            backend.cleanup(&rendered).err()
                        } else {
                            None
                        };

                        let mut message =
                            format!("hostfw post-apply verification failed: {mismatch}");
                        if let Some(cleanup_error) = cleanup_failure {
                            message
                                .push_str(&format!("; fail-open cleanup failed: {cleanup_error}"));
                        }
                        return Err(RemoteError::Plugin(message));
                    }
                }
            }
        }

        let (watch_stop_tx, watch_stop_rx) = watch::channel(false);
        let state = ControlState::new(
            Arc::clone(&backend),
            config.clone(),
            rendered.clone(),
            loaded.snapshots,
        );
        let (control_tx, control_rx) = tokio_mpsc::channel(64);
        self.tasks
            .push(tokio::spawn(control::run(control_rx, state)));
        self.control_tx = Some(control_tx.clone());

        for runtime in self.actions.drain(..) {
            self.tasks
                .push(runtime.serve(control_tx.clone(), watch_stop_rx.clone()));
        }

        for (logical_name, options) in &config.sets {
            let Some(path) = options.file.as_ref().filter(|_| options.watch) else {
                continue;
            };
            let baseline = loaded.signatures.get(logical_name).copied().flatten();
            match watcher::spawn_watcher(
                logical_name.clone(),
                path.clone(),
                config.watch.clone(),
                baseline,
                control_tx.clone(),
                watch_stop_rx.clone(),
            ) {
                Ok(Some(handle)) => self.tasks.push(handle),
                Ok(None) => {}
                Err(error) => eprintln!("WARN hostfw: {error}"),
            }
        }
        self.watch_stop_tx = Some(watch_stop_tx);

        self.rendered = Some(rendered);
        self.started = true;
        Ok(())
    }

    async fn close(mut self) -> RemoteResult<()> {
        if let Some(stop) = self.watch_stop_tx.take() {
            let _ = stop.send(true);
        }
        self.control_tx.take();
        for task in self.tasks.drain(..) {
            let _ = task.await;
        }

        if !self.started
            || !self
                .config
                .as_ref()
                .is_some_and(|config| config.cleanup_on_close)
        {
            return Ok(());
        }

        let rendered = self
            .rendered
            .clone()
            .ok_or_else(|| RemoteError::Plugin("hostfw plugin has no active ruleset".to_owned()))?;
        self.backend.cleanup(&rendered)?;
        Ok(())
    }
}
