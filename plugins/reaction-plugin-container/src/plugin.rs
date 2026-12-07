//! [`PluginInfo`] implementation: configuration, startup and shutdown.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::SystemTime,
};

use reaction_plugin::{
    ActionConfig, ActionImpl, Hello, Manifest, PluginInfo, RemoteResult, StreamConfig, StreamImpl,
    Value,
    shutdown::{ShutdownController, ShutdownToken},
};
use remoc::{rch::mpsc, rtc};

use crate::{
    backend::{Backend, BackendKind, PluginOptions},
    core::{
        config::StreamOptions,
        runtime::Runtime,
        supervisor::{Sink, Supervisor},
    },
};

#[cfg(feature = "podman")]
use crate::backend::podman;
#[cfg(feature = "docker")]
use crate::backend::{docker, docker_compat::DockerCompatRuntime};

/// Lines buffered on the plugin side of each stream channel.
const CHANNEL_CAPACITY: usize = 64;

#[derive(Default)]
pub struct Plugin {
    options: PluginOptions,
    /// Sinks grouped by the backend that will feed them.
    sinks: BTreeMap<BackendKind, Vec<Sink>>,
    shutdown: ShutdownController,
}

impl PluginInfo for Plugin {
    async fn manifest(&mut self) -> Result<Manifest, rtc::CallError> {
        let mut streams = BTreeSet::new();
        for kind in BackendKind::ALL {
            streams.insert(kind.stream_type().to_string());
        }
        Ok(Manifest {
            hello: Hello::new(),
            streams,
            actions: BTreeSet::new(),
        })
    }

    async fn load_config(
        &mut self,
        streams: Vec<StreamConfig>,
        actions: Vec<ActionConfig>,
        options: Vec<Value>,
    ) -> RemoteResult<(Vec<StreamImpl>, Vec<ActionImpl>)> {
        self.options = PluginOptions::parse(options)?;

        if let Some(action) = actions.first() {
            return Err(format!(
                "action {}.{}.{}: this plugin provides no action type",
                action.stream_name, action.filter_name, action.action_name
            )
            .into());
        }

        let mut stream_impls = Vec::with_capacity(streams.len());
        for StreamConfig {
            stream_name,
            stream_type,
            config,
        } in streams
        {
            let kind = BackendKind::from_stream_type(&stream_type).ok_or_else(|| {
                format!(
                    "stream {stream_name}: this plugin can't handle stream type {stream_type:?}"
                )
            })?;
            let options = StreamOptions::parse(&stream_name, config, kind.extra_keys())?;
            let (sink, receiver) = new_sink(stream_name, options);
            self.sinks.entry(kind).or_default().push(sink);
            stream_impls.push(StreamImpl {
                stream: receiver,
                standalone: true,
            });
        }

        Ok((stream_impls, vec![]))
    }

    async fn start(&mut self) -> RemoteResult<()> {
        #[cfg(feature = "docker")]
        {
            let options = self.options.clone();
            let groups = std::mem::take(&mut self.sinks);
            if groups.is_empty() {
                return Ok(());
            }
            let token = self.shutdown.token();

            if !options.wait_for_runtime {
                // Connect every backend before spawning anything, so a failed
                // connection cannot leave a half-started plugin behind.
                let mut connected = Vec::new();
                for (kind, sinks) in groups {
                    let runtime = connect_kind(kind, &options).await?;
                    connected.push((SystemTime::now(), runtime, sinks));
                }
                for (started_at, runtime, sinks) in connected {
                    spawn_supervisor(runtime, sinks, &options, token.clone(), started_at);
                }
                return Ok(());
            }

            // Each backend retries independently; a missing runtime does not
            // abort reaction startup.
            for (kind, sinks) in groups {
                let options = options.clone();
                let token = token.clone();
                tokio::spawn(async move {
                    let runtime = loop {
                        match connect_kind(kind, &options).await {
                            Ok(runtime) => break runtime,
                            Err(err) => log_warn!(
                                "{}: {err}; retrying in {:?}",
                                kind.stream_type(),
                                options.reconnect_delay
                            ),
                        }
                        tokio::select! {
                            _ = token.wait() => return,
                            _ = tokio::time::sleep(options.reconnect_delay) => {}
                        }
                    };
                    log_info!("{}: connected", kind.stream_type());
                    spawn_supervisor(runtime, sinks, &options, token, SystemTime::now());
                });
            }
            Ok(())
        }
        #[cfg(not(feature = "docker"))]
        {
            Ok(())
        }
    }

    async fn close(self) -> RemoteResult<()> {
        self.shutdown.ask_shutdown();
        self.shutdown.wait_all_task_shutdown().await;
        Ok(())
    }
}

fn new_sink(
    stream_name: String,
    options: crate::core::config::StreamOptions,
) -> (Sink, mpsc::Receiver<reaction_plugin::Line>) {
    let (tx, rx) = mpsc::with_local_buffer(CHANNEL_CAPACITY);
    (
        Sink {
            stream_name,
            options,
            tx,
        },
        rx,
    )
}

fn spawn_supervisor<R: Runtime>(
    runtime: R,
    sinks: Vec<Sink>,
    options: &PluginOptions,
    token: ShutdownToken,
    started_at: SystemTime,
) {
    tokio::spawn(
        Supervisor::new(
            Arc::new(runtime),
            sinks,
            options.reconnect_delay,
            started_at,
            token,
        )
        .run(),
    );
}

#[cfg(feature = "docker")]
async fn connect_kind(
    kind: BackendKind,
    options: &PluginOptions,
) -> Result<DockerCompatRuntime, String> {
    match kind {
        BackendKind::Docker => {
            docker::DockerBackend::connect(docker::DockerBackend::options(options)).await
        }
        #[cfg(feature = "podman")]
        BackendKind::Podman => {
            podman::PodmanBackend::connect(podman::PodmanBackend::options(options)).await
        }
        #[allow(unreachable_patterns)]
        _ => Err(format!("stream type {} is not enabled", kind.stream_type())),
    }
}
