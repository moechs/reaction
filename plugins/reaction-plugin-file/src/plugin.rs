use std::{collections::BTreeSet, sync::Arc};

use reaction_plugin::{
    ActionConfig, ActionImpl, Hello, Line, Manifest, PluginInfo, RemoteResult, StreamConfig,
    StreamImpl, Value, shutdown::ShutdownController,
};
use remoc::{rch::mpsc, rtc};
use tokio_util::sync::CancellationToken;

use crate::{
    backend::PollingWatcher,
    clock::StreamClock,
    config::{PluginOptions, StreamOptions},
    log::LogThrottle,
};

pub const STREAM_TYPE: &str = "file";
const CHANNEL_CAPACITY: usize = 64;

pub struct Sink {
    pub stream_name: String,
    pub options: StreamOptions,
    pub tx: mpsc::Sender<Line>,
    pub clock: StreamClock,
    pub stream_stop: CancellationToken,
}

#[derive(Default)]
pub struct Plugin {
    options: PluginOptions,
    sinks: Vec<Sink>,
    shutdown: ShutdownController,
}

impl PluginInfo for Plugin {
    async fn manifest(&mut self) -> Result<Manifest, rtc::CallError> {
        Ok(Manifest {
            hello: Hello::new(),
            streams: BTreeSet::from([STREAM_TYPE.to_string()]),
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
            if stream_type != STREAM_TYPE {
                return Err(format!(
                    "stream {stream_name}: this plugin can't handle stream type {stream_type:?}"
                )
                .into());
            }

            let options = StreamOptions::parse(&stream_name, config)?;
            let (tx, stream) = mpsc::with_local_buffer(CHANNEL_CAPACITY);
            self.sinks.push(Sink {
                stream_name,
                options,
                tx,
                clock: StreamClock::default(),
                stream_stop: CancellationToken::new(),
            });
            stream_impls.push(StreamImpl {
                stream,
                standalone: true,
            });
        }

        Ok((stream_impls, vec![]))
    }

    async fn start(&mut self) -> RemoteResult<()> {
        let throttle = Arc::new(LogThrottle::default());

        for sink in self.sinks.drain(..) {
            let stream_name = sink.stream_name.clone();
            let result: Result<(), String> = async {
                let mut watcher = PollingWatcher::new(
                    sink,
                    self.options.clone(),
                    throttle.clone(),
                    self.shutdown.token(),
                )?;
                watcher.start().await?;
                tokio::spawn(async move { watcher.manager().await });
                Ok(())
            }
            .await;

            if let Err(err) = result {
                self.shutdown.ask_shutdown();
                self.shutdown.clone().wait_all_task_shutdown().await;
                return Err(err.into());
            }
            throttle.info(format!("stream {stream_name}: watching file input"));
        }

        Ok(())
    }

    async fn close(self) -> RemoteResult<()> {
        self.shutdown.ask_shutdown();
        self.shutdown.wait_all_task_shutdown().await;
        Ok(())
    }
}
