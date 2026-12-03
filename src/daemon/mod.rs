use std::{
    collections::{BTreeMap, HashMap},
    error::Error,
    io::IsTerminal,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use futures::future::join_all;
use reaction_plugin::shutdown::{ShutdownController, ShutdownDelegate, ShutdownToken};
use tokio::{
    select,
    signal::unix::{SignalKind, signal},
    sync::Semaphore,
    time::interval,
};
use tracing::{Level, debug, error, info, warn};
use treedb::Database;

use crate::concepts::Config;
use action::spawn_action_scheduler;
use filter::FilterManager;
pub use filter::React;
use persistence::{PersistenceHandle, spawn_persistence_actor};
use plugin::Plugins;
use socket::Socket;
use stream::StreamManager;
use time::{TimeSource, Timer};

#[cfg(test)]
pub use filter::tests;

#[derive(Default)]
struct DaemonExitState {
    signal_received: Arc<AtomicBool>,
    db_failed: Arc<AtomicBool>,
}

impl DaemonExitState {
    fn signal_received(&self) -> Arc<AtomicBool> {
        self.signal_received.clone()
    }

    fn watch_db_errors(&self, shutdown: ShutdownDelegate, error_rx: treedb::DatabaseErrorReceiver) {
        handle_db(shutdown, self.db_failed.clone(), error_rx);
    }

    fn exit_code(&self, daemon_err: bool, stop_ok: bool) -> i32 {
        if daemon_err || !stop_ok {
            1
        } else if self.db_failed.load(Ordering::SeqCst) {
            error!("quitting because database errored");
            1
        } else if !self.signal_received.load(Ordering::SeqCst) {
            error!("quitting because all streams finished");
            1
        } else {
            0
        }
    }
}

mod action;
mod filter;
mod persistence;
mod plugin;
mod socket;
mod stream;
pub mod time;
mod utils;

pub async fn daemon(
    config_path: Option<PathBuf>,
    loglevel: Option<Level>,
    socket: Option<PathBuf>,
) -> i32 {
    // Load config or quit
    let config: &'static Config = Box::leak(Box::new(match Config::from_path(&config_path) {
        Ok(config) => config,
        Err(err) => {
            eprintln!("INFO reaction version {}", env!("CARGO_PKG_VERSION"));
            eprintln!("ERROR {err}");
            return 1;
        }
    }));

    {
        let loglevel = loglevel.unwrap_or(config.log_level.0);
        let res = tracing_subscriber::fmt::fmt()
            .without_time()
            .with_target(false)
            .with_ansi(std::io::stdout().is_terminal())
            .with_max_level(loglevel)
            .try_init();

        #[cfg(not(debug_assertions))]
        if let Err(err) = res {
            eprintln!("ERROR could not initialize logging: {err}");
            return 1;
        }
        #[cfg(debug_assertions)]
        let _ = res;
    }

    info!("reaction version {}", env!("CARGO_PKG_VERSION"));

    // Cancellation Token
    let shutdown = ShutdownController::new();

    let exit_state = DaemonExitState::default();

    // Cancel when we receive a quit signal
    if let Err(err) = handle_signals(shutdown.delegate(), exit_state.signal_received()) {
        error!("{err}");
        return 1;
    }

    let mut config_started = false;
    let mut daemon_err = false;

    // Start the real daemon 👹
    if let Err(err) = daemon_start(
        config,
        socket.unwrap_or(config.runtime_directory.join("reaction.sock")),
        shutdown.delegate(),
        shutdown.token(),
        &mut config_started,
        &exit_state,
    )
    .await
    {
        error!("{err}");
        daemon_err = true;
    }

    debug!("Asking for all tasks to quit...");
    shutdown.ask_shutdown();

    debug!("Waiting for all tasks to quit...");
    shutdown.wait_all_task_shutdown().await;

    let mut stop_ok = true;
    if config_started {
        stop_ok = config.stop();
    }

    exit_state.exit_code(daemon_err, stop_ok)
}

// This part is in a separate function because a lot of its operations are fallible
// If one of them fails, reaction must not exit directly:
// it must properly shutdown all tasks before that.
// This function just uses ? to return, and its caller takes care of properly quitting.
async fn daemon_start(
    config: &'static Config,
    socket: PathBuf,
    shutdown_delegate: ShutdownDelegate,
    shutdown: ShutdownToken,
    config_started: &mut bool,
    exit_state: &DaemonExitState,
) -> Result<(), Box<dyn Error + Send + Sync>> {
    let mut plugins = Plugins::new(config, shutdown.clone()).await?;

    let startup = async {
        // Open Database
        let (cancellation, task_tracker) = shutdown.clone().split();
        let mut db = Database::open(
            config.state_directory.clone(),
            config.runtime_directory.clone(),
            cancellation,
            task_tracker,
        )
        .await?;
        let db_error_rx = db.take_error_rx();
        let persistence = spawn_persistence_actor(db)?;
        let time_source = TimeSource::production();
        let timer = Timer::production();

        let (state, stream_managers) = {
            // Semaphore limiting action execution concurrency
            let exec_limit = match config.concurrency {
                0 => None,
                n => Some(Arc::new(Semaphore::new(n))),
            };

            let mut action_plugins = BTreeMap::new();
            for stream in config.streams.values() {
                for filter in stream.filters.values() {
                    for action in filter.actions.values().filter(|action| action.is_plugin()) {
                        let name = action.to_string();
                        let plugin = plugins.get_action_impl(name.clone()).ok_or_else(|| {
                            format!("action {name} doesn't load a plugin. this is a bug!")
                        })?;
                        action_plugins.insert(name, plugin);
                    }
                }
            }
            let scheduler = spawn_action_scheduler(
                exec_limit,
                time_source.clone(),
                timer.clone(),
                action_plugins,
            );
            let scheduler_cancel = scheduler.clone();
            let shutdown_wait = shutdown.clone();
            tokio::spawn(async move {
                shutdown_wait.wait().await;
                scheduler_cancel.cancel_on_shutdown().await;
                scheduler_cancel.shutdown().await;
            });
            let persistence_shutdown = persistence.clone();
            let shutdown_wait = shutdown.clone();
            tokio::spawn(async move {
                shutdown_wait.wait().await;
                persistence_shutdown.shutdown().await;
            });

            // Filter managers
            let now = time_source.now();
            let mut state = HashMap::new();
            let mut stream_managers = Vec::new();
            for stream in config.streams.values() {
                let mut filter_managers = HashMap::new();
                for filter in stream.filters.values() {
                    let manager = FilterManager::new(
                        filter,
                        &persistence,
                        &scheduler,
                        time_source.clone(),
                        shutdown.clone(),
                        now,
                    )
                    .await?;
                    filter_managers.insert(filter, manager);
                }
                state.insert(stream, filter_managers.clone());

                stream_managers.push(
                    StreamManager::new(
                        stream,
                        filter_managers,
                        time_source.clone(),
                        shutdown.clone(),
                        &mut plugins,
                    )
                    .await?,
                );
            }
            (state, stream_managers)
        };

        let filter_handles: Vec<_> = state
            .values()
            .flat_map(|filters| filters.values().cloned())
            .collect();
        let shutdown_wait = shutdown.clone();
        tokio::spawn(async move {
            shutdown_wait.wait().await;
            for filter in filter_handles {
                filter.shutdown().await;
            }
        });

        // Handle if DB fails
        exit_state.watch_db_errors(shutdown_delegate, db_error_rx);

        // Open socket and run task
        let socket = Socket::open(socket).await?;
        socket.manager(
            config,
            state,
            time_source,
            shutdown.clone(),
            persistence.clone(),
        );

        // all core systems started, we can run start commands
        *config_started = true;
        if !config.start() {
            return Err("a start command failed, exiting.".into());
        }
        Ok::<_, Box<dyn Error + Send + Sync>>((stream_managers, persistence))
    }
    .await;

    let (stream_managers, persistence) = match startup {
        Ok(startup) => startup,
        Err(err) => {
            plugins.shutdown().await;
            return Err(err);
        }
    };

    // Finish plugin setup
    if let Err(err) = plugins.start().await {
        plugins.shutdown().await;
        return Err(err.into());
    }
    plugins.manager();

    // Start db rotation at regular interval
    state_rotation(
        shutdown.clone(),
        config.state_rotation_interval,
        persistence,
    );

    // Start Stream managers
    let stream_task_handles = stream_managers.into_iter().filter_map(|stream_manager| {
        let standalone = stream_manager.is_standalone();
        let handle = tokio::spawn(async move { stream_manager.start().await });
        // Only wait for standalone streams
        if standalone { Some(handle) } else { None }
    });

    // Wait for all streams to quit
    join_all(stream_task_handles).await;
    Ok(())
}

fn state_rotation(
    shutdown: ShutdownToken,
    state_rotation_interval: Option<Duration>,
    persistence: PersistenceHandle,
) {
    if let Some(duration) = state_rotation_interval {
        let mut interval = interval(duration);
        tokio::spawn(async move {
            // skip the first interval, that ticks immediately
            interval.tick().await;
            // rotate at each tick until shutdown
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        let _ = persistence.rotate().await;
                    }
                    _ = shutdown.wait() => {
                        break;
                    }
                }
            }
        });
    }
}

fn handle_db(
    shutdown: ShutdownDelegate,
    db_failed: Arc<AtomicBool>,
    error_rx: treedb::DatabaseErrorReceiver,
) {
    tokio::spawn(async move {
        match error_rx.await {
            Ok(Ok(())) => return,
            Ok(Err(err)) => {
                error!("Database task failed: {err}");
            }
            Err(err) => {
                error!("Database task has quit without telling goodbye: {err}");
            }
        }
        warn!("set db_failed to true");
        db_failed.store(true, Ordering::SeqCst);
        warn!("asking shutdown");
        shutdown.ask_shutdown();
    });
}

fn handle_signals(
    shutdown: ShutdownDelegate,
    signal_received: Arc<AtomicBool>,
) -> tokio::io::Result<()> {
    let mut sighup = signal(SignalKind::hangup())?;
    let mut sigint = signal(SignalKind::interrupt())?;
    let mut sigterm = signal(SignalKind::terminate())?;
    tokio::spawn(async move {
        let signal = select! {
            _ = sighup.recv() => "SIGHUP",
            _ = sigint.recv() => "SIGINT",
            _ = sigterm.recv() => "SIGTERM",
        };
        info!("received {signal}, closing streams...");
        signal_received.store(true, Ordering::SeqCst);
        shutdown.ask_shutdown();
    });
    Ok(())
}

#[cfg(test)]
mod db_tests {
    use std::time::Duration;

    use reaction_plugin::shutdown::ShutdownController;
    use tokio::{
        sync::oneshot,
        time::{sleep, timeout},
    };

    use super::*;

    #[tokio::test]
    async fn db_task_failure_sets_db_failed_and_preserves_exit_code() {
        let (tx, rx) = oneshot::channel();
        let controller = ShutdownController::new();
        let exit_state = DaemonExitState::default();

        exit_state.watch_db_errors(controller.delegate(), rx);
        tx.send(Err("rotate execution failed".into())).unwrap();
        sleep(Duration::from_millis(20)).await;

        assert!(exit_state.db_failed.load(Ordering::SeqCst));
        assert!(!exit_state.signal_received.load(Ordering::SeqCst));
        assert!(
            timeout(Duration::from_millis(20), controller.token().wait())
                .await
                .is_ok()
        );
        assert_eq!(exit_state.exit_code(false, true), 1);
    }

    #[test]
    fn database_failure_exit_code_is_one() {
        let state = DaemonExitState::default();

        state.db_failed.store(true, Ordering::SeqCst);
        assert_eq!(state.exit_code(false, true), 1);

        state.signal_received.store(true, Ordering::SeqCst);
        assert_eq!(state.exit_code(false, true), 1);

        state.db_failed.store(false, Ordering::SeqCst);
        state.signal_received.store(true, Ordering::SeqCst);
        assert_eq!(state.exit_code(false, true), 0);

        state.signal_received.store(false, Ordering::SeqCst);
        assert_eq!(state.exit_code(false, true), 1);

        state.signal_received.store(true, Ordering::SeqCst);
        assert_eq!(state.exit_code(true, true), 1);
    }
}
