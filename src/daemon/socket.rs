use std::{
    collections::{BTreeMap, HashMap},
    os::unix::fs::{FileTypeExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use futures::{SinkExt, StreamExt};
use reaction_plugin::shutdown::ShutdownToken;
use regex::Regex;
use tokio::{fs, net::UnixListener};
use tokio_util::{
    bytes::Bytes,
    codec::{FramedRead, FramedWrite, LengthDelimitedCodec},
};
use tracing::{error, warn};

use crate::{
    concepts::{Config, Filter, Pattern, Patterns, Stream},
    daemon::{persistence::PersistenceHandle, time::TimeSource},
    protocol::{ClientRequest, ClientStatus, DaemonResponse, Order},
};

use super::filter::FilterManager;

pub type SharedState = HashMap<&'static Stream, HashMap<&'static Filter, FilterManager>>;

async fn open_socket(path: &Path) -> Result<UnixListener, String> {
    macro_rules! err_str {
        ($expression:expr) => {
            $expression.map_err(|err| err.to_string())
        };
    }
    // First create all directories to the file, private to the daemon user.
    let dir = path
        .parent()
        .ok_or(format!("socket {path:?} has no parent directory"))?;
    let mut dir_builder = fs::DirBuilder::new();
    dir_builder.recursive(true);
    dir_builder.mode(0o700);
    err_str!(dir_builder.create(dir).await)?;
    let dir_meta = err_str!(std::fs::symlink_metadata(dir))?;
    if !dir_meta.is_dir() {
        return Err(format!("socket parent {dir:?} is not a directory"));
    }
    if dir_meta.permissions().mode() & 0o022 != 0 {
        return Err(format!(
            "socket parent {dir:?} must not be writable by group or others"
        ));
    }
    // Only a stale socket may be removed: deleting a regular file here would
    // silently destroy unrelated data when the path is misconfigured.
    match fs::symlink_metadata(&path).await {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                Err(format!("socket {path:?} is a symbolic link"))
            } else if meta.is_dir() {
                Err(format!("socket {path:?} is already a directory"))
            } else if !meta.file_type().is_socket() {
                Err(format!("socket {path:?} exists and is not a socket"))
            } else {
                warn!("socket {path:?} already exists: is the daemon already running? deleting.");
                err_str!(fs::remove_file(path).await)
            }
        }
        Err(err) => err_str!(match err.kind() {
            std::io::ErrorKind::NotFound => Ok(()),
            _ => Err(err),
        }),
    }?;
    // Open socket
    let listener = err_str!(UnixListener::bind(path))?;
    let meta = err_str!(std::fs::symlink_metadata(path))?;
    if !meta.file_type().is_socket() {
        return Err(format!("socket {path:?} changed while binding"));
    }
    err_str!(std::fs::set_permissions(
        path,
        std::fs::Permissions::from_mode(0o600)
    ))?;
    Ok(listener)
}

async fn handle_trigger_order(
    stream_name: Option<String>,
    filter_name: Option<String>,
    patterns: BTreeMap<Arc<Pattern>, String>,
    shared_state: &SharedState,
    time_source: &TimeSource,
) -> DaemonResponse {
    // Check names existence
    let (stream_name, filter_name) = match (stream_name, filter_name) {
        (Some(s), Some(p)) => (s, p),
        _ => {
            return DaemonResponse::Err(
                "trigger must target a filter, e.g. `reaction trigger mystream.myfilter ...`"
                    .into(),
            );
        }
    };

    // Check patterns existence
    if patterns.is_empty() {
        return DaemonResponse::Err(
            "trigger must specify patterns, e.g. `reaction trigger ... ip=1.2.3.4`".into(),
        );
    }

    // Check stream existence
    let filters = match shared_state
        .iter()
        .find(|(stream, _)| stream_name == stream.name)
    {
        Some((_, filters)) => filters,
        None => {
            return DaemonResponse::Err(format!("stream {stream_name} doesn't exist"));
        }
    };

    // Check filter existence
    let filter_manager = match filters
        .iter()
        .find(|(filter, _)| filter_name == filter.name)
    {
        Some((_, filter)) => filter,
        None => {
            return DaemonResponse::Err(format!(
                "filter {stream_name}.{filter_name} doesn't exist"
            ));
        }
    };

    match filter_manager
        .handle_trigger(patterns, time_source.now())
        .await
    {
        Ok(()) => DaemonResponse::Ok(()),
        Err(err) => DaemonResponse::Err(err),
    }
}

/// An iterator over Filters in the SharedState that match the optional stream_name and filter_name, and that have required patterns.
fn stream_filter_iter<'a>(
    stream_name: &'a Option<String>,
    filter_name: &'a Option<String>,
    patterns: &BTreeMap<Arc<Pattern>, Regex>,
    shared_state: &SharedState,
) -> impl Iterator<Item = (&'a String, impl Iterator<Item = (String, FilterManager)>)> {
    shared_state
        .iter()
        // stream filtering
        .filter(|(stream, _)| {
            stream_name.is_none() || stream_name.clone().is_some_and(|name| name == stream.name)
        })
        .map(|(stream, filters)| {
            (
                &stream.name,
                filters
                    .iter()
                    // filter filtering
                    .filter(|(filter, _)| {
                        filter_name.is_none()
                            || filter_name.clone().is_some_and(|name| name == filter.name)
                    })
                    // pattern filtering
                    .filter(|(filter, _)| {
                        patterns
                            .iter()
                            .all(|(pattern, _)| filter.patterns.get(pattern).is_some())
                    })
                    .map(|(k, v)| (k.name.clone(), v.clone())),
            )
        })
}

async fn handle_show_or_flush_order(
    stream_name: Option<String>,
    filter_name: Option<String>,
    patterns: BTreeMap<Arc<Pattern>, Regex>,
    order: Order,
    shared_state: &SharedState,
    time_source: &TimeSource,
) -> DaemonResponse {
    let now = time_source.now();
    let mut cs = ClientStatus::new();
    for (stream, filters) in stream_filter_iter(&stream_name, &filter_name, &patterns, shared_state)
    {
        let mut inner_map = BTreeMap::new();
        for (filter, manager) in filters {
            inner_map.insert(
                filter.to_owned(),
                manager.handle_order(&patterns, order, now).await,
            );
        }
        cs.insert(stream.to_owned(), inner_map);
    }
    DaemonResponse::Order(cs)
}

fn split_stream_name(stream_filter: Option<String>) -> (Option<String>, Option<String>) {
    match stream_filter {
        Some(sf) => match sf.split_once(".") {
            Some((s, f)) => (Some(s.to_string()), Some(f.to_string())),
            None => (Some(sf), None),
        },
        None => (None, None),
    }
}

fn compute_patterns(
    patterns: Vec<(String, String)>,
    config_patterns: &Patterns,
) -> Result<BTreeMap<Arc<Pattern>, String>, String> {
    patterns
        .into_iter()
        .map(|(name, reg)| {
            // lookup pattern in config.patterns
            config_patterns
                .iter()
                // retrieve or Err
                .find(|(pattern_name, _)| &name == *pattern_name)
                .ok_or_else(|| format!("pattern '{name}' doesn't exist"))
                .map(|(_, pattern)| (pattern.clone(), reg))
        })
        .collect()
}

async fn answer_order(
    config: &'static Config,
    shared_state: &SharedState,
    persistence: &PersistenceHandle,
    options: ClientRequest,
    time_source: &TimeSource,
) -> DaemonResponse {
    // Compute options
    let (stream_name, filter_name) = split_stream_name(options.stream_filter);

    let patterns = match compute_patterns(options.patterns, &config.patterns) {
        Ok(p) => p,
        Err(err) => return DaemonResponse::Err(err),
    };

    if let Order::Trigger = options.order {
        handle_trigger_order(
            stream_name,
            filter_name,
            patterns,
            shared_state,
            time_source,
        )
        .await
    } else if let Order::Rotate = options.order {
        match persistence.rotate().await {
            Ok(()) => DaemonResponse::Ok(()),
            Err(err) => DaemonResponse::Err(err),
        }
    } else {
        let patterns = match patterns
            .into_iter()
            .map(|(pattern, reg)| match Regex::new(&reg) {
                Ok(reg) => Ok((pattern, reg)),
                Err(err) => Err(format!(
                    "pattern '{}' regex doesn't compile: {err}",
                    pattern.name
                )),
            })
            .collect::<Result<BTreeMap<Arc<Pattern>, Regex>, String>>()
        {
            Ok(p) => p,
            Err(err) => return DaemonResponse::Err(err),
        };

        handle_show_or_flush_order(
            stream_name,
            filter_name,
            patterns,
            options.order,
            shared_state,
            time_source,
        )
        .await
    }
}

macro_rules! or_return {
    ($msg:expr, $expression:expr) => {
        match $expression {
            Ok(x) => x,
            Err(err) => {
                error!("failed to answer client: {}, {}", $msg, err);
                return;
            }
        }
    };
}

pub struct Socket {
    path: PathBuf,
    socket: UnixListener,
}

impl Socket {
    pub async fn open(socket: PathBuf) -> Result<Self, String> {
        Ok(Socket {
            socket: open_socket(&socket)
                .await
                .map_err(|err| format!("while creating communication socket: {err}"))?,
            path: socket,
        })
    }

    #[allow(unsafe_code)]
    pub fn manager(
        self,
        config: &'static Config,
        shared_state: SharedState,
        time_source: TimeSource,
        shutdown: ShutdownToken,
        persistence: PersistenceHandle,
    ) {
        tokio::spawn(async move {
            let shared_state = Arc::new(shared_state);
            let allowed_uid = unsafe { nix::libc::geteuid() };
            loop {
                tokio::select! {
                    _ = shutdown.wait() => break,
                    try_conn = self.socket.accept() => {
                        match try_conn {
                            Ok((conn, _)) => {
                                let peer_uid = match conn.peer_cred() {
                                    Ok(cred) => cred.uid(),
                                    Err(err) => {
                                        error!("failed to get peer credentials: {err}");
                                        continue;
                                    }
                                };
                                if peer_uid != 0 && peer_uid != allowed_uid {
                                    warn!("refusing socket connection from uid {peer_uid}");
                                    continue;
                                }
                                let shared_state = Arc::clone(&shared_state);
                                let time_source = time_source.clone();
                                let persistence = persistence.clone();
                                tokio::spawn(async move {
                                    let (read, write) = conn.into_split();
                                    // The 64 KiB limit applies to untrusted requests only.
                                    // Responses (e.g. `show`) can legitimately be much
                                    // larger, so the write side keeps the codec default.
                                    let mut read = FramedRead::new(
                                        read,
                                        LengthDelimitedCodec::builder()
                                            .max_frame_length(64 * 1024)
                                            .new_codec(),
                                    );
                                    let mut write =
                                        FramedWrite::new(write, LengthDelimitedCodec::new());
                                    let answer = async {
                                        let received = or_return!(
                                            "while reading request",
                                            tokio::time::timeout(
                                                Duration::from_secs(5),
                                                read.next()
                                            ).await
                                        );
                                        let encoded_request = match received {
                                            Some(r) => or_return!("while reading request", r),
                                            None => {
                                                error!("failed to answer client: client sent no request");
                                                return;
                                            }
                                        };
                                        let request = or_return!(
                                            "failed to decode request",
                                            serde_json::from_slice(&encoded_request)
                                        );
                                        let response = answer_order(
                                            config,
                                            &shared_state,
                                            &persistence,
                                            request,
                                            &time_source,
                                        ).await;
                                        let encoded_response = or_return!(
                                            "failed to serialize response",
                                            serde_json::to_string::<DaemonResponse>(&response)
                                        );
                                        or_return!(
                                            "failed to send response:",
                                            write.send(Bytes::from(encoded_response)).await
                                        );
                                    };
                                    if tokio::time::timeout(Duration::from_secs(60), answer)
                                        .await
                                        .is_err()
                                    {
                                        error!("failed to answer client: request timed out");
                                    }
                                });
                            }
                            Err(err) => error!("failed to open connection from cli: {err}"),
                        }
                    }
                }
            }

            if let Err(err) = fs::remove_file(self.path).await {
                error!("failed to remove socket: {}", err);
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, BTreeSet, HashMap},
        path::PathBuf,
        sync::Arc,
    };

    use assert_fs::TempDir;
    use reaction_plugin::shutdown::ShutdownController;
    use regex::Regex;
    use tokio::fs::File;
    use treedb::time::now;

    use crate::{
        concepts::{Filter, Pattern, Patterns, Stream},
        daemon::{
            action::{ActionSchedulerHandle, spawn_action_scheduler},
            filter::FilterManager,
            persistence::spawn_persistence_actor,
            time::{TimeSource, Timer},
        },
        tests::TempDatabase,
    };

    use super::{
        SharedState, compute_patterns, open_socket, split_stream_name, stream_filter_iter,
    };

    #[tokio::test]
    async fn open_socket_empty_dir() {
        let tmp_dir = TempDir::new().unwrap();
        let path = tmp_dir.join("socket.sock");
        std::fs::create_dir(&path).unwrap();
        let res = open_socket(&path).await;
        assert_eq!(
            res.err(),
            Some(format!("socket {path:?} is already a directory"))
        );
    }

    #[tokio::test]
    async fn open_socket_in_empty_dir() {
        let tmp_dir = TempDir::new().unwrap();
        let path = tmp_dir.join("socket.sock");
        let res = open_socket(&path).await;
        assert!(res.is_ok());
        assert!(path.try_exists().is_ok_and(|b| b));
    }

    #[tokio::test]
    async fn open_socket_in_creatable_dir() {
        let tmp_dir = TempDir::new().unwrap();
        let path = tmp_dir.join("subdir").join("subsubdir").join("socket.sock");
        let res = open_socket(&path).await;
        assert!(res.is_ok());
        assert!(path.try_exists().is_ok_and(|b| b));
    }

    #[tokio::test]
    async fn open_socket_in_noncreatable_dir() {
        // skip this test if we're root, as we may have the rights
        // to create this directory
        #[allow(unsafe_code)]
        let euid = unsafe { nix::libc::geteuid() };
        if euid != 0 {
            let path = PathBuf::from("/zblerg/zblorg/zblurg/socket.sock");
            let res = open_socket(&path).await;
            assert!(res.is_err());
            assert!(path.try_exists().is_ok_and(|b| !b));
        }
    }

    #[tokio::test]
    async fn open_socket_in_world_writable_parent() {
        let tmp_dir = TempDir::new().unwrap();
        let world = tmp_dir.join("world");
        std::fs::create_dir(&world).unwrap();
        std::fs::set_permissions(&world, std::os::unix::fs::PermissionsExt::from_mode(0o777))
            .unwrap();
        let res = open_socket(&world.join("socket.sock")).await;
        assert!(
            res.err()
                .is_some_and(|err| err.contains("must not be writable by group or others"))
        );
    }

    #[tokio::test]
    async fn open_socket_on_replacable_file() {
        let tmp_dir = TempDir::new().unwrap();
        let path = tmp_dir.join("socket.sock");
        File::create(&path).await.unwrap();
        // A regular file must not be silently deleted, even if it has the
        // requested socket path.
        let res = open_socket(&path).await;
        assert_eq!(
            res.err(),
            Some(format!("socket {path:?} exists and is not a socket"))
        );
        assert!(path.try_exists().is_ok_and(|b| b));
    }

    #[test]
    fn split_stream_name_test() {
        assert_eq!(split_stream_name(None), (None, None));
        assert_eq!(
            split_stream_name(Some("abcde".into())),
            (Some("abcde".into()), None)
        );
        assert_eq!(
            split_stream_name(Some("a.b".into())),
            (Some("a".into()), Some("b".into()))
        );
        assert_eq!(
            split_stream_name(Some("abcde.abc".into())),
            (Some("abcde".into()), Some("abc".into()))
        );
    }

    fn sample_patterns() -> Patterns {
        Patterns::from([
            (
                "boubou".into(),
                Pattern {
                    name: "boubou".into(),
                    regex: "abcd[efg]".into(),
                    ..Default::default()
                }
                .into(),
            ),
            (
                "bibi".into(),
                Pattern {
                    name: "bibi".into(),
                    regex: "abcde[fgh]".into(),
                    ..Default::default()
                }
                .into(),
            ),
            (
                "baba".into(),
                Pattern {
                    name: "baba".into(),
                    regex: "ba(ba)+".into(),
                    ..Default::default()
                }
                .into(),
            ),
        ])
    }

    #[test]
    fn compute_patterns_test() {
        let config_patterns = sample_patterns();
        assert_eq!(
            compute_patterns(vec![("baba".into(), "one".into())], &config_patterns),
            Ok(BTreeMap::from([(
                config_patterns["baba"].to_owned(),
                "one".to_string()
            )])),
        );
        assert_eq!(
            compute_patterns(
                vec![("baba".into(), "one".into()), ("bibi".into(), "two".into())],
                &config_patterns,
            ),
            Ok(BTreeMap::from([
                (config_patterns["baba"].to_owned(), "one".to_string()),
                (config_patterns["bibi"].to_owned(), "two".into())
            ])),
        );
        assert_eq!(
            compute_patterns(
                vec![
                    ("baba".into(), "one".into()),
                    ("boubou".into(), "two".into()),
                    ("bibi".into(), "three".into())
                ],
                &config_patterns,
            ),
            Ok(BTreeMap::from([
                (config_patterns["baba"].to_owned(), "one".to_string()),
                (config_patterns["boubou"].to_owned(), "two".into()),
                (config_patterns["bibi"].to_owned(), "three".into())
            ])),
        );

        assert!(compute_patterns(vec![("bobo".into(), "one".into())], &config_patterns).is_err());
        assert!(
            compute_patterns(
                vec![("baba".into(), "one".into()), ("bobo".into(), "two".into())],
                &config_patterns
            )
            .is_err()
        );
    }

    fn extract_patterns(patterns: &Patterns, names: &[&str]) -> Arc<BTreeSet<Arc<Pattern>>> {
        Arc::new(
            patterns
                .iter()
                .filter(|(name, _)| names.contains(&name.as_str()))
                .map(|(_, v)| v.clone())
                .collect(),
        )
    }
    fn extract_patterns_map(patterns: &Patterns, names: &[&str]) -> BTreeMap<Arc<Pattern>, Regex> {
        patterns
            .iter()
            .filter(|(name, _)| names.contains(&name.as_str()))
            .map(|(_, pat)| (pat.clone(), Regex::new("").unwrap()))
            .collect()
    }
    fn extract_iter<'a>(
        iter: impl Iterator<Item = (&'a String, impl Iterator<Item = (String, FilterManager)>)>,
    ) -> Vec<(String, Vec<String>)> {
        let mut vec: Vec<_> = iter
            .map(|(k, v)| {
                (k.clone(), {
                    let mut vec: Vec<_> = v.map(|(k, _)| k).collect();
                    vec.sort();
                    vec
                })
            })
            .collect();
        vec.sort();
        vec
    }

    async fn sample_state() -> SharedState {
        let db = TempDatabase::default().await;
        let persistence = spawn_persistence_actor(db.into_inner()).unwrap();
        let scheduler = spawn_action_scheduler(
            None,
            TimeSource::production(),
            Timer::production(),
            BTreeMap::new(),
        );
        let patterns = sample_patterns();

        let filter1: &'static Filter = Box::leak(Box::new(Filter {
            name: "filter1".into(),
            patterns: extract_patterns(&patterns, &["baba"]),
            ..Default::default()
        }));
        let filter2: &'static Filter = Box::leak(Box::new(Filter {
            name: "filter2".into(),
            patterns: extract_patterns(&patterns, &["bibi"]),
            ..Default::default()
        }));
        let filter3: &'static Filter = Box::leak(Box::new(Filter {
            name: "filter3".into(),
            patterns: extract_patterns(&patterns, &["boubou", "baba"]),
            ..Default::default()
        }));
        let filter4: &'static Filter = Box::leak(Box::new(Filter {
            name: "filter4".into(),
            patterns: extract_patterns(&patterns, &["bibi", "baba"]),
            ..Default::default()
        }));

        let stream1: &'static Stream = Box::leak(Box::new(Stream {
            name: "stream1".into(),
            ..Default::default()
        }));
        let stream2: &'static Stream = Box::leak(Box::new(Stream {
            name: "stream2".into(),
            ..Default::default()
        }));

        async fn pair(
            persistence: &crate::daemon::persistence::PersistenceHandle,
            scheduler: &ActionSchedulerHandle,
            filter: &'static Filter,
        ) -> (&'static Filter, FilterManager) {
            (
                filter,
                FilterManager::new(
                    filter,
                    persistence,
                    scheduler,
                    TimeSource::production(),
                    ShutdownController::new().token(),
                    now(),
                )
                .await
                .unwrap(),
            )
        }

        HashMap::from([
            (
                stream1,
                HashMap::from([
                    pair(&persistence, &scheduler, filter1).await,
                    pair(&persistence, &scheduler, filter2).await,
                ]),
            ),
            (
                stream2,
                HashMap::from([
                    pair(&persistence, &scheduler, filter3).await,
                    pair(&persistence, &scheduler, filter4).await,
                ]),
            ),
        ])
    }

    #[tokio::test]
    async fn stream_filter_iter_stream0_boubou() {
        let state = sample_state().await;
        let patterns = sample_patterns();

        assert_eq!(
            extract_iter(stream_filter_iter(
                &Some("stream0".into()),
                &None,
                &extract_patterns_map(&patterns, &["boubou"]),
                &state,
            )),
            vec![]
        );
    }

    #[tokio::test]
    async fn stream_filter_iter_stream1_boubou() {
        let state = sample_state().await;
        let patterns = sample_patterns();

        assert_eq!(
            extract_iter(stream_filter_iter(
                &Some("stream1".into()),
                &None,
                &extract_patterns_map(&patterns, &["boubou"]),
                &state,
            )),
            vec![("stream1".into(), vec![])]
        );
    }

    #[tokio::test]
    async fn stream_filter_iter_stream1_baba() {
        let state = sample_state().await;
        let patterns = sample_patterns();

        assert_eq!(
            extract_iter(stream_filter_iter(
                &Some("stream1".into()),
                &None,
                &extract_patterns_map(&patterns, &["baba"]),
                &state,
            )),
            vec![("stream1".into(), vec!["filter1".into()])]
        );
    }

    #[tokio::test]
    async fn stream_filter_iter_stream1_bibi() {
        let state = sample_state().await;
        let patterns = sample_patterns();

        assert_eq!(
            extract_iter(stream_filter_iter(
                &Some("stream1".into()),
                &None,
                &extract_patterns_map(&patterns, &["bibi"]),
                &state,
            )),
            vec![("stream1".into(), vec!["filter2".into()])]
        );
    }

    #[tokio::test]
    async fn stream_filter_iter_stream1_filter1_bibi() {
        let state = sample_state().await;
        let patterns = sample_patterns();

        assert_eq!(
            extract_iter(stream_filter_iter(
                &Some("stream1".into()),
                &Some("filter1".into()),
                &extract_patterns_map(&patterns, &["bibi"]),
                &state,
            )),
            vec![("stream1".into(), vec![])]
        );
    }

    #[tokio::test]
    async fn stream_filter_iter_stream1_filter1_baba() {
        let state = sample_state().await;
        let patterns = sample_patterns();

        assert_eq!(
            extract_iter(stream_filter_iter(
                &Some("stream1".into()),
                &Some("filter1".into()),
                &extract_patterns_map(&patterns, &["baba"]),
                &state,
            )),
            vec![("stream1".into(), vec!["filter1".into()])]
        );
    }

    #[tokio::test]
    async fn stream_filter_iter_nostream_nopattern() {
        let state = sample_state().await;
        let patterns = sample_patterns();

        assert_eq!(
            extract_iter(stream_filter_iter(
                &None,
                &None,
                &extract_patterns_map(&patterns, &[]),
                &state,
            )),
            vec![
                ("stream1".into(), vec!["filter1".into(), "filter2".into()]),
                ("stream2".into(), vec!["filter3".into(), "filter4".into()])
            ]
        );
    }

    #[tokio::test]
    async fn stream_filter_iter_nostream_baba() {
        let state = sample_state().await;
        let patterns = sample_patterns();

        assert_eq!(
            extract_iter(stream_filter_iter(
                &None,
                &None,
                &extract_patterns_map(&patterns, &["baba"]),
                &state,
            )),
            vec![
                ("stream1".into(), vec!["filter1".into()]),
                ("stream2".into(), vec!["filter3".into(), "filter4".into()])
            ]
        );
    }

    #[tokio::test]
    async fn stream_filter_iter_nostream_boubou() {
        let state = sample_state().await;
        let patterns = sample_patterns();

        assert_eq!(
            extract_iter(stream_filter_iter(
                &None,
                &None,
                &extract_patterns_map(&patterns, &["boubou"]),
                &state,
            )),
            vec![
                ("stream1".into(), vec![]),
                ("stream2".into(), vec!["filter3".into()])
            ]
        );
    }
}
