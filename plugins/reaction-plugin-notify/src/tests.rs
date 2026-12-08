use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, UNIX_EPOCH},
};

use chrono::{DateTime, Utc};
use reaction_plugin::shutdown::ShutdownController;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Mutex, oneshot},
    time::sleep,
};

use crate::{
    config::{ActionSettings, Config},
    dispatch::{DispatchHub, Dispatcher},
    event::MergeScope,
    manager::{IngestEvent, Manager, ingest_channel},
    store::Store,
};

#[derive(Debug, Clone)]
struct MockRequest {
    body: serde_json::Value,
}

struct MockHttp {
    addr: std::net::SocketAddr,
    requests: Arc<Mutex<Vec<MockRequest>>>,
    stop: Option<oneshot::Sender<()>>,
}

impl MockHttp {
    async fn start(responses: Vec<u16>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let mut queue: VecDeque<u16> = responses.into();
        let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
        let requests_task = requests.clone();

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut stop_rx => break,
                    accepted = listener.accept() => {
                        let (mut socket, _) = accepted.expect("accept");
                        if let Some(request) = read_request(&mut socket).await {
                            requests_task.lock().await.push(request);
                        }
                        let status = queue.pop_front().unwrap_or(200);
                        let response = format!(
                            "HTTP/1.1 {status} Mock\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        );
                        let _ = socket.write_all(response.as_bytes()).await;
                    }
                }
            }
        });

        Self {
            addr,
            requests,
            stop: Some(stop_tx),
        }
    }

    fn url(&self) -> String {
        format!("http://{}/hook", self.addr)
    }

    async fn requests(&self) -> Vec<MockRequest> {
        self.requests.lock().await.clone()
    }
}

impl Drop for MockHttp {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
}

use std::collections::VecDeque;

async fn read_request(socket: &mut TcpStream) -> Option<MockRequest> {
    let mut data = Vec::new();
    let mut buffer = [0u8; 4096];
    let header_end;
    loop {
        let count = socket.read(&mut buffer).await.ok()?;
        if count == 0 {
            return None;
        }
        data.extend_from_slice(&buffer[..count]);
        if let Some(position) = data.windows(4).position(|window| window == b"\r\n\r\n") {
            header_end = position + 4;
            break;
        }
    }
    let headers = String::from_utf8_lossy(&data[..header_end]);
    let length = headers
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())
                .flatten()
        })
        .unwrap_or(0);
    while data.len() < header_end + length {
        let count = socket.read(&mut buffer).await.ok()?;
        if count == 0 {
            break;
        }
        data.extend_from_slice(&buffer[..count]);
    }
    let body = &data[header_end..data.len().min(header_end + length)];
    let json = serde_json::from_slice(body).unwrap_or(serde_json::Value::Null);
    Some(MockRequest { body: json })
}

fn config_json(url: &str, merge_window: &str, retry: u32, retry_delay: &str) -> Config {
    Config::parse(vec![
        serde_json::json!({
            "merge_window": merge_window,
            "receivers": {
                "web": {
                    "type": "webhook",
                    "url": url,
                    "timeout": "1s",
                    "retry": retry,
                    "retry_delay": retry_delay,
                    "max_retry_delay": "100ms",
                }
            }
        })
        .into(),
    ])
    .expect("parse config")
}

fn settings(merge_window: Duration) -> ActionSettings {
    ActionSettings {
        receivers: vec!["web".into()],
        key_patterns: vec!["ip".into()],
        merge_scope: MergeScope::Stream,
        merge_window,
        title: Some("reaction: <stream> alert".into()),
        message: None,
    }
}

fn event(ip: &str, source: &str, settings: ActionSettings) -> IngestEvent {
    let mut values = BTreeMap::new();
    values.insert("ip".into(), ip.into());
    IngestEvent {
        values,
        source: source.into(),
        stream: "ssh".into(),
        filter: "failedlogin".into(),
        action: "alert".into(),
        trigger_time: DateTime::<Utc>::from(UNIX_EPOCH + Duration::from_secs(1_700_000_000)),
        received_at: Utc::now(),
        settings,
    }
}

struct Runtime {
    shutdown: ShutdownController,
    tx: tokio::sync::mpsc::Sender<IngestEvent>,
    store: Arc<Mutex<Store>>,
}

fn spawn_runtime(config: Config, directory: &std::path::Path) -> Runtime {
    let shutdown = ShutdownController::new();
    let config = Arc::new(config);
    let store = Arc::new(Mutex::new(Store::open(directory).expect("open store")));
    let (hub, queues) = DispatchHub::new(&config.receivers);
    Dispatcher::spawn_all(
        config.clone(),
        store.clone(),
        hub.clone(),
        queues,
        shutdown.clone(),
    );
    let (tx, rx) = ingest_channel();
    Manager::spawn(config, store.clone(), hub, rx, shutdown.token());
    Runtime {
        shutdown,
        tx,
        store,
    }
}

async fn wait_for_requests(mock: &MockHttp, expected: usize) -> Vec<MockRequest> {
    for _ in 0..100 {
        let requests = mock.requests().await;
        if requests.len() >= expected {
            return requests;
        }
        sleep(Duration::from_millis(20)).await;
    }
    mock.requests().await
}

#[tokio::test]
async fn zero_window_sends_immediately_and_merges_sources() {
    let mock = MockHttp::start(vec![200]).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let runtime = spawn_runtime(config_json(&mock.url(), "0s", 3, "10ms"), dir.path());
    let settings = settings(Duration::ZERO);
    runtime
        .tx
        .send(event(
            "192.0.2.10",
            "ssh.failedlogin.alert",
            settings.clone(),
        ))
        .await
        .expect("send");
    runtime
        .tx
        .send(event("192.0.2.10", "ssh.other.alert", settings))
        .await
        .expect("send");

    let requests = wait_for_requests(&mock, 1).await;
    assert_eq!(requests.len(), 1);
    let body = &requests[0].body;
    assert_eq!(body["count"], 2);
    assert_eq!(body["title"], "reaction: ssh alert");
    assert_eq!(body["key"]["ip"], "192.0.2.10");
    assert!(body["sources"].as_array().expect("sources").len() >= 2);

    runtime.shutdown.ask_shutdown();
    sleep(Duration::from_millis(100)).await;
}

#[tokio::test]
async fn merge_window_combines_events_into_one_notification() {
    let mock = MockHttp::start(vec![200]).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let runtime = spawn_runtime(config_json(&mock.url(), "100ms", 3, "10ms"), dir.path());
    let settings = settings(Duration::from_millis(100));
    runtime
        .tx
        .send(event("192.0.2.20", "ssh.f.a", settings.clone()))
        .await
        .expect("send");
    runtime
        .tx
        .send(event("192.0.2.20", "ssh.f.b", settings))
        .await
        .expect("send");

    let requests = wait_for_requests(&mock, 1).await;
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].body["count"], 2);

    sleep(Duration::from_millis(250)).await;
    assert_eq!(mock.requests().await.len(), 1);

    runtime.shutdown.ask_shutdown();
    sleep(Duration::from_millis(100)).await;
}

#[tokio::test]
async fn ignored_cidr_events_are_not_sent() {
    let mock = MockHttp::start(vec![200]).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let mut config = config_json(&mock.url(), "0s", 3, "10ms");
    config.ignore = crate::config::Config::parse(vec![
        serde_json::json!({
            "ignore": [{"cidr": {"ip": ["192.0.2.0/24"]}}]
        })
        .into(),
    ])
    .expect("parse ignore")
    .ignore;
    let runtime = spawn_runtime(config, dir.path());

    runtime
        .tx
        .send(event("192.0.2.30", "ssh.f.a", settings(Duration::ZERO)))
        .await
        .expect("send");
    sleep(Duration::from_millis(300)).await;
    assert!(mock.requests().await.is_empty());

    runtime.shutdown.ask_shutdown();
    sleep(Duration::from_millis(100)).await;
}

#[tokio::test]
async fn zero_retry_keeps_retrying_until_success() {
    let mock = MockHttp::start(vec![500, 500, 200]).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let runtime = spawn_runtime(config_json(&mock.url(), "0s", 0, "10ms"), dir.path());

    runtime
        .tx
        .send(event("192.0.2.40", "ssh.f.a", settings(Duration::ZERO)))
        .await
        .expect("send");

    let requests = wait_for_requests(&mock, 3).await;
    assert_eq!(requests.len(), 3);
    assert_eq!(runtime.store.lock().await.deliveries().count(), 0);

    runtime.shutdown.ask_shutdown();
    sleep(Duration::from_millis(100)).await;
}
