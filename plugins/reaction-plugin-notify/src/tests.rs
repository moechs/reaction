use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, UNIX_EPOCH},
};

use chrono::{DateTime, Utc};
use reaction_plugin::shutdown::ShutdownController;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::{Mutex, oneshot},
    time::sleep,
};

use crate::{
    config::{ActionSettings, Config},
    dispatch::{DispatchHub, Dispatcher},
    event::{MergeScope, event_key},
    manager::{IngestEvent, Manager, ingest_channel},
    store::{Delivery, Store},
};

#[derive(Debug, Clone)]
struct MockRequest {
    path: String,
    user_agent: Option<String>,
    body: serde_json::Value,
}

struct MockHttp {
    addr: SocketAddr,
    requests: Arc<Mutex<Vec<MockRequest>>>,
    max_concurrent: Arc<AtomicUsize>,
    stop: Option<oneshot::Sender<()>>,
}

#[derive(Clone)]
struct MockResponse {
    status: u16,
    body: String,
}

impl MockResponse {
    fn status(status: u16) -> Self {
        Self {
            status,
            body: String::new(),
        }
    }

    fn json(status: u16, body: serde_json::Value) -> Self {
        Self {
            status,
            body: body.to_string(),
        }
    }
}

impl MockHttp {
    async fn start(responses: Vec<u16>) -> Self {
        Self::start_with(responses, Duration::ZERO).await
    }

    async fn start_with(responses: Vec<u16>, delay: Duration) -> Self {
        Self::spawn(
            responses.into_iter().map(MockResponse::status).collect(),
            delay,
        )
        .await
    }

    async fn start_json(responses: Vec<(u16, serde_json::Value)>, delay: Duration) -> Self {
        Self::spawn(
            responses
                .into_iter()
                .map(|(status, body)| MockResponse::json(status, body))
                .collect(),
            delay,
        )
        .await
    }

    async fn spawn(responses: Vec<MockResponse>, delay: Duration) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let max_concurrent = Arc::new(AtomicUsize::new(0));
        let queue = Arc::new(Mutex::new(VecDeque::from(responses)));
        let (stop_tx, mut stop_rx) = oneshot::channel::<()>();

        let requests_task = requests.clone();
        let max_task = max_concurrent.clone();
        tokio::spawn(async move {
            let current = Arc::new(AtomicUsize::new(0));
            loop {
                tokio::select! {
                    biased;
                    _ = &mut stop_rx => break,
                    accepted = listener.accept() => {
                        let Ok((mut socket, _)) = accepted else { continue };
                        let requests = requests_task.clone();
                        let queue = queue.clone();
                        let max_task = max_task.clone();
                        let current = current.clone();
                        tokio::spawn(async move {
                            let active = current.fetch_add(1, Ordering::SeqCst) + 1;
                            max_task.fetch_max(active, Ordering::SeqCst);
                            if let Some(request) = read_request(&mut socket).await {
                                requests.lock().await.push(request);
                            }
                            if !delay.is_zero() {
                                sleep(delay).await;
                            }
                            let response = queue
                                .lock()
                                .await
                                .pop_front()
                                .unwrap_or_else(|| MockResponse::status(200));
                            let head = format!(
                                "HTTP/1.1 {} Mock\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                response.status,
                                response.body.len()
                            );
                            let _ = socket.write_all(head.as_bytes()).await;
                            let _ = socket.write_all(response.body.as_bytes()).await;
                            current.fetch_sub(1, Ordering::SeqCst);
                        });
                    }
                }
            }
        });

        Self {
            addr,
            requests,
            max_concurrent,
            stop: Some(stop_tx),
        }
    }

    fn url(&self) -> String {
        format!("http://{}/hook", self.addr)
    }

    fn root_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    async fn requests(&self) -> Vec<MockRequest> {
        self.requests.lock().await.clone()
    }

    fn max_concurrent(&self) -> usize {
        self.max_concurrent.load(Ordering::SeqCst)
    }
}

impl Drop for MockHttp {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
}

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
    let path = headers
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .unwrap_or_default()
        .to_string();
    let length = headers
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())
                .flatten()
        })
        .unwrap_or(0);
    let user_agent = headers.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("user-agent")
            .then(|| value.trim().to_string())
    });
    while data.len() < header_end + length {
        let count = socket.read(&mut buffer).await.ok()?;
        if count == 0 {
            break;
        }
        data.extend_from_slice(&buffer[..count]);
    }
    let body = &data[header_end..data.len().min(header_end + length)];
    let json = serde_json::from_slice(body).unwrap_or(serde_json::Value::Null);
    Some(MockRequest {
        path,
        user_agent,
        body: json,
    })
}

struct MockSmtp {
    addr: SocketAddr,
    messages: Arc<Mutex<Vec<String>>>,
    stop: Option<oneshot::Sender<()>>,
}

impl MockSmtp {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let messages = Arc::new(Mutex::new(Vec::new()));
        let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
        let store = messages.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = &mut stop_rx => break,
                    accepted = listener.accept() => {
                        let Ok((socket, _)) = accepted else { continue };
                        let store = store.clone();
                        tokio::spawn(async move { serve_smtp(socket, store).await });
                    }
                }
            }
        });
        Self {
            addr,
            messages,
            stop: Some(stop_tx),
        }
    }

    async fn messages(&self) -> Vec<String> {
        self.messages.lock().await.clone()
    }
}

impl Drop for MockSmtp {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
}

async fn serve_smtp(socket: TcpStream, messages: Arc<Mutex<Vec<String>>>) {
    let (read, mut write) = socket.into_split();
    let mut reader = BufReader::new(read);
    let _ = write.write_all(b"220 mock ESMTP\r\n").await;
    let mut line = String::new();
    loop {
        line.clear();
        if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
            break;
        }
        let upper = line.trim_end().to_ascii_uppercase();
        if upper.starts_with("EHLO") || upper.starts_with("HELO") {
            let _ = write
                .write_all(b"250-mock\r\n250-AUTH LOGIN\r\n250 HELP\r\n")
                .await;
        } else if upper.starts_with("AUTH LOGIN") {
            let _ = write.write_all(b"334 VXNlcm5hbWU6\r\n").await;
            line.clear();
            let _ = reader.read_line(&mut line).await;
            let _ = write.write_all(b"334 UGFzc3dvcmQ6\r\n").await;
            line.clear();
            let _ = reader.read_line(&mut line).await;
            let _ = write.write_all(b"235 Authentication successful\r\n").await;
        } else if upper.starts_with("MAIL FROM") || upper.starts_with("RCPT TO") {
            let _ = write.write_all(b"250 OK\r\n").await;
        } else if upper.starts_with("DATA") {
            let _ = write
                .write_all(b"354 End data with <CR><LF>.<CR><LF>\r\n")
                .await;
            let mut body = String::new();
            loop {
                line.clear();
                if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                    break;
                }
                if line == ".\r\n" {
                    break;
                }
                body.push_str(&line);
            }
            messages.lock().await.push(body);
            let _ = write.write_all(b"250 OK\r\n").await;
        } else if upper.starts_with("QUIT") {
            let _ = write.write_all(b"221 Bye\r\n").await;
            break;
        } else {
            let _ = write.write_all(b"250 OK\r\n").await;
        }
    }
}

fn parse_config(value: serde_json::Value) -> Config {
    Config::parse(vec![value.into()]).expect("parse config")
}

fn webhook_config(url: &str) -> serde_json::Value {
    serde_json::json!({
        "merge_window": "0s",
        "receivers": {
            "web": {
                "type": "webhook",
                "url": url,
                "timeout": "1s",
                "retry": 3,
                "retry_delay": "10ms",
                "max_retry_delay": "100ms",
            }
        }
    })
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
    let trigger_time = DateTime::<Utc>::from(UNIX_EPOCH + Duration::from_secs(1_700_000_000));
    let source = source.to_string();
    IngestEvent {
        event_key: event_key(&source, &values, &trigger_time),
        values,
        source,
        stream: "ssh".into(),
        filter: "failedlogin".into(),
        action: "alert".into(),
        trigger_time,
        received_at: Utc::now(),
        settings,
    }
}

struct Runtime {
    shutdown: ShutdownController,
    tx: tokio::sync::mpsc::Sender<IngestEvent>,
    store: Arc<Mutex<Store>>,
}

impl Runtime {
    async fn stop(&self) {
        self.shutdown.ask_shutdown();
        sleep(Duration::from_millis(100)).await;
    }
}

fn spawn_runtime(config: Config, directory: &std::path::Path) -> Runtime {
    let shutdown = ShutdownController::new();
    let config = Arc::new(config);
    let dedup_window = config.dedup_window;
    let store = Arc::new(Mutex::new(
        Store::open(directory, dedup_window).expect("open store"),
    ));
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
async fn zero_window_sends_without_waiting_for_more_events() {
    let mock = MockHttp::start(vec![200]).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let runtime = spawn_runtime(parse_config(webhook_config(&mock.url())), dir.path());

    runtime
        .tx
        .send(event(
            "192.0.2.10",
            "ssh.failedlogin.alert",
            settings(Duration::ZERO),
        ))
        .await
        .expect("send");

    let requests = wait_for_requests(&mock, 1).await;
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].body["count"], 1);
    assert_eq!(requests[0].body["title"], "reaction: ssh alert");
    assert_eq!(requests[0].body["key"]["ip"], "192.0.2.10");

    runtime.stop().await;
}

#[tokio::test]
async fn merge_window_combines_events_into_one_notification() {
    let mock = MockHttp::start(vec![200]).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let mut config = webhook_config(&mock.url());
    config["merge_window"] = serde_json::json!("100ms");
    let runtime = spawn_runtime(parse_config(config), dir.path());
    let settings = settings(Duration::from_millis(100));

    runtime
        .tx
        .send(event("192.0.2.20", "ssh.f.a", settings.clone()))
        .await
        .expect("send");
    runtime
        .tx
        .send(event("192.0.2.20", "ssh.f.b", settings.clone()))
        .await
        .expect("send");
    runtime
        .tx
        .send(event("192.0.2.20", "ssh.f.b", settings))
        .await
        .expect("send replay inside merge window");

    let requests = wait_for_requests(&mock, 1).await;
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].body["count"], 2);
    assert_eq!(
        requests[0].body["sources"]
            .as_array()
            .expect("sources")
            .len(),
        2
    );

    sleep(Duration::from_millis(250)).await;
    assert_eq!(mock.requests().await.len(), 1);

    runtime.stop().await;
}

#[tokio::test]
async fn replayed_exec_after_restart_is_not_delivered_twice() {
    let mock = MockHttp::start(vec![200, 200]).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let config = parse_config(serde_json::json!({
        "merge_window": "0s",
        "receivers": {
            "web": {
                "type": "webhook",
                "url": mock.url(),
                "timeout": "2s",
                "retry": 0,
            }
        }
    }));
    let settings = settings(Duration::ZERO);
    let source = "ssh.failedlogin.alert";

    let runtime = spawn_runtime(config.clone(), dir.path());
    runtime
        .tx
        .send(event("192.0.2.30", source, settings.clone()))
        .await
        .expect("send");
    let requests = wait_for_requests(&mock, 1).await;
    assert_eq!(requests.len(), 1);
    runtime.stop().await;

    let runtime = spawn_runtime(config, dir.path());
    runtime
        .tx
        .send(event("192.0.2.30", source, settings))
        .await
        .expect("send replay");
    sleep(Duration::from_millis(250)).await;
    assert_eq!(mock.requests().await.len(), 1);
    runtime.stop().await;
}

#[tokio::test]
async fn all_receivers_receive_the_same_event() {
    let mock = MockHttp::start(vec![200, 200]).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let config = parse_config(serde_json::json!({
        "merge_window": "0s",
        "receivers": {
            "audit": {
                "type": "webhook",
                "url": mock.url(),
                "retry": 0,
            },
            "web": {
                "type": "webhook",
                "url": mock.url(),
                "retry": 0,
            }
        }
    }));
    let runtime = spawn_runtime(config, dir.path());
    let mut settings = settings(Duration::ZERO);
    settings.receivers = vec!["audit".into(), "web".into()];

    runtime
        .tx
        .send(event("192.0.2.31", "ssh.failedlogin.alert", settings))
        .await
        .expect("send");

    let requests = wait_for_requests(&mock, 2).await;
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].body["event_id"], requests[1].body["event_id"]);
    runtime.stop().await;
}

#[tokio::test]
async fn dedup_window_expiry_allows_a_new_delivery_after_restart() {
    let mock = MockHttp::start(vec![200, 200]).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let config = parse_config(serde_json::json!({
        "merge_window": "0s",
        "dedup_window": "1s",
        "receivers": {
            "web": {
                "type": "webhook",
                "url": mock.url(),
                "retry": 0,
            }
        }
    }));
    let settings = settings(Duration::ZERO);
    let source = "ssh.failedlogin.alert";

    let runtime = spawn_runtime(config.clone(), dir.path());
    runtime
        .tx
        .send(event("192.0.2.32", source, settings.clone()))
        .await
        .expect("send");
    assert_eq!(wait_for_requests(&mock, 1).await.len(), 1);
    runtime.stop().await;

    sleep(Duration::from_millis(1100)).await;
    let runtime = spawn_runtime(config, dir.path());
    runtime
        .tx
        .send(event("192.0.2.32", source, settings))
        .await
        .expect("send after expiry");
    assert_eq!(wait_for_requests(&mock, 2).await.len(), 2);
    runtime.stop().await;
}

#[tokio::test]
async fn ignored_cidr_events_are_not_sent() {
    let mock = MockHttp::start(vec![200]).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let config = parse_config(serde_json::json!({
        "merge_window": "0s",
        "ignore": [{"cidr": {"ip": ["192.0.2.0/24"]}}],
        "receivers": {
            "web": {"type": "webhook", "url": mock.url(), "timeout": "1s"}
        }
    }));
    let runtime = spawn_runtime(config, dir.path());

    runtime
        .tx
        .send(event("192.0.2.30", "ssh.f.a", settings(Duration::ZERO)))
        .await
        .expect("send");
    sleep(Duration::from_millis(300)).await;
    assert!(mock.requests().await.is_empty());

    runtime.stop().await;
}

#[tokio::test]
async fn ignored_cidr_matches_masked_pattern_values() {
    let mock = MockHttp::start(vec![200]).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let config = parse_config(serde_json::json!({
        "merge_window": "0s",
        "ignore": [{"cidr": {"ip": ["192.0.2.0/24"]}}],
        "receivers": {
            "web": {"type": "webhook", "url": mock.url(), "timeout": "1s"}
        }
    }));
    let runtime = spawn_runtime(config, dir.path());

    runtime
        .tx
        .send(event("192.0.2.0/24", "ssh.f.a", settings(Duration::ZERO)))
        .await
        .expect("send");
    sleep(Duration::from_millis(300)).await;
    assert!(mock.requests().await.is_empty());

    runtime.stop().await;
}

#[tokio::test]
async fn zero_retry_keeps_retrying_until_success() {
    let mock = MockHttp::start(vec![500, 500, 200]).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let mut config = webhook_config(&mock.url());
    config["receivers"]["web"]["retry"] = serde_json::json!(0);
    let runtime = spawn_runtime(parse_config(config), dir.path());

    runtime
        .tx
        .send(event("192.0.2.40", "ssh.f.a", settings(Duration::ZERO)))
        .await
        .expect("send");

    let requests = wait_for_requests(&mock, 3).await;
    assert_eq!(requests.len(), 3);
    for _ in 0..100 {
        if runtime.store.lock().await.deliveries().count() == 0 {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(runtime.store.lock().await.deliveries().count(), 0);

    runtime.stop().await;
}

#[tokio::test]
async fn retry_limit_stops_after_configured_attempts() {
    let mock = MockHttp::start(vec![500, 500, 500, 500]).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let mut config = webhook_config(&mock.url());
    config["receivers"]["web"]["retry"] = serde_json::json!(1);
    let runtime = spawn_runtime(parse_config(config), dir.path());

    runtime
        .tx
        .send(event("192.0.2.50", "ssh.f.a", settings(Duration::ZERO)))
        .await
        .expect("send");

    let requests = wait_for_requests(&mock, 2).await;
    assert_eq!(requests.len(), 2);
    sleep(Duration::from_millis(600)).await;
    assert_eq!(mock.requests().await.len(), 2);
    assert_eq!(runtime.store.lock().await.deliveries().count(), 0);

    runtime.stop().await;
}

#[tokio::test]
async fn forbidden_status_is_not_retried() {
    let mock = MockHttp::start(vec![403, 200]).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let runtime = spawn_runtime(parse_config(webhook_config(&mock.url())), dir.path());

    runtime
        .tx
        .send(event("192.0.2.60", "ssh.f.a", settings(Duration::ZERO)))
        .await
        .expect("send");

    let requests = wait_for_requests(&mock, 1).await;
    assert_eq!(requests.len(), 1);
    sleep(Duration::from_millis(300)).await;
    assert_eq!(mock.requests().await.len(), 1);

    runtime.stop().await;
}

#[tokio::test]
async fn requests_set_reaction_user_agent() {
    let mock = MockHttp::start(vec![200]).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let runtime = spawn_runtime(parse_config(webhook_config(&mock.url())), dir.path());

    runtime
        .tx
        .send(event("192.0.2.61", "ssh.f.a", settings(Duration::ZERO)))
        .await
        .expect("send");

    let requests = wait_for_requests(&mock, 1).await;
    let expected = format!("reaction/{}", env!("CARGO_PKG_VERSION"));
    assert_eq!(requests[0].user_agent.as_deref(), Some(expected.as_str()));

    runtime.stop().await;
}

#[tokio::test]
async fn max_in_flight_runs_deliveries_concurrently() {
    let mock = MockHttp::start_with(vec![200, 200, 200, 200], Duration::from_millis(250)).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let config = Arc::new(parse_config(serde_json::json!({
        "receivers": {
            "web": {
                "type": "webhook",
                "url": mock.url(),
                "timeout": "2s",
                "retry": 1,
                "retry_delay": "10ms",
                "max_retry_delay": "100ms",
                "max_in_flight": 4,
            }
        }
    })));
    let store = Arc::new(Mutex::new(
        Store::open(dir.path(), config.dedup_window).expect("open store"),
    ));
    let (hub, queues) = DispatchHub::new(&config.receivers);
    let shutdown = ShutdownController::new();
    Dispatcher::spawn_all(
        config.clone(),
        store.clone(),
        hub.clone(),
        queues,
        shutdown.clone(),
    );

    for index in 0..4 {
        let delivery = Delivery {
            id: format!("delivery-{index}"),
            receiver: "web".into(),
            notification: serde_json::json!({"count": index}),
            title: "reaction: ssh alert".into(),
            message: "hello".into(),
            attempts: 0,
            event_keys: BTreeSet::from([format!("delivery-{index}")]),
        };
        store
            .lock()
            .await
            .add_delivery(delivery.clone())
            .expect("persist");
        hub.enqueue(delivery);
    }

    let requests = wait_for_requests(&mock, 4).await;
    assert_eq!(requests.len(), 4);
    assert!(mock.max_concurrent() >= 3, "deliveries did not overlap");

    shutdown.ask_shutdown();
    sleep(Duration::from_millis(100)).await;
}

#[tokio::test]
async fn distinct_events_produce_one_delivery_each() {
    let mock = MockHttp::start(vec![200, 200, 200, 200]).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let runtime = spawn_runtime(parse_config(webhook_config(&mock.url())), dir.path());
    let settings = settings(Duration::ZERO);

    for ip in ["192.0.2.61", "192.0.2.62", "192.0.2.63", "192.0.2.64"] {
        runtime
            .tx
            .send(event(ip, "ssh.f.a", settings.clone()))
            .await
            .expect("send");
    }

    let requests = wait_for_requests(&mock, 4).await;
    assert_eq!(requests.len(), 4);

    runtime.stop().await;
}

#[tokio::test]
async fn webhook_body_renders_pattern_values() {
    let mock = MockHttp::start(vec![200]).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let mut config = webhook_config(&mock.url());
    config["receivers"]["web"]["body"] = serde_json::json!({
        "text": "<ip>|<key.ip>|<stream>|<count>",
    });
    let runtime = spawn_runtime(parse_config(config), dir.path());

    runtime
        .tx
        .send(event("192.0.2.70", "ssh.f.a", settings(Duration::ZERO)))
        .await
        .expect("send");

    let requests = wait_for_requests(&mock, 1).await;
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].body["text"], "192.0.2.70|192.0.2.70|ssh|1");

    runtime.stop().await;
}

#[tokio::test]
async fn alertmanager_bare_url_uses_the_alerts_api() {
    let mock = MockHttp::start(vec![200]).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let config = parse_config(serde_json::json!({
        "merge_window": "0s",
        "receivers": {
            "am": {"type": "alertmanager", "url": mock.root_url(), "timeout": "1s"}
        }
    }));
    let runtime = spawn_runtime(config, dir.path());
    let mut settings = settings(Duration::ZERO);
    settings.receivers = vec!["am".into()];

    runtime
        .tx
        .send(event("192.0.2.80", "ssh.f.a", settings))
        .await
        .expect("send");

    let requests = wait_for_requests(&mock, 1).await;
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].path, "/api/v2/alerts");
    assert_eq!(requests[0].body[0]["labels"]["ip"], "192.0.2.80");

    runtime.stop().await;
}

#[tokio::test]
async fn email_is_delivered_over_plaintext_smtp() {
    let smtp = MockSmtp::start().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let config = parse_config(serde_json::json!({
        "merge_window": "0s",
        "receivers": {
            "mail": {
                "type": "email",
                "smtp": "127.0.0.1",
                "port": smtp.addr.port(),
                "tls": "none",
                "username": "reaction@example.com",
                "password": "secret",
                "from": "reaction@example.com",
                "to": ["ops@example.com"],
                "timeout": "2s",
                "retry": 1,
                "retry_delay": "10ms",
                "max_retry_delay": "100ms",
            }
        }
    }));
    let runtime = spawn_runtime(config, dir.path());
    let mut settings = settings(Duration::ZERO);
    settings.receivers = vec!["mail".into()];

    runtime
        .tx
        .send(event("192.0.2.90", "ssh.f.a", settings))
        .await
        .expect("send");

    let mut messages = Vec::new();
    for _ in 0..100 {
        messages = smtp.messages().await;
        if !messages.is_empty() {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(messages.len(), 1);
    assert!(messages[0].contains("Subject: reaction: ssh alert"));
    assert!(messages[0].contains("ssh: 192.0.2.90 count=1"));

    runtime.stop().await;
}

#[tokio::test]
async fn channel_error_inside_a_200_response_is_not_treated_as_success() {
    let mock = MockHttp::start_json(
        vec![(
            200,
            serde_json::json!({"errcode": 310000, "errmsg": "sign not match"}),
        )],
        Duration::ZERO,
    )
    .await;
    let dir = tempfile::tempdir().expect("tempdir");
    let config = parse_config(serde_json::json!({
        "merge_window": "0s",
        "receivers": {
            "ding": {
                "type": "dingtalk",
                "webhook_url": mock.url(),
                "timeout": "1s",
                "retry": 3,
                "retry_delay": "10ms",
                "max_retry_delay": "100ms",
            }
        }
    }));
    let runtime = spawn_runtime(config, dir.path());
    let mut settings = settings(Duration::ZERO);
    settings.receivers = vec!["ding".into()];

    runtime
        .tx
        .send(event("192.0.2.95", "ssh.f.a", settings))
        .await
        .expect("send");

    let requests = wait_for_requests(&mock, 1).await;
    assert_eq!(requests.len(), 1);
    for _ in 0..100 {
        if runtime.store.lock().await.deliveries().count() == 0 {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(runtime.store.lock().await.deliveries().count(), 0);
    sleep(Duration::from_millis(400)).await;
    assert_eq!(
        mock.requests().await.len(),
        1,
        "permanent error was retried"
    );

    runtime.stop().await;
}

#[tokio::test]
async fn distinct_streams_do_not_merge_into_one_notification() {
    let mock = MockHttp::start(vec![200, 200]).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cfg = webhook_config(&mock.url());
    cfg["merge_window"] = serde_json::json!("200ms");
    let runtime = spawn_runtime(parse_config(cfg), dir.path());

    let opts = settings(Duration::from_millis(200));
    let mut from_nginx = event("192.0.2.10", "nginx.badlogin.alert", opts.clone());
    from_nginx.stream = "nginx".into();
    from_nginx.event_key = event_key(
        &from_nginx.source,
        &from_nginx.values,
        &from_nginx.trigger_time,
    );
    let from_ssh = event("192.0.2.10", "ssh.failedlogin.alert", opts);

    runtime.tx.send(from_ssh).await.unwrap();
    runtime.tx.send(from_nginx).await.unwrap();

    let requests = wait_for_requests(&mock, 2).await;
    assert_eq!(requests.len(), 2, "different streams must not merge");

    runtime.stop().await;
}

#[tokio::test]
async fn shutdown_flushes_pending_notification() {
    let mock = MockHttp::start(vec![200]).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cfg = webhook_config(&mock.url());
    cfg["merge_window"] = serde_json::json!("2s");
    let runtime = spawn_runtime(parse_config(cfg), dir.path());

    let opts = settings(Duration::from_secs(2));
    runtime
        .tx
        .send(event("192.0.2.77", "ssh.f.a", opts))
        .await
        .unwrap();

    // Wait until the event is pending inside its merge window.
    for _ in 0..100 {
        if !runtime.store.lock().await.pending().is_empty() {
            break;
        }
        sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(runtime.store.lock().await.pending().len(), 1);
    assert_eq!(mock.requests().await.len(), 0);

    runtime.stop().await;
    let requests = wait_for_requests(&mock, 1).await;
    assert_eq!(
        requests.len(),
        1,
        "pending notification must be flushed on shutdown"
    );
}

#[tokio::test]
async fn alertmanager_annotations_are_strings() {
    let mock = MockHttp::start(vec![200]).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let cfg = parse_config(serde_json::json!({
        "merge_window": "0s",
        "receivers": {
            "am": {
                "type": "alertmanager",
                "url": mock.url(),
                "timeout": "1s",
            }
        }
    }));
    let runtime = spawn_runtime(cfg, dir.path());

    let mut opts = settings(Duration::ZERO);
    opts.receivers = vec!["am".into()];
    runtime
        .tx
        .send(event("192.0.2.10", "ssh.f.a", opts))
        .await
        .unwrap();

    let requests = wait_for_requests(&mock, 1).await;
    assert_eq!(requests.len(), 1);
    let alert = &requests[0].body[0];
    assert!(
        alert["annotations"]["sources"].is_string(),
        "sources must be a string"
    );
    assert!(
        alert["annotations"]["count"].is_string(),
        "count must be a string"
    );
    for (_, value) in alert["labels"].as_object().unwrap() {
        assert!(value.is_string(), "label values must be strings");
    }

    runtime.stop().await;
}

#[tokio::test]
async fn slack_attachment_text_is_string() {
    let mock = MockHttp::start(vec![200]).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let cfg = parse_config(serde_json::json!({
        "merge_window": "0s",
        "receivers": {
            "slack": {
                "type": "slack",
                "webhook_url": mock.url(),
                "timeout": "1s",
            }
        }
    }));
    let runtime = spawn_runtime(cfg, dir.path());

    let mut opts = settings(Duration::ZERO);
    opts.receivers = vec!["slack".into()];
    runtime
        .tx
        .send(event("192.0.2.10", "ssh.f.a", opts))
        .await
        .unwrap();

    let requests = wait_for_requests(&mock, 1).await;
    assert_eq!(requests.len(), 1);
    assert!(requests[0].body["attachments"][0]["text"].is_string());

    runtime.stop().await;
}
