use std::{cmp::max, io::Error as IoError, sync::Arc, time::Duration};

use futures::FutureExt;
use iroh::{
    Endpoint, EndpointAddr,
    endpoint::{Connection, RecvStream, SendStream, VarInt},
};
use rand::random_range;
use reaction_plugin::{Line, shutdown::ShutdownController};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader, BufWriter},
    sync::mpsc,
    time::sleep,
};
use treedb::{
    Database, Tree,
    helpers::{to_string, to_time},
    time::{Time, now},
};

use crate::{
    cluster::{ALPN, UtcLine},
    key::Show,
};

const PROTOCOL_VERSION: u32 = 1;
const MAX_LINE_SIZE: usize = 64 * 1024;
/// Wire header: u64 seconds + u32 nanoseconds + u32 length, all big-endian.
const HEADER_SIZE: usize = 8 + 4 + 4;

const CLOSE_RECV: (u32, &[u8]) = (1, b"error receiving from your stream");
const CLOSE_CLOSED: (u32, &[u8]) = (2, b"you closed your stream");
const CLOSE_SEND: (u32, &[u8]) = (3, b"could not send a message to your channel so I quit");

type MaybeRemoteLine = Result<(String, Time), IoError>;

/// Cancel-safe decoder for the cluster wire format.
///
/// It only uses [`AsyncReadExt::read`], which tokio guarantees is cancel safe:
/// dropping the future between polls consumes no bytes. All progress lives in
/// owned buffers, so a frame interrupted by `select!` resumes exactly where it
/// stopped instead of losing header bytes or emitting zero-filled data (as
/// `read_u64`/`read_exact` plus a pre-sized buffer would).
struct FrameDecoder<R> {
    reader: R,
    header: [u8; HEADER_SIZE],
    header_len: usize,
    time_secs: Option<u64>,
    time_nanos: Option<u32>,
    line_len: Option<usize>,
    line: Vec<u8>,
}

impl<R: AsyncRead + Unpin> FrameDecoder<R> {
    fn new(reader: R) -> Self {
        Self {
            reader,
            header: [0; HEADER_SIZE],
            header_len: 0,
            time_secs: None,
            time_nanos: None,
            line_len: None,
            line: Vec::new(),
        }
    }

    /// Read the next complete frame.
    ///
    /// Returns `UnexpectedEof` when the peer closed the stream, and
    /// `InvalidData` for an oversized or non-UTF-8 line.
    async fn next_frame(&mut self) -> Result<(String, Time), IoError> {
        if self.line_len.is_none() {
            while self.header_len < HEADER_SIZE {
                let read = self
                    .reader
                    .read(&mut self.header[self.header_len..])
                    .await?;
                if read == 0 {
                    return Err(IoError::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "peer closed its stream",
                    ));
                }
                self.header_len += read;
            }

            let secs = u64::from_be_bytes(self.header[0..8].try_into().expect("8-byte slice"));
            let nanos = u32::from_be_bytes(self.header[8..12].try_into().expect("4-byte slice"));
            let len =
                u32::from_be_bytes(self.header[12..16].try_into().expect("4-byte slice")) as usize;
            if len > MAX_LINE_SIZE {
                return Err(IoError::new(
                    std::io::ErrorKind::InvalidData,
                    format!("line too long: {len} bytes (max {MAX_LINE_SIZE})"),
                ));
            }
            self.time_secs = Some(secs);
            self.time_nanos = Some(nanos);
            self.line_len = Some(len);
            self.header_len = 0;
            self.line.clear();
            self.line.reserve(len);
        }

        let line_len = self.line_len.expect("header parsed above");
        while self.line.len() < line_len {
            let mut chunk = [0u8; 8192];
            let want = (line_len - self.line.len()).min(chunk.len());
            let read = self.reader.read(&mut chunk[..want]).await?;
            if read == 0 {
                return Err(IoError::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "peer closed its stream while sending a line",
                ));
            }
            self.line.extend_from_slice(&chunk[..read]);
        }

        let line = String::try_from(std::mem::take(&mut self.line))
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err.to_string()))?;
        let time = Time::new(
            self.time_secs.take().expect("header parsed above"),
            self.time_nanos.take().expect("header parsed above"),
        );
        self.line_len = None;
        Ok((line, time))
    }
}

enum Event {
    LocalMessage(Option<UtcLine>),
    RemoteMessage(MaybeRemoteLine),
    Connection(Option<ConnOrConn>),
}

pub struct ConnectionManagerConfig {
    pub(crate) cluster_name: String,
    pub(crate) remote: EndpointAddr,
    pub(crate) endpoint: Arc<Endpoint>,
    pub(crate) message_timeout: Duration,
    pub(crate) message_rx: mpsc::Receiver<UtcLine>,
    pub(crate) own_cluster_tx: remoc::rch::mpsc::Sender<Line>,
}

pub struct OwnConnection {
    connection: Connection,
    id: u64,

    line_tx: BufWriter<SendStream>,
    frames: FrameDecoder<BufReader<RecvStream>>,
}

impl OwnConnection {
    fn new(
        connection: Connection,
        id: u64,
        line_tx: BufWriter<SendStream>,
        line_rx: BufReader<RecvStream>,
    ) -> Self {
        Self {
            connection,
            id,
            line_tx,
            frames: FrameDecoder::new(line_rx),
        }
    }

    /// Send a line to peer.
    ///
    /// Time is a std::time::Duration since UNIX_EPOCH, which is defined as UTC
    /// So it's safe to use between nodes using different timezones
    async fn send_line(&mut self, line: &String, time: &Time) -> Result<(), std::io::Error> {
        self.line_tx.write_u64(time.as_secs()).await?;
        self.line_tx.write_u32(time.subsec_nanos()).await?;
        self.line_tx.write_u32(line.len() as u32).await?;
        self.line_tx.write_all(line.as_bytes()).await?;
        self.line_tx.flush().await?;
        Ok(())
    }

    /// Returns the next line from the peer.
    ///
    /// Cancel safe: a frame interrupted by `select!` resumes without losing
    /// bytes. Returns `UnexpectedEof` when the peer closed the stream.
    async fn recv_line(&mut self) -> MaybeRemoteLine {
        self.frames.next_frame().await
    }
}

pub enum ConnOrConn {
    Connection(Box<Connection>),
    OwnConnection(Box<OwnConnection>),
}

/// Handle a remote node.
/// Manage reception and sending of messages to this node.
/// Retry failed connections.
pub struct ConnectionManager {
    /// Cluster's name (for logging)
    cluster_name: String,
    /// The remote node we're communicating with (for logging)
    node_id: String,
    /// Remote
    remote: EndpointAddr,
    /// Endpoint
    endpoint: Arc<Endpoint>,

    /// Cancel asking for a connection
    cancel_ask_connection: Option<mpsc::Sender<()>>,
    /// Create a delegated task to send ourselves a connection
    connection_tx: mpsc::Sender<ConnOrConn>,
    /// The EndpointManager or our delegated task sending us a connection (whether we asked for it or not)
    connection_rx: mpsc::Receiver<ConnOrConn>,
    /// Our own connection (when we have one)
    connection: Option<OwnConnection>,
    /// Last connexion ID, used to have a determinist way to choose between conflicting connections
    last_connection_id: u64,

    /// Max duration before we drop pending messages to a node we can't connect to.
    message_timeout: Duration,
    /// Message we receive from actions
    message_rx: mpsc::Receiver<UtcLine>,
    /// Our queue of messages to send
    message_queue: Tree<Time, Arc<String>>,

    /// Messages we send from remote nodes to our own stream
    own_cluster_tx: remoc::rch::mpsc::Sender<Line>,

    /// shutdown
    shutdown: ShutdownController,
}

impl ConnectionManager {
    pub async fn new(
        config: ConnectionManagerConfig,
        db: &mut Database,
        shutdown: ShutdownController,
    ) -> Result<(Self, mpsc::Sender<ConnOrConn>), String> {
        let ConnectionManagerConfig {
            cluster_name,
            remote,
            endpoint,
            message_timeout,
            message_rx,
            own_cluster_tx,
        } = config;
        let node_id = remote.id.show();

        let message_queue = db
            .open_tree(
                format!("message_queue_{}_{}", endpoint.id().show(), node_id),
                message_timeout,
                |(key, value)| Ok((to_time(&key)?, Arc::new(to_string(&value)?))),
            )
            .await?;

        let (connection_tx, connection_rx) = mpsc::channel(1);
        Ok((
            Self {
                cluster_name,
                node_id,
                remote,
                endpoint,
                connection: None,
                cancel_ask_connection: None,
                connection_tx: connection_tx.clone(),
                connection_rx,
                last_connection_id: 0,
                message_timeout,
                message_rx,
                message_queue,
                own_cluster_tx,
                shutdown,
            },
            connection_tx,
        ))
    }

    /// Main loop
    pub async fn task(mut self) {
        self.ask_connection();
        loop {
            let have_connection = self.connection.is_some();
            let maybe_conn_rx = self
                .connection
                .as_mut()
                .map(|conn| conn.recv_line().boxed())
                // This Future will never be polled because of the if in select!
                // It still needs to be present because the branch will be evaluated
                // so we can't unwrap
                .unwrap_or(false_recv().boxed());

            let event = tokio::select! {
                biased;
                // Quitting
                _ = self.shutdown.wait() => None,
                // Receive a connection from EndpointManager
                conn = self.connection_rx.recv() => Some(Event::Connection(conn)),
                // Receive remote message when we have a connection
                msg = maybe_conn_rx, if have_connection => Some(Event::RemoteMessage(msg)),
                // Receive a message from local Actions
                msg = self.message_rx.recv() => Some(Event::LocalMessage(msg)),
            };

            match event {
                Some(event) => {
                    self.handle_event(event).await;
                    self.send_queue_messages().await;
                    self.drop_timeout_messages().await;
                }
                None => break,
            }
        }
    }

    async fn handle_event(&mut self, event: Event) {
        match event {
            Event::Connection(connection) => {
                self.handle_connection(connection).await;
            }
            Event::LocalMessage(utc_line) => {
                self.handle_local_message(utc_line).await;
            }
            Event::RemoteMessage(message) => {
                self.handle_remote_message(message).await;
            }
        }
    }

    async fn send_queue_messages(&mut self) {
        while let Some(connection) = &mut self.connection
            && let Some((time, line)) = self
                .message_queue
                .first_key_value()
                .map(|(k, v)| (*k, v.clone()))
        {
            if let Err(err) = connection.send_line(&line, &time).await {
                eprintln!(
                    "INFO cluster {}: connection with node {} failed: {err}",
                    self.cluster_name, self.node_id,
                );
                self.close_connection(CLOSE_SEND).await;
            } else {
                self.message_queue.remove(&time).await;
                eprintln!(
                    "DEBUG cluster {}: node {}: sent a local message to remote: {}",
                    self.cluster_name, self.node_id, line
                );
            }
        }
    }

    async fn drop_timeout_messages(&mut self) {
        let now = now();
        let mut count = 0;
        loop {
            // We have a next key and it reached timeout
            if let Some(next_key) = self.message_queue.first_key_value().map(|kv| *kv.0)
                && next_key + self.message_timeout < now
            {
                self.message_queue.remove(&next_key).await;
                count += 1;
            } else {
                break;
            }
        }
        if count > 0 {
            eprintln!(
                "DEBUG cluster {}: node {}: dropping {count} messages that reached timeout",
                self.cluster_name, self.node_id,
            )
        }
    }

    /// Bootstrap a new Connection
    /// Returns true if we have a valid connection now
    async fn handle_connection(&mut self, connection: Option<ConnOrConn>) {
        match connection {
            None => {
                eprintln!(
                    "DEBUG cluster {}: ConnectionManager {}: quitting because EndpointManager has quit",
                    self.cluster_name, self.node_id,
                );
                self.quit();
            }
            Some(connection) => {
                if let Some(cancel) = self.cancel_ask_connection.take() {
                    let _ = cancel.send(()).await;
                }

                let last_connection_id = self.last_connection_id;
                let mut insert_connection = |own_connection: OwnConnection| {
                    if self
                        .connection
                        .as_ref()
                        .is_none_or(|old_own| old_own.id < own_connection.id)
                    {
                        self.last_connection_id = own_connection.id;
                        self.connection = Some(own_connection);
                    } else {
                        eprintln!(
                            "WARN cluster {}: node {}: ignoring incoming connection, as we already have a valid connection with it and our connection id is greater",
                            self.cluster_name, self.node_id,
                        );
                    }
                };

                match connection {
                    ConnOrConn::Connection(connection) => {
                        match open_channels(
                            *connection,
                            last_connection_id,
                            &self.cluster_name,
                            &self.node_id,
                        )
                        .await
                        {
                            Ok(own_connection) => insert_connection(own_connection),
                            Err(err) => {
                                eprintln!(
                                    "ERROR cluster {}: trying to initialize connection to node {}: {err}",
                                    self.cluster_name, self.node_id,
                                );
                                if self.connection.is_none() {
                                    self.ask_connection();
                                }
                            }
                        }
                    }
                    ConnOrConn::OwnConnection(own_connection) => insert_connection(*own_connection),
                }
            }
        }
    }

    async fn handle_remote_message(&mut self, message: MaybeRemoteLine) {
        match message {
            Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => {
                eprintln!(
                    "INFO cluster {}: node {} closed its stream",
                    self.cluster_name, self.node_id,
                );
                self.close_connection(CLOSE_CLOSED).await;
            }
            Err(err) => {
                eprintln!(
                    "WARN cluster {}: node {}: connection {}: error receiving remote message: {err}",
                    self.cluster_name, self.node_id, self.last_connection_id
                );
                self.close_connection(CLOSE_RECV).await;
            }
            Ok(line) => {
                if let Err(err) = self
                    .own_cluster_tx
                    .send((line.0.clone(), line.1.into()))
                    .await
                {
                    eprintln!(
                        "ERROR cluster {}: could not send message to reaction stream: {err}",
                        self.cluster_name
                    );
                    eprintln!(
                        "INFO cluster {}: line that can't be sent: {}",
                        self.cluster_name, line.0
                    );
                    self.quit();
                } else {
                    eprintln!(
                        "DEBUG cluster {}: node {}: sent a remote message to local stream: {}",
                        self.cluster_name, self.node_id, line.0
                    );
                }
            }
        }
    }

    async fn handle_local_message(&mut self, message: Option<UtcLine>) {
        eprintln!(
            "DEBUG cluster {}: node {}: received a local message",
            self.cluster_name, self.node_id,
        );
        match message {
            None => {
                eprintln!(
                    "INFO cluster {}: no action remaining, quitting",
                    self.cluster_name
                );
                self.quit();
            }
            Some(message) => match &mut self.connection {
                Some(connection) => {
                    if let Err(err) = connection.send_line(&message.0, &message.1).await {
                        eprintln!(
                            "INFO cluster {}: connection with node {} failed: {err}",
                            self.cluster_name, self.node_id,
                        );
                        self.message_queue.insert(message.1, message.0).await;
                        self.close_connection(CLOSE_SEND).await;
                    } else {
                        eprintln!(
                            "DEBUG cluster {}: node {}: sent a local message to remote: {}",
                            self.cluster_name, self.node_id, message.0
                        );
                    }
                }
                None => {
                    eprintln!(
                        "DEBUG cluster {}: node {}: no connection, saving local message to send later: {}",
                        self.cluster_name, self.node_id, message.0
                    );
                    self.message_queue.insert(message.1, message.0).await;
                }
            },
        }
    }

    async fn close_connection(&mut self, code: (u32, &[u8])) {
        if let Some(connection) = self.connection.take() {
            connection
                .connection
                .close(VarInt::from_u32(code.0), code.1);
        }
        self.ask_connection();
    }

    fn ask_connection(&mut self) {
        // if self.node_id.starts_with('H') {
        let (tx, rx) = mpsc::channel(1);
        self.cancel_ask_connection = Some(tx);
        try_connect(
            self.cluster_name.clone(),
            self.remote.clone(),
            self.endpoint.clone(),
            self.last_connection_id,
            self.connection_tx.clone(),
            rx,
            dial_delay(self.endpoint.id().as_bytes(), self.remote.id.as_bytes()),
        );
    }

    fn quit(&mut self) {
        self.shutdown.ask_shutdown();
    }
}

/// Open accept one stream and create one stream.
/// This way, there is no need to know if we created or accepted the connection.
async fn open_channels(
    connection: Connection,
    last_connexion_id: u64,
    cluster_name: &str,
    node_id: &str,
) -> Result<OwnConnection, IoError> {
    eprintln!(
        "DEBUG cluster {}: node {}: opening uni channel",
        cluster_name, node_id
    );
    let mut output = BufWriter::new(connection.open_uni().await?);

    let our_id = random_range(last_connexion_id + 1..last_connexion_id + 1_000_000);

    eprintln!(
        "DEBUG cluster {}: node {}: sending handshake in uni channel",
        cluster_name, node_id
    );
    output.write_u32(PROTOCOL_VERSION).await?;
    output.write_u64(our_id).await?;
    output.flush().await?;

    eprintln!(
        "DEBUG cluster {}: node {}: accepting uni channel",
        cluster_name, node_id
    );
    let mut input = BufReader::new(connection.accept_uni().await?);

    eprintln!(
        "DEBUG cluster {}: node {}: reading handshake from uni channel",
        cluster_name, node_id
    );
    let their_version = input.read_u32().await?;

    if their_version != PROTOCOL_VERSION {
        return Err(IoError::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "incompatible version: {their_version}. We use {PROTOCOL_VERSION}. Consider upgrading the node with the older version."
            ),
        ));
    }

    let their_id = input.read_u64().await?;
    // FIXME Do we need to test this? If so, this function should return their_id even when error in order to retry better next time
    // if their_id < last_connexion_id
    // ERROR
    // else
    let chosen_id = max(our_id, their_id);
    eprintln!(
        "DEBUG cluster {}: node {}: version handshake complete: last id: {last_connexion_id}, our id: {our_id}, their id: {their_id}: chosen id: {chosen_id}",
        cluster_name, node_id
    );
    Ok(OwnConnection::new(connection, chosen_id, output, input))
}

/// Placeholder for the receive branch when no connection is open. The branch
/// is disabled by `if have_connection`, so this future is never polled.
async fn false_recv() -> MaybeRemoteLine {
    std::future::pending().await
}

const START_TIMEOUT: Duration = Duration::from_millis(500);
const MAX_TIMEOUT: Duration = Duration::from_hours(1);
const TIMEOUT_FACTOR: f64 = 1.5;

/// Delay before the node with the higher public key starts dialing.
///
/// Both nodes dial each other on startup, which creates two connections; both
/// sides keep the one with the greater id and drop the other. Lines flushed on
/// the dropped connection before it is discarded are lost, so only the node
/// with the lower public key dials immediately. The other node waits for the
/// incoming connection and dials only if it never arrives, which keeps
/// asymmetric reachability working.
const FALLBACK_DIAL_DELAY: Duration = Duration::from_secs(10);

fn dial_delay(our_id: &[u8; 32], their_id: &[u8; 32]) -> Duration {
    if our_id <= their_id {
        Duration::ZERO
    } else {
        FALLBACK_DIAL_DELAY
    }
}

fn with_random(d: Duration) -> Duration {
    let max_delta = d.as_micros() as f32 * 0.2;
    d + Duration::from_micros(rand::random_range(0.0..max_delta) as u64)
}

// Compute the next wait Duration.
// We're multiplying the Duration by [`TIMEOUT_FACTOR`] and cap it to [`MAX_TIMEOUT`].
fn next_delta(delta: Option<Duration>) -> Duration {
    with_random(match delta {
        None => START_TIMEOUT,
        Some(delta) => {
            // Multiply timeout by TIMEOUT_FACTOR
            let delta = Duration::from_millis(((delta.as_millis() as f64) * TIMEOUT_FACTOR) as u64);
            // Cap to MAX_TIMEOUT
            if delta > MAX_TIMEOUT {
                MAX_TIMEOUT
            } else {
                delta
            }
        }
    })
}

#[cfg(test)]
#[test]
fn test_with_random() {
    for d in [
        123, 1234, 12345, 123456, 1234567, 12345678, 123456789, 1234567890,
    ] {
        let rd = with_random(Duration::from_micros(d)).as_micros();
        assert!(rd as f32 >= d as f32, "{rd} < {d}");
        assert!(rd as f32 <= (d + 1) as f32 * 1.2, "{rd} > {d} * 1.2");
    }
}

#[cfg(test)]
#[test]
fn only_the_lower_public_key_dials_immediately() {
    let low = [0u8; 32];
    let high = [1u8; 32];

    assert_eq!(dial_delay(&low, &high), Duration::ZERO);
    assert_eq!(dial_delay(&high, &low), FALLBACK_DIAL_DELAY);
    // A node connecting to itself must still dial, otherwise nothing would
    // ever establish the connection.
    assert_eq!(dial_delay(&low, &low), Duration::ZERO);
}

fn try_connect(
    cluster_name: String,
    remote: EndpointAddr,
    endpoint: Arc<Endpoint>,
    last_connection_id: u64,
    connection_tx: mpsc::Sender<ConnOrConn>,
    mut order_stop: mpsc::Receiver<()>,
    first_delay: Duration,
) {
    tokio::spawn(async move {
        let node_id = remote.id.show();
        // Until we have a connection or we're requested to stop
        let mut keep_trying = true;
        let mut delta = None;
        let mut first_delay = Some(first_delay);

        while keep_trying {
            // A non-zero first delay is the fallback for the node that expects
            // the other side to dial; later attempts use the normal backoff.
            let wait = match first_delay.take() {
                Some(delay) if !delay.is_zero() => delay,
                _ => next_delta(delta),
            };
            delta = Some(wait);

            keep_trying = tokio::select! {
                _ = sleep(wait) => true,
                _ = order_stop.recv() => false,
            };
            if keep_trying {
                eprintln!("DEBUG cluster {cluster_name}: node {node_id}: trying to connect...");
                let connect = tokio::select! {
                    conn = endpoint.connect(remote.clone(), ALPN[0]) => Some(conn),
                    _ = order_stop.recv() => None,
                };
                if let Some(connect) = connect {
                    let res = match connect {
                        Ok(connection) => {
                            eprintln!(
                                "DEBUG cluster {cluster_name}: node {node_id}: created connection"
                            );
                            match open_channels(
                                connection,
                                last_connection_id,
                                &cluster_name,
                                &node_id,
                            )
                            .await
                            {
                                Ok(own_connection) => {
                                    if let Err(err) = connection_tx
                                        .send(ConnOrConn::OwnConnection(Box::new(own_connection)))
                                        .await
                                    {
                                        eprintln!(
                                            "DEBUG cluster {cluster_name}: node {node_id}: quitting because ConnectionManager has quit: {err}"
                                        );
                                    }
                                    // successfully opened connection
                                    keep_trying = false;
                                    Ok(())
                                }
                                Err(err) => Err(err.to_string()),
                            }
                        }
                        Err(err) => Err(err.to_string()),
                    };
                    if let Err(err) = res {
                        eprintln!(
                            "WARN cluster {cluster_name}: node {node_id}: while trying to connect: {err}"
                        );
                    }
                } else {
                    // received stop order
                    eprintln!(
                        "DEBUG cluster {cluster_name}: node {node_id}: stop to try connecting to node be cause we received a connection from it"
                    );
                    keep_trying = false;
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncWriteExt, duplex};

    use super::*;

    /// Serialize one frame the way `send_line` writes it.
    fn frame(line: &str, time: Time) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&time.as_secs().to_be_bytes());
        bytes.extend_from_slice(&time.subsec_nanos().to_be_bytes());
        bytes.extend_from_slice(&(line.len() as u32).to_be_bytes());
        bytes.extend_from_slice(line.as_bytes());
        bytes
    }

    #[tokio::test]
    async fn decodes_a_complete_frame() {
        let (mut tx, rx) = duplex(4096);
        let bytes = frame("hello", Time::new(12, 34));
        tx.write_all(&bytes).await.unwrap();

        let mut decoder = FrameDecoder::new(rx);
        let (line, time) = decoder.next_frame().await.unwrap();

        assert_eq!(line, "hello");
        assert_eq!(time, Time::new(12, 34));
    }

    #[tokio::test]
    async fn decodes_a_frame_delivered_one_byte_at_a_time() {
        let (mut tx, rx) = duplex(4096);
        let bytes = frame("fragmented", Time::new(7, 8));

        let writer = tokio::spawn(async move {
            for byte in bytes {
                tx.write_all(&[byte]).await.unwrap();
                tokio::task::yield_now().await;
            }
        });

        let mut decoder = FrameDecoder::new(rx);
        let (line, time) = decoder.next_frame().await.unwrap();
        writer.await.unwrap();

        assert_eq!(line, "fragmented");
        assert_eq!(time, Time::new(7, 8));
    }

    #[tokio::test]
    async fn resumes_after_the_future_is_cancelled_mid_frame() {
        let (mut tx, rx) = duplex(4096);
        let bytes = frame("cancelled", Time::new(1, 2));

        // Write only the first header bytes, then poll once and drop the
        // future: the decoder must keep those bytes and resume cleanly.
        tx.write_all(&bytes[..5]).await.unwrap();
        let mut decoder = FrameDecoder::new(rx);
        {
            let mut fut = std::pin::pin!(decoder.next_frame());
            assert!(futures::poll!(fut.as_mut()).is_pending());
        }

        tx.write_all(&bytes[5..]).await.unwrap();
        let (line, time) = decoder.next_frame().await.unwrap();

        assert_eq!(line, "cancelled");
        assert_eq!(time, Time::new(1, 2));
    }

    #[tokio::test]
    async fn closed_stream_mid_frame_is_unexpected_eof() {
        let (mut tx, rx) = duplex(4096);
        let bytes = frame("truncated", Time::new(3, 4));
        tx.write_all(&bytes[..HEADER_SIZE + 2]).await.unwrap();
        drop(tx);

        let mut decoder = FrameDecoder::new(rx);
        let err = decoder.next_frame().await.unwrap_err();

        assert_eq!(err.kind(), std::io::ErrorKind::UnexpectedEof);
    }

    #[tokio::test]
    async fn oversized_line_is_rejected() {
        let (mut tx, rx) = duplex(4096);
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&0u64.to_be_bytes());
        bytes.extend_from_slice(&0u32.to_be_bytes());
        bytes.extend_from_slice(&((MAX_LINE_SIZE as u32) + 1).to_be_bytes());
        tx.write_all(&bytes).await.unwrap();

        let mut decoder = FrameDecoder::new(rx);
        let err = decoder.next_frame().await.unwrap_err();

        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }
}
