use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex as StdMutex},
    time::Duration,
};

use reaction_plugin::shutdown::ShutdownController;
use reqwest::Client;
use tokio::sync::{Mutex, mpsc};

use crate::{
    config::{Common, Config, Receiver},
    integrations,
    store::{Delivery, Store},
};

/// First retry waits at least this long after a failed attempt.
#[cfg(not(test))]
const MIN_RETRY_DELAY: Duration = Duration::from_secs(5);
#[cfg(test)]
const MIN_RETRY_DELAY: Duration = Duration::from_millis(10);

#[derive(Clone)]
pub struct DispatchHub {
    senders: Arc<StdMutex<BTreeMap<String, mpsc::Sender<Delivery>>>>,
    in_flight: Arc<StdMutex<BTreeSet<String>>>,
}

impl DispatchHub {
    pub fn new(
        receivers: &BTreeMap<String, Receiver>,
    ) -> (Self, BTreeMap<String, mpsc::Receiver<Delivery>>) {
        let mut senders = BTreeMap::new();
        let mut receivers_rx = BTreeMap::new();
        for name in receivers.keys() {
            let (tx, rx) = mpsc::channel(64);
            senders.insert(name.clone(), tx);
            receivers_rx.insert(name.clone(), rx);
        }
        (
            Self {
                senders: Arc::new(StdMutex::new(senders)),
                in_flight: Arc::new(StdMutex::new(BTreeSet::new())),
            },
            receivers_rx,
        )
    }

    /// Drop all queue senders so workers drain their queues to `None` and
    /// exit. Called after the manager has flushed pending notifications.
    pub fn close(&self) {
        self.senders
            .lock()
            .expect("dispatch senders lock is not poisoned")
            .clear();
    }

    pub fn is_in_flight(&self, id: &str) -> bool {
        self.in_flight
            .lock()
            .expect("dispatch in-flight lock is not poisoned")
            .contains(id)
    }

    pub fn enqueue(&self, delivery: Delivery) {
        let mut in_flight = self
            .in_flight
            .lock()
            .expect("dispatch in-flight lock is not poisoned");
        if !in_flight.insert(delivery.id.clone()) {
            return;
        }
        let senders = self
            .senders
            .lock()
            .expect("dispatch senders lock is not poisoned");
        let Some(sender) = senders.get(&delivery.receiver) else {
            drop(senders);
            in_flight.remove(&delivery.id);
            eprintln!("WARN notify: no queue for receiver {}", delivery.receiver);
            return;
        };
        match sender.try_send(delivery.clone()) {
            Ok(()) => (),
            Err(mpsc::error::TrySendError::Full(delivery)) => {
                in_flight.remove(&delivery.id);
                eprintln!("WARN notify: queue full for receiver {}", delivery.receiver);
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                in_flight.remove(&delivery.id);
                eprintln!(
                    "ERROR notify: queue closed for receiver {}",
                    delivery.receiver
                );
            }
        }
    }

    async fn mark_finished(&self, id: &str) {
        self.in_flight
            .lock()
            .expect("dispatch in-flight lock is not poisoned")
            .remove(id);
    }
}

pub struct Dispatcher;

impl Dispatcher {
    pub fn spawn_all(
        config: Arc<Config>,
        store: Arc<Mutex<Store>>,
        hub: DispatchHub,
        mut queues: BTreeMap<String, mpsc::Receiver<Delivery>>,
        shutdown: ShutdownController,
    ) {
        let client = Client::builder()
            .user_agent(config.user_agent.as_str())
            .build()
            .expect("building HTTP client must not fail");
        for (name, receiver) in config.receivers.iter() {
            let Some(queue) = queues.remove(name) else {
                continue;
            };
            let queue = Arc::new(Mutex::new(queue));
            let workers = receiver.common().max_in_flight.max(1);
            for _ in 0..workers {
                let token = shutdown.token();
                let receiver = receiver.clone();
                let store = store.clone();
                let hub = hub.clone();
                let client = client.clone();
                let name = name.clone();
                let queue = queue.clone();
                tokio::spawn(async move {
                    worker(name, receiver, queue, hub, store, token, client).await;
                });
            }
        }
    }
}

async fn worker(
    name: String,
    receiver: Receiver,
    queue: Arc<Mutex<mpsc::Receiver<Delivery>>>,
    hub: DispatchHub,
    store: Arc<Mutex<Store>>,
    shutdown: reaction_plugin::shutdown::ShutdownToken,
    client: Client,
) {
    // Drain the queue until the manager closes it after flushing pending
    // notifications. Exiting on shutdown here would drop deliveries that the
    // manager enqueues during its own shutdown handling.
    while let Some(delivery) = next_delivery(&queue).await {
        process(&name, &receiver, delivery, &hub, &store, &shutdown, &client).await;
    }
}

/// Waits for the next delivery while letting idle workers share the queue.
async fn next_delivery(queue: &Mutex<mpsc::Receiver<Delivery>>) -> Option<Delivery> {
    queue.lock().await.recv().await
}

async fn process(
    name: &str,
    receiver: &Receiver,
    mut delivery: Delivery,
    hub: &DispatchHub,
    store: &Arc<Mutex<Store>>,
    shutdown: &reaction_plugin::shutdown::ShutdownToken,
    client: &Client,
) {
    let common: Common = receiver.common().clone();
    let id = delivery.id.clone();
    let event_keys = delivery.event_keys.clone();

    loop {
        let attempts = delivery.attempts.saturating_add(1);
        if let Err(err) = store.lock().await.increment_attempts(&id) {
            eprintln!("ERROR notify: could not persist delivery attempts: {err}");
        }
        delivery.attempts = attempts;

        match integrations::send(receiver, &delivery, client).await {
            Ok(()) => {
                if let Err(err) = store.lock().await.mark_done(&id, &event_keys) {
                    eprintln!("ERROR notify: could not mark delivery done: {err}");
                }
                break;
            }
            Err(err) => {
                eprintln!(
                    "{} notify: receiver {name} delivery {id}: {}",
                    if err.transient { "WARN" } else { "ERROR" },
                    err.message
                );
                if !err.transient || (common.retry != 0 && attempts > common.retry) {
                    if let Err(err) = store.lock().await.mark_failed(&id, &event_keys) {
                        eprintln!("ERROR notify: could not mark delivery failed: {err}");
                    }
                    break;
                }

                let delay = backoff(
                    common.retry_delay.max(MIN_RETRY_DELAY),
                    common.max_retry_delay.max(MIN_RETRY_DELAY),
                    attempts,
                    &id,
                );
                let mut interrupted = false;
                tokio::select! {
                    _ = shutdown.wait() => interrupted = true,
                    _ = tokio::time::sleep(delay) => (),
                }
                if interrupted {
                    break;
                }
            }
        }
    }

    hub.mark_finished(&id).await;
}

fn backoff(base: Duration, max: Duration, attempt: u32, id: &str) -> Duration {
    let shift = attempt.saturating_sub(1).min(16);
    let multiplier = 1u32.checked_shl(shift).unwrap_or(u32::MAX);
    let mut delay = base.checked_mul(multiplier).unwrap_or(max).min(max);
    delay = delay
        .checked_add(Duration::from_millis(jitter_ms(id, attempt)))
        .unwrap_or(max);
    delay.min(max)
}

/// Spreads retries of different deliveries so they do not hit a receiver together.
fn jitter_ms(id: &str, attempt: u32) -> u64 {
    let mut hash = 0xcbf29ce484222325u64;
    for byte in id.bytes().chain(attempt.to_le_bytes()) {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash % 200
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::integrations::NotifyError;

    #[test]
    fn backoff_grows_and_caps() {
        let base = Duration::from_secs(1);
        let max = Duration::from_secs(5);
        assert!(backoff(base, max, 1, "id") < backoff(base, max, 2, "id"));
        assert!(backoff(base, max, 20, "id") <= max);
    }

    #[test]
    fn notify_error_classification() {
        assert!(NotifyError::transient("x").transient);
        assert!(!NotifyError::permanent("x").transient);
    }
}
