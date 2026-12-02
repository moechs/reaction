use std::{
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

/// Assigns non-decreasing receive timestamps to lines emitted on one stream.
#[derive(Clone, Default)]
pub struct StreamClock {
    last: Arc<Mutex<Duration>>,
}

impl StreamClock {
    pub fn now(&self) -> Duration {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        let mut last = self.last.lock().unwrap_or_else(|err| err.into_inner());
        if now < *last {
            *last
        } else {
            *last = now;
            now
        }
    }
}
