use std::{future::Future, pin::Pin, sync::Arc, time::Duration};

use crate::concepts::{Time, now};

pub type SleepFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

/// Injectable source of the daemon's current time.
#[derive(Clone)]
pub struct TimeSource {
    now: Arc<dyn Fn() -> Time + Send + Sync>,
}

impl TimeSource {
    pub fn production() -> Self {
        Self { now: Arc::new(now) }
    }

    pub fn with(now: impl Fn() -> Time + Send + Sync + 'static) -> Self {
        Self { now: Arc::new(now) }
    }

    pub fn now(&self) -> Time {
        (self.now)()
    }
}

impl Default for TimeSource {
    fn default() -> Self {
        Self::production()
    }
}

/// Injectable timer used by delayed actions.
#[derive(Clone)]
pub struct Timer {
    sleep: Arc<dyn Fn(Duration) -> SleepFuture + Send + Sync>,
}

impl Timer {
    pub fn production() -> Self {
        Self {
            sleep: Arc::new(|duration| Box::pin(tokio::time::sleep(duration))),
        }
    }

    pub fn with(sleep: impl Fn(Duration) -> SleepFuture + Send + Sync + 'static) -> Self {
        Self {
            sleep: Arc::new(sleep),
        }
    }

    pub async fn sleep(&self, duration: Duration) {
        (self.sleep)(duration).await
    }

    pub async fn sleep_until(&self, duration: Duration) {
        self.sleep(duration).await
    }
}

impl Default for Timer {
    fn default() -> Self {
        Self::production()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn time_source_uses_injected_clock() {
        let source = TimeSource::with(|| Time::from_nanos(42));
        assert_eq!(source.now(), Time::from_nanos(42));
    }

    #[tokio::test]
    async fn timer_uses_injected_sleep() {
        let timer = Timer::with(|_| Box::pin(async {}));
        timer.sleep(Duration::from_secs(3600)).await;
    }
}
