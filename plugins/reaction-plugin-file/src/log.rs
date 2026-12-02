use std::{
    collections::HashMap,
    sync::Mutex,
    time::{Duration, Instant},
};

const THROTTLE_WINDOW: Duration = Duration::from_secs(1);

#[derive(Default)]
pub struct LogThrottle {
    last: Mutex<HashMap<String, Instant>>,
}

impl LogThrottle {
    fn should_log(&self, key: &str) -> bool {
        let mut last = self.last.lock().unwrap_or_else(|err| err.into_inner());
        let now = Instant::now();
        if last
            .get(key)
            .is_some_and(|previous| now.duration_since(*previous) < THROTTLE_WINDOW)
        {
            return false;
        }
        last.insert(key.to_string(), now);
        true
    }

    pub fn debug(&self, message: impl AsRef<str>) {
        eprintln!("DEBUG {}", message.as_ref());
    }

    pub fn info(&self, message: impl AsRef<str>) {
        eprintln!("INFO {}", message.as_ref());
    }

    pub fn warn(&self, key: impl AsRef<str>, message: impl AsRef<str>) {
        if self.should_log(key.as_ref()) {
            eprintln!("WARN {}", message.as_ref());
        }
    }

    pub fn error(&self, key: impl AsRef<str>, message: impl AsRef<str>) {
        if self.should_log(key.as_ref()) {
            eprintln!("ERROR {}", message.as_ref());
        }
    }
}
