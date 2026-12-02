use std::time::Duration;

use glob::Pattern;
use reaction_plugin::Value;
use serde::Deserialize;

use crate::template;

const MIN_POLL_INTERVAL: Duration = Duration::from_millis(50);
const MAX_INTERVAL: Duration = Duration::from_secs(3600);
const MIN_RETRY_DELAY: Duration = Duration::from_millis(1);
const MAX_LINE_BYTES: usize = 1048576;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginOptions {
    pub poll_interval: Duration,
    pub retry_delay: Duration,
    pub wait_for_file: bool,
}

impl Default for PluginOptions {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_secs(5),
            retry_delay: Duration::from_secs(5),
            wait_for_file: true,
        }
    }
}

impl PluginOptions {
    pub fn parse(options: Vec<Value>) -> Result<Self, String> {
        let mut merged = Value::Null;
        for option in options {
            merged = merged.merge(option)?;
        }
        if merged == Value::Null {
            return Ok(Self::default());
        }

        let raw: RawPluginOptions = serde_json::from_value(merged.into())
            .map_err(|err| format!("invalid plugin options: {err}"))?;
        raw.validate()?;

        Ok(Self {
            poll_interval: raw.poll_interval,
            retry_delay: raw.retry_delay,
            wait_for_file: raw.wait_for_file,
        })
    }
}

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct RawPluginOptions {
    #[serde(deserialize_with = "reaction_plugin::time::deser_duration")]
    poll_interval: Duration,
    #[serde(deserialize_with = "reaction_plugin::time::deser_duration")]
    retry_delay: Duration,
    wait_for_file: bool,
}

impl Default for RawPluginOptions {
    fn default() -> Self {
        let options = PluginOptions::default();
        Self {
            poll_interval: options.poll_interval,
            retry_delay: options.retry_delay,
            wait_for_file: options.wait_for_file,
        }
    }
}

impl RawPluginOptions {
    fn validate(&self) -> Result<(), String> {
        if self.poll_interval < MIN_POLL_INTERVAL || self.poll_interval > MAX_INTERVAL {
            return Err(format!(
                "poll_interval must be between 50ms and 1h, got {:?}",
                self.poll_interval
            ));
        }
        if self.retry_delay < MIN_RETRY_DELAY || self.retry_delay > MAX_INTERVAL {
            return Err(format!(
                "retry_delay must be between 1ms and 1h, got {:?}",
                self.retry_delay
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum Start {
    #[default]
    End,
    Beginning,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum Timestamp {
    #[default]
    Receive,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum TruncateDetection {
    #[default]
    Size,
    #[serde(rename = "size+mtime")]
    SizeMtime,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StreamOptions {
    pub path: Option<String>,
    pub glob: Option<String>,
    pub exclude: Vec<String>,
    pub start: Start,
    pub max_line_bytes: usize,
    pub strip_cr: bool,
    pub strip_ansi: bool,
    pub timestamp: Timestamp,
    pub prefix: String,
    pub truncate_detection: TruncateDetection,
}

impl Default for StreamOptions {
    fn default() -> Self {
        Self {
            path: None,
            glob: None,
            exclude: Vec::new(),
            start: Start::End,
            max_line_bytes: 65536,
            strip_cr: true,
            strip_ansi: false,
            timestamp: Timestamp::Receive,
            prefix: String::new(),
            truncate_detection: TruncateDetection::Size,
        }
    }
}

impl StreamOptions {
    pub fn parse(stream_name: &str, config: Value) -> Result<Self, String> {
        let options: Self = serde_json::from_value(config.into())
            .map_err(|err| format!("stream {stream_name}: invalid options: {err}"))?;
        options.validate(stream_name)?;
        Ok(options)
    }

    fn validate(&self, stream_name: &str) -> Result<(), String> {
        let prefix = || format!("stream {stream_name}:");

        match (&self.path, &self.glob) {
            (None, None) => {
                return Err(format!("{} one of path or glob is required", prefix()));
            }
            (Some(_), Some(_)) => {
                return Err(format!("{} path and glob are mutually exclusive", prefix()));
            }
            _ => {}
        }

        if let Some(path) = &self.path
            && path.trim().is_empty()
        {
            return Err(format!("{} path must not be empty", prefix()));
        }
        if let Some(pattern) = &self.glob
            && pattern.trim().is_empty()
        {
            return Err(format!("{} glob must not be empty", prefix()));
        }

        if !self.exclude.is_empty() && self.glob.is_none() {
            return Err(format!("{} exclude is only valid with glob", prefix()));
        }
        if self.exclude.iter().any(|pattern| pattern.trim().is_empty()) {
            return Err(format!("{} exclude patterns must not be empty", prefix()));
        }

        if self.max_line_bytes == 0 || self.max_line_bytes > MAX_LINE_BYTES {
            return Err(format!(
                "{} max_line_bytes must be between 1 and {MAX_LINE_BYTES}",
                prefix()
            ));
        }

        if let Some(pattern) = &self.glob
            && let Err(err) = Pattern::new(pattern)
        {
            return Err(format!("{} invalid glob pattern: {err}", prefix()));
        }
        for pattern in &self.exclude {
            if let Err(err) = Pattern::new(pattern) {
                return Err(format!(
                    "{} invalid exclude glob {pattern:?}: {err}",
                    prefix()
                ));
            }
        }

        template::validate(&self.prefix)
            .map_err(|err| format!("{} invalid prefix: {err}", prefix()))?;

        Ok(())
    }
}
