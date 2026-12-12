use std::{collections::BTreeMap, sync::OnceLock};

use chrono::{DateTime, Utc};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "lowercase")]
pub enum MergeScope {
    #[default]
    Stream,
    Global,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct MergeKey {
    pub scope: MergeScope,
    /// The stream name for Stream scope; `None` for Global. Older persisted
    /// entries predate this field and deserialize it as `None`.
    #[serde(default)]
    pub scope_value: Option<String>,
    pub values: Vec<(String, String)>,
}

impl MergeKey {
    pub fn new(
        scope: MergeScope,
        scope_value: Option<String>,
        values: BTreeMap<String, String>,
    ) -> Self {
        Self {
            scope,
            scope_value: if scope == MergeScope::Stream {
                scope_value
            } else {
                None
            },
            values: values.into_iter().collect(),
        }
    }

    pub fn canonical(&self) -> String {
        let scope = match self.scope {
            MergeScope::Stream => "stream",
            MergeScope::Global => "global",
        };
        // Length-prefix every field so distinct (scope, stream, values) tuples
        // cannot collide through delimiter characters in pattern values.
        let mut input = format!("v2|{scope}");
        if let Some(stream) = &self.scope_value {
            input.push_str(&format!("|{}:{}", stream.len(), stream));
        }
        for (name, value) in &self.values {
            input.push_str(&format!(
                "|{}:{}:{}:{}",
                name.len(),
                name,
                value.len(),
                value
            ));
        }
        input
    }

    pub fn event_id(&self, first_seen: &DateTime<Utc>) -> String {
        format!(
            "{:016x}",
            fnv1a64(&format!(
                "v2|{}|{}",
                self.canonical(),
                first_seen.timestamp_millis()
            ))
        )
    }
}

fn placeholder_regex() -> &'static Regex {
    static REGEX: OnceLock<Regex> = OnceLock::new();
    REGEX.get_or_init(|| Regex::new(r"<([A-Za-z0-9_.-]+)>").expect("static placeholder regex"))
}

fn fnv1a64(input: &str) -> u64 {
    let mut hash = 0xcbf29ce484222325u64;
    for byte in input.bytes() {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

/// Stable identity for one action execution received from reaction core.
///
/// Unlike `event_id`, this key never uses the plugin's receive time, so a
/// restarted core that replays the same trigger produces the same key.
pub fn event_key(
    source: &str,
    values: &BTreeMap<String, String>,
    trigger_time: &DateTime<Utc>,
) -> String {
    let mut input = format!("v1|{}:", source.len());
    input.push_str(source);
    for (name, value) in values {
        input.push_str(&format!(
            "|{}:{}:{}:{}",
            name.len(),
            name,
            value.len(),
            value
        ));
    }
    input.push_str(&format!(
        "|{}:{}",
        trigger_time.timestamp(),
        trigger_time.timestamp_subsec_nanos()
    ));
    format!("{:016x}", fnv1a64(&input))
}

pub fn event_source(stream: &str, filter: &str, action: &str) -> String {
    format!("{stream}.{filter}.{action}")
}

#[derive(Debug, Clone)]
pub struct RenderInput {
    pub key: MergeKey,
    pub values: BTreeMap<String, String>,
    pub stream: String,
    pub filter: String,
    pub action: String,
    pub sources: Vec<String>,
    pub count: u32,
    pub first_seen: DateTime<Utc>,
    pub last_seen: DateTime<Utc>,
    pub trigger_time: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct RenderContext {
    pub values: BTreeMap<String, String>,
    pattern_values: BTreeMap<String, String>,
    pub key: MergeKey,
    pub sources: Vec<String>,
    pub count: u32,
    pub first_seen: DateTime<Utc>,
    pub last_seen: DateTime<Utc>,
    pub trigger_time: DateTime<Utc>,
    pub event_id: String,
}

impl RenderContext {
    pub fn new(input: RenderInput) -> Self {
        let RenderInput {
            key,
            values,
            stream,
            filter,
            action,
            sources,
            count,
            first_seen,
            last_seen,
            trigger_time,
        } = input;
        let event_id = key.event_id(&first_seen);
        let pattern_values = values.clone();
        let mut all = values;
        all.insert("stream".into(), stream);
        all.insert("filter".into(), filter);
        all.insert("action".into(), action);
        all.insert("count".into(), count.to_string());
        all.insert("first_seen".into(), first_seen.to_rfc3339());
        all.insert("last_seen".into(), last_seen.to_rfc3339());
        all.insert("trigger_time".into(), trigger_time.to_rfc3339());
        all.insert("sources".into(), sources.join(", "));
        all.insert("event_id".into(), event_id.clone());

        Self {
            values: all,
            pattern_values,
            key,
            sources,
            count,
            first_seen,
            last_seen,
            trigger_time,
            event_id,
        }
    }

    pub fn render(&self, template: &str) -> String {
        placeholder_regex()
            .replace_all(template, |captures: &regex::Captures| {
                self.values
                    .get(&captures[1])
                    .map(String::as_str)
                    .unwrap_or(&captures[0])
                    .to_string()
            })
            .into_owned()
    }

    pub fn default_message(&self) -> String {
        if self.values.contains_key("ip") {
            self.render("<stream>: <ip> count=<count>")
        } else {
            self.render("<stream>: <action> count=<count>")
        }
    }

    pub fn default_title(&self) -> String {
        self.render("reaction: <stream> <action>")
    }

    pub fn notification(&self, title: &str, message: &str) -> serde_json::Value {
        let scope = match self.key.scope {
            MergeScope::Stream => "stream",
            MergeScope::Global => "global",
        };
        let key = self.key.values.iter().cloned().collect::<BTreeMap<_, _>>();

        json!({
            "source": "reaction",
            "event_id": self.event_id,
            "scope": scope,
            "stream": self.values.get("stream"),
            "filter": self.values.get("filter"),
            "action": self.values.get("action"),
            "key": key,
            "values": self.pattern_values,
            "sources": self.sources,
            "count": self.count,
            "title": title,
            "first_seen": self.first_seen.to_rfc3339(),
            "last_seen": self.last_seen.to_rfc3339(),
            "trigger_time": self.trigger_time.to_rfc3339(),
            "message": message,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_scope_keys_differ_across_streams() {
        let values = BTreeMap::from([("ip".into(), "192.0.2.10".into())]);
        let ssh = MergeKey::new(MergeScope::Stream, Some("ssh".into()), values.clone());
        let nginx = MergeKey::new(MergeScope::Stream, Some("nginx".into()), values);

        assert_ne!(ssh.canonical(), nginx.canonical());
    }

    #[test]
    fn global_scope_keys_ignore_stream() {
        let values = BTreeMap::from([("ip".into(), "192.0.2.10".into())]);
        let a = MergeKey::new(MergeScope::Global, Some("ssh".into()), values.clone());
        let b = MergeKey::new(MergeScope::Global, Some("nginx".into()), values);

        assert_eq!(a.canonical(), b.canonical());
        assert_eq!(a.scope_value, None);
    }

    #[test]
    fn canonical_values_with_delimiters_do_not_collide() {
        let a = MergeKey::new(
            MergeScope::Global,
            None,
            BTreeMap::from([("a".into(), "1".into()), ("b".into(), "2".into())]),
        );
        let b = MergeKey::new(
            MergeScope::Global,
            None,
            BTreeMap::from([("a".into(), "1,b=2".into())]),
        );

        assert_ne!(a.canonical(), b.canonical());
    }

    fn ctx() -> RenderContext {
        let mut values = BTreeMap::new();
        values.insert("ip".into(), "192.0.2.10".into());
        let now = Utc::now();
        RenderContext::new(RenderInput {
            key: MergeKey::new(MergeScope::Stream, Some("ssh".into()), values.clone()),
            values,
            stream: "ssh".into(),
            filter: "failedlogin".into(),
            action: "alert".into(),
            sources: vec!["ssh.failedlogin.alert".into()],
            count: 2,
            first_seen: now,
            last_seen: now,
            trigger_time: now,
        })
    }

    #[test]
    fn render_replaces_known_placeholders_once() {
        let ctx = ctx();
        assert_eq!(
            ctx.render("<stream>: <ip> count=<count>"),
            "ssh: 192.0.2.10 count=2"
        );
        assert_eq!(ctx.render("<unknown>"), "<unknown>");
    }

    #[test]
    fn event_id_is_stable() {
        let ctx = ctx();
        assert_eq!(ctx.event_id, ctx.key.event_id(&ctx.first_seen));
        assert_eq!(ctx.event_id.len(), 16);
    }

    #[test]
    fn notification_contains_merge_metadata() {
        let ctx = ctx();
        let notification = ctx.notification("reaction: ssh alert", "hello");
        assert_eq!(notification["source"], "reaction");
        assert_eq!(notification["title"], "reaction: ssh alert");
        assert_eq!(notification["count"], 2);
        assert_eq!(notification["key"]["ip"], "192.0.2.10");
        assert_eq!(notification["values"]["ip"], "192.0.2.10");
        assert_eq!(notification["message"], "hello");
    }

    #[test]
    fn event_key_is_stable_and_scoped_to_source_values_and_time() {
        let values = BTreeMap::from([
            ("ip".into(), "192.0.2.10".into()),
            ("user".into(), "root".into()),
        ]);
        let time = DateTime::parse_from_rfc3339("2026-01-01T00:00:00.123456789Z")
            .expect("time")
            .with_timezone(&Utc);
        let later_time = time + chrono::Duration::milliseconds(1);
        let source = event_source("ssh", "failedlogin", "alert");

        assert_eq!(
            event_key(&source, &values, &time),
            event_key(&source, &values, &time)
        );
        assert_ne!(
            event_key(&source, &values, &time),
            event_key(&source, &values, &later_time)
        );
        assert_ne!(
            event_key(&source, &values, &time),
            event_key(
                &event_source("cluster_events", "peer_ban", "alert"),
                &values,
                &time
            )
        );
        assert_ne!(
            event_key(&source, &values, &time),
            event_key(
                &source,
                &BTreeMap::from([("ip".into(), "192.0.2.11".into())]),
                &time
            )
        );
    }
}
