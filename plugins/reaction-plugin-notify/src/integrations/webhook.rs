use std::{collections::BTreeMap, sync::OnceLock};

use regex::Regex;
use reqwest::Client;
use serde_json::Value;

use super::{NotifyError, request_json};
use crate::{config::Common, store::Delivery};

pub async fn send(
    url: &str,
    method: &str,
    headers: &BTreeMap<String, String>,
    body: Option<&Value>,
    delivery: &Delivery,
    client: &Client,
    common: &Common,
) -> Result<(), NotifyError> {
    let payload = match body {
        Some(template) => render_json(template, &delivery.notification),
        None => delivery.notification.clone(),
    };
    request_json(client, method, url, headers, &payload, common.timeout).await
}

fn render_json(value: &Value, context: &Value) -> Value {
    match value {
        Value::String(template) => Value::String(render_string(template, context)),
        Value::Array(values) => {
            Value::Array(values.iter().map(|v| render_json(v, context)).collect())
        }
        Value::Object(object) => Value::Object(
            object
                .iter()
                .map(|(key, value)| (key.clone(), render_json(value, context)))
                .collect(),
        ),
        other => other.clone(),
    }
}

fn render_string(template: &str, context: &Value) -> String {
    placeholder_regex()
        .replace_all(template, |captures: &regex::Captures| {
            lookup_with_values(context, &captures[1]).unwrap_or_else(|| captures[0].to_string())
        })
        .into_owned()
}

fn placeholder_regex() -> &'static Regex {
    static REGEX: OnceLock<Regex> = OnceLock::new();
    REGEX.get_or_init(|| Regex::new(r"<([A-Za-z0-9_.-]+)>").expect("static placeholder regex"))
}

/// Resolves `name`, `key.ip` or `values.ip`; bare names fall back to the `values` object.
fn lookup(context: &Value, path: &str) -> Option<String> {
    let mut current = context;
    for segment in path.split('.') {
        current = current.get(segment)?;
    }
    Some(match current {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    })
}

fn lookup_with_values(context: &Value, path: &str) -> Option<String> {
    lookup(context, path).or_else(|| lookup(context, &format!("values.{path}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn render_json_uses_notification_fields() {
        let context = serde_json::json!({"stream":"ssh","count":3});
        let template =
            serde_json::json!({"text":"<stream> count=<count>","keep":{"x":"<unknown>"}});
        let rendered = render_json(&template, &context);
        assert_eq!(rendered["text"], "ssh count=3");
        assert_eq!(rendered["keep"]["x"], "<unknown>");
    }

    #[test]
    fn render_json_reaches_pattern_values() {
        let context = serde_json::json!({
            "stream": "ssh",
            "key": {"ip": "192.0.2.10"},
            "values": {"ip": "192.0.2.10", "user": "root"},
        });
        let template = serde_json::json!({
            "bare": "<ip>",
            "keyed": "<key.ip>",
            "values": "<values.user>",
        });
        let rendered = render_json(&template, &context);
        assert_eq!(rendered["bare"], "192.0.2.10");
        assert_eq!(rendered["keyed"], "192.0.2.10");
        assert_eq!(rendered["values"], "root");
    }
}
