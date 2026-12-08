use std::collections::BTreeMap;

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
    let re = Regex::new(r"<([A-Za-z0-9_.-]+)>").expect("static placeholder regex");
    re.replace_all(template, |captures: &regex::Captures| {
        context
            .get(&captures[1])
            .map(|value| match value {
                Value::String(text) => text.clone(),
                other => other.to_string(),
            })
            .unwrap_or_else(|| captures[0].to_string())
    })
    .into_owned()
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
}
