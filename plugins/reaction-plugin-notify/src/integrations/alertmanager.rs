use reqwest::Client;
use serde_json::{Map, Value, json};

use super::{NotifyError, display_value, request_json};
use crate::{config::Common, store::Delivery};

pub async fn send(
    url: &str,
    delivery: &Delivery,
    client: &Client,
    common: &Common,
) -> Result<(), NotifyError> {
    let notification = &delivery.notification;
    let mut labels: Map<String, Value> = Map::new();
    if let Some(key) = notification["key"].as_object() {
        for (name, value) in key {
            labels.insert(sanitize_label(name), value.clone());
        }
    }
    labels.insert("source".into(), json!("reaction"));
    labels.insert(
        "stream".into(),
        json!(display_value(&notification["stream"])),
    );
    labels.insert(
        "filter".into(),
        json!(display_value(&notification["filter"])),
    );
    labels.insert(
        "action".into(),
        json!(display_value(&notification["action"])),
    );

    let body = json!([{
        "labels": labels,
        "annotations": {
            "summary": delivery.title,
            "message": delivery.message,
            "sources": display_value(&notification["sources"]),
            "count": display_value(&notification["count"]),
        },
        "startsAt": notification["first_seen"],
        "endsAt": "0001-01-01T00:00:00Z",
        "generatorURL": format!("reaction://notify/{}", notification["event_id"].as_str().unwrap_or("")),
    }]);

    request_json(
        client,
        "POST",
        &alerts_url(url),
        &Default::default(),
        &body,
        common.timeout,
    )
    .await
}

/// Pattern names are not guaranteed to be valid Prometheus label names.
fn sanitize_label(name: &str) -> String {
    let mut label: String = name
        .chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || character == '_' {
                character
            } else {
                '_'
            }
        })
        .collect();
    if label.is_empty() || label.starts_with(|character: char| character.is_ascii_digit()) {
        label.insert(0, '_');
    }
    label
}

/// Completes a bare Alertmanager address with its alerts API path.
fn alerts_url(base: &str) -> String {
    match reqwest::Url::parse(base) {
        Ok(mut url) if url.path().is_empty() || url.path() == "/" => {
            url.set_path("/api/v2/alerts");
            url.to_string()
        }
        _ => base.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::{alerts_url, sanitize_label};
    use crate::{
        event::{MergeKey, MergeScope, RenderContext, RenderInput},
        store::Delivery,
    };
    use chrono::Utc;
    use std::collections::{BTreeMap, BTreeSet};

    #[test]
    fn alertmanager_payload_uses_pattern_values_as_labels() {
        let now = Utc::now();
        let values = BTreeMap::from([("ip".into(), "192.0.2.10".into())]);
        let ctx = RenderContext::new(RenderInput {
            key: MergeKey::new(MergeScope::Stream, Some("ssh".into()), values.clone()),
            values,
            stream: "ssh".into(),
            filter: "f".into(),
            action: "a".into(),
            sources: vec!["ssh.f.a".into()],
            count: 2,
            first_seen: now,
            last_seen: now,
            trigger_time: now,
        });
        let delivery = Delivery {
            id: "x".into(),
            receiver: "am".into(),
            notification: ctx.notification("reaction: ssh alert", "hello"),
            title: "reaction: ssh alert".into(),
            message: "hello".into(),
            attempts: 0,
            event_keys: BTreeSet::new(),
        };
        let notification = &delivery.notification;
        assert_eq!(notification["key"]["ip"], "192.0.2.10");
        assert_eq!(notification["count"], 2);
    }

    #[test]
    fn bare_url_gets_the_alerts_api_path() {
        assert_eq!(
            alerts_url("http://alertmanager.example.com:9093"),
            "http://alertmanager.example.com:9093/api/v2/alerts"
        );
        assert_eq!(
            alerts_url("http://alertmanager.example.com:9093/"),
            "http://alertmanager.example.com:9093/api/v2/alerts"
        );
        assert_eq!(
            alerts_url("http://alertmanager.example.com:9093/custom"),
            "http://alertmanager.example.com:9093/custom"
        );
    }

    #[test]
    fn label_names_are_sanitized() {
        assert_eq!(sanitize_label("ip"), "ip");
        assert_eq!(sanitize_label("app.name"), "app_name");
        assert_eq!(sanitize_label("user-name"), "user_name");
        assert_eq!(sanitize_label("2fa"), "_2fa");
    }
}
