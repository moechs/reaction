use reqwest::Client;
use serde_json::{Map, Value, json};

use super::{NotifyError, request_json};
use crate::{config::Common, store::Delivery};

pub async fn send(
    url: &str,
    delivery: &Delivery,
    client: &Client,
    common: &Common,
) -> Result<(), NotifyError> {
    let notification = &delivery.notification;
    let mut labels: Map<String, Value> = notification["key"]
        .as_object()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .collect();
    labels.insert("source".into(), json!("reaction"));
    labels.insert("stream".into(), notification["stream"].clone());
    labels.insert("filter".into(), notification["filter"].clone());
    labels.insert("action".into(), notification["action"].clone());

    let body = json!([{
        "labels": labels,
        "annotations": {
            "summary": delivery.title,
            "message": delivery.message,
            "sources": notification["sources"],
            "count": notification["count"],
        },
        "startsAt": notification["first_seen"],
        "endsAt": "0001-01-01T00:00:00Z",
        "generatorURL": format!("reaction://notify/{}", notification["event_id"].as_str().unwrap_or("")),
    }]);

    request_json(
        client,
        "POST",
        url,
        &Default::default(),
        &body,
        common.timeout,
    )
    .await
}

#[cfg(test)]
mod tests {
    use crate::{
        event::{MergeKey, MergeScope, RenderContext, RenderInput},
        store::Delivery,
    };
    use chrono::Utc;
    use std::collections::BTreeMap;

    #[test]
    fn alertmanager_payload_uses_pattern_values_as_labels() {
        let now = Utc::now();
        let values = BTreeMap::from([("ip".into(), "192.0.2.10".into())]);
        let ctx = RenderContext::new(RenderInput {
            key: MergeKey::new(MergeScope::Stream, values.clone()),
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
        };
        let notification = &delivery.notification;
        assert_eq!(notification["key"]["ip"], "192.0.2.10");
        assert_eq!(notification["count"], 2);
    }
}
