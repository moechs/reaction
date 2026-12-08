use reqwest::Client;
use serde_json::json;

use super::{NotifyError, request_json};
use crate::{config::Common, store::Delivery};

pub async fn send(
    webhook_url: &str,
    delivery: &Delivery,
    client: &Client,
    common: &Common,
) -> Result<(), NotifyError> {
    let body = json!({
        "text": delivery.message,
        "attachments": [{
            "title": delivery.title,
            "text": delivery.notification["sources"],
            "fields": [
                {"title": "count", "value": delivery.notification["count"].to_string(), "short": true},
                {"title": "stream", "value": delivery.notification["stream"].as_str().unwrap_or(""), "short": true},
            ],
        }],
    });
    request_json(
        client,
        "POST",
        webhook_url,
        &Default::default(),
        &body,
        common.timeout,
    )
    .await
}
