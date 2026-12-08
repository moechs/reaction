use reqwest::Client;
use serde_json::json;

use super::{NotifyError, request_json};
use crate::{config::Common, store::Delivery};

pub async fn send(
    bot_token: &str,
    chat_id: &str,
    parse_mode: &str,
    delivery: &Delivery,
    client: &Client,
    common: &Common,
) -> Result<(), NotifyError> {
    let url = format!("https://api.telegram.org/bot{bot_token}/sendMessage");
    let body = json!({
        "chat_id": chat_id,
        "text": delivery.message,
        "parse_mode": parse_mode,
    });
    request_json(
        client,
        "POST",
        &url,
        &Default::default(),
        &body,
        common.timeout,
    )
    .await
}
