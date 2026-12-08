use reqwest::Client;
use serde_json::json;

use super::{NotifyError, request_json};
use crate::{config::Common, store::Delivery};

pub async fn send(
    api_url: &str,
    bot_token: &str,
    chat_id: &str,
    parse_mode: &str,
    delivery: &Delivery,
    client: &Client,
    common: &Common,
) -> Result<(), NotifyError> {
    let url = send_message_url(api_url, bot_token);
    let body = json!({
        "chat_id": chat_id,
        "text": format!("{}\n{}", delivery.title, delivery.message),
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

fn send_message_url(api_url: &str, bot_token: &str) -> String {
    format!(
        "{}/bot{bot_token}/sendMessage",
        api_url.trim_end_matches('/')
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn custom_api_url_is_used_without_double_slash() {
        assert_eq!(
            send_message_url("https://tg.example.com/", "token"),
            "https://tg.example.com/bottoken/sendMessage"
        );
    }
}
