pub mod alertmanager;
pub mod dingtalk;
pub mod email;
pub mod feishu;
pub mod slack;
pub mod telegram;
pub mod webhook;

use std::collections::BTreeMap;

use reqwest::{Client, Method, StatusCode};

use crate::{config::Receiver, store::Delivery};

#[derive(Debug)]
pub struct NotifyError {
    pub transient: bool,
    pub message: String,
}

impl NotifyError {
    pub fn transient(message: impl Into<String>) -> Self {
        Self {
            transient: true,
            message: message.into(),
        }
    }

    pub fn permanent(message: impl Into<String>) -> Self {
        Self {
            transient: false,
            message: message.into(),
        }
    }
}

pub async fn send(
    receiver: &Receiver,
    delivery: &Delivery,
    client: &Client,
) -> Result<(), NotifyError> {
    match receiver {
        Receiver::Webhook {
            common,
            url,
            method,
            headers,
            body,
        } => {
            webhook::send(
                url,
                method,
                headers,
                body.as_ref(),
                delivery,
                client,
                common,
            )
            .await
        }
        Receiver::Alertmanager { common, url } => {
            alertmanager::send(url, delivery, client, common).await
        }
        Receiver::Slack {
            common,
            webhook_url,
        } => slack::send(webhook_url, delivery, client, common).await,
        Receiver::Dingtalk {
            common,
            webhook_url,
            secret,
        } => dingtalk::send(webhook_url, secret.as_deref(), delivery, client, common).await,
        Receiver::Feishu {
            common,
            webhook_url,
            secret,
        } => feishu::send(webhook_url, secret.as_deref(), delivery, client, common).await,
        Receiver::Telegram {
            common,
            bot_token,
            chat_id,
            api_url,
            parse_mode,
        } => {
            telegram::send(
                api_url, bot_token, chat_id, parse_mode, delivery, client, common,
            )
            .await
        }
        Receiver::Email { .. } => email::send(receiver, delivery).await,
    }
}

pub async fn request_json(
    client: &Client,
    method: &str,
    url: &str,
    headers: &BTreeMap<String, String>,
    body: &serde_json::Value,
    timeout: std::time::Duration,
) -> Result<(), NotifyError> {
    request_json_response(client, method, url, headers, body, timeout)
        .await
        .map(|_| ())
}

/// Sends a JSON request and returns the decoded response body.
///
/// A successful HTTP status with a non-JSON body yields [`serde_json::Value::Null`].
/// Channels that report errors inside a 200 response parse the returned value.
pub async fn request_json_response(
    client: &Client,
    method: &str,
    url: &str,
    headers: &BTreeMap<String, String>,
    body: &serde_json::Value,
    timeout: std::time::Duration,
) -> Result<serde_json::Value, NotifyError> {
    let method = Method::from_bytes(method.to_ascii_uppercase().as_bytes())
        .map_err(|_| NotifyError::permanent("unsupported HTTP method"))?;
    let mut request = client
        .request(method, url)
        .timeout(timeout)
        .header("content-type", "application/json")
        .json(body);
    for (name, value) in headers {
        request = request.header(name, value);
    }

    let response = request.send().await.map_err(|err| {
        if err.is_timeout() {
            NotifyError::transient("request timeout")
        } else if err.is_connect() {
            NotifyError::transient("connection error")
        } else {
            NotifyError::transient("request error")
        }
    })?;
    check_status(response.status())?;
    let text = response
        .text()
        .await
        .map_err(|err| NotifyError::transient(format!("reading HTTP response: {err}")))?;
    Ok(serde_json::from_str(&text).unwrap_or(serde_json::Value::Null))
}

pub fn check_status(status: StatusCode) -> Result<(), NotifyError> {
    if status.is_success() {
        return Ok(());
    }
    let code = status.as_u16();
    let transient = code == 408 || code == 429 || status.is_server_error();
    Err(NotifyError {
        transient,
        message: format!("HTTP status {code}"),
    })
}

/// Reads a channel status field, accepting both JSON numbers and strings.
pub fn response_code(response: &serde_json::Value, field: &str) -> Option<i64> {
    match response.get(field) {
        Some(serde_json::Value::Number(number)) => number.as_i64(),
        Some(serde_json::Value::String(text)) => text.parse().ok(),
        _ => None,
    }
}

/// Render a notification value as a plain string for APIs whose fields must
/// be strings (e.g. Slack attachment text, Alertmanager annotations). Arrays
/// such as `sources` are joined; numbers and strings use their natural form.
pub(crate) fn display_value(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(text) => text.clone(),
        serde_json::Value::Array(items) => items
            .iter()
            .map(display_value)
            .collect::<Vec<_>>()
            .join(", "),
        serde_json::Value::Null => String::new(),
        other => other.to_string(),
    }
}
