use base64::Engine;
use hmac::{Hmac, KeyInit, Mac};
use reqwest::Client;
use serde_json::{Value, json};
use sha2::Sha256;

use super::{NotifyError, request_json_response, response_code};
use crate::{config::Common, store::Delivery};

type HmacSha256 = Hmac<Sha256>;

pub async fn send(
    webhook_url: &str,
    secret: Option<&str>,
    delivery: &Delivery,
    client: &Client,
    common: &Common,
) -> Result<(), NotifyError> {
    let mut body = json!({
        "msg_type": "text",
        "content": {"text": format!("{}\n{}", delivery.title, delivery.message)},
    });
    if let Some(secret) = secret {
        let timestamp = chrono::Utc::now().timestamp().to_string();
        let sign = sign(secret, &timestamp)?;
        let object = body.as_object_mut().expect("json object");
        object.insert("timestamp".into(), Value::String(timestamp));
        object.insert("sign".into(), Value::String(sign));
    }
    let response = request_json_response(
        client,
        "POST",
        webhook_url,
        &Default::default(),
        &body,
        common.timeout,
    )
    .await?;
    check_response(&response)
}

/// Feishu signs with `timestamp + "\n" + secret` as the HMAC key and an empty message.
fn sign(secret: &str, timestamp: &str) -> Result<String, NotifyError> {
    let string_to_sign = format!("{timestamp}\n{secret}");
    let mut mac = HmacSha256::new_from_slice(string_to_sign.as_bytes())
        .map_err(|_| NotifyError::permanent("invalid feishu secret"))?;
    mac.update(b"");
    Ok(base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes()))
}

fn check_response(response: &Value) -> Result<(), NotifyError> {
    let Some(code) = response_code(response, "code") else {
        // A 200 without a status field means the answer did not come from Feishu.
        return Err(NotifyError::transient("feishu response has no code field"));
    };
    if code == 0 {
        return Ok(());
    }
    let message = response
        .get("msg")
        .and_then(Value::as_str)
        .unwrap_or("unknown error");
    Err(NotifyError {
        // 11232 is Feishu's frequency limit.
        transient: code == 11232,
        message: format!("feishu error {code}: {message}"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sign_uses_timestamp_and_secret_as_the_hmac_key() {
        let timestamp = "1700000000";
        let secret = "secret";
        let expected = {
            let mut mac = HmacSha256::new_from_slice(format!("{timestamp}\n{secret}").as_bytes())
                .expect("hmac key");
            mac.update(b"");
            base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes())
        };
        assert_eq!(sign(secret, timestamp).expect("sign"), expected);
        assert_ne!(sign(secret, "1700000001").expect("sign"), expected);
    }

    #[test]
    fn response_errors_are_classified() {
        assert!(check_response(&serde_json::json!({"code": 0})).is_ok());
        assert!(check_response(&serde_json::json!({"code": "0"})).is_ok());
        assert!(
            check_response(&serde_json::json!({}))
                .unwrap_err()
                .transient
        );
        assert!(
            !check_response(&serde_json::json!({"code": 19021}))
                .unwrap_err()
                .transient
        );
        assert!(
            check_response(&serde_json::json!({"code": 11232}))
                .unwrap_err()
                .transient
        );
    }
}
