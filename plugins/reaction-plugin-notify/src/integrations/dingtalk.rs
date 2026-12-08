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
    let mut url = webhook_url.to_string();
    if let Some(secret) = secret {
        let timestamp = chrono::Utc::now().timestamp_millis().to_string();
        let sign = sign(secret, &timestamp)?;
        let separator = if url.contains('?') { '&' } else { '?' };
        url.push_str(&format!(
            "{separator}timestamp={timestamp}&sign={}",
            percent_encode(&sign)
        ));
    }

    let body = json!({
        "msgtype": "markdown",
        "markdown": {
            "title": delivery.title,
            "text": format!("{}\n{}", delivery.title, delivery.message),
        },
    });
    let response = request_json_response(
        client,
        "POST",
        &url,
        &Default::default(),
        &body,
        common.timeout,
    )
    .await?;
    check_response(&response)
}

/// DingTalk signs with the secret as HMAC key and `timestamp + "\n" + secret` as message.
fn sign(secret: &str, timestamp: &str) -> Result<String, NotifyError> {
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes())
        .map_err(|_| NotifyError::permanent("invalid dingtalk secret"))?;
    mac.update(format!("{timestamp}\n{secret}").as_bytes());
    Ok(base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes()))
}

/// Escapes the Base64 characters that are not safe in a query value.
fn percent_encode(sign: &str) -> String {
    let mut encoded = String::with_capacity(sign.len() + 6);
    for byte in sign.bytes() {
        match byte {
            b'+' => encoded.push_str("%2B"),
            b'/' => encoded.push_str("%2F"),
            b'=' => encoded.push_str("%3D"),
            other => encoded.push(char::from(other)),
        }
    }
    encoded
}

fn check_response(response: &Value) -> Result<(), NotifyError> {
    let Some(code) = response_code(response, "errcode") else {
        // A 200 without a status field means the answer did not come from DingTalk.
        return Err(NotifyError::transient(
            "dingtalk response has no errcode field",
        ));
    };
    if code == 0 {
        return Ok(());
    }
    let message = response
        .get("errmsg")
        .and_then(Value::as_str)
        .unwrap_or("unknown error");
    Err(NotifyError {
        // 130101 is DingTalk's rate limit.
        transient: code == 130101,
        message: format!("dingtalk error {code}: {message}"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reference(secret: &str, timestamp: &str) -> String {
        let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).expect("hmac key");
        mac.update(format!("{timestamp}\n{secret}").as_bytes());
        base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes())
    }

    #[test]
    fn signature_matches_the_documented_algorithm() {
        let a = sign("secret", "1700000000000").expect("sign");
        assert_eq!(a, reference("secret", "1700000000000"));
        assert_ne!(a, sign("secret", "1700000000001").expect("sign"));
    }

    #[test]
    fn signature_is_percent_encoded() {
        assert_eq!(percent_encode("a+b/c="), "a%2Bb%2Fc%3D");
        assert_eq!(percent_encode("abc"), "abc");
    }

    #[test]
    fn response_errors_are_classified() {
        assert!(check_response(&serde_json::json!({"errcode": 0})).is_ok());
        assert!(check_response(&serde_json::json!({"errcode": "0"})).is_ok());
        assert!(
            check_response(&serde_json::json!({}))
                .unwrap_err()
                .transient
        );
        assert!(
            !check_response(&serde_json::json!({"errcode": 310000}))
                .unwrap_err()
                .transient
        );
        assert!(
            check_response(&serde_json::json!({"errcode": 130101}))
                .unwrap_err()
                .transient
        );
    }
}
