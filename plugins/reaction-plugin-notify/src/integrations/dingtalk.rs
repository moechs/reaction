use base64::Engine;
use hmac::{Hmac, KeyInit, Mac};
use reqwest::Client;
use serde_json::json;
use sha2::Sha256;

use super::{NotifyError, request_json};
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
        url.push_str(&format!("{separator}timestamp={timestamp}&sign={sign}"));
    }

    let body = json!({
        "msgtype": "markdown",
        "markdown": {
            "title": delivery.title,
            "text": format!("{}\n{}", delivery.title, delivery.message),
        },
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

fn sign(secret: &str, timestamp: &str) -> Result<String, NotifyError> {
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes())
        .map_err(|_| NotifyError::permanent("invalid dingtalk secret"))?;
    mac.update(format!("{timestamp}\n{secret}").as_bytes());
    Ok(base64::engine::general_purpose::URL_SAFE.encode(mac.finalize().into_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signature_is_stable() {
        let a = sign("secret", "1700000000000").expect("sign");
        let b = sign("secret", "1700000000000").expect("sign");
        assert_eq!(a, b);
        assert_ne!(a, sign("secret", "1700000000001").expect("sign"));
    }
}
