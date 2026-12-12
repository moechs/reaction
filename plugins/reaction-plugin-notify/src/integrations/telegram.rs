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
    let mut body = json!({
        "chat_id": chat_id,
        "text": format_text(delivery, parse_mode),
    });
    if !parse_mode.is_empty() {
        body["parse_mode"] = json!(parse_mode);
    }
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

/// Telegram rejects unescaped entities, so text is escaped to match `parse_mode`.
fn format_text(delivery: &Delivery, parse_mode: &str) -> String {
    let text = format!("{}\n{}", delivery.title, delivery.message);
    match parse_mode {
        "MarkdownV2" => escape_markdown_v2(&text),
        "HTML" => escape_html(&text),
        _ => text,
    }
}

fn escape_markdown_v2(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len() * 2);
    for character in text.chars() {
        if matches!(
            character,
            '_' | '*'
                | '['
                | ']'
                | '('
                | ')'
                | '~'
                | '`'
                | '>'
                | '#'
                | '+'
                | '-'
                | '='
                | '|'
                | '{'
                | '}'
                | '.'
                | '!'
                | '\\'
        ) {
            escaped.push('\\');
        }
        escaped.push(character);
    }
    escaped
}

fn escape_html(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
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
    use std::collections::BTreeSet;

    #[test]
    fn custom_api_url_is_used_without_double_slash() {
        assert_eq!(
            send_message_url("https://tg.example.com/", "token"),
            "https://tg.example.com/bottoken/sendMessage"
        );
    }

    #[test]
    fn markdown_v2_reserved_characters_are_escaped() {
        assert_eq!(
            escape_markdown_v2("reaction: ssh 192.0.2.10 count=2!"),
            "reaction: ssh 192\\.0\\.2\\.10 count\\=2\\!"
        );
    }

    #[test]
    fn html_reserved_characters_are_escaped() {
        assert_eq!(escape_html("<ssh> & alert"), "&lt;ssh&gt; &amp; alert");
    }

    #[test]
    fn text_is_unchanged_without_parse_mode() {
        let delivery = Delivery {
            id: "x".into(),
            receiver: "tg".into(),
            notification: serde_json::json!({}),
            title: "reaction: ssh alert".into(),
            message: "ssh: 192.0.2.10 count=2".into(),
            attempts: 0,
            event_keys: BTreeSet::new(),
        };
        assert_eq!(
            format_text(&delivery, ""),
            "reaction: ssh alert\nssh: 192.0.2.10 count=2"
        );
    }
}
