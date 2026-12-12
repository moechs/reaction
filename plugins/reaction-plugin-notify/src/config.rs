use std::{
    collections::{BTreeMap, BTreeSet},
    net::IpAddr,
    path::{Path, PathBuf},
    time::Duration,
};

use ipnet::IpNet;
use reaction_plugin::{ActionConfig, Value};
use regex::Regex;
use serde::Deserialize;

use crate::event::MergeScope;

const DEFAULT_MERGE_WINDOW: Duration = Duration::from_secs(60);
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_RETRY_DELAY: Duration = Duration::from_secs(5);
const DEFAULT_MAX_RETRY_DELAY: Duration = Duration::from_secs(300);
const DEFAULT_MAX_IN_FLIGHT: usize = 4;
const DEFAULT_DEDUP_WINDOW: Duration = Duration::from_secs(7 * 24 * 60 * 60);
const DEFAULT_STATE_DIR: &str = "/var/lib/reaction";
const ALL_RECEIVERS: &str = "all";

#[derive(Clone)]
pub struct Config {
    pub key_patterns: Vec<String>,
    pub merge_scope: MergeScope,
    pub merge_window: Duration,
    pub dedup_window: Duration,
    pub ignore: Vec<IgnoreRule>,
    pub receivers: BTreeMap<String, Receiver>,
    pub state_dir: PathBuf,
    pub user_agent: String,
}

#[derive(Debug, Clone)]
pub struct ActionSettings {
    pub receivers: Vec<String>,
    pub key_patterns: Vec<String>,
    pub merge_scope: MergeScope,
    pub merge_window: Duration,
    pub title: Option<String>,
    pub message: Option<String>,
}

#[derive(Debug, Clone)]
pub struct IgnoreRule {
    stream: Option<String>,
    constraints: Vec<IgnoreConstraint>,
}

#[derive(Debug, Clone)]
enum IgnoreConstraint {
    Cidr {
        pattern: String,
        nets: Vec<IpNet>,
    },
    Exact {
        pattern: String,
        values: BTreeSet<String>,
    },
    Regex {
        pattern: String,
        regexes: Vec<Regex>,
    },
}

impl IgnoreRule {
    pub fn matches(&self, stream: &str, patterns: &BTreeMap<String, String>) -> bool {
        if self
            .stream
            .as_deref()
            .is_some_and(|expected| expected != stream)
        {
            return false;
        }
        self.constraints.iter().all(|constraint| match constraint {
            IgnoreConstraint::Cidr { pattern, nets } => patterns
                .get(pattern)
                .and_then(|value| parse_value_net(value))
                .is_some_and(|candidate| {
                    nets.iter().any(|allowed| net_contains(allowed, &candidate))
                }),
            IgnoreConstraint::Exact { pattern, values } => patterns
                .get(pattern)
                .is_some_and(|value| values.contains(value)),
            IgnoreConstraint::Regex { pattern, regexes } => patterns
                .get(pattern)
                .is_some_and(|value| regexes.iter().any(|regex| regex.is_match(value))),
        })
    }
}

#[derive(Clone, Deserialize)]
#[serde(default)]
pub struct Common {
    #[serde(deserialize_with = "reaction_plugin::time::deser_duration")]
    pub timeout: Duration,
    pub retry: u32,
    #[serde(deserialize_with = "reaction_plugin::time::deser_duration")]
    pub retry_delay: Duration,
    #[serde(deserialize_with = "reaction_plugin::time::deser_duration")]
    pub max_retry_delay: Duration,
    pub max_in_flight: usize,
    pub title: Option<String>,
    pub message: Option<String>,
}

impl Default for Common {
    fn default() -> Self {
        Self {
            timeout: DEFAULT_TIMEOUT,
            retry: 3,
            retry_delay: DEFAULT_RETRY_DELAY,
            max_retry_delay: DEFAULT_MAX_RETRY_DELAY,
            max_in_flight: DEFAULT_MAX_IN_FLIGHT,
            title: None,
            message: None,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum SmtpTls {
    #[default]
    Starttls,
    Tls,
    None,
}

#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum SmtpAuth {
    #[default]
    Login,
}

#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum EmailFormat {
    #[default]
    Text,
    Html,
}

#[derive(Clone, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum Receiver {
    Webhook {
        #[serde(flatten)]
        common: Common,
        url: String,
        #[serde(default = "default_method")]
        method: String,
        #[serde(default)]
        headers: BTreeMap<String, String>,
        body: Option<serde_json::Value>,
    },
    Alertmanager {
        #[serde(flatten)]
        common: Common,
        url: String,
    },
    Slack {
        #[serde(flatten)]
        common: Common,
        webhook_url: String,
    },
    Dingtalk {
        #[serde(flatten)]
        common: Common,
        webhook_url: String,
        secret: Option<String>,
    },
    Feishu {
        #[serde(flatten)]
        common: Common,
        webhook_url: String,
        secret: Option<String>,
    },
    Telegram {
        #[serde(flatten)]
        common: Common,
        bot_token: String,
        chat_id: String,
        #[serde(default = "default_telegram_api_url")]
        api_url: String,
        #[serde(default)]
        parse_mode: String,
    },
    Email {
        #[serde(flatten)]
        common: Common,
        smtp: String,
        #[serde(default = "default_smtp_port")]
        port: u16,
        #[serde(default)]
        tls: SmtpTls,
        #[serde(default)]
        auth: SmtpAuth,
        username: String,
        password: Option<String>,
        password_file: Option<String>,
        from: String,
        to: Vec<String>,
        #[serde(default)]
        format: EmailFormat,
    },
}

impl Receiver {
    pub fn common(&self) -> &Common {
        match self {
            Self::Webhook { common, .. }
            | Self::Alertmanager { common, .. }
            | Self::Slack { common, .. }
            | Self::Dingtalk { common, .. }
            | Self::Feishu { common, .. }
            | Self::Telegram { common, .. }
            | Self::Email { common, .. } => common,
        }
    }
}

fn default_method() -> String {
    "POST".into()
}

fn default_smtp_port() -> u16 {
    587
}

fn default_telegram_api_url() -> String {
    "https://api.telegram.org".into()
}

fn default_user_agent() -> String {
    format!("reaction/{}", env!("CARGO_PKG_VERSION"))
}

#[derive(Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct RawConfig {
    key_patterns: Vec<String>,
    merge_scope: MergeScope,
    #[serde(deserialize_with = "reaction_plugin::time::deser_duration")]
    merge_window: Duration,
    #[serde(deserialize_with = "reaction_plugin::time::deser_duration")]
    dedup_window: Duration,
    ignore: Vec<RawIgnoreRule>,
    receivers: BTreeMap<String, serde_json::Value>,
    state_dir: Option<String>,
    user_agent: Option<String>,
}

impl Default for RawConfig {
    fn default() -> Self {
        Self {
            key_patterns: vec!["ip".into()],
            merge_scope: MergeScope::Stream,
            merge_window: DEFAULT_MERGE_WINDOW,
            dedup_window: DEFAULT_DEDUP_WINDOW,
            ignore: Vec::new(),
            receivers: BTreeMap::new(),
            state_dir: None,
            user_agent: None,
        }
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct RawIgnoreRule {
    stream: Option<String>,
    cidr: BTreeMap<String, Vec<String>>,
    exact: BTreeMap<String, Vec<String>>,
    regex: BTreeMap<String, Vec<String>>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum RawReceivers {
    One(String),
    Many(Vec<String>),
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct RawActionOptions {
    receivers: Option<RawReceivers>,
    key_patterns: Option<Vec<String>>,
    merge_scope: Option<MergeScope>,
    #[serde(deserialize_with = "reaction_plugin::time::deser_opt_duration")]
    merge_window: Option<Duration>,
    title: Option<String>,
    message: Option<String>,
}

impl Config {
    pub fn parse(options: Vec<Value>) -> Result<Self, String> {
        let mut merged = Value::Null;
        for option in options {
            merged = merged.merge(option)?;
        }
        let raw: RawConfig = serde_json::from_value(merged.into())
            .map_err(|err| format!("invalid plugin options: {err}"))?;

        if raw.key_patterns.is_empty() {
            return Err("key_patterns must not be empty".into());
        }
        if raw.dedup_window.is_zero() {
            return Err("dedup_window must be greater than zero".into());
        }

        let mut ignore = Vec::with_capacity(raw.ignore.len());
        for (index, rule) in raw.ignore.iter().enumerate() {
            ignore.push(parse_ignore_rule(rule, index)?);
        }

        let mut receivers = BTreeMap::new();
        for (name, value) in &raw.receivers {
            validate_receiver_keys(value, name)?;
            let receiver: Receiver = serde_json::from_value(value.clone())
                .map_err(|err| format!("invalid receiver {name}: {err}"))?;
            validate_receiver(&receiver, name)?;
            receivers.insert(name.clone(), receiver);
        }

        let state_dir = resolve_state_directory(raw.state_dir.as_deref())?;
        for receiver in receivers.values_mut() {
            resolve_password_file(receiver, &state_dir);
        }

        let user_agent = raw.user_agent.unwrap_or_else(default_user_agent);
        if user_agent.parse::<reqwest::header::HeaderValue>().is_err() {
            return Err("user_agent must be a valid HTTP header value".into());
        }

        Ok(Self {
            key_patterns: raw.key_patterns,
            merge_scope: raw.merge_scope,
            merge_window: raw.merge_window,
            dedup_window: raw.dedup_window,
            ignore,
            receivers,
            state_dir,
            user_agent,
        })
    }

    /// Returns the directory holding `pending.json` and `deliveries.jsonl`.
    pub fn state_directory(&self) -> PathBuf {
        self.state_dir.clone()
    }

    fn all_receiver_names(&self) -> Vec<String> {
        self.receivers.keys().cloned().collect()
    }

    fn require_receiver(&self, action: &ActionConfig, name: &str) -> Result<(), String> {
        if self.receivers.contains_key(name) {
            Ok(())
        } else {
            Err(format!(
                "action {}: receiver {name} is not configured",
                action.action_name
            ))
        }
    }

    /// Resolves an action's `receivers` option to configured receiver names.
    ///
    /// A missing option, the literal `all`, or an empty list selects every
    /// configured receiver; otherwise each name must be configured.
    fn resolve_receivers(
        &self,
        action: &ActionConfig,
        spec: Option<RawReceivers>,
    ) -> Result<Vec<String>, String> {
        let names = match spec {
            None => self.all_receiver_names(),
            Some(RawReceivers::One(name)) if name == ALL_RECEIVERS => self.all_receiver_names(),
            Some(RawReceivers::One(name)) => {
                self.require_receiver(action, &name)?;
                vec![name]
            }
            Some(RawReceivers::Many(names))
                if names.is_empty() || names.iter().any(|name| name == ALL_RECEIVERS) =>
            {
                self.all_receiver_names()
            }
            Some(RawReceivers::Many(names)) => {
                for name in &names {
                    self.require_receiver(action, name)?;
                }
                names
            }
        };
        if names.is_empty() {
            return Err(format!(
                "action {}: no receivers are configured",
                action.action_name
            ));
        }
        Ok(names)
    }

    pub fn action_settings(&self, action: &ActionConfig) -> Result<ActionSettings, String> {
        let raw: RawActionOptions = serde_json::from_value(action.config.clone().into())
            .map_err(|err| format!("invalid options for action {}: {err}", action.action_name))?;

        let receivers = self.resolve_receivers(action, raw.receivers)?;

        let key_patterns = match raw.key_patterns {
            Some(patterns) => patterns,
            None => {
                if self
                    .key_patterns
                    .iter()
                    .all(|pattern| action.patterns.contains(pattern))
                {
                    self.key_patterns.clone()
                } else if action.patterns.iter().any(|pattern| pattern == "ip") {
                    vec!["ip".into()]
                } else {
                    return Err(format!(
                        "action {} has none of the configured key patterns; key_patterns must be specified",
                        action.action_name
                    ));
                }
            }
        };
        let mut seen = BTreeSet::new();
        if key_patterns.is_empty() {
            return Err(format!(
                "action {}: key_patterns must not be empty",
                action.action_name
            ));
        }
        for pattern in &key_patterns {
            if !action.patterns.contains(pattern) {
                return Err(format!(
                    "action {}: key pattern {pattern} is not available",
                    action.action_name
                ));
            }
            if !seen.insert(pattern.clone()) {
                return Err(format!(
                    "action {}: duplicate key pattern {pattern}",
                    action.action_name
                ));
            }
        }

        Ok(ActionSettings {
            receivers,
            key_patterns,
            merge_scope: raw.merge_scope.unwrap_or(self.merge_scope),
            merge_window: raw.merge_window.unwrap_or(self.merge_window),
            title: raw.title,
            message: raw.message,
        })
    }
}

fn parse_ignore_rule(raw: &RawIgnoreRule, index: usize) -> Result<IgnoreRule, String> {
    let mut constraints = Vec::new();

    for (pattern, values) in &raw.cidr {
        let mut nets = Vec::with_capacity(values.len());
        for value in values {
            nets.push(parse_net(value).map_err(|err| {
                format!("ignore rule {index}: cidr {pattern} value {value}: {err}")
            })?);
        }
        constraints.push(IgnoreConstraint::Cidr {
            pattern: pattern.clone(),
            nets,
        });
    }

    for (pattern, values) in &raw.exact {
        constraints.push(IgnoreConstraint::Exact {
            pattern: pattern.clone(),
            values: values.iter().cloned().collect(),
        });
    }

    for (pattern, values) in &raw.regex {
        let mut regexes = Vec::with_capacity(values.len());
        for value in values {
            regexes.push(Regex::new(value).map_err(|err| {
                format!("ignore rule {index}: regex {pattern} value {value}: {err}")
            })?);
        }
        constraints.push(IgnoreConstraint::Regex {
            pattern: pattern.clone(),
            regexes,
        });
    }

    if constraints.is_empty() {
        return Err(format!("ignore rule {index} has no constraints"));
    }

    Ok(IgnoreRule {
        stream: raw.stream.clone(),
        constraints,
    })
}

fn parse_net(value: &str) -> Result<IpNet, String> {
    if let Ok(net) = value.parse::<IpNet>() {
        return Ok(normalize_net(net));
    }
    match value.parse::<IpAddr>() {
        Ok(IpAddr::V4(ip)) => IpNet::new(ip.into(), 32).map_err(|err| err.to_string()),
        Ok(IpAddr::V6(ip)) => IpNet::new(ip.into(), 128).map_err(|err| err.to_string()),
        Err(err) => Err(err.to_string()),
    }
}

/// Reaction normalizes IPv4-mapped IPv6 addresses to IPv4, so rules must too.
fn normalize_net(net: IpNet) -> IpNet {
    if let IpNet::V6(v6) = &net
        && let Some(v4) = v6.addr().to_ipv4_mapped()
    {
        let prefix = v6.prefix_len().saturating_sub(96);
        if prefix <= 32
            && let Ok(normalized) = IpNet::new(IpAddr::V4(v4), prefix)
        {
            return normalized;
        }
    }
    net
}

/// Pattern values are normalized by reaction as `address` or `address/mask`.
fn parse_value_net(value: &str) -> Option<IpNet> {
    parse_net(value).ok()
}

fn net_contains(allowed: &IpNet, candidate: &IpNet) -> bool {
    allowed.addr().is_ipv4() == candidate.addr().is_ipv4()
        && allowed.prefix_len() <= candidate.prefix_len()
        && allowed.contains(&candidate.network())
}

fn resolve_state_directory(configured: Option<&str>) -> Result<PathBuf, String> {
    let directory = match configured {
        Some(dir) if dir.trim().is_empty() => return Err("state_dir must not be empty".into()),
        Some(dir) => PathBuf::from(dir),
        None => match std::env::var_os("REACTION_STATE_DIR") {
            Some(dir) => PathBuf::from(dir),
            None => PathBuf::from(DEFAULT_STATE_DIR),
        },
    };
    if !directory.is_absolute() {
        return Err(format!(
            "state_dir must be an absolute path, got {}",
            directory.display()
        ));
    }
    Ok(directory)
}

/// Relative password files resolve against the state directory, never the process CWD.
fn resolve_password_file(receiver: &mut Receiver, base: &Path) {
    if let Receiver::Email {
        password_file: Some(path),
        ..
    } = receiver
    {
        let candidate = Path::new(path);
        if candidate.is_relative() {
            *path = base.join(candidate).to_string_lossy().into_owned();
        }
    }
}

fn validate_receiver_keys(value: &serde_json::Value, name: &str) -> Result<(), String> {
    let object = value
        .as_object()
        .ok_or_else(|| format!("receiver {name} must be an object"))?;
    let receiver_type = object
        .get("type")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| format!("receiver {name} must have a type"))?;

    let mut allowed = BTreeSet::from([
        "type",
        "timeout",
        "retry",
        "retry_delay",
        "max_retry_delay",
        "max_in_flight",
        "title",
        "message",
    ]);
    match receiver_type {
        "webhook" => allowed.extend(["url", "method", "headers", "body"]),
        "alertmanager" => {
            allowed.insert("url");
        }
        "slack" => {
            allowed.insert("webhook_url");
        }
        "dingtalk" => {
            allowed.extend(["webhook_url", "secret"]);
        }
        "feishu" => {
            allowed.extend(["webhook_url", "secret"]);
        }
        "telegram" => allowed.extend(["bot_token", "chat_id", "api_url", "parse_mode"]),
        "email" => allowed.extend([
            "smtp",
            "port",
            "tls",
            "auth",
            "username",
            "password",
            "password_file",
            "from",
            "to",
            "format",
        ]),
        other => return Err(format!("receiver {name}: unknown type {other}")),
    };

    for key in object.keys() {
        if !allowed.contains(key.as_str()) {
            return Err(format!("receiver {name}: unknown field {key}"));
        }
    }
    Ok(())
}

fn validate_receiver(receiver: &Receiver, name: &str) -> Result<(), String> {
    let common = receiver.common();
    if common.timeout.is_zero() {
        return Err(format!(
            "receiver {name}: timeout must be greater than zero"
        ));
    }
    if common.retry_delay.is_zero() || common.max_retry_delay < common.retry_delay {
        return Err(format!(
            "receiver {name}: invalid retry_delay or max_retry_delay"
        ));
    }
    if common.max_in_flight == 0 {
        return Err(format!(
            "receiver {name}: max_in_flight must be greater than zero"
        ));
    }

    match receiver {
        Receiver::Webhook { url, method, .. } => {
            validate_http_url(url, name)?;
            if !matches!(method.to_ascii_uppercase().as_str(), "GET" | "POST" | "PUT") {
                return Err(format!("receiver {name}: unsupported method {method}"));
            }
        }
        Receiver::Alertmanager { url, .. } => validate_http_url(url, name)?,
        Receiver::Slack { webhook_url, .. } => validate_http_url(webhook_url, name)?,
        Receiver::Dingtalk { webhook_url, .. } => validate_http_url(webhook_url, name)?,
        Receiver::Feishu { webhook_url, .. } => validate_http_url(webhook_url, name)?,
        Receiver::Telegram {
            bot_token,
            chat_id,
            api_url,
            parse_mode,
            ..
        } => {
            if bot_token.is_empty() || chat_id.is_empty() {
                return Err(format!(
                    "receiver {name}: bot_token and chat_id are required"
                ));
            }
            if !matches!(parse_mode.as_str(), "" | "MarkdownV2" | "HTML") {
                return Err(format!(
                    "receiver {name}: parse_mode must be empty, MarkdownV2 or HTML"
                ));
            }
            validate_http_url(api_url, name)?;
        }
        Receiver::Email {
            smtp,
            username,
            password,
            password_file,
            to,
            ..
        } => {
            if smtp.is_empty() || username.is_empty() {
                return Err(format!("receiver {name}: smtp and username are required"));
            }
            if password.is_some() == password_file.is_some() {
                return Err(format!(
                    "receiver {name}: exactly one of password or password_file is required"
                ));
            }
            if to.is_empty() {
                return Err(format!(
                    "receiver {name}: at least one recipient is required"
                ));
            }
        }
    }
    Ok(())
}

fn validate_http_url(url: &str, name: &str) -> Result<(), String> {
    if url.starts_with("http://") || url.starts_with("https://") {
        Ok(())
    } else {
        Err(format!(
            "receiver {name}: url must start with http:// or https://"
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reaction_plugin::Value;

    fn options(json: &str) -> Vec<Value> {
        vec![
            serde_json::from_str::<serde_json::Value>(json)
                .expect("valid test json")
                .into(),
        ]
    }

    #[test]
    fn parse_applies_defaults() {
        let config = Config::parse(options(r#"{}"#)).expect("parse");
        assert_eq!(config.key_patterns, vec!["ip"]);
        assert_eq!(config.merge_scope, MergeScope::Stream);
        assert_eq!(config.merge_window, Duration::from_secs(60));
        assert_eq!(config.dedup_window, Duration::from_secs(7 * 24 * 60 * 60));
    }

    #[test]
    fn parse_rejects_zero_dedup_window() {
        let err = match Config::parse(options(r#"{"dedup_window": "0s"}"#)) {
            Ok(_) => panic!("zero dedup window must be rejected"),
            Err(err) => err,
        };
        assert!(err.contains("dedup_window"));
    }

    #[test]
    fn parse_rejects_unknown_receiver_field() {
        let result = Config::parse(options(
            r#"{"receivers":{"web":{"type":"webhook","url":"https://example.com","oops":1}}}"#,
        ));
        let Err(error) = result else {
            panic!("unknown receiver fields must be rejected");
        };
        assert!(error.contains("unknown field oops"));
    }

    #[test]
    fn parse_compiles_ignore_regex() {
        let config = Config::parse(options(r#"{"ignore":[{"regex":{"appname":["^nginx"]}}]}"#))
            .expect("parse");
        assert!(config.ignore[0].matches(
            "nginx",
            &BTreeMap::from([("appname".into(), "nginx-edge".into())])
        ));
    }

    #[test]
    fn parse_rejects_invalid_cidr() {
        let result = Config::parse(options(r#"{"ignore":[{"cidr":{"ip":["not-an-ip"]}}]}"#));
        assert!(result.is_err());
    }

    #[test]
    fn email_requires_exactly_one_password_source() {
        let json = r#"{"receivers":{"mail":{"type":"email","smtp":"smtp.example.com","username":"u","from":"a@b.c","to":["x@y.z"],"password":"p","password_file":"p"}}}"#;
        let result = Config::parse(options(json));
        assert!(result.is_err());
    }

    #[test]
    fn telegram_accepts_custom_api_url_and_title() {
        let config = Config::parse(options(
            r#"{"receivers":{"tg":{"type":"telegram","bot_token":"token","chat_id":"chat","api_url":"https://tg.example.com","title":"custom <ip>"}}}"#,
        ))
        .expect("parse");
        let Receiver::Telegram {
            api_url, common, ..
        } = &config.receivers["tg"]
        else {
            panic!("expected telegram receiver");
        };
        assert_eq!(api_url, "https://tg.example.com");
        assert_eq!(common.title.as_deref(), Some("custom <ip>"));
    }

    #[test]
    fn email_accepts_explicit_html_format() {
        let config = Config::parse(options(
            r#"{"receivers":{"mail":{"type":"email","smtp":"smtp.example.com","username":"u","password":"p","from":"a@b.c","to":["x@y.z"],"format":"html"}}}"#,
        ))
        .expect("parse");
        let Receiver::Email { format, .. } = &config.receivers["mail"] else {
            panic!("expected email receiver");
        };
        assert_eq!(*format, EmailFormat::Html);
    }

    #[test]
    fn action_settings_defaults_to_ip_when_available() {
        let config = Config::parse(options(
            r#"{"receivers":{"web":{"type":"webhook","url":"https://example.com"}}}"#,
        ))
        .expect("parse");
        let action = ActionConfig {
            stream_name: "ssh".into(),
            filter_name: "f".into(),
            action_name: "a".into(),
            action_type: "notify".into(),
            config: serde_json::json!({"receivers":["web"]}).into(),
            patterns: vec!["ip".into(), "user".into()],
        };
        let settings = config.action_settings(&action).expect("settings");
        assert_eq!(settings.key_patterns, vec!["ip"]);
        assert_eq!(settings.receivers, vec!["web"]);
    }

    fn two_webhook_config() -> Config {
        Config::parse(options(
            r#"{"receivers":{"a":{"type":"webhook","url":"https://example.com/a"},"b":{"type":"webhook","url":"https://example.com/b"}}}"#,
        ))
        .expect("parse")
    }

    fn action_with_options(action_options: serde_json::Value) -> ActionConfig {
        ActionConfig {
            stream_name: "ssh".into(),
            filter_name: "f".into(),
            action_name: "a".into(),
            action_type: "notify".into(),
            config: action_options.into(),
            patterns: vec!["ip".into()],
        }
    }

    #[test]
    fn action_receivers_default_to_all() {
        let config = two_webhook_config();
        let settings = config
            .action_settings(&action_with_options(serde_json::json!({})))
            .expect("settings");
        assert_eq!(settings.receivers, vec!["a", "b"]);
    }

    #[test]
    fn action_receivers_accept_all_literal() {
        let config = two_webhook_config();
        for options in [
            serde_json::json!({"receivers": "all"}),
            serde_json::json!({"receivers": ["all"]}),
        ] {
            let settings = config
                .action_settings(&action_with_options(options))
                .expect("settings");
            assert_eq!(settings.receivers, vec!["a", "b"]);
        }
    }

    #[test]
    fn action_receivers_reject_unknown_name() {
        let config = two_webhook_config();
        let result = config.action_settings(&action_with_options(
            serde_json::json!({"receivers": ["missing"]}),
        ));
        assert!(result.is_err());
    }

    #[test]
    fn user_agent_defaults_and_overrides() {
        let config = Config::parse(options(r#"{}"#)).expect("parse");
        assert_eq!(
            config.user_agent,
            format!("reaction/{}", env!("CARGO_PKG_VERSION"))
        );

        let config = Config::parse(options(r#"{"user_agent":"custom/1.0"}"#)).expect("parse");
        assert_eq!(config.user_agent, "custom/1.0");

        let result = Config::parse(options(r#"{"user_agent":"bad\nvalue"}"#));
        assert!(result.is_err());
    }

    #[test]
    fn ignore_cidr_matches_masked_ip_values() {
        let config = Config::parse(options(r#"{"ignore":[{"cidr":{"ip":["192.0.2.0/24"]}}]}"#))
            .expect("parse");
        assert!(config.ignore[0].matches(
            "ssh",
            &BTreeMap::from([("ip".into(), "192.0.2.0/24".into())])
        ));
        assert!(
            config.ignore[0].matches("ssh", &BTreeMap::from([("ip".into(), "192.0.2.10".into())]))
        );
        assert!(!config.ignore[0].matches(
            "ssh",
            &BTreeMap::from([("ip".into(), "198.51.100.7".into())])
        ));
    }

    #[test]
    fn action_settings_rejects_empty_key_patterns() {
        let config = Config::parse(options(
            r#"{"receivers":{"web":{"type":"webhook","url":"https://example.com"}}}"#,
        ))
        .expect("parse");
        let action = ActionConfig {
            stream_name: "ssh".into(),
            filter_name: "f".into(),
            action_name: "a".into(),
            action_type: "notify".into(),
            config: serde_json::json!({"receivers":["web"],"key_patterns":[]}).into(),
            patterns: vec!["ip".into()],
        };
        let error = config.action_settings(&action).unwrap_err();
        assert!(error.contains("key_patterns must not be empty"));
    }

    #[test]
    fn telegram_rejects_unsupported_parse_mode() {
        let result = Config::parse(options(
            r#"{"receivers":{"tg":{"type":"telegram","bot_token":"t","chat_id":"c","parse_mode":"Markdown"}}}"#,
        ));
        assert!(result.is_err());
    }

    #[test]
    fn state_directory_uses_the_configured_path() {
        let config = Config::parse(options(r#"{"state_dir":"/run/notify-state"}"#)).expect("parse");
        assert_eq!(config.state_directory(), PathBuf::from("/run/notify-state"));
    }

    #[test]
    fn relative_state_dir_is_rejected() {
        let result = Config::parse(options(r#"{"state_dir":"relative/state"}"#));
        let Err(error) = result else {
            panic!("a relative state_dir must be rejected");
        };
        assert!(error.contains("state_dir must be an absolute path"));
    }

    #[test]
    fn ignore_cidr_matches_ipv4_mapped_rules() {
        let config = Config::parse(options(
            r#"{"ignore":[{"cidr":{"ip":["::ffff:192.0.2.0/120"]}}]}"#,
        ))
        .expect("parse");
        assert!(
            config.ignore[0].matches("ssh", &BTreeMap::from([("ip".into(), "192.0.2.10".into())]))
        );
    }

    #[test]
    fn relative_password_file_resolves_against_state_dir() {
        let config = Config::parse(options(
            r#"{
                "state_dir": "/run/notify-state",
                "receivers": {
                    "mail": {
                        "type": "email",
                        "smtp": "smtp.example.com",
                        "username": "u",
                        "password_file": "smtp.password",
                        "from": "a@b.c",
                        "to": ["x@y.z"]
                    }
                }
            }"#,
        ))
        .expect("parse");
        let Receiver::Email { password_file, .. } = &config.receivers["mail"] else {
            panic!("expected email receiver");
        };
        assert_eq!(
            password_file.as_deref(),
            Some("/run/notify-state/smtp.password")
        );
    }

    #[test]
    fn plaintext_smtp_is_accepted() {
        let config = Config::parse(options(
            r#"{"receivers":{"mail":{"type":"email","smtp":"127.0.0.1","port":25,"tls":"none","username":"u","password":"p","from":"a@b.c","to":["x@y.z"]}}}"#,
        ))
        .expect("parse");
        let Receiver::Email { tls, .. } = &config.receivers["mail"] else {
            panic!("expected email receiver");
        };
        assert_eq!(*tls, SmtpTls::None);
    }
}
