use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
    time::Duration,
};

use reaction_plugin::{Value as PluginValue, time::parse_duration};
use serde::{Deserialize, Deserializer};
use serde_json::Value as JsonValue;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BackendKind {
    #[default]
    Nftables,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailOpen {
    #[default]
    DeleteTable,
    Keep,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TableFamily {
    #[default]
    Inet,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SetVersion {
    #[default]
    Ip,
    Ipv4,
    Ipv6,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum InvalidLinePolicy {
    #[default]
    Skip,
    Reject,
}

impl InvalidLinePolicy {
    pub fn is_reject(self) -> bool {
        matches!(self, Self::Reject)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DangerousEntryPolicy {
    #[default]
    Skip,
    Reject,
}

impl DangerousEntryPolicy {
    pub fn is_reject(self) -> bool {
        matches!(self, Self::Reject)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ActionOp {
    #[default]
    Add,
    Delete,
    Reload,
}

fn deserialize_duration<'de, D>(deserializer: D) -> Result<Duration, D::Error>
where
    D: Deserializer<'de>,
{
    let raw = String::deserialize(deserializer)?;
    parse_duration(&raw).map_err(serde::de::Error::custom)
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TableOptions {
    pub family: TableFamily,
    pub name: String,
}

impl Default for TableOptions {
    fn default() -> Self {
        Self {
            family: TableFamily::Inet,
            name: "hostfw".to_owned(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ValidationOptions {
    pub invalid_line_policy: InvalidLinePolicy,
    pub dangerous_entry_policy: DangerousEntryPolicy,
    pub max_invalid_lines: Option<usize>,
    pub min_valid_entries: usize,
    pub max_shrink_percent: Option<u8>,
    pub max_entries: Option<usize>,
    pub max_line_bytes: usize,
}

impl Default for ValidationOptions {
    fn default() -> Self {
        Self {
            invalid_line_policy: InvalidLinePolicy::Skip,
            dangerous_entry_policy: DangerousEntryPolicy::Skip,
            max_invalid_lines: Some(10),
            min_valid_entries: 1,
            max_shrink_percent: Some(20),
            max_entries: Some(100_000),
            max_line_bytes: 65536,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WatchOptions {
    #[serde(deserialize_with = "deserialize_duration")]
    pub debounce: Duration,
    #[serde(deserialize_with = "deserialize_duration")]
    pub settle_delay: Duration,
    #[serde(deserialize_with = "deserialize_duration")]
    pub poll_interval: Duration,
    #[serde(deserialize_with = "deserialize_duration")]
    pub retry_delay: Duration,
    pub wait_for_file: bool,
}

impl Default for WatchOptions {
    fn default() -> Self {
        Self {
            debounce: Duration::from_secs(2),
            settle_delay: Duration::from_secs(1),
            poll_interval: Duration::from_secs(5),
            retry_delay: Duration::from_secs(5),
            wait_for_file: true,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SetOptions {
    pub version: SetVersion,
    pub flags: BTreeSet<String>,
    pub file: Option<PathBuf>,
    pub watch: bool,
    pub timeout: Option<String>,
}

impl Default for SetOptions {
    fn default() -> Self {
        Self {
            version: SetVersion::Ip,
            flags: BTreeSet::from(["interval".to_owned()]),
            file: None,
            watch: false,
            timeout: None,
        }
    }
}

impl SetOptions {
    pub fn generated_names(&self, logical_name: &str) -> Vec<String> {
        match self.version {
            SetVersion::Ip => vec![format!("{logical_name}4"), format!("{logical_name}6")],
            SetVersion::Ipv4 => vec![logical_name.to_owned()],
            SetVersion::Ipv6 => vec![logical_name.to_owned()],
        }
    }

    pub fn has_interval(&self) -> bool {
        self.flags.contains("interval")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ActionOptions {
    pub op: ActionOp,
    pub set: String,
    pub pattern: String,
    pub set_from: Option<String>,
}

impl Default for ActionOptions {
    fn default() -> Self {
        Self {
            op: ActionOp::Add,
            set: "bans".to_owned(),
            pattern: "ip".to_owned(),
            set_from: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RootOptions {
    pub backend: BackendKind,
    pub table: TableOptions,
    pub fail_open: FailOpen,
    pub force_overwrite: bool,
    pub cleanup_on_close: bool,
    pub validation: ValidationOptions,
    pub watch: WatchOptions,
    pub sets: BTreeMap<String, SetOptions>,
    pub ruleset: String,
}

impl Default for RootOptions {
    fn default() -> Self {
        Self {
            backend: BackendKind::Nftables,
            table: TableOptions::default(),
            fail_open: FailOpen::default(),
            force_overwrite: false,
            cleanup_on_close: true,
            validation: ValidationOptions::default(),
            watch: WatchOptions::default(),
            sets: BTreeMap::new(),
            ruleset: String::new(),
        }
    }
}

impl RootOptions {
    /// Merge top-level plugin options from all config files, then deserialize.
    pub fn from_values(values: Vec<PluginValue>) -> Result<Self, String> {
        let mut merged = PluginValue::Null;
        for value in values {
            merged = merged.merge(value)?;
        }

        let json: JsonValue = merged.into();
        let json = if json.is_null() {
            JsonValue::Object(serde_json::Map::new())
        } else {
            json
        };

        let config: Self =
            serde_json::from_value(json).map_err(|err| format!("invalid hostfw options: {err}"))?;
        config.validate_base()?;
        Ok(config)
    }

    pub fn validate_base(&self) -> Result<BTreeSet<String>, String> {
        if self.watch.debounce.is_zero() {
            return Err("watch.debounce must be greater than zero".to_owned());
        }
        if self.watch.settle_delay.is_zero() {
            return Err("watch.settle_delay must be greater than zero".to_owned());
        }
        if self.watch.poll_interval.is_zero() {
            return Err("watch.poll_interval must be greater than zero".to_owned());
        }
        if self.watch.retry_delay.is_zero() {
            return Err("watch.retry_delay must be greater than zero".to_owned());
        }
        if self.validation.min_valid_entries == 0 {
            return Err("validation.min_valid_entries must be at least 1".to_owned());
        }
        if self.validation.max_line_bytes == 0 {
            return Err("validation.max_line_bytes must be greater than zero".to_owned());
        }
        if self
            .validation
            .max_shrink_percent
            .is_some_and(|percent| percent > 100)
        {
            return Err("validation.max_shrink_percent must be <= 100".to_owned());
        }
        validate_table_name(&self.table.name)?;

        let generated = self.generated_set_names()?;
        self.validate_ruleset(&generated)?;
        Ok(generated)
    }

    fn generated_set_names(&self) -> Result<BTreeSet<String>, String> {
        let mut generated = BTreeSet::new();
        for (name, options) in &self.sets {
            validate_set_name(name)?;
            validate_set_options(name, options)?;
            for generated_name in options.generated_names(name) {
                if !generated.insert(generated_name.clone()) {
                    return Err(format!(
                        "generated set name {generated_name} is declared more than once"
                    ));
                }
            }
        }
        Ok(generated)
    }

    fn validate_ruleset(&self, generated: &BTreeSet<String>) -> Result<(), String> {
        let mut depth = 0i32;

        for line in self.ruleset.lines() {
            let line = strip_nft_comment(line);
            let line = line.trim();
            let lower = line.to_ascii_lowercase();
            let padded = format!(" {lower} ");
            let first_word = lower.split_whitespace().next().unwrap_or("");
            let declares_object = first_word == "table" || first_word == "set";
            let mutates_object = [
                " add table ",
                " delete table ",
                " destroy table ",
                " add set ",
                " delete set ",
                " destroy set ",
            ]
            .iter()
            .any(|pattern| padded.contains(pattern));
            if first_word == "include" {
                return Err("ruleset must not use include; files cannot be validated".to_owned());
            }
            if declares_object || mutates_object {
                return Err(
                    "ruleset must not declare or mutate table or set; use top-level options"
                        .to_owned(),
                );
            }
            for name in referenced_set_names(line) {
                if !generated.contains(&name) {
                    return Err(format!("ruleset references undeclared set @{name}"));
                }
            }
            for character in nft_structural_chars(line) {
                match character {
                    '{' => depth += 1,
                    '}' => {
                        depth -= 1;
                        if depth < 0 {
                            return Err(
                                "ruleset must not close the table block generated by hostfw"
                                    .to_owned(),
                            );
                        }
                    }
                    _ => {}
                }
            }
        }

        if depth != 0 {
            return Err("ruleset has unbalanced braces".to_owned());
        }
        Ok(())
    }

    pub fn validate_action(
        &self,
        options: &ActionOptions,
        action_label: &str,
        patterns: &[String],
    ) -> Result<(), String> {
        let set = self
            .sets
            .get(&options.set)
            .ok_or_else(|| format!("{action_label}: target set {} is not declared", options.set))?;

        match options.op {
            ActionOp::Add | ActionOp::Delete => {
                if set.file.is_some() {
                    return Err(format!(
                        "{action_label}: add/delete action cannot target file-backed set {}",
                        options.set
                    ));
                }
                if !patterns.iter().any(|pattern| pattern == &options.pattern) {
                    return Err(format!(
                        "{action_label}: pattern {} is not available in the filter",
                        options.pattern
                    ));
                }
            }
            ActionOp::Reload => {
                if set.file.is_none() {
                    return Err(format!(
                        "{action_label}: reload action requires file-backed set {}",
                        options.set
                    ));
                }
                if let Some(set_from) = &options.set_from
                    && !patterns.iter().any(|pattern| pattern == set_from)
                {
                    return Err(format!(
                        "{action_label}: pattern {set_from} is not available in the filter"
                    ));
                }
            }
        }

        Ok(())
    }
}

fn validate_table_name(name: &str) -> Result<(), String> {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return Err("table.name must not be empty".to_owned());
    };
    if !first.is_ascii_alphabetic() {
        return Err(format!(
            "invalid table name {name}: must start with a letter"
        ));
    }
    if !chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-')) {
        return Err(format!(
            "invalid table name {name}: only letters, digits, '_', '.' and '-' are allowed"
        ));
    }
    Ok(())
}

fn validate_set_name(name: &str) -> Result<(), String> {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return Err("set name must not be empty".to_owned());
    };
    if !first.is_ascii_alphabetic() {
        return Err(format!("invalid set name {name}: must start with a letter"));
    }
    if !chars.all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Err(format!(
            "invalid set name {name}: only letters, digits and '_' are allowed"
        ));
    }
    Ok(())
}

fn validate_set_options(name: &str, options: &SetOptions) -> Result<(), String> {
    const ALLOWED_FLAGS: [&str; 4] = ["constant", "dynamic", "interval", "timeout"];

    if options.flags.is_empty() {
        return Err(format!("set {name} must declare at least one flag"));
    }
    for flag in &options.flags {
        if !ALLOWED_FLAGS.contains(&flag.as_str()) {
            return Err(format!("set {name} has unsupported flag {flag}"));
        }
    }

    if let Some(timeout) = &options.timeout
        && (timeout.trim().is_empty()
            || timeout
                .chars()
                .any(|c| c.is_control() || matches!(c, ';' | '{' | '}')))
    {
        return Err(format!("set {name} has invalid timeout {timeout:?}"));
    }

    Ok(())
}

pub(crate) fn strip_nft_comment(line: &str) -> String {
    let mut output = String::with_capacity(line.len());
    let mut quote = None;
    let mut escaped = false;

    for character in line.chars() {
        if escaped {
            output.push(character);
            escaped = false;
            continue;
        }
        if character == '\\' {
            output.push(character);
            escaped = true;
            continue;
        }
        if let Some(active) = quote {
            output.push(character);
            if character == active {
                quote = None;
            }
            continue;
        }
        if matches!(character, '\'' | '"') {
            quote = Some(character);
            output.push(character);
            continue;
        }
        if character == '#' {
            break;
        }
        output.push(character);
    }

    output
}

fn nft_structural_chars(line: &str) -> Vec<char> {
    let mut output = Vec::new();
    let mut quote = None;
    let mut escaped = false;

    for character in line.chars() {
        if escaped {
            escaped = false;
            continue;
        }
        if character == '\\' {
            escaped = true;
            continue;
        }
        if let Some(active) = quote {
            if character == active {
                quote = None;
            }
            continue;
        }
        if matches!(character, '\'' | '"') {
            quote = Some(character);
            continue;
        }
        if matches!(character, '{' | '}') {
            output.push(character);
        }
    }

    output
}

fn referenced_set_names(line: &str) -> Vec<String> {
    let chars: Vec<char> = line.chars().collect();
    let mut names = Vec::new();
    let mut quote = None;
    let mut escaped = false;
    let mut i = 0;
    while i < chars.len() {
        let character = chars[i];
        if escaped {
            escaped = false;
            i += 1;
            continue;
        }
        if character == '\\' {
            escaped = true;
            i += 1;
            continue;
        }
        if let Some(active) = quote {
            if character == active {
                quote = None;
            }
            i += 1;
            continue;
        }
        if matches!(character, '\'' | '"') {
            quote = Some(character);
            i += 1;
            continue;
        }
        if character != '@' {
            i += 1;
            continue;
        }
        let mut j = i + 1;
        while j < chars.len() && (chars[j].is_ascii_alphanumeric() || chars[j] == '_') {
            j += 1;
        }
        if j > i + 1 {
            names.push(chars[i + 1..j].iter().collect());
        }
        i = j;
    }
    names
}
