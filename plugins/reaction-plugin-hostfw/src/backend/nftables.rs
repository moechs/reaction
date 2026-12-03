use std::{
    collections::HashSet,
    ffi::{CStr, CString},
    io::ErrorKind,
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    os::raw::c_char,
    process::Command,
    sync::Arc,
};

use libnftables1_sys::{
    NFT_CTX_DEFAULT, nft_ctx_buffer_error, nft_ctx_buffer_output, nft_ctx_free,
    nft_ctx_get_error_buffer, nft_ctx_get_output_buffer, nft_ctx_new, nft_ctx_set_dry_run,
    nft_run_cmd_from_buffer,
};

use crate::{
    config::{TableFamily, strip_nft_comment},
    list::IpEntry,
};

use super::{
    Backend, BackendInfo, RenderedRuleset, VerifyError,
    render::{ELEMENT_CHUNK_SIZE, family_name},
};

pub trait NftRunner: Send + Sync {
    fn run(&self, script: &str, dry_run: bool) -> Result<String, String>;
}

pub trait CommandRunner: Send + Sync {
    /// Returns `None` when the program is not installed.
    fn output(&self, program: &str) -> Result<Option<String>, String>;
}

pub struct NftablesBackend {
    nft: Arc<dyn NftRunner>,
    commands: Arc<dyn CommandRunner>,
}

impl NftablesBackend {
    #[cfg(test)]
    pub fn with_runners(nft: Arc<dyn NftRunner>, commands: Arc<dyn CommandRunner>) -> Self {
        Self { nft, commands }
    }
}

impl Default for NftablesBackend {
    fn default() -> Self {
        Self {
            nft: Arc::new(LibNftablesRunner),
            commands: Arc::new(SystemCommandRunner),
        }
    }
}

impl Backend for NftablesBackend {
    fn preflight(&self) -> Result<BackendInfo, String> {
        self.nft
            .run("list tables", false)
            .map_err(|error| format!("nftables kernel backend is unavailable: {error}"))?;

        let legacy_iptables = check_iptables_backend(self.commands.as_ref())?;

        Ok(BackendInfo {
            nftables_available: true,
            legacy_iptables,
        })
    }

    fn table_exists(&self, family: TableFamily, name: &str) -> Result<bool, String> {
        let output = self
            .nft
            .run("list tables", false)
            .map_err(|error| format!("cannot list nftables tables: {error}"))?;
        let prefix = format!("table {} {}", family_name(family), name);
        Ok(output.lines().any(|line| {
            let line = line.trim().trim_end_matches(';').trim();
            line == prefix
                || line.starts_with(&format!("{prefix} "))
                || line.starts_with(&format!("{prefix}{{"))
        }))
    }

    fn validate(&self, rendered: &RenderedRuleset) -> Result<(), String> {
        self.nft
            .run(&rendered.script, true)
            .map_err(|error| format!("nft ruleset validation failed: {error}"))?;
        Ok(())
    }

    fn apply(&self, rendered: &RenderedRuleset) -> Result<(), String> {
        self.nft
            .run(&rendered.script, false)
            .map_err(|error| format!("nft ruleset apply failed: {error}"))?;
        Ok(())
    }

    fn verify(&self, rendered: &RenderedRuleset) -> Result<(), VerifyError> {
        self.verify_structure(rendered)?;
        for (set_name, entries) in &rendered.initial_elements {
            self.verify_set_contains(rendered, set_name, entries)?;
        }
        Ok(())
    }

    fn verify_structure(&self, rendered: &RenderedRuleset) -> Result<(), VerifyError> {
        let family = family_name(rendered.family);
        let table = self
            .nft
            .run(
                &format!("list table {family} {}", rendered.table_name),
                false,
            )
            .map_err(|error| VerifyError::Read(format!("cannot read table: {error}")))?;
        if table.trim().is_empty() {
            return Err(VerifyError::Read(format!(
                "table {} returned no output",
                rendered.table_name
            )));
        }

        let normalized_table = normalize_nft_text(&table);
        if config_requires_policy_drop(&rendered.ruleset)
            && !normalized_table.contains("policy drop")
        {
            return Err(VerifyError::Mismatch(
                "configured policy drop is missing from the managed table".to_owned(),
            ));
        }
        for statement in config_rule_statements(&rendered.ruleset) {
            if !normalized_table.contains(&statement) {
                return Err(VerifyError::Mismatch(format!(
                    "configured rule is missing from the managed table: {statement}"
                )));
            }
        }

        for set_name in &rendered.set_names {
            let output = self
                .nft
                .run(
                    &format!("list set {family} {} {set_name}", rendered.table_name),
                    false,
                )
                .map_err(|error| {
                    VerifyError::Read(format!("cannot read set {set_name}: {error}"))
                })?;
            if !output.contains(&format!("set {set_name}")) {
                return Err(VerifyError::Mismatch(format!(
                    "set {set_name} is missing from the managed table"
                )));
            }
        }

        Ok(())
    }

    fn cleanup(&self, rendered: &RenderedRuleset) -> Result<(), String> {
        let script = format!(
            "delete table {} {}",
            family_name(rendered.family),
            rendered.table_name
        );
        if let Err(error) = self.nft.run(&script, false) {
            ignore_missing_table_error(error).map_err(|error| {
                format!("failed to remove table {}: {error}", rendered.table_name)
            })?;
        }
        Ok(())
    }

    fn load_sets(
        &self,
        rendered: &RenderedRuleset,
        updates: &[(&str, &[IpEntry])],
    ) -> Result<(), String> {
        if updates.is_empty() {
            return Ok(());
        }

        let mut script = String::new();
        for (set_name, _) in updates {
            script.push_str(&format!(
                "flush set {};\n",
                set_reference(rendered, set_name)
            ));
        }
        for (set_name, entries) in updates {
            let reference = set_reference(rendered, set_name);
            for chunk in entries.chunks(ELEMENT_CHUNK_SIZE) {
                let elements = chunk
                    .iter()
                    .map(|entry| entry.nft_element())
                    .collect::<Vec<_>>()
                    .join(", ");
                script.push_str(&format!("add element {reference} {{ {elements} }}\n"));
            }
        }

        self.nft
            .run(&script, true)
            .map_err(|error| format!("set update validation failed: {error}"))?;
        self.nft
            .run(&script, false)
            .map_err(|error| format!("set update apply failed: {error}"))?;
        for (set_name, entries) in updates {
            self.verify_set_contents(rendered, set_name, entries)
                .map_err(|error| error.to_string())?;
        }
        Ok(())
    }

    fn add_element(
        &self,
        rendered: &RenderedRuleset,
        set_name: &str,
        entry: IpEntry,
    ) -> Result<(), String> {
        let script = format!(
            "add element {} {{ {} }}\n",
            set_reference(rendered, set_name),
            entry.nft_element()
        );
        self.nft
            .run(&script, true)
            .map_err(|error| format!("element validation failed: {error}"))?;
        self.nft
            .run(&script, false)
            .map_err(|error| format!("element add failed: {error}"))?;
        Ok(())
    }

    fn delete_element(
        &self,
        rendered: &RenderedRuleset,
        set_name: &str,
        entry: IpEntry,
    ) -> Result<(), String> {
        let output = self
            .nft
            .run(
                &format!("list set {}", set_reference(rendered, set_name)),
                false,
            )
            .map_err(|error| format!("cannot read set {set_name} before delete: {error}"))?;
        if !parse_set_elements(&output)?.contains(&entry) {
            return Ok(());
        }

        let script = format!(
            "delete element {} {{ {} }}\n",
            set_reference(rendered, set_name),
            entry.nft_element()
        );
        if let Err(error) = self.nft.run(&script, true) {
            ignore_missing_element_error(format!("element validation failed: {error}"))?;
        }
        if let Err(error) = self.nft.run(&script, false) {
            ignore_missing_element_error(format!("element delete failed: {error}"))?;
        }
        Ok(())
    }
}

impl NftablesBackend {
    fn verify_set_contents(
        &self,
        rendered: &RenderedRuleset,
        set_name: &str,
        entries: &[IpEntry],
    ) -> Result<(), VerifyError> {
        let actual = self.read_set_elements(rendered, set_name)?;
        let expected: HashSet<_> = entries.iter().copied().collect();
        if actual != expected {
            return Err(VerifyError::Mismatch(format!(
                "set {set_name} contents differ from the requested entries"
            )));
        }
        Ok(())
    }

    fn verify_set_contains(
        &self,
        rendered: &RenderedRuleset,
        set_name: &str,
        entries: &[IpEntry],
    ) -> Result<(), VerifyError> {
        let actual = self.read_set_elements(rendered, set_name)?;
        for entry in entries {
            if !actual.contains(entry) {
                return Err(VerifyError::Mismatch(format!(
                    "set {set_name} verification did not find element {}",
                    entry.nft_element()
                )));
            }
        }
        Ok(())
    }

    fn read_set_elements(
        &self,
        rendered: &RenderedRuleset,
        set_name: &str,
    ) -> Result<HashSet<IpEntry>, VerifyError> {
        let output = self
            .nft
            .run(
                &format!("list set {}", set_reference(rendered, set_name)),
                false,
            )
            .map_err(|error| VerifyError::Read(format!("cannot read set {set_name}: {error}")))?;
        if output.trim().is_empty() {
            return Err(VerifyError::Read(format!(
                "set {set_name} returned no output"
            )));
        }
        parse_set_elements(&output)
            .map_err(|error| VerifyError::Read(format!("cannot parse set {set_name}: {error}")))
    }
}

fn normalize_nft_text(text: &str) -> String {
    // nft normalizes inline set separators and line continuations differently
    // from the configured ruleset, so compare only the meaningful tokens. It
    // also omits the default packet burst when listing a limit rule.
    let normalized = text
        .replace([',', '\\'], " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    omit_default_packet_burst(&normalized)
}

fn omit_default_packet_burst(text: &str) -> String {
    text.split_inclusive(';')
        .map(|chunk| {
            let (statement, terminator) = match chunk.strip_suffix(';') {
                Some(statement) => (statement, ";"),
                None => (chunk, ""),
            };
            match omit_default_packet_burst_in_statement(statement) {
                Some(normalized) => format!("{normalized}{terminator}"),
                None => chunk.to_owned(),
            }
        })
        .collect()
}

fn omit_default_packet_burst_in_statement(statement: &str) -> Option<String> {
    let tokens = statement.split_whitespace().collect::<Vec<_>>();
    let mut seen_limit_rate = false;
    let mut index = 0;
    let mut result = Vec::with_capacity(tokens.len());

    while index < tokens.len() {
        if tokens[index] == "limit" && tokens.get(index + 1) == Some(&"rate") {
            seen_limit_rate = true;
        }
        if seen_limit_rate
            && tokens[index] == "burst"
            && tokens.get(index + 1) == Some(&"5")
            && tokens.get(index + 2) == Some(&"packets")
        {
            index += 3;
            continue;
        }
        result.push(tokens[index]);
        index += 1;
    }

    (result.len() != tokens.len()).then(|| result.join(" "))
}

fn config_requires_policy_drop(ruleset: &str) -> bool {
    logical_ruleset_lines(ruleset)
        .iter()
        .flat_map(|line| normalized_statements(line))
        .any(|statement| statement == "policy drop")
}

fn config_rule_statements(ruleset: &str) -> Vec<String> {
    let mut statements = Vec::new();

    for line in logical_ruleset_lines(ruleset) {
        for statement in normalized_statements(&line) {
            if statement.starts_with("type filter hook") || statement.starts_with("policy ") {
                continue;
            }
            statements.push(statement);
        }
    }

    statements
}

fn logical_ruleset_lines(ruleset: &str) -> Vec<String> {
    let mut lines = Vec::new();
    let mut pending = String::new();

    for raw in ruleset.lines() {
        let cleaned = strip_nft_comment(raw);
        let line = cleaned.trim();
        if line.is_empty() {
            continue;
        }
        if line.ends_with('\\') {
            pending.push_str(line.trim_end_matches('\\').trim_end());
            pending.push(' ');
            continue;
        }
        if pending.is_empty() {
            lines.push(line.to_owned());
        } else {
            pending.push_str(line);
            lines.push(std::mem::take(&mut pending));
        }
    }
    if !pending.is_empty() {
        lines.push(pending);
    }

    lines
}

fn normalized_statements(line: &str) -> Vec<String> {
    let mut normalized = normalize_nft_text(line);
    let mut is_chain = false;
    if let Some(rest) = normalized.strip_prefix("chain ")
        && let Some((_, tail)) = rest.split_once('{')
    {
        normalized = tail.trim().to_owned();
        is_chain = true;
    }
    if normalized.is_empty() || normalized == "}" {
        return Vec::new();
    }

    let mut statements: Vec<String> = normalized
        .split(';')
        .map(|statement| statement.trim().to_owned())
        .filter(|statement| !statement.is_empty())
        .collect();
    if is_chain && let Some(last) = statements.last_mut() {
        *last = last.trim_end_matches('}').trim().to_owned();
    }
    statements
}

fn find_elements_body(output: &str) -> Option<&str> {
    for (index, _) in output.match_indices("elements") {
        let rest = output[index + "elements".len()..].trim_start();
        if let Some(rest) = rest.strip_prefix('=') {
            let rest = rest.trim_start();
            if rest.starts_with('{') {
                return Some(rest);
            }
        }
    }
    None
}

fn parse_set_elements(output: &str) -> Result<HashSet<IpEntry>, String> {
    let Some(rest) = find_elements_body(output) else {
        return Ok(HashSet::new());
    };
    let Some(close) = rest[1..].find('}') else {
        return Err(format!("unterminated elements list: {output}"));
    };
    let body = &rest[1..1 + close];

    let mut elements = HashSet::new();
    for token in body.split(',') {
        let token = token.trim();
        if token.is_empty() || token.starts_with("expires") {
            continue;
        }
        elements.insert(parse_element_token(token)?);
    }
    Ok(elements)
}

fn parse_element_token(token: &str) -> Result<IpEntry, String> {
    let element = token
        .split_whitespace()
        .next()
        .ok_or_else(|| format!("empty element in {token}"))?;

    if let Some((address, prefix)) = element.split_once('/') {
        let prefix: u8 = prefix
            .parse()
            .map_err(|_| format!("invalid prefix in element {element}"))?;
        return match address
            .parse::<IpAddr>()
            .map_err(|_| format!("invalid address in element {element}"))?
        {
            IpAddr::V4(address) if prefix <= 32 => Ok(ipv4_range(address, prefix)),
            IpAddr::V6(address) if prefix <= 128 => Ok(ipv6_range(address, prefix)),
            _ => Err(format!("invalid prefix length in element {element}")),
        };
    }

    if let Some((start, end)) = element.split_once('-') {
        let start = start
            .parse::<IpAddr>()
            .map_err(|_| format!("invalid range start in element {element}"))?;
        let end = end
            .parse::<IpAddr>()
            .map_err(|_| format!("invalid range end in element {element}"))?;
        return match (start, end) {
            (IpAddr::V4(start), IpAddr::V4(end)) if start <= end => Ok(IpEntry::V4 {
                start: u32::from(start),
                end: u32::from(end),
            }),
            (IpAddr::V6(start), IpAddr::V6(end)) if start <= end => Ok(IpEntry::V6 {
                start: u128::from(start),
                end: u128::from(end),
            }),
            _ => Err(format!("invalid address range in element {element}")),
        };
    }

    match element
        .parse::<IpAddr>()
        .map_err(|_| format!("invalid element {element}"))?
    {
        IpAddr::V4(address) => Ok(IpEntry::V4 {
            start: u32::from(address),
            end: u32::from(address),
        }),
        IpAddr::V6(address) => Ok(IpEntry::V6 {
            start: u128::from(address),
            end: u128::from(address),
        }),
    }
}

fn ipv4_range(address: Ipv4Addr, prefix: u8) -> IpEntry {
    let mask = if prefix == 0 {
        0
    } else {
        u32::MAX << (32 - prefix)
    };
    let start = u32::from(address) & mask;
    IpEntry::V4 {
        start,
        end: start | !mask,
    }
}

fn ipv6_range(address: Ipv6Addr, prefix: u8) -> IpEntry {
    let mask = if prefix == 0 {
        0
    } else {
        u128::MAX << (128 - prefix)
    };
    let start = u128::from(address) & mask;
    IpEntry::V6 {
        start,
        end: start | !mask,
    }
}

fn ignore_missing_element_error(error: String) -> Result<(), String> {
    let message = error.to_ascii_lowercase();
    if message.contains("does not exist") || message.contains("no such element") {
        Ok(())
    } else {
        Err(error)
    }
}

fn ignore_missing_table_error(error: String) -> Result<(), String> {
    let message = error.to_ascii_lowercase();
    if message.contains("does not exist")
        || message.contains("no such file or directory")
        || message.contains("no such table")
    {
        Ok(())
    } else {
        Err(error)
    }
}

fn set_reference(rendered: &RenderedRuleset, set_name: &str) -> String {
    format!(
        "{} {} {}",
        family_name(rendered.family),
        rendered.table_name,
        set_name
    )
}

struct LibNftablesRunner;

impl NftRunner for LibNftablesRunner {
    fn run(&self, script: &str, dry_run: bool) -> Result<String, String> {
        let script = CString::new(script)
            .map_err(|error| format!("nft script contains a null byte: {error}"))?;
        let context = NftContext::new()?;
        if dry_run {
            unsafe { nft_ctx_set_dry_run(context.ptr, true) };
        }

        let rc = unsafe { nft_run_cmd_from_buffer(context.ptr, script.as_ptr()) };
        let output = read_c_string(unsafe { nft_ctx_get_output_buffer(context.ptr) });
        let error = read_c_string(unsafe { nft_ctx_get_error_buffer(context.ptr) });

        if rc == 0 {
            Ok(output.unwrap_or_default())
        } else {
            Err(error
                .filter(|message| !message.trim().is_empty())
                .or_else(|| output.filter(|message| !message.trim().is_empty()))
                .unwrap_or_else(|| format!("nft returned {rc} without an error message")))
        }
    }
}

struct NftContext {
    ptr: *mut libnftables1_sys::nft_ctx,
}

impl NftContext {
    fn new() -> Result<Self, String> {
        let ptr = unsafe { nft_ctx_new(NFT_CTX_DEFAULT) };
        if ptr.is_null() {
            return Err("could not initialize libnftables context".to_owned());
        }

        if unsafe { nft_ctx_buffer_output(ptr) } < 0 {
            unsafe { nft_ctx_free(ptr) };
            return Err("could not buffer libnftables output".to_owned());
        }
        if unsafe { nft_ctx_buffer_error(ptr) } < 0 {
            unsafe { nft_ctx_free(ptr) };
            return Err("could not buffer libnftables errors".to_owned());
        }

        Ok(Self { ptr })
    }
}

impl Drop for NftContext {
    fn drop(&mut self) {
        unsafe { nft_ctx_free(self.ptr) };
    }
}

fn read_c_string(ptr: *const c_char) -> Option<String> {
    if ptr.is_null() {
        None
    } else {
        Some(
            unsafe { CStr::from_ptr(ptr) }
                .to_string_lossy()
                .into_owned(),
        )
    }
}

struct SystemCommandRunner;

impl CommandRunner for SystemCommandRunner {
    fn output(&self, program: &str) -> Result<Option<String>, String> {
        let candidates: &[&str] = match program {
            "iptables" => &["/usr/sbin/iptables", "/sbin/iptables", "/usr/bin/iptables"],
            "ip6tables" => &[
                "/usr/sbin/ip6tables",
                "/sbin/ip6tables",
                "/usr/bin/ip6tables",
            ],
            _ => &[],
        };

        for candidate in candidates {
            match Command::new(candidate)
                .arg("--version")
                .env_clear()
                .output()
            {
                Ok(output) if output.status.success() => {
                    return Ok(Some(
                        String::from_utf8_lossy(&output.stdout).trim().to_owned(),
                    ));
                }
                Ok(output) => {
                    return Err(format!(
                        "{program} --version failed: {}",
                        String::from_utf8_lossy(&output.stderr).trim()
                    ));
                }
                Err(error) if error.kind() == ErrorKind::NotFound => continue,
                Err(error) => return Err(format!("could not run {program} --version: {error}")),
            }
        }

        Ok(None)
    }
}

pub fn check_iptables_backend(runner: &dyn CommandRunner) -> Result<Option<String>, String> {
    let mut legacy = Vec::new();

    for program in ["iptables", "ip6tables"] {
        let Some(output) = runner.output(program)? else {
            continue;
        };
        if let Some(version) = parse_iptables_version_output(program, &output)? {
            legacy.push(format!("{program} {version}"));
        }
    }

    if legacy.is_empty() {
        Ok(None)
    } else {
        Ok(Some(legacy.join("; ")))
    }
}

pub fn parse_iptables_version_output(
    program: &str,
    output: &str,
) -> Result<Option<String>, String> {
    let lower = output.to_ascii_lowercase();
    if lower.contains("legacy") {
        Ok(Some(output.trim().to_owned()))
    } else if lower.contains("nf_tables") {
        Ok(None)
    } else {
        Err(format!(
            "cannot determine {program} backend from version output: {}",
            output.trim()
        ))
    }
}
