use std::{collections::BTreeMap, fs, io::ErrorKind, os::unix::fs::PermissionsExt, path::Path};

use crate::{
    config::{RootOptions, SetOptions, SetVersion, ValidationOptions},
    list::{AllowedFamilies, IpEntry, ParsedList, parse_list},
    watcher::{FileSignature, current_signature},
};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SetSnapshot {
    pub v4: Vec<IpEntry>,
    pub v6: Vec<IpEntry>,
}

impl SetSnapshot {
    pub fn from_parsed(parsed: &ParsedList) -> Self {
        Self {
            v4: parsed.v4.clone(),
            v6: parsed.v6.clone(),
        }
    }

    pub fn entries_for_family(&self, v4: bool) -> &[IpEntry] {
        if v4 { &self.v4 } else { &self.v6 }
    }

    pub fn validate_candidate(
        &self,
        candidate: &ParsedList,
        validation: &ValidationOptions,
    ) -> Result<(), String> {
        let Some(max_shrink_percent) = validation.max_shrink_percent else {
            return Ok(());
        };

        let before_v4 = coverage(&self.v4);
        let after_v4 = coverage(&candidate.v4);
        let before_v6 = coverage(&self.v6);
        let after_v6 = coverage(&candidate.v6);
        if within_shrink_limit(before_v4, after_v4, max_shrink_percent)
            && within_shrink_limit(before_v6, after_v6, max_shrink_percent)
        {
            return Ok(());
        }

        Err(format!(
            "candidate coverage shrinks by more than max_shrink_percent {max_shrink_percent}"
        ))
    }
}

#[derive(Debug, Clone, Default)]
pub struct LoadedSets {
    pub elements: BTreeMap<String, Vec<IpEntry>>,
    pub snapshots: BTreeMap<String, SetSnapshot>,
    pub signatures: BTreeMap<String, Option<FileSignature>>,
}

pub fn load_initial_sets(config: &RootOptions) -> Result<LoadedSets, String> {
    let mut loaded = LoadedSets::default();

    for (name, options) in &config.sets {
        let Some(path) = &options.file else {
            continue;
        };

        validate_list_file(path).map_err(|error| format!("set {name}: {error}"))?;
        let signature_before = current_signature(path)?;
        let mut content = match fs::read_to_string(path) {
            Ok(content) => content,
            Err(error) if error.kind() == ErrorKind::NotFound && config.watch.wait_for_file => {
                eprintln!(
                    "WARN hostfw: set {name}: file {} does not exist yet",
                    path.display()
                );
                loaded
                    .snapshots
                    .insert(name.clone(), SetSnapshot::default());
                loaded.signatures.insert(name.clone(), None);
                continue;
            }
            Err(error) => {
                return Err(format!(
                    "set {name}: cannot read {}: {error}",
                    path.display()
                ));
            }
        };
        let mut signature_after = current_signature(path)?;
        if signature_before != signature_after {
            content = fs::read_to_string(path).map_err(|error| {
                format!("set {name}: cannot re-read {}: {error}", path.display())
            })?;
            signature_after = current_signature(path)?;
        }
        loaded.signatures.insert(name.clone(), signature_after);

        let parsed = parse_for_set(name, options, &content, config)?;
        report_parse_stats(name, &parsed);

        for generated_name in options.generated_names(name) {
            let is_v4 = is_v4_generated_name(options.version, &generated_name);
            loaded
                .elements
                .insert(generated_name, parsed.entries_for_family(is_v4).to_vec());
        }
        loaded
            .snapshots
            .insert(name.clone(), SetSnapshot::from_parsed(&parsed));
    }

    Ok(loaded)
}

pub fn parse_for_set(
    name: &str,
    options: &SetOptions,
    content: &str,
    config: &RootOptions,
) -> Result<ParsedList, String> {
    parse_list(
        content,
        AllowedFamilies::from_version(options.version),
        &config.validation,
        options.has_interval(),
    )
    .map_err(|error| format!("set {name}: {error}"))
}

pub(crate) fn is_v4_generated_name(version: SetVersion, generated_name: &str) -> bool {
    match version {
        SetVersion::Ip => generated_name.ends_with('4'),
        SetVersion::Ipv4 => true,
        SetVersion::Ipv6 => false,
    }
}

pub(crate) fn report_parse_stats(name: &str, parsed: &ParsedList) {
    if parsed.stats.invalid_lines > 0
        || parsed.stats.dangerous_entries > 0
        || parsed.stats.mismatched_family > 0
    {
        eprintln!(
            "WARN hostfw: set {name}: skipped {} invalid lines, {} dangerous entries, {} entries of another address family",
            parsed.stats.invalid_lines,
            parsed.stats.dangerous_entries,
            parsed.stats.mismatched_family
        );
    }
}

fn coverage(entries: &[IpEntry]) -> u128 {
    entries.iter().map(|entry| entry.coverage()).sum()
}

fn within_shrink_limit(before: u128, after: u128, max_shrink_percent: u8) -> bool {
    if before == 0 || after >= before {
        return true;
    }
    let allowed = before.saturating_mul(u128::from(100 - u32::from(max_shrink_percent))) / 100;
    after >= allowed
}

pub(crate) fn validate_list_file(path: &Path) -> Result<(), String> {
    let metadata = match fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(format!("cannot stat {}: {error}", path.display())),
    };
    if metadata.file_type().is_symlink() {
        return Err(format!(
            "list file {} must not be a symlink",
            path.display()
        ));
    }
    if !metadata.file_type().is_file() {
        return Err(format!(
            "list file {} must be a regular file",
            path.display()
        ));
    }
    if metadata.permissions().mode() & 0o022 != 0 {
        return Err(format!(
            "list file {} must not be writable by group or others",
            path.display()
        ));
    }
    Ok(())
}
