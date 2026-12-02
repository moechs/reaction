use std::collections::{BTreeMap, BTreeSet};

use crate::{
    config::{RootOptions, SetOptions, SetVersion, TableFamily},
    list::IpEntry,
};

pub type InitialElements = BTreeMap<String, Vec<IpEntry>>;

pub(crate) const ELEMENT_CHUNK_SIZE: usize = 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderedRuleset {
    pub family: TableFamily,
    pub table_name: String,
    pub set_names: BTreeSet<String>,
    pub ruleset: String,
    pub initial_elements: InitialElements,
    pub script: String,
}

impl RenderedRuleset {
    pub fn render(config: &RootOptions, initial: &InitialElements) -> Result<Self, String> {
        Self::render_with_replacement(config, initial, false)
    }

    pub fn render_with_replacement(
        config: &RootOptions,
        initial: &InitialElements,
        replace_existing: bool,
    ) -> Result<Self, String> {
        let generated = config.validate_base()?;
        let mut declarations = Vec::new();

        for (logical_name, options) in &config.sets {
            for (name, address_family) in generated_sets(logical_name, options) {
                let entries = initial.get(&name).cloned().unwrap_or_default();
                if entries
                    .iter()
                    .any(|entry| entry.is_v4() != matches!(address_family, AddressFamily::Ipv4))
                {
                    return Err(format!(
                        "initial elements for set {name} contain the wrong address family"
                    ));
                }
                declarations.push(render_set(&name, address_family, options));
            }
        }

        let total_entries: usize = initial.values().map(Vec::len).sum();
        let capacity = 256
            + declarations.iter().map(String::len).sum::<usize>()
            + config.ruleset.len()
            + total_entries * 24;
        let mut script = String::with_capacity(capacity);
        let table_action = if replace_existing { "delete" } else { "add" };
        script.push_str(&format!(
            "{table_action} table {} {};\n",
            family_name(config.table.family),
            config.table.name
        ));
        script.push_str(&format!(
            "table {} {} {{\n",
            family_name(config.table.family),
            config.table.name
        ));

        for declaration in &declarations {
            script.push_str("    ");
            script.push_str(declaration);
            script.push('\n');
        }

        if !declarations.is_empty() && !config.ruleset.trim().is_empty() {
            script.push('\n');
        }

        for line in config.ruleset.lines() {
            if line.trim().is_empty() {
                script.push('\n');
            } else {
                script.push_str("    ");
                script.push_str(line.trim_end());
                script.push('\n');
            }
        }

        script.push_str("}\n");

        for (name, entries) in initial {
            let reference = format!(
                "{} {} {}",
                family_name(config.table.family),
                config.table.name,
                name
            );
            for chunk in entries.chunks(ELEMENT_CHUNK_SIZE) {
                let elements = chunk
                    .iter()
                    .map(|entry| entry.nft_element())
                    .collect::<Vec<_>>()
                    .join(", ");
                script.push_str(&format!("add element {reference} {{ {elements} }}\n"));
            }
        }

        Ok(Self {
            family: config.table.family,
            table_name: config.table.name.clone(),
            set_names: generated,
            ruleset: config.ruleset.clone(),
            initial_elements: initial.clone(),
            script,
        })
    }
}

fn generated_sets(logical_name: &str, options: &SetOptions) -> Vec<(String, AddressFamily)> {
    match options.version {
        SetVersion::Ip => vec![
            (format!("{logical_name}4"), AddressFamily::Ipv4),
            (format!("{logical_name}6"), AddressFamily::Ipv6),
        ],
        SetVersion::Ipv4 => vec![(logical_name.to_owned(), AddressFamily::Ipv4)],
        SetVersion::Ipv6 => vec![(logical_name.to_owned(), AddressFamily::Ipv6)],
    }
}

fn render_set(name: &str, address_family: AddressFamily, options: &SetOptions) -> String {
    let mut properties = vec![
        format!("type {}", address_family.type_name()),
        format!(
            "flags {}",
            options.flags.iter().cloned().collect::<Vec<_>>().join(", ")
        ),
    ];
    if let Some(timeout) = &options.timeout {
        properties.push(format!("timeout {timeout}"));
    }

    format!("set {name} {{ {}; }}", properties.join("; "))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AddressFamily {
    Ipv4,
    Ipv6,
}

impl AddressFamily {
    fn type_name(self) -> &'static str {
        match self {
            Self::Ipv4 => "ipv4_addr",
            Self::Ipv6 => "ipv6_addr",
        }
    }
}

pub(crate) fn family_name(family: TableFamily) -> &'static str {
    match family {
        TableFamily::Inet => "inet",
    }
}
