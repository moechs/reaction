use std::net::{Ipv4Addr, Ipv6Addr};

use crate::config::{SetVersion, ValidationOptions};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IpEntry {
    V4 { start: u32, end: u32 },
    V6 { start: u128, end: u128 },
}

impl IpEntry {
    pub fn coverage(self) -> u128 {
        match self {
            Self::V4 { start, end } => u128::from(end - start) + 1,
            Self::V6 { start, end } => (end - start).saturating_add(1),
        }
    }

    pub fn is_v4(self) -> bool {
        matches!(self, Self::V4 { .. })
    }

    pub fn is_single(self) -> bool {
        match self {
            Self::V4 { start, end } => start == end,
            Self::V6 { start, end } => start == end,
        }
    }

    pub fn nft_element(self) -> String {
        match self {
            Self::V4 { start, end } => {
                if start == end {
                    Ipv4Addr::from(start).to_string()
                } else {
                    format!("{}-{}", Ipv4Addr::from(start), Ipv4Addr::from(end))
                }
            }
            Self::V6 { start, end } => {
                if start == end {
                    Ipv6Addr::from(start).to_string()
                } else {
                    format!("{}-{}", Ipv6Addr::from(start), Ipv6Addr::from(end))
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AllowedFamilies {
    pub v4: bool,
    pub v6: bool,
}

impl AllowedFamilies {
    pub fn from_version(version: SetVersion) -> Self {
        match version {
            SetVersion::Ip => Self { v4: true, v6: true },
            SetVersion::Ipv4 => Self {
                v4: true,
                v6: false,
            },
            SetVersion::Ipv6 => Self {
                v4: false,
                v6: true,
            },
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ParseStats {
    pub invalid_lines: usize,
    pub dangerous_entries: usize,
    pub mismatched_family: usize,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ParsedList {
    pub v4: Vec<IpEntry>,
    pub v6: Vec<IpEntry>,
    pub stats: ParseStats,
}

impl ParsedList {
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn len(&self) -> usize {
        self.v4.len() + self.v6.len()
    }

    pub fn entries_for_family(&self, v4: bool) -> &[IpEntry] {
        if v4 { &self.v4 } else { &self.v6 }
    }
}

pub fn parse_action_entry(value: &str) -> Option<IpEntry> {
    match parse_address(value.trim()) {
        ParsedAddress::V4(address, prefix) if prefix > 0 => {
            let (start, end) = normalize_v4(address, prefix);
            Some(IpEntry::V4 { start, end })
        }
        ParsedAddress::V6(address, prefix) if prefix > 0 => {
            let (start, end) = normalize_v6(address, prefix);
            Some(IpEntry::V6 { start, end })
        }
        _ => None,
    }
}

enum ParsedAddress {
    V4(u32, u8),
    V6(u128, u8),
    Dangerous,
    Invalid,
}

pub fn parse_list(
    content: &str,
    allowed: AllowedFamilies,
    validation: &ValidationOptions,
    has_interval: bool,
) -> Result<ParsedList, String> {
    let mut v4_ranges = Vec::new();
    let mut v6_ranges = Vec::new();
    let mut stats = ParseStats::default();
    let mut rejected_lines = 0usize;

    for (index, raw_line) in content.lines().enumerate() {
        let line = if index == 0 {
            raw_line.strip_prefix('\u{feff}').unwrap_or(raw_line)
        } else {
            raw_line
        };
        let line = line.trim_end_matches('\r');
        let line = line.split('#').next().unwrap_or("").trim();
        if line.is_empty() {
            continue;
        }

        if line.len() > validation.max_line_bytes {
            stats.invalid_lines += 1;
            rejected_lines += 1;
            if validation.invalid_line_policy.is_reject()
                || validation
                    .max_invalid_lines
                    .is_some_and(|max| rejected_lines > max)
            {
                return Err(format!("list line {} exceeds max_line_bytes", index + 1));
            }
            continue;
        }

        match parse_address(line) {
            ParsedAddress::V4(address, prefix) if allowed.v4 => {
                v4_ranges.push(normalize_v4(address, prefix));
            }
            ParsedAddress::V6(address, prefix) if allowed.v6 => {
                v6_ranges.push(normalize_v6(address, prefix));
            }
            ParsedAddress::V4(_, _) | ParsedAddress::V6(_, _) => {
                stats.mismatched_family += 1;
                rejected_lines += 1;
                if validation.invalid_line_policy.is_reject()
                    || validation
                        .max_invalid_lines
                        .is_some_and(|max| rejected_lines > max)
                {
                    return Err(format!(
                        "list line {} uses an address family not allowed for this set",
                        index + 1
                    ));
                }
            }
            ParsedAddress::Dangerous => {
                stats.dangerous_entries += 1;
                rejected_lines += 1;
                if validation.dangerous_entry_policy.is_reject()
                    || validation
                        .max_invalid_lines
                        .is_some_and(|max| rejected_lines > max)
                {
                    return Err(format!("list line {} is a dangerous /0 entry", index + 1));
                }
            }
            ParsedAddress::Invalid => {
                stats.invalid_lines += 1;
                rejected_lines += 1;
                if validation.invalid_line_policy.is_reject()
                    || validation
                        .max_invalid_lines
                        .is_some_and(|max| rejected_lines > max)
                {
                    return Err(format!("list line {} is not a valid IP or CIDR", index + 1));
                }
            }
        }
    }

    let needs_interval = v4_ranges.iter().any(|(start, end)| start != end)
        || v6_ranges.iter().any(|(start, end)| start != end);
    if needs_interval && !has_interval {
        return Err(
            "set without the interval flag cannot contain CIDR or range entries".to_owned(),
        );
    }

    let mut v4 = merge_v4(v4_ranges);
    let mut v6 = merge_v6(v6_ranges);

    let full_v4 = v4.iter().any(|entry| {
        matches!(
            entry,
            IpEntry::V4 {
                start: 0,
                end: u32::MAX
            }
        )
    });
    let full_v6 = v6.iter().any(|entry| {
        matches!(
            entry,
            IpEntry::V6 {
                start: 0,
                end: u128::MAX
            }
        )
    });
    if full_v4 || full_v6 {
        let full_ranges = usize::from(full_v4) + usize::from(full_v6);
        stats.dangerous_entries += full_ranges;
        rejected_lines += full_ranges;
        if validation.dangerous_entry_policy.is_reject()
            || validation
                .max_invalid_lines
                .is_some_and(|max| rejected_lines > max)
        {
            return Err("list covers the full address space after merging".to_owned());
        }
        v4.retain(|entry| {
            !matches!(
                entry,
                IpEntry::V4 {
                    start: 0,
                    end: u32::MAX
                }
            )
        });
        v6.retain(|entry| {
            !matches!(
                entry,
                IpEntry::V6 {
                    start: 0,
                    end: u128::MAX
                }
            )
        });
    }

    let remaining_entries = v4.len() + v6.len();
    if remaining_entries < validation.min_valid_entries {
        return Err(format!(
            "list has {remaining_entries} valid entries, fewer than min_valid_entries {}",
            validation.min_valid_entries
        ));
    }

    if let Some(max_entries) = validation.max_entries
        && remaining_entries > max_entries
    {
        return Err(format!(
            "list has {remaining_entries} elements after merging, exceeding max_entries {max_entries}"
        ));
    }

    Ok(ParsedList { v4, v6, stats })
}

fn parse_address(line: &str) -> ParsedAddress {
    let mut parts = line.split('/');
    let address = parts.next().unwrap_or("");
    let Some(prefix) = parts.next() else {
        return match (parse_v4(address), parse_v6(address)) {
            (Some(value), _) => ParsedAddress::V4(value, 32),
            (_, Some(value)) => ParsedAddress::V6(value, 128),
            _ => ParsedAddress::Invalid,
        };
    };
    if parts.next().is_some() {
        return ParsedAddress::Invalid;
    }

    if let Some(value) = parse_v4(address) {
        let Some(prefix) = parse_prefix(prefix, 32) else {
            return ParsedAddress::Invalid;
        };
        if prefix == 0 {
            return ParsedAddress::Dangerous;
        }
        return ParsedAddress::V4(value, prefix);
    }

    if let Some(value) = parse_v6(address) {
        let Some(prefix) = parse_prefix(prefix, 128) else {
            return ParsedAddress::Invalid;
        };
        if prefix == 0 {
            return ParsedAddress::Dangerous;
        }
        return ParsedAddress::V6(value, prefix);
    }

    ParsedAddress::Invalid
}

fn parse_v4(value: &str) -> Option<u32> {
    let parts: Vec<&str> = value.split('.').collect();
    if parts.len() != 4 {
        return None;
    }

    let mut result = 0u32;
    for part in parts {
        if part.is_empty()
            || !part.bytes().all(|byte| byte.is_ascii_digit())
            || (part.len() > 1 && part.starts_with('0'))
        {
            return None;
        }
        let octet: u16 = part.parse().ok()?;
        if octet > 255 {
            return None;
        }
        result = (result << 8) | octet as u32;
    }
    Some(result)
}

fn parse_v6(value: &str) -> Option<u128> {
    if value.is_empty() || value.contains('.') || value.contains('%') {
        return None;
    }
    value.parse::<Ipv6Addr>().ok().map(u128::from)
}

fn parse_prefix(value: &str, max: u8) -> Option<u8> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let prefix: u16 = value.parse().ok()?;
    (prefix <= max as u16).then_some(prefix as u8)
}

fn normalize_v4(address: u32, prefix: u8) -> (u32, u32) {
    let mask = u32::MAX << (32 - prefix);
    let start = address & mask;
    (start, start | !mask)
}

fn normalize_v6(address: u128, prefix: u8) -> (u128, u128) {
    let mask = u128::MAX << (128 - prefix);
    let start = address & mask;
    (start, start | !mask)
}

fn merge_v4(mut ranges: Vec<(u32, u32)>) -> Vec<IpEntry> {
    ranges.sort_unstable();
    let mut merged: Vec<(u32, u32)> = Vec::new();
    for (start, end) in ranges {
        if let Some(last) = merged.last_mut()
            && (start <= last.1 || last.1.checked_add(1) == Some(start))
        {
            last.1 = last.1.max(end);
            continue;
        }
        merged.push((start, end));
    }
    merged
        .into_iter()
        .map(|(start, end)| IpEntry::V4 { start, end })
        .collect()
}

fn merge_v6(mut ranges: Vec<(u128, u128)>) -> Vec<IpEntry> {
    ranges.sort_unstable();
    let mut merged: Vec<(u128, u128)> = Vec::new();
    for (start, end) in ranges {
        if let Some(last) = merged.last_mut()
            && (start <= last.1 || last.1.checked_add(1) == Some(start))
        {
            last.1 = last.1.max(end);
            continue;
        }
        merged.push((start, end));
    }
    merged
        .into_iter()
        .map(|(start, end)| IpEntry::V6 { start, end })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn validation() -> ValidationOptions {
        ValidationOptions::default()
    }

    #[test]
    fn bare_ips_are_valid() {
        let parsed = parse_list(
            "192.0.2.10\n2001:db8::1\n",
            AllowedFamilies::from_version(SetVersion::Ip),
            &validation(),
            true,
        )
        .unwrap();

        assert_eq!(
            parsed.v4,
            vec![IpEntry::V4 {
                start: u32::from(Ipv4Addr::new(192, 0, 2, 10)),
                end: u32::from(Ipv4Addr::new(192, 0, 2, 10)),
            }]
        );
        assert_eq!(
            parsed.v6,
            vec![IpEntry::V6 {
                start: u128::from(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1)),
                end: u128::from(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1)),
            }]
        );
    }

    #[test]
    fn host_bits_are_normalized_and_intervals_are_merged() {
        let parsed = parse_list(
            "192.0.2.1/24\n192.0.2.128/25\n192.0.2.1/32\n",
            AllowedFamilies::from_version(SetVersion::Ip),
            &validation(),
            true,
        )
        .unwrap();

        assert_eq!(parsed.v4.len(), 1);
        assert_eq!(parsed.v4[0].nft_element(), "192.0.2.0-192.0.2.255");
    }

    #[test]
    fn adjacent_cidrs_are_merged() {
        let parsed = parse_list(
            "10.0.0.0/16\n10.1.0.0/16\n",
            AllowedFamilies::from_version(SetVersion::Ip),
            &validation(),
            true,
        )
        .unwrap();

        assert_eq!(parsed.v4.len(), 1);
        assert_eq!(parsed.v4[0].nft_element(), "10.0.0.0-10.1.255.255");
    }

    #[test]
    fn compressed_ipv6_is_normalized() {
        let parsed = parse_list(
            "2001:db8:0:1::/64\n2001:db8:0:2::1\n",
            AllowedFamilies::from_version(SetVersion::Ip),
            &validation(),
            true,
        )
        .unwrap();

        assert_eq!(parsed.v6.len(), 2);
        assert_eq!(
            parsed.v6[0].nft_element(),
            "2001:db8:0:1::-2001:db8:0:1:ffff:ffff:ffff:ffff"
        );
    }

    #[test]
    fn bom_crlf_comments_and_blank_lines_are_ignored() {
        let parsed = parse_list(
            "\u{feff}192.0.2.1 # trusted\r\n\r\n# comment\r\n2001:db8::2\r\n",
            AllowedFamilies::from_version(SetVersion::Ip),
            &validation(),
            true,
        )
        .unwrap();

        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed.stats.invalid_lines, 0);
    }

    #[test]
    fn invalid_entries_are_skipped_by_default() {
        let parsed = parse_list(
            concat!(
                "192.0.2.1\n",
                "192.00.2.2\n",
                "192.0.2.3-192.0.2.4\n",
                "example.com\n",
                "2001:db8::1%eth0\n",
                "::ffff:192.0.2.5\n",
                "192.0.2.256\n",
                "2001:db8::/129\n",
            ),
            AllowedFamilies::from_version(SetVersion::Ip),
            &validation(),
            true,
        )
        .unwrap();

        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed.stats.invalid_lines, 7);
    }

    #[test]
    fn invalid_entries_can_reject_the_whole_candidate() {
        let options = ValidationOptions {
            invalid_line_policy: crate::config::InvalidLinePolicy::Reject,
            ..ValidationOptions::default()
        };

        let result = parse_list(
            "192.0.2.1\nbad-entry\n",
            AllowedFamilies::from_version(SetVersion::Ip),
            &options,
            true,
        );

        assert!(result.is_err());
    }

    #[test]
    fn ranges_that_merge_to_full_address_space_are_dangerous() {
        let parsed = parse_list(
            "0.0.0.0/1\n128.0.0.0/1\n2001:db8::/32\n",
            AllowedFamilies::from_version(SetVersion::Ip),
            &validation(),
            true,
        )
        .unwrap();

        assert_eq!(parsed.stats.dangerous_entries, 1);
        assert_eq!(parsed.len(), 1);

        let options = ValidationOptions {
            dangerous_entry_policy: crate::config::DangerousEntryPolicy::Reject,
            ..ValidationOptions::default()
        };
        assert!(
            parse_list(
                "0.0.0.0/1\n128.0.0.0/1\n",
                AllowedFamilies::from_version(SetVersion::Ip),
                &options,
                true,
            )
            .is_err()
        );
    }

    #[test]
    fn zero_prefix_entries_are_dangerous() {
        let parsed = parse_list(
            "0.0.0.0/0\n::/0\n192.0.2.0/24\n",
            AllowedFamilies::from_version(SetVersion::Ip),
            &validation(),
            true,
        )
        .unwrap();

        assert_eq!(parsed.stats.dangerous_entries, 2);
        assert_eq!(parsed.len(), 1);

        let options = ValidationOptions {
            dangerous_entry_policy: crate::config::DangerousEntryPolicy::Reject,
            ..ValidationOptions::default()
        };
        assert!(
            parse_list(
                "0.0.0.0/0\n",
                AllowedFamilies::from_version(SetVersion::Ip),
                &options,
                true,
            )
            .is_err()
        );
    }

    #[test]
    fn single_family_set_rejects_the_other_family_by_default() {
        let parsed = parse_list(
            "192.0.2.1\n2001:db8::1\n",
            AllowedFamilies::from_version(SetVersion::Ipv4),
            &validation(),
            true,
        )
        .unwrap();

        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed.stats.mismatched_family, 1);
    }

    #[test]
    fn missing_interval_flag_rejects_cidr_entries() {
        assert!(
            parse_list(
                "192.0.2.0/24\n",
                AllowedFamilies::from_version(SetVersion::Ip),
                &validation(),
                false,
            )
            .is_err()
        );

        assert!(
            parse_list(
                "192.0.2.1\n",
                AllowedFamilies::from_version(SetVersion::Ip),
                &validation(),
                false,
            )
            .is_ok()
        );
    }

    #[test]
    fn sanity_limits_are_enforced() {
        let options = ValidationOptions {
            min_valid_entries: 2,
            max_entries: Some(1),
            max_invalid_lines: Some(1),
            ..ValidationOptions::default()
        };

        assert!(
            parse_list(
                "192.0.2.1\n",
                AllowedFamilies::from_version(SetVersion::Ip),
                &options,
                true,
            )
            .is_err()
        );
        assert!(
            parse_list(
                "192.0.2.1\n192.0.2.2\nbad\nworse\n",
                AllowedFamilies::from_version(SetVersion::Ip),
                &options,
                true,
            )
            .is_err()
        );
    }

    #[test]
    fn long_comments_are_stripped_before_line_length_check() {
        let options = ValidationOptions {
            max_line_bytes: 16,
            max_invalid_lines: Some(0),
            ..ValidationOptions::default()
        };
        let content = format!("192.0.2.1 # {}\n", "x".repeat(200));

        let parsed = parse_list(
            &content,
            AllowedFamilies::from_version(SetVersion::Ip),
            &options,
            true,
        )
        .unwrap();

        assert_eq!(parsed.stats.invalid_lines, 0);
        assert_eq!(parsed.len(), 1);
    }

    #[test]
    fn oversized_lines_follow_invalid_line_policy() {
        let options = ValidationOptions {
            invalid_line_policy: crate::config::InvalidLinePolicy::Reject,
            max_line_bytes: 16,
            ..ValidationOptions::default()
        };
        let content = format!("{}\n192.0.2.1\n", "x".repeat(32));

        assert!(
            parse_list(
                &content,
                AllowedFamilies::from_version(SetVersion::Ip),
                &options,
                true,
            )
            .is_err()
        );
    }

    #[test]
    fn action_entries_normalize_cidr_and_reject_zero_prefix() {
        let entry = parse_action_entry("192.0.2.1/24").unwrap();
        assert_eq!(entry.nft_element(), "192.0.2.0-192.0.2.255");
        assert_eq!(
            parse_action_entry("2001:db8::1").unwrap().nft_element(),
            "2001:db8::1"
        );
        assert!(parse_action_entry("0.0.0.0/0").is_none());
        assert!(parse_action_entry("not-an-ip").is_none());
    }
}
