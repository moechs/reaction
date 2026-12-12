use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
    time::Duration,
};

use reaction_plugin::{ActionConfig, PluginInfo, Value as PluginValue};
use serde_json::Value as JsonValue;

use crate::{
    action::handle_exec,
    backend::{
        Backend, BackendInfo, RenderedRuleset, VerifyError,
        mock::{Call as BackendCall, MockBackend},
        nftables::{CommandRunner, NftRunner, NftablesBackend, parse_iptables_version_output},
    },
    config::{ActionOp, ActionOptions, BackendKind, FailOpen, RootOptions, SetVersion},
    control::{ControlMessage, ControlState},
    list::IpEntry,
    plugin::HostFw,
    sets::{SetSnapshot, load_initial_sets},
};

fn value(json: &str) -> PluginValue {
    let parsed: JsonValue = serde_json::from_str(json).unwrap();
    parsed.into()
}

fn action(options: &str, patterns: &[&str]) -> ActionConfig {
    ActionConfig {
        stream_name: "stream".to_owned(),
        filter_name: "filter".to_owned(),
        action_name: "action".to_owned(),
        action_type: "hostfw".to_owned(),
        config: value(options),
        patterns: patterns.iter().map(|s| (*s).to_owned()).collect(),
    }
}

#[test]
fn defaults_are_applied_when_no_options_are_provided() {
    let config = RootOptions::from_values(vec![]).unwrap();

    assert_eq!(config.backend, BackendKind::Nftables);
    assert_eq!(config.fail_open, FailOpen::DeleteTable);
    assert!(!config.force_overwrite);
    assert_eq!(config.table.name, "hostfw");
    assert_eq!(config.watch.debounce, Duration::from_secs(2));
    assert_eq!(config.watch.settle_delay, Duration::from_secs(1));
    assert_eq!(config.validation.max_invalid_lines, Some(10));
    assert_eq!(config.validation.max_shrink_percent, Some(20));
    assert_eq!(config.validation.max_entries, Some(100_000));
    assert_eq!(config.validation.max_line_bytes, 65536);
    assert!(config.sets.is_empty());
    assert!(config.ruleset.is_empty());
}

#[test]
fn duration_options_are_parsed() {
    let config = RootOptions::from_values(vec![value(r#"{"watch":{"debounce":"3s"}}"#)]).unwrap();
    assert_eq!(config.watch.debounce, Duration::from_secs(3));
}

#[test]
fn multi_file_options_are_merged() {
    let config = RootOptions::from_values(vec![
        value(r#"{"table":{"name":"first"}}"#),
        value(r#"{"table":{"family":"inet"}}"#),
    ])
    .unwrap();

    assert_eq!(config.table.name, "first");
}

#[tokio::test]
async fn manifest_advertises_only_hostfw_action() {
    let manifest = HostFw::default().manifest().await.unwrap();

    assert!(manifest.streams.is_empty());
    assert_eq!(manifest.actions.len(), 1);
    assert!(manifest.actions.contains("hostfw"));
}

#[test]
fn invalid_backend_is_rejected() {
    let result = RootOptions::from_values(vec![value(r#"{"backend":"iptables"}"#)]);
    assert!(result.is_err());
}

#[test]
fn invalid_set_name_is_rejected() {
    let result = RootOptions::from_values(vec![value(r#"{"sets":{"bad-name":{}}}"#)]);
    assert!(result.is_err());
}

#[test]
fn generated_set_name_conflict_is_rejected() {
    let result = RootOptions::from_values(vec![value(
        r#"{"sets":{"foo":{"version":"ip"},"foo4":{"version":"ipv4"}}}"#,
    )]);
    assert!(result.is_err());
}

#[test]
fn ruleset_reference_to_undeclared_set_is_rejected() {
    let result = RootOptions::from_values(vec![value(
        r#"{"ruleset":"chain input { ip saddr @missing4 accept }"}"#,
    )]);
    assert!(result.is_err());
}

#[test]
fn ruleset_reference_inside_quoted_comment_is_ignored() {
    let config = RootOptions::from_values(vec![value(
        r##"{"sets":{"bans":{}},"ruleset":"chain input { ip saddr @bans4 drop comment \"abuse@security.local\" }"}"##,
    )])
    .unwrap();

    assert!(config.ruleset.contains("abuse@security.local"));
}

#[test]
fn ruleset_cannot_declare_table_or_set() {
    let result = RootOptions::from_values(vec![value(
        r#"{"ruleset":"table inet hostfw { chain input { type filter hook input; policy accept; } }"}"#,
    )]);
    assert!(result.is_err());
}

#[test]
fn ruleset_include_is_rejected() {
    let result = RootOptions::from_values(vec![value(
        r#"{"sets":{"bans":{}},"ruleset":"include \"/etc/reaction/extra.nft\"\nchain input { ip saddr @bans4 drop }"}"#,
    )]);
    assert!(result.is_err());
}

#[test]
fn quoted_text_is_not_parsed_as_object_declaration_or_braces() {
    let result = RootOptions::from_values(vec![value(
        r##"{"sets":{"bans":{}},"ruleset":"chain input { ip saddr @bans4 comment \"table inet evil # { }\" accept }"}"##,
    )]);
    assert!(result.is_ok());

    let hidden = RootOptions::from_values(vec![value(
        r##"{"sets":{"bans":{}},"ruleset":"chain input { comment \"# table inet evil\"; ip saddr @bans4 accept }"}"##,
    )]);
    assert!(hidden.is_ok());
}

#[tokio::test]
async fn action_without_declared_set_is_rejected() {
    let result = HostFw::default()
        .load_config(vec![], vec![action("null", &["ip"])], vec![])
        .await;

    assert!(result.is_err());
}

#[tokio::test]
async fn add_action_cannot_target_file_backed_set() {
    let options = vec![value(r#"{"sets":{"bans":{"file":"/tmp/lan.list"}}}"#)];
    let result = HostFw::default()
        .load_config(vec![], vec![action("null", &["ip"])], options)
        .await;

    assert!(result.is_err());
}

#[tokio::test]
async fn reload_action_requires_file_backed_set() {
    let options = vec![value(r#"{"sets":{"bans":{}}}"#)];
    let action = action(r#"{"op":"reload"}"#, &["ip"]);
    let result = HostFw::default()
        .load_config(vec![], vec![action], options)
        .await;

    assert!(result.is_err());
}

#[test]
fn single_family_set_uses_exact_name() {
    let options =
        RootOptions::from_values(vec![value(r#"{"sets":{"trusted":{"version":"ipv4"}}}"#)])
            .unwrap();
    let generated = options.validate_base().unwrap();

    assert!(generated.contains("trusted"));
    assert!(!generated.contains("trusted4"));
    assert_eq!(options.sets["trusted"].version, SetVersion::Ipv4);
}

#[test]
fn rendered_ruleset_declares_both_families_and_injects_ruleset() {
    let config = RootOptions::from_values(vec![value(
        r#"{"sets":{"bans":{}},"ruleset":"chain input { ip saddr @bans4 drop }"}"#,
    )])
    .unwrap();
    let rendered = RenderedRuleset::render(&config, &BTreeMap::new()).unwrap();

    assert!(rendered.script.starts_with("add table inet hostfw;\n"));
    assert!(
        rendered
            .script
            .contains("set bans4 { type ipv4_addr; flags interval; }")
    );
    assert!(
        rendered
            .script
            .contains("set bans6 { type ipv6_addr; flags interval; }")
    );
    assert!(
        rendered
            .script
            .contains("    chain input { ip saddr @bans4 drop }")
    );
    assert_eq!(
        rendered.set_names,
        BTreeSet::from(["bans4".to_owned(), "bans6".to_owned()])
    );
}

#[test]
fn replacing_an_existing_table_renders_delete_table() {
    let config = RootOptions::from_values(vec![value(
        r#"{"force_overwrite":true,"sets":{"bans":{}}}"#,
    )])
    .unwrap();
    let rendered =
        RenderedRuleset::render_with_replacement(&config, &BTreeMap::new(), true).unwrap();

    assert!(rendered.script.starts_with("delete table inet hostfw;\n"));
}

#[test]
fn rendering_never_uses_destroy_table() {
    let config = RootOptions::from_values(vec![value(
        r#"{"force_overwrite":true,"sets":{"bans":{}}}"#,
    )])
    .unwrap();

    for replace_existing in [false, true] {
        let rendered =
            RenderedRuleset::render_with_replacement(&config, &BTreeMap::new(), replace_existing)
                .unwrap();
        assert!(!rendered.script.contains("destroy"));
    }
}

#[test]
fn rendered_ruleset_uses_exact_name_and_timeout_for_single_family_set() {
    let config = RootOptions::from_values(vec![value(
        r#"{"sets":{"trusted":{"version":"ipv4","flags":["interval","timeout"],"timeout":"1h"}}}"#,
    )])
    .unwrap();
    let rendered = RenderedRuleset::render(&config, &BTreeMap::new()).unwrap();

    assert!(
        rendered
            .script
            .contains("set trusted { type ipv4_addr; flags interval, timeout; timeout 1h; }")
    );
    assert_eq!(rendered.set_names, BTreeSet::from(["trusted".to_owned()]));
}

#[tokio::test]
async fn startup_rejects_legacy_iptables_before_writing_rules() {
    let backend = Arc::new(MockBackend::default().with_info(BackendInfo {
        nftables_available: true,
        legacy_iptables: Some("iptables v1.8.9 (legacy)".to_owned()),
    }));
    let mut plugin = HostFw::with_backend(backend.clone());
    plugin
        .load_config(
            vec![],
            vec![action("null", &["ip"])],
            vec![value(r#"{"sets":{"bans":{}}}"#)],
        )
        .await
        .unwrap();

    let result = plugin.start().await;

    assert!(result.is_err());
    assert_eq!(backend.calls(), vec![BackendCall::Preflight]);
}

#[tokio::test]
async fn startup_validates_applies_and_verifies_ruleset() {
    let backend = Arc::new(MockBackend::default());
    let mut plugin = HostFw::with_backend(backend.clone());
    plugin
        .load_config(
            vec![],
            vec![action("null", &["ip"])],
            vec![value(r#"{"sets":{"bans":{}},"ruleset":"chain input { }"}"#)],
        )
        .await
        .unwrap();

    plugin.start().await.unwrap();

    assert_eq!(
        backend.calls(),
        vec![
            BackendCall::Preflight,
            BackendCall::TableExists,
            BackendCall::Validate,
            BackendCall::Apply,
            BackendCall::Verify,
        ]
    );
    assert_eq!(backend.scripts().len(), 3);
    assert!(backend.scripts()[0].contains("chain input { }"));
    assert_eq!(backend.scripts()[0], backend.scripts()[1]);
}

#[tokio::test]
async fn existing_table_is_reused_without_force_overwrite() {
    let backend = Arc::new(MockBackend::default().with_table_exists(true));
    let mut plugin = HostFw::with_backend(backend.clone());
    plugin
        .load_config(
            vec![],
            vec![action("null", &["ip"])],
            vec![value(r#"{"sets":{"bans":{}}}"#)],
        )
        .await
        .unwrap();

    plugin.start().await.unwrap();

    assert_eq!(
        backend.calls(),
        vec![
            BackendCall::Preflight,
            BackendCall::TableExists,
            BackendCall::Verify,
        ]
    );
}

#[tokio::test]
async fn incompatible_existing_table_requires_force_overwrite() {
    let backend = Arc::new(
        MockBackend::default()
            .with_table_exists(true)
            .with_verify_error("missing set"),
    );
    let mut plugin = HostFw::with_backend(backend.clone());
    plugin
        .load_config(
            vec![],
            vec![action("null", &["ip"])],
            vec![value(r#"{"sets":{"bans":{}}}"#)],
        )
        .await
        .unwrap();

    let error = plugin.start().await.unwrap_err();

    assert!(error.to_string().contains("force_overwrite"));
    assert!(!backend.calls().contains(&BackendCall::Cleanup));
}

#[tokio::test]
async fn force_overwrite_replaces_an_existing_table() {
    let backend = Arc::new(MockBackend::default().with_table_exists(true));
    let mut plugin = HostFw::with_backend(backend.clone());
    plugin
        .load_config(
            vec![],
            vec![action("null", &["ip"])],
            vec![value(r#"{"force_overwrite":true,"sets":{"bans":{}}}"#)],
        )
        .await
        .unwrap();

    plugin.start().await.unwrap();

    assert_eq!(
        backend.calls(),
        vec![
            BackendCall::Preflight,
            BackendCall::TableExists,
            BackendCall::Validate,
            BackendCall::Apply,
            BackendCall::Verify,
        ]
    );
    assert!(backend.scripts()[0].starts_with("delete table inet hostfw;\n"));
    assert!(!backend.scripts()[0].contains("destroy table"));
}

#[tokio::test]
async fn force_overwrite_without_an_existing_table_does_not_delete_a_table() {
    let backend = Arc::new(MockBackend::default().with_table_exists(false));
    let mut plugin = HostFw::with_backend(backend.clone());
    plugin
        .load_config(
            vec![],
            vec![action("null", &["ip"])],
            vec![value(r#"{"force_overwrite":true,"sets":{"bans":{}}}"#)],
        )
        .await
        .unwrap();

    plugin.start().await.unwrap();

    assert!(backend.scripts()[0].starts_with("add table inet hostfw;\n"));
    assert!(!backend.scripts()[0].contains("delete table"));
}

#[tokio::test]
async fn validation_failure_does_not_apply_or_clean_up() {
    let backend = Arc::new(MockBackend::default().with_validate_error("bad ruleset"));
    let mut plugin = HostFw::with_backend(backend.clone());
    plugin
        .load_config(
            vec![],
            vec![action("null", &["ip"])],
            vec![value(r#"{"sets":{"bans":{}}}"#)],
        )
        .await
        .unwrap();

    assert!(plugin.start().await.is_err());
    assert_eq!(
        backend.calls(),
        vec![
            BackendCall::Preflight,
            BackendCall::TableExists,
            BackendCall::Validate,
        ]
    );
}

#[tokio::test]
async fn apply_failure_does_not_trigger_fail_open() {
    let backend = Arc::new(MockBackend::default().with_apply_error("apply denied"));
    let mut plugin = HostFw::with_backend(backend.clone());
    plugin
        .load_config(
            vec![],
            vec![action("null", &["ip"])],
            vec![value(r#"{"sets":{"bans":{}}}"#)],
        )
        .await
        .unwrap();

    assert!(plugin.start().await.is_err());
    assert_eq!(
        backend.calls(),
        vec![
            BackendCall::Preflight,
            BackendCall::TableExists,
            BackendCall::Validate,
            BackendCall::Apply
        ]
    );
}

#[tokio::test]
async fn verification_failure_deletes_table_by_default() {
    let backend = Arc::new(MockBackend::default().with_verify_error("set missing"));
    let mut plugin = HostFw::with_backend(backend.clone());
    plugin
        .load_config(
            vec![],
            vec![action("null", &["ip"])],
            vec![value(r#"{"sets":{"bans":{}}}"#)],
        )
        .await
        .unwrap();

    assert!(plugin.start().await.is_err());
    assert_eq!(
        backend.calls(),
        vec![
            BackendCall::Preflight,
            BackendCall::TableExists,
            BackendCall::Validate,
            BackendCall::Apply,
            BackendCall::Verify,
            BackendCall::Cleanup,
        ]
    );
}

#[tokio::test]
async fn verification_failure_keeps_table_when_fail_open_is_keep() {
    let backend = Arc::new(MockBackend::default().with_verify_error("set missing"));
    let mut plugin = HostFw::with_backend(backend.clone());
    plugin
        .load_config(
            vec![],
            vec![action("null", &["ip"])],
            vec![value(r#"{"fail_open":"keep","sets":{"bans":{}}}"#)],
        )
        .await
        .unwrap();

    assert!(plugin.start().await.is_err());
    assert!(!backend.calls().contains(&BackendCall::Cleanup));
}

#[tokio::test]
async fn verification_read_failure_keeps_table() {
    let backend = Arc::new(MockBackend::default().with_verify_read_error("netlink interrupted"));
    let mut plugin = HostFw::with_backend(backend.clone());
    plugin
        .load_config(
            vec![],
            vec![action("null", &["ip"])],
            vec![value(r#"{"sets":{"bans":{}}}"#)],
        )
        .await
        .unwrap();

    let error = plugin.start().await.unwrap_err().to_string();

    assert!(error.contains("could not read nftables state"));
    assert!(!backend.calls().contains(&BackendCall::Cleanup));
}

#[tokio::test]
async fn reusing_an_existing_table_synchronizes_file_backed_sets() {
    let path = temp_list_file("192.0.2.1\n");
    let config = value(
        &serde_json::json!({
            "sets": {
                "lan": { "file": path.to_string_lossy(), "watch": true },
                "bans": {}
            }
        })
        .to_string(),
    );
    let backend = Arc::new(MockBackend::default().with_table_exists(true));
    let mut plugin = HostFw::with_backend(backend.clone());
    plugin
        .load_config(vec![], vec![action("null", &["ip"])], vec![config])
        .await
        .unwrap();

    plugin.start().await.unwrap();

    assert!(backend.calls().contains(&BackendCall::LoadSet));
    assert!(!backend.calls().contains(&BackendCall::Validate));
    assert!(!backend.calls().contains(&BackendCall::Apply));
    assert!(!backend.calls().contains(&BackendCall::Cleanup));
    assert!(
        backend
            .set_calls()
            .iter()
            .any(|call| call.call == BackendCall::LoadSet && call.set_name == "lan4")
    );
    std::fs::remove_file(path).ok();
}

#[tokio::test]
async fn close_deletes_table_after_successful_start() {
    let backend = Arc::new(MockBackend::default());
    let mut plugin = HostFw::with_backend(backend.clone());
    plugin
        .load_config(
            vec![],
            vec![action("null", &["ip"])],
            vec![value(r#"{"sets":{"bans":{}}}"#)],
        )
        .await
        .unwrap();
    plugin.start().await.unwrap();

    plugin.close().await.unwrap();

    assert_eq!(backend.calls().last(), Some(&BackendCall::Cleanup));
}

#[tokio::test]
async fn close_keeps_table_when_cleanup_is_disabled() {
    let backend = Arc::new(MockBackend::default());
    let mut plugin = HostFw::with_backend(backend.clone());
    plugin
        .load_config(
            vec![],
            vec![action("null", &["ip"])],
            vec![value(r#"{"cleanup_on_close":false,"sets":{"bans":{}}}"#)],
        )
        .await
        .unwrap();
    plugin.start().await.unwrap();

    plugin.close().await.unwrap();

    assert!(!backend.calls().contains(&BackendCall::Cleanup));
}

#[test]
fn nftables_backend_uses_dry_run_before_apply() {
    let config = RootOptions::from_values(vec![value(r#"{"sets":{"bans":{}}}"#)]).unwrap();
    let rendered = RenderedRuleset::render(&config, &BTreeMap::new()).unwrap();
    let nft = Arc::new(FakeNft::default());
    let backend = NftablesBackend::with_runners(nft.clone(), Arc::new(FakeCommands::nf_tables()));

    backend.validate(&rendered).unwrap();
    backend.apply(&rendered).unwrap();
    backend.verify(&rendered).unwrap();

    let calls = nft.calls();
    assert_eq!(calls[0], (rendered.script.clone(), true));
    assert_eq!(calls[1], (rendered.script, false));
    assert!(
        calls
            .iter()
            .any(|(script, _)| script == "list table inet hostfw")
    );
    assert!(
        calls
            .iter()
            .any(|(script, _)| script == "list set inet hostfw bans4")
    );
}

#[test]
fn nftables_cleanup_uses_delete_table() {
    let config = RootOptions::from_values(vec![value(r#"{"sets":{"bans":{}}}"#)]).unwrap();
    let rendered = RenderedRuleset::render(&config, &BTreeMap::new()).unwrap();
    let nft = Arc::new(FakeNft::default());
    let backend = NftablesBackend::with_runners(nft.clone(), Arc::new(FakeCommands::nf_tables()));

    backend.cleanup(&rendered).unwrap();

    assert!(
        nft.calls()
            .contains(&("delete table inet hostfw".to_owned(), false))
    );
}

#[test]
fn nftables_cleanup_ignores_an_already_missing_table() {
    let config = RootOptions::from_values(vec![value(r#"{"sets":{"bans":{}}}"#)]).unwrap();
    let rendered = RenderedRuleset::render(&config, &BTreeMap::new()).unwrap();
    let nft = Arc::new(
        FakeNft::default().with_delete_error("Could not delete table: No such file or directory"),
    );
    let backend = NftablesBackend::with_runners(nft, Arc::new(FakeCommands::nf_tables()));

    backend.cleanup(&rendered).unwrap();
}

#[test]
fn nftables_cleanup_reports_other_delete_errors() {
    let config = RootOptions::from_values(vec![value(r#"{"sets":{"bans":{}}}"#)]).unwrap();
    let rendered = RenderedRuleset::render(&config, &BTreeMap::new()).unwrap();
    let nft = Arc::new(FakeNft::default().with_delete_error("permission denied"));
    let backend = NftablesBackend::with_runners(nft, Arc::new(FakeCommands::nf_tables()));

    let error = backend.cleanup(&rendered).unwrap_err();

    assert!(error.contains("permission denied"));
}

#[test]
fn nftables_preflight_accepts_nf_tables_and_reports_legacy_iptables() {
    let nft = Arc::new(FakeNft::default());
    let backend = NftablesBackend::with_runners(nft.clone(), Arc::new(FakeCommands::nf_tables()));

    assert!(backend.preflight().unwrap().is_supported());

    let backend = NftablesBackend::with_runners(nft, Arc::new(FakeCommands::legacy_iptables()));
    let info = backend.preflight().unwrap();
    assert_eq!(
        info.legacy_iptables,
        Some("iptables iptables v1.8.9 (legacy); ip6tables iptables v1.8.9 (legacy)".to_owned())
    );
    assert!(!info.is_supported());
}

#[test]
fn nftables_preflight_rejects_missing_or_unknown_kernel_backend() {
    let backend = NftablesBackend::with_runners(
        Arc::new(FakeNft::default().with_preflight_failure()),
        Arc::new(FakeCommands::nf_tables()),
    );
    assert!(backend.preflight().is_err());

    let backend = NftablesBackend::with_runners(
        Arc::new(FakeNft::default()),
        Arc::new(FakeCommands::unknown_backend()),
    );
    assert!(backend.preflight().is_err());
}

#[test]
fn iptables_version_output_is_classified() {
    assert_eq!(
        parse_iptables_version_output("iptables", "iptables v1.8.11 (nf_tables)").unwrap(),
        None
    );
    assert!(
        parse_iptables_version_output("iptables", "iptables v1.8.9 (legacy)")
            .unwrap()
            .is_some()
    );
    assert!(parse_iptables_version_output("iptables", "unexpected output").is_err());
}

#[test]
fn unsafe_set_options_are_rejected() {
    assert!(RootOptions::from_values(vec![value(r#"{"table":{"name":"9bad"}}"#)]).is_err());
    assert!(
        RootOptions::from_values(vec![value(r#"{"sets":{"bans":{"flags":["unknown"]}}}"#)])
            .is_err()
    );
    assert!(
        RootOptions::from_values(vec![value(
            r#"{"sets":{"bans":{"timeout":"1h; flush ruleset"}}}"#
        )])
        .is_err()
    );
}

#[derive(Clone)]
struct FakeNft {
    calls: Arc<Mutex<Vec<(String, bool)>>>,
    preflight_failure: bool,
    table_output: String,
    set_output: String,
    delete_error: Option<String>,
}

impl Default for FakeNft {
    fn default() -> Self {
        Self {
            calls: Arc::new(Mutex::new(Vec::new())),
            preflight_failure: false,
            table_output: "table inet hostfw { chain input { type filter hook input priority -10; policy drop; ip saddr @bans4 drop } set bans4 { } set bans6 { } }"
                .to_owned(),
            set_output:
                "table inet hostfw { set bans4 { elements = { 192.0.2.1 } } set bans6 { } }"
                    .to_owned(),
            delete_error: None,
        }
    }
}

impl FakeNft {
    fn with_preflight_failure(mut self) -> Self {
        self.preflight_failure = true;
        self
    }

    fn with_table_output(mut self, output: impl Into<String>) -> Self {
        self.table_output = output.into();
        self
    }

    fn with_set_output(mut self, output: impl Into<String>) -> Self {
        self.set_output = output.into();
        self
    }

    fn with_delete_error(mut self, error: impl Into<String>) -> Self {
        self.delete_error = Some(error.into());
        self
    }

    fn calls(&self) -> Vec<(String, bool)> {
        self.calls.lock().unwrap().clone()
    }
}

impl NftRunner for FakeNft {
    fn run(&self, script: &str, dry_run: bool) -> Result<String, String> {
        self.calls
            .lock()
            .unwrap()
            .push((script.to_owned(), dry_run));

        if script == "list tables" {
            return if self.preflight_failure {
                Err("operation not supported".to_owned())
            } else {
                Ok("table inet hostfw".to_owned())
            };
        }
        if dry_run {
            return Ok(String::new());
        }
        if script.starts_with("list table ") {
            return Ok(self.table_output.clone());
        }
        if script.starts_with("list set ") {
            return Ok(self.set_output.clone());
        }
        if script.starts_with("delete table ") {
            return match &self.delete_error {
                Some(error) => Err(error.clone()),
                None => Ok(String::new()),
            };
        }

        Ok(String::new())
    }
}

struct FakeCommands {
    output: Option<String>,
}

impl FakeCommands {
    fn nf_tables() -> Self {
        Self {
            output: Some("iptables v1.8.11 (nf_tables)".to_owned()),
        }
    }

    fn legacy_iptables() -> Self {
        Self {
            output: Some("iptables v1.8.9 (legacy)".to_owned()),
        }
    }

    fn unknown_backend() -> Self {
        Self {
            output: Some("iptables v1.8.11".to_owned()),
        }
    }
}

impl CommandRunner for FakeCommands {
    fn output(&self, _program: &str) -> Result<Option<String>, String> {
        Ok(self.output.clone())
    }
}

#[test]
fn initial_file_contents_are_rendered_into_set_declarations() {
    let path = temp_list_file("192.0.2.1 # v4\n2001:db8::1 # v6\n");

    let options = value(
        &serde_json::json!({
            "sets": { "trusted": { "file": path.to_string_lossy() } }
        })
        .to_string(),
    );
    let config = RootOptions::from_values(vec![options]).unwrap();
    let loaded = crate::sets::load_initial_sets(&config).unwrap();

    assert_eq!(loaded.elements["trusted4"][0].nft_element(), "192.0.2.1");
    assert_eq!(loaded.elements["trusted6"][0].nft_element(), "2001:db8::1");

    let rendered = RenderedRuleset::render(&config, &loaded.elements).unwrap();
    assert!(
        rendered
            .script
            .contains("set trusted4 { type ipv4_addr; flags interval; }")
    );
    assert!(
        rendered
            .script
            .contains("set trusted6 { type ipv6_addr; flags interval; }")
    );
    assert!(
        rendered
            .script
            .contains("add element inet hostfw trusted4 { 192.0.2.1 }")
    );
    assert!(
        rendered
            .script
            .contains("add element inet hostfw trusted6 { 2001:db8::1 }")
    );

    std::fs::remove_file(&path).unwrap();
}

#[test]
fn initial_large_sets_are_chunked_in_the_same_batch() {
    let config = RootOptions::from_values(vec![value(r#"{"sets":{"bans":{}}}"#)]).unwrap();
    let entries: Vec<IpEntry> = (0..1500)
        .map(|index| IpEntry::V4 {
            start: 0x0a00_0000 + index,
            end: 0x0a00_0000 + index,
        })
        .collect();
    let initial = BTreeMap::from([("bans4".to_owned(), entries)]);

    let rendered = RenderedRuleset::render(&config, &initial).unwrap();

    assert_eq!(
        rendered
            .script
            .matches("add element inet hostfw bans4")
            .count(),
        2
    );
    assert!(
        rendered
            .script
            .contains("add element inet hostfw bans4 { 10.0.0.0,")
    );
    assert!(
        rendered
            .script
            .contains("add element inet hostfw bans4 { 10.0.4.0,")
    );
}

#[test]
fn shrink_threshold_protects_the_last_known_good_snapshot() {
    use crate::{config::ValidationOptions, list::ParsedList};

    let entries = |count: u32| {
        (0..count)
            .map(|offset| IpEntry::V4 {
                start: 0x0a000000 + offset,
                end: 0x0a000000 + offset,
            })
            .collect()
    };
    let previous = SetSnapshot {
        v4: entries(100),
        v6: Vec::new(),
    };
    let options = ValidationOptions {
        max_shrink_percent: Some(10),
        ..ValidationOptions::default()
    };

    let ten_percent = ParsedList {
        v4: entries(90),
        v6: Vec::new(),
        stats: Default::default(),
    };
    let eleven_percent = ParsedList {
        v4: entries(89),
        v6: Vec::new(),
        stats: Default::default(),
    };

    assert!(previous.validate_candidate(&ten_percent, &options).is_ok());
    assert!(
        previous
            .validate_candidate(&eleven_percent, &options)
            .is_err()
    );

    let aggregated = ParsedList {
        v4: vec![IpEntry::V4 {
            start: 0x0a000000,
            end: 0x0a000063,
        }],
        v6: Vec::new(),
        stats: Default::default(),
    };
    assert!(previous.validate_candidate(&aggregated, &options).is_ok());
}

fn temp_list_file(contents: &str) -> std::path::PathBuf {
    use std::{
        fs,
        sync::atomic::{AtomicUsize, Ordering},
        time::{SystemTime, UNIX_EPOCH},
    };

    static NEXT_FILE: AtomicUsize = AtomicUsize::new(0);
    let path = std::env::temp_dir().join(format!(
        "reaction-hostfw-test-{}-{}-{}.list",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
        NEXT_FILE.fetch_add(1, Ordering::Relaxed)
    ));
    fs::write(&path, contents).unwrap();
    path
}

fn file_backed_config(path: &std::path::Path) -> RootOptions {
    let options = value(
        &serde_json::json!({
            "sets": {
                "lan": { "file": path.to_string_lossy(), "watch": true },
                "bans": {}
            }
        })
        .to_string(),
    );
    RootOptions::from_values(vec![options]).unwrap()
}

#[tokio::test]
async fn control_actor_serializes_reloads_and_element_updates() {
    use tokio::sync::{mpsc as tokio_mpsc, oneshot};

    let path = temp_list_file("192.0.2.1\n2001:db8::1\n");
    let config = file_backed_config(&path);
    let rendered = RenderedRuleset::render(&config, &BTreeMap::new()).unwrap();
    let backend = Arc::new(MockBackend::default());
    let state = ControlState::new(
        backend.clone(),
        config,
        rendered,
        BTreeMap::<String, SetSnapshot>::new(),
    );

    let (tx, rx) = tokio_mpsc::channel(8);
    let handle = tokio::spawn(crate::control::run(rx, state));

    let (reply_tx, reply_rx) = oneshot::channel();
    tx.send(ControlMessage::Reload {
        logical_name: "lan".to_owned(),
        reply: Some(reply_tx),
    })
    .await
    .unwrap();
    reply_rx.await.unwrap().unwrap();

    tx.send(ControlMessage::Add {
        set_name: "bans4".to_owned(),
        entry: IpEntry::V4 {
            start: 0xc0000201,
            end: 0xc0000201,
        },
        reply: None,
    })
    .await
    .unwrap();
    tx.send(ControlMessage::Delete {
        set_name: "bans4".to_owned(),
        entry: IpEntry::V4 {
            start: 0xc0000202,
            end: 0xc0000202,
        },
        reply: None,
    })
    .await
    .unwrap();

    drop(tx);
    handle.await.unwrap();

    let set_calls = backend.set_calls();
    assert!(
        set_calls
            .iter()
            .any(|call| call.call == BackendCall::LoadSet
                && call.set_name == "lan4"
                && call.entries[0].nft_element() == "192.0.2.1")
    );
    assert!(
        set_calls
            .iter()
            .any(|call| call.call == BackendCall::LoadSet
                && call.set_name == "lan6"
                && call.entries[0].nft_element() == "2001:db8::1")
    );
    assert!(
        set_calls
            .iter()
            .any(|call| call.call == BackendCall::AddElement && call.set_name == "bans4")
    );
    assert!(
        set_calls
            .iter()
            .any(|call| call.call == BackendCall::DeleteElement && call.set_name == "bans4")
    );

    std::fs::remove_file(&path).unwrap();
}

#[test]
fn failed_reload_restores_the_previous_set_contents() {
    let path = temp_list_file("192.0.2.1\n2001:db8::1\n");
    let config = file_backed_config(&path);
    let loaded = load_initial_sets(&config).unwrap();
    let rendered = RenderedRuleset::render(&config, &BTreeMap::new()).unwrap();
    let backend = Arc::new(MockBackend::default().with_load_set_error("apply failed"));
    let mut state = ControlState::new(backend.clone(), config, rendered, loaded.snapshots);

    std::fs::write(&path, "192.0.2.2\n2001:db8::2\n").unwrap();

    assert!(state.reload_set("lan").is_err());
    assert!(!backend.calls().contains(&BackendCall::Cleanup));

    let set_calls = backend.set_calls();
    assert_eq!(set_calls.len(), 4);
    assert_eq!(set_calls[0].entries[0].nft_element(), "192.0.2.2");
    assert_eq!(set_calls[2].call, BackendCall::LoadSet);
    assert_eq!(set_calls[2].set_name, "lan4");
    assert_eq!(set_calls[2].entries[0].nft_element(), "192.0.2.1");
    assert_eq!(set_calls[3].set_name, "lan6");
    assert_eq!(set_calls[3].entries[0].nft_element(), "2001:db8::1");

    std::fs::remove_file(&path).unwrap();
}

#[test]
fn missing_list_file_keeps_the_previous_set_contents() {
    let path = temp_list_file("192.0.2.1\n");
    let config = file_backed_config(&path);
    let loaded = load_initial_sets(&config).unwrap();
    let rendered = RenderedRuleset::render(&config, &BTreeMap::new()).unwrap();
    let backend = Arc::new(MockBackend::default());
    let mut state = ControlState::new(backend.clone(), config, rendered, loaded.snapshots);

    std::fs::remove_file(&path).unwrap();

    assert!(state.reload_set("lan").is_err());
    assert!(backend.set_calls().is_empty());
}

#[test]
fn group_writable_list_files_are_rejected() {
    use std::os::unix::fs::PermissionsExt;

    let path = temp_list_file("192.0.2.1\n");
    let config = file_backed_config(&path);
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o666)).unwrap();

    let error = load_initial_sets(&config).unwrap_err();

    assert!(error.contains("group or others"));
    std::fs::remove_file(path).ok();
}

#[test]
fn unsafe_list_file_types_are_rejected() {
    let target = temp_list_file("192.0.2.1\n");
    let link = target.with_extension("link");
    std::os::unix::fs::symlink(&target, &link).unwrap();

    let link_error = load_initial_sets(&file_backed_config(&link)).unwrap_err();

    assert!(link_error.contains("symlink"));
    std::fs::remove_file(link).ok();
    std::fs::remove_file(target).ok();

    let dir = std::env::temp_dir().join(format!("reaction-hostfw-list-dir-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();

    let dir_error = load_initial_sets(&file_backed_config(&dir)).unwrap_err();

    assert!(dir_error.contains("regular file"));
    std::fs::remove_dir_all(dir).ok();
}

#[test]
fn nftables_backend_flushes_and_verifies_set_updates() {
    let config = RootOptions::from_values(vec![value(r#"{"sets":{"bans":{}}}"#)]).unwrap();
    let rendered = RenderedRuleset::render(&config, &BTreeMap::new()).unwrap();
    let nft = Arc::new(FakeNft::default());
    let backend = NftablesBackend::with_runners(nft.clone(), Arc::new(FakeCommands::nf_tables()));
    let entry = IpEntry::V4 {
        start: 0xc0000201,
        end: 0xc0000201,
    };

    backend.load_set(&rendered, "bans4", &[entry]).unwrap();
    backend.add_element(&rendered, "bans4", entry).unwrap();
    backend.delete_element(&rendered, "bans4", entry).unwrap();

    let calls = nft.calls();
    assert!(
        calls
            .iter()
            .any(|(script, dry_run)| *dry_run && script.contains("flush set inet hostfw bans4;"))
    );
    assert!(calls.iter().any(|(script, dry_run)| !dry_run
        && script.contains("add element inet hostfw bans4 { 192.0.2.1 }")));
    assert!(
        calls
            .iter()
            .any(|(script, _)| script == "list set inet hostfw bans4")
    );
    assert!(
        calls
            .iter()
            .any(|(script, _)| script == "delete element inet hostfw bans4 { 192.0.2.1 }\n")
    );
}

fn action_test_config() -> RootOptions {
    RootOptions::from_values(vec![value(
        r#"{"sets":{"bans":{},"lan":{"file":"/tmp/reaction-hostfw-action.list"}}}"#,
    )])
    .unwrap()
}

#[tokio::test]
async fn ban_action_sends_add_element_to_the_control_task() {
    use tokio::sync::mpsc as tokio_mpsc;

    let config = action_test_config();
    let (tx, mut rx) = tokio_mpsc::channel(4);
    let receiver = tokio::spawn(async move {
        match rx.recv().await.unwrap() {
            ControlMessage::Add {
                set_name,
                entry,
                reply,
            } => {
                reply.unwrap().send(Ok(())).unwrap();
                (set_name, entry.nft_element())
            }
            _ => panic!("expected add message"),
        }
    });

    handle_exec(
        "stream.filter.ban",
        &ActionOptions::default(),
        &["ip".to_owned()],
        &config,
        reaction_plugin::Exec {
            match_: vec!["192.0.2.1".to_owned()],
            time: Duration::ZERO,
        },
        &tx,
    )
    .await
    .unwrap();

    let (set_name, element) = receiver.await.unwrap();
    assert_eq!(set_name, "bans4");
    assert_eq!(element, "192.0.2.1");
}

#[tokio::test]
async fn unban_action_selects_the_ipv6_set() {
    use tokio::sync::mpsc as tokio_mpsc;

    let config = action_test_config();
    let (tx, mut rx) = tokio_mpsc::channel(4);
    let receiver = tokio::spawn(async move {
        match rx.recv().await.unwrap() {
            ControlMessage::Delete {
                set_name,
                entry,
                reply,
            } => {
                reply.unwrap().send(Ok(())).unwrap();
                (set_name, entry.nft_element())
            }
            _ => panic!("expected delete message"),
        }
    });

    handle_exec(
        "stream.filter.unban",
        &ActionOptions {
            op: ActionOp::Delete,
            ..ActionOptions::default()
        },
        &["ip".to_owned()],
        &config,
        reaction_plugin::Exec {
            match_: vec!["2001:db8::1".to_owned()],
            time: Duration::ZERO,
        },
        &tx,
    )
    .await
    .unwrap();

    let (set_name, element) = receiver.await.unwrap();
    assert_eq!(set_name, "bans6");
    assert_eq!(element, "2001:db8::1");
}

#[tokio::test]
async fn reload_action_can_choose_a_file_backed_set_from_the_match() {
    use tokio::sync::mpsc as tokio_mpsc;

    let config = action_test_config();
    let (tx, mut rx) = tokio_mpsc::channel(4);
    let receiver = tokio::spawn(async move {
        match rx.recv().await.unwrap() {
            ControlMessage::Reload {
                logical_name,
                reply,
            } => {
                reply.unwrap().send(Ok(())).unwrap();
                logical_name
            }
            _ => panic!("expected reload message"),
        }
    });

    handle_exec(
        "stream.filter.reload",
        &ActionOptions {
            op: ActionOp::Reload,
            set_from: Some("set_name".to_owned()),
            ..ActionOptions::default()
        },
        &["set_name".to_owned()],
        &config,
        reaction_plugin::Exec {
            match_: vec!["lan".to_owned()],
            time: Duration::ZERO,
        },
        &tx,
    )
    .await
    .unwrap();

    assert_eq!(receiver.await.unwrap(), "lan");
}

#[tokio::test]
async fn invalid_ban_address_is_rejected_before_sending_a_command() {
    use tokio::sync::mpsc as tokio_mpsc;

    let config = action_test_config();
    let (tx, mut rx) = tokio_mpsc::channel(4);

    let result = handle_exec(
        "stream.filter.ban",
        &ActionOptions::default(),
        &["ip".to_owned()],
        &config,
        reaction_plugin::Exec {
            match_: vec!["0.0.0.0/0".to_owned()],
            time: Duration::ZERO,
        },
        &tx,
    )
    .await;

    assert!(result.is_err());
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn fail_open_reports_cleanup_failure() {
    let backend = Arc::new(
        MockBackend::default()
            .with_verify_error("set missing")
            .with_cleanup_error("permission denied"),
    );
    let mut plugin = HostFw::with_backend(backend.clone());
    plugin
        .load_config(
            vec![],
            vec![action("null", &["ip"])],
            vec![value(r#"{"sets":{"bans":{}}}"#)],
        )
        .await
        .unwrap();

    let error = plugin.start().await.unwrap_err().to_string();

    assert!(error.contains("post-apply verification failed"));
    assert!(error.contains("fail-open cleanup failed: permission denied"));
    assert!(backend.calls().contains(&BackendCall::Cleanup));
}

#[test]
fn set_flags_match_nftables_syntax() {
    assert!(
        RootOptions::from_values(vec![value(
            r#"{"sets":{"bans":{"flags":["constant","interval"]}}}"#
        )])
        .is_ok()
    );
    assert!(
        RootOptions::from_values(vec![value(
            r#"{"sets":{"bans":{"flags":["constantbit"]}}}"#
        )])
        .is_err()
    );
    assert!(
        RootOptions::from_values(vec![value(r#"{"sets":{"bans":{"flags":["eval"]}}}"#)]).is_err()
    );
}

#[test]
fn ruleset_cannot_escape_the_generated_table_block() {
    assert!(
        RootOptions::from_values(vec![value(
            r#"{"ruleset":"}; delete table inet other; table inet hostfw {"}"#
        )])
        .is_err()
    );
    assert!(
        RootOptions::from_values(vec![value(
            r#"{"ruleset":"chain input { type filter hook input; policy drop; }"}"#
        )])
        .is_ok()
    );
}

#[test]
fn set_verification_uses_exact_element_sets() {
    let config = RootOptions::from_values(vec![value(r#"{"sets":{"bans":{}}}"#)]).unwrap();
    let rendered = RenderedRuleset::render(&config, &BTreeMap::new()).unwrap();
    let entry = IpEntry::V4 {
        start: 0xc0000201,
        end: 0xc0000201,
    };
    let backend = NftablesBackend::with_runners(
        Arc::new(FakeNft::default().with_set_output("elements = { 192.0.2.10 }")),
        Arc::new(FakeCommands::nf_tables()),
    );

    assert!(backend.load_set(&rendered, "bans4", &[entry]).is_err());

    let backend = NftablesBackend::with_runners(
        Arc::new(FakeNft::default().with_set_output("elements = { 192.0.2.1 }")),
        Arc::new(FakeCommands::nf_tables()),
    );
    assert!(backend.load_set(&rendered, "bans4", &[entry]).is_ok());
}

#[test]
fn set_verification_parses_elements_named_table_and_set() {
    let config =
        RootOptions::from_values(vec![value(r#"{"sets":{"elements":{"version":"ipv4"}}}"#)])
            .unwrap();
    let rendered = RenderedRuleset::render(&config, &BTreeMap::new()).unwrap();
    let entry = IpEntry::V4 {
        start: 0xc0000201,
        end: 0xc0000201,
    };
    let output = "table inet elements {\n    set elements {\n        type ipv4_addr\n        flags interval\n        elements = { 192.0.2.1 }\n    }\n}";
    let backend = NftablesBackend::with_runners(
        Arc::new(FakeNft::default().with_set_output(output)),
        Arc::new(FakeCommands::nf_tables()),
    );

    backend.load_set(&rendered, "elements", &[entry]).unwrap();
}

#[test]
fn set_verification_accepts_cidr_and_expiry_output_from_nft() {
    let config = RootOptions::from_values(vec![value(r#"{"sets":{"bans":{}}}"#)]).unwrap();
    let rendered = RenderedRuleset::render(&config, &BTreeMap::new()).unwrap();
    let entry = IpEntry::V4 {
        start: 0x0a000000,
        end: 0x0a0000ff,
    };
    let backend = NftablesBackend::with_runners(
        Arc::new(FakeNft::default().with_set_output("elements = { 10.0.0.0/24 expires 30s }")),
        Arc::new(FakeCommands::nf_tables()),
    );

    assert!(backend.load_set(&rendered, "bans4", &[entry]).is_ok());
}

#[test]
fn post_apply_verification_accepts_inline_sets_and_continued_rules() {
    let config = RootOptions::from_values(vec![value(
        r#"{"sets":{"bans":{}},"ruleset":"chain input { type filter hook input priority -10; policy drop;\n  ip saddr @bans4 tcp dport { 80, 443 } \\\n  accept\n  ip6 saddr @bans6 drop\n}"}"#,
    )])
    .unwrap();
    let rendered = RenderedRuleset::render(&config, &BTreeMap::new()).unwrap();
    let table = "table inet hostfw { chain input { type filter hook input priority -10; policy drop; ip saddr @bans4 tcp dport { 80, 443 } accept ip6 saddr @bans6 drop } set bans4 { } set bans6 { } }";
    let backend = NftablesBackend::with_runners(
        Arc::new(FakeNft::default().with_table_output(table).with_set_output(
            "table inet hostfw { set bans4 { elements = { } } set bans6 { elements = { } } }",
        )),
        Arc::new(FakeCommands::nf_tables()),
    );

    backend.verify(&rendered).unwrap();
}

#[test]
fn post_apply_verification_accepts_multiline_inline_sets() {
    let config = RootOptions::from_values(vec![value(
        r#"{"sets":{"bans":{}},"ruleset":"chain input {\n  type filter hook input priority -10; policy drop;\n  icmpv6 type {\n    nd-neighbor-solicit,\n    nd-neighbor-advert,\n    nd-router-solicit,\n    nd-router-advert\n  } accept\n  ip saddr @bans4 drop\n}"}"#,
    )])
    .unwrap();
    let rendered = RenderedRuleset::render(&config, &BTreeMap::new()).unwrap();
    let table = "table inet hostfw { chain input { type filter hook input priority -10; policy drop; icmpv6 type { nd-neighbor-solicit nd-neighbor-advert nd-router-solicit nd-router-advert } accept ip saddr @bans4 drop } set bans4 { } set bans6 { } }";
    let backend = NftablesBackend::with_runners(
        Arc::new(FakeNft::default().with_table_output(table).with_set_output(
            "table inet hostfw { set bans4 { elements = { } } set bans6 { elements = { } } }",
        )),
        Arc::new(FakeCommands::nf_tables()),
    );

    backend.verify(&rendered).unwrap();
}

#[test]
fn post_apply_verification_accepts_multiline_inline_maps() {
    let config = RootOptions::from_values(vec![value(
        r#"{"sets":{"bans":{}},"ruleset":"chain input {\n  type filter hook input priority -10; policy drop;\n  ct state vmap {\n    invalid : drop,\n    established : accept,\n    related : accept\n  }\n  ip saddr @bans4 drop\n}"}"#,
    )])
    .unwrap();
    let rendered = RenderedRuleset::render(&config, &BTreeMap::new()).unwrap();
    let table = "table inet hostfw { chain input { type filter hook input priority -10; policy drop; ct state vmap { invalid : drop established : accept related : accept } ip saddr @bans4 drop } set bans4 { } set bans6 { } }";
    let backend = NftablesBackend::with_runners(
        Arc::new(FakeNft::default().with_table_output(table).with_set_output(
            "table inet hostfw { set bans4 { elements = { } } set bans6 { elements = { } } }",
        )),
        Arc::new(FakeCommands::nf_tables()),
    );

    backend.verify(&rendered).unwrap();
}

#[test]
fn post_apply_verification_ignores_output_line_continuations() {
    let config = RootOptions::from_values(vec![value(
        r#"{"sets":{"bans":{}},"ruleset":"chain input { type filter hook input priority -10; policy drop; tcp dport { 80, 443 } accept }"}"#,
    )])
    .unwrap();
    let rendered = RenderedRuleset::render(&config, &BTreeMap::new()).unwrap();
    let table = "table inet hostfw { chain input { type filter hook input priority -10; policy drop; tcp dport { 80, \\ 443 } accept } set bans4 { } set bans6 { } }";
    let backend = NftablesBackend::with_runners(
        Arc::new(FakeNft::default().with_table_output(table).with_set_output(
            "table inet hostfw { set bans4 { elements = { } } set bans6 { elements = { } } }",
        )),
        Arc::new(FakeCommands::nf_tables()),
    );

    backend.verify(&rendered).unwrap();
}

#[test]
fn post_apply_verification_accepts_omitted_default_packet_burst() {
    let config = RootOptions::from_values(vec![value(
        r#"{"ruleset":"chain input { type filter hook input priority -10; policy drop; icmp type echo-request limit rate 5/second burst 5 packets accept; icmpv6 type echo-request limit rate 5/second burst 5 packets accept }"}"#,
    )])
    .unwrap();
    let rendered = RenderedRuleset::render(&config, &BTreeMap::new()).unwrap();
    let table = "table inet hostfw { chain input { type filter hook input priority -10; policy drop; icmp type echo-request limit rate 5/second accept icmpv6 type echo-request limit rate 5/second accept } }";
    let backend = NftablesBackend::with_runners(
        Arc::new(FakeNft::default().with_table_output(table)),
        Arc::new(FakeCommands::nf_tables()),
    );

    backend.verify(&rendered).unwrap();
}

#[test]
fn post_apply_verification_detects_changed_packet_burst() {
    let config = RootOptions::from_values(vec![value(
        r#"{"ruleset":"chain input { type filter hook input priority -10; policy drop; icmp type echo-request limit rate 5/second burst 10 packets accept }"}"#,
    )])
    .unwrap();
    let rendered = RenderedRuleset::render(&config, &BTreeMap::new()).unwrap();
    let table = "table inet hostfw { chain input { type filter hook input priority -10; policy drop; icmp type echo-request limit rate 5/second burst 5 packets accept } }";
    let backend = NftablesBackend::with_runners(
        Arc::new(FakeNft::default().with_table_output(table)),
        Arc::new(FakeCommands::nf_tables()),
    );

    assert!(backend.verify(&rendered).is_err());
}

#[test]
fn deleting_a_missing_element_is_idempotent() {
    let config = RootOptions::from_values(vec![value(r#"{"sets":{"bans":{}}}"#)]).unwrap();
    let rendered = RenderedRuleset::render(&config, &BTreeMap::new()).unwrap();
    let entry = IpEntry::V4 {
        start: 0xc0000201,
        end: 0xc0000201,
    };
    let backend = NftablesBackend::with_runners(
        Arc::new(FakeNft::default().with_set_output("elements = { 192.0.2.9 }")),
        Arc::new(FakeCommands::nf_tables()),
    );

    backend.delete_element(&rendered, "bans4", entry).unwrap();
}

#[test]
fn empty_nftables_verification_output_is_a_read_error() {
    let rendered = verification_rendered();
    let backend = NftablesBackend::with_runners(
        Arc::new(FakeNft::default().with_table_output("")),
        Arc::new(FakeCommands::nf_tables()),
    );
    assert!(matches!(
        backend.verify(&rendered),
        Err(VerifyError::Read(_))
    ));

    let backend = NftablesBackend::with_runners(
        Arc::new(FakeNft::default().with_set_output("")),
        Arc::new(FakeCommands::nf_tables()),
    );
    let error = backend
        .load_set(
            &rendered,
            "bans4",
            &[IpEntry::V4 {
                start: 0xc0000201,
                end: 0xc0000201,
            }],
        )
        .unwrap_err();
    assert!(error.contains("verification read error"));
}

fn verification_rendered() -> RenderedRuleset {
    let config = RootOptions::from_values(vec![value(
        r#"{"sets":{"bans":{}},"ruleset":"chain input { type filter hook input priority -10; policy drop; ip saddr @bans4 drop }"}"#,
    )])
    .unwrap();
    let entry = IpEntry::V4 {
        start: 0xc0000201,
        end: 0xc0000201,
    };
    let initial = BTreeMap::from([("bans4".to_owned(), vec![entry])]);
    RenderedRuleset::render(&config, &initial).unwrap()
}

#[test]
fn post_apply_verification_detects_missing_policy() {
    let backend = NftablesBackend::with_runners(
        Arc::new(
            FakeNft::default()
                .with_table_output("table inet hostfw { ip saddr @bans4 drop }")
                .with_set_output(
                    "table inet hostfw { set bans4 { elements = { 192.0.2.1 } } set bans6 { } }",
                ),
        ),
        Arc::new(FakeCommands::nf_tables()),
    );

    assert!(backend.verify(&verification_rendered()).is_err());
}

#[test]
fn post_apply_verification_detects_missing_rule() {
    let backend = NftablesBackend::with_runners(
        Arc::new(
            FakeNft::default()
                .with_table_output("table inet hostfw { chain input { policy drop; } }")
                .with_set_output(
                    "table inet hostfw { set bans4 { elements = { 192.0.2.1 } } set bans6 { } }",
                ),
        ),
        Arc::new(FakeCommands::nf_tables()),
    );

    assert!(backend.verify(&verification_rendered()).is_err());
}

#[test]
fn post_apply_verification_detects_missing_initial_element() {
    let backend = NftablesBackend::with_runners(
        Arc::new(FakeNft::default().with_set_output(
            "table inet hostfw { set bans4 { elements = { 192.0.2.9 } } set bans6 { } }",
        )),
        Arc::new(FakeCommands::nf_tables()),
    );

    assert!(backend.verify(&verification_rendered()).is_err());
}

#[test]
fn large_set_updates_are_chunked() {
    let config = RootOptions::from_values(vec![value(r#"{"sets":{"bans":{}}}"#)]).unwrap();
    let rendered = RenderedRuleset::render(&config, &BTreeMap::new()).unwrap();
    let entries: Vec<IpEntry> = (0..1030)
        .map(|value| IpEntry::V4 {
            start: value,
            end: value,
        })
        .collect();
    let nft = Arc::new(FakeNft::default());
    let backend = NftablesBackend::with_runners(nft.clone(), Arc::new(FakeCommands::nf_tables()));

    // This test only inspects generated chunk commands; the fixture does not
    // enumerate all 1030 elements for the post-apply verification.
    let _ = backend.load_set(&rendered, "bans4", &entries);

    let chunked_scripts = nft
        .calls()
        .iter()
        .filter(|(script, _)| script.contains("add element"))
        .count();
    assert_eq!(chunked_scripts, 2);
}

#[tokio::test]
async fn cidr_ban_requires_an_interval_set() {
    use tokio::sync::mpsc as tokio_mpsc;

    let config =
        RootOptions::from_values(vec![value(r#"{"sets":{"bans":{"flags":["timeout"]}}}"#)])
            .unwrap();
    let (tx, mut rx) = tokio_mpsc::channel(4);

    let result = handle_exec(
        "stream.filter.ban",
        &ActionOptions::default(),
        &["ip".to_owned()],
        &config,
        reaction_plugin::Exec {
            match_: vec!["192.0.2.0/24".to_owned()],
            time: Duration::ZERO,
        },
        &tx,
    )
    .await;

    assert!(result.is_err());
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn watcher_reloads_after_rename_into_the_target_path() {
    use std::{
        fs,
        time::{SystemTime, UNIX_EPOCH},
    };
    use tokio::sync::{mpsc as tokio_mpsc, watch};

    use crate::{config::WatchOptions, watcher::spawn_watcher};

    let dir = std::env::temp_dir().join(format!(
        "reaction-hostfw-watch-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).unwrap();
    let target = dir.join("lan.list");
    let options = WatchOptions {
        debounce: Duration::from_millis(20),
        settle_delay: Duration::from_millis(20),
        poll_interval: Duration::from_secs(1),
        retry_delay: Duration::from_millis(20),
        wait_for_file: true,
    };
    let (control_tx, mut control_rx) = tokio_mpsc::channel(4);
    let (stop_tx, stop_rx) = watch::channel(false);
    let handle = spawn_watcher(
        "lan".to_owned(),
        target.clone(),
        options,
        None,
        control_tx,
        stop_rx,
    )
    .unwrap()
    .unwrap();

    tokio::time::sleep(Duration::from_millis(50)).await;
    let staged = dir.join("lan.list.tmp");
    fs::write(&staged, "192.0.2.1\n").unwrap();
    fs::rename(&staged, &target).unwrap();

    let message = tokio::time::timeout(Duration::from_secs(2), control_rx.recv())
        .await
        .unwrap()
        .unwrap();
    match message {
        ControlMessage::Reload { logical_name, .. } => assert_eq!(logical_name, "lan"),
        _ => panic!("expected reload message"),
    }

    stop_tx.send(true).unwrap();
    handle.await.unwrap();
    fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn watcher_exits_when_stop_arrives_during_stability_wait() {
    use std::{
        fs,
        time::{SystemTime, UNIX_EPOCH},
    };
    use tokio::sync::{mpsc as tokio_mpsc, watch};

    use crate::{config::WatchOptions, watcher::spawn_watcher};

    let dir = std::env::temp_dir().join(format!(
        "reaction-hostfw-watch-stop-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).unwrap();
    let target = dir.join("lan.list");
    fs::write(&target, "192.0.2.1\n").unwrap();
    let options = WatchOptions {
        debounce: Duration::from_millis(10),
        // Long enough that a stop sent after the change is consumed inside
        // wait_until_stable's settle sleep, before the signature is confirmed.
        settle_delay: Duration::from_millis(300),
        poll_interval: Duration::from_secs(1),
        retry_delay: Duration::from_millis(10),
        wait_for_file: false,
    };
    let (control_tx, _control_rx) = tokio_mpsc::channel(4);
    let (stop_tx, stop_rx) = watch::channel(false);
    let handle = spawn_watcher(
        "lan".to_owned(),
        target.clone(),
        options,
        None,
        control_tx,
        stop_rx,
    )
    .unwrap()
    .unwrap();

    // Trigger a change so the watcher enters wait_until_stable.
    let staged = dir.join("lan.list.tmp");
    fs::write(&staged, "192.0.2.2\n").unwrap();
    fs::rename(&staged, &target).unwrap();

    // Stop while the watcher is likely inside the settle sleep.
    tokio::time::sleep(Duration::from_millis(40)).await;
    stop_tx.send(true).unwrap();

    let result = tokio::time::timeout(Duration::from_millis(500), handle).await;
    assert!(
        result.is_ok(),
        "watcher must exit after stop during stability wait"
    );
    result.unwrap().unwrap();
    fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn watcher_keeps_running_when_list_file_disappears() {
    use std::{
        fs,
        time::{SystemTime, UNIX_EPOCH},
    };
    use tokio::sync::{mpsc as tokio_mpsc, watch};

    use crate::{config::WatchOptions, watcher::spawn_watcher};

    let dir = std::env::temp_dir().join(format!(
        "reaction-hostfw-watch-gone-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).unwrap();
    let target = dir.join("lan.list");
    fs::write(&target, "192.0.2.1\n").unwrap();
    let options = WatchOptions {
        debounce: Duration::from_millis(10),
        settle_delay: Duration::from_millis(10),
        poll_interval: Duration::from_millis(20),
        retry_delay: Duration::from_millis(10),
        wait_for_file: true,
    };
    let (control_tx, mut control_rx) = tokio_mpsc::channel(4);
    let (stop_tx, stop_rx) = watch::channel(false);
    let handle = spawn_watcher(
        "lan".to_owned(),
        target.clone(),
        options,
        None,
        control_tx,
        stop_rx,
    )
    .unwrap()
    .unwrap();

    // Remove the file so wait_until_stable sees no signature.
    fs::remove_file(&target).unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // The watcher must stay alive and reload once the file is restored.
    fs::write(&target, "192.0.2.2\n").unwrap();
    let message = tokio::time::timeout(Duration::from_secs(2), control_rx.recv())
        .await
        .expect("watcher must keep watching after the file disappeared")
        .unwrap();
    assert!(matches!(
        message,
        ControlMessage::Reload { logical_name, .. } if logical_name == "lan"
    ));

    stop_tx.send(true).unwrap();
    let _ = tokio::time::timeout(Duration::from_millis(500), handle).await;
    fs::remove_dir_all(&dir).unwrap();
}
