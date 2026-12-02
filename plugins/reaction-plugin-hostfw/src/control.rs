use std::{collections::BTreeMap, fs, io::ErrorKind, sync::Arc};

use tokio::sync::{mpsc, oneshot};

use crate::{
    backend::{Backend, RenderedRuleset},
    config::RootOptions,
    list::IpEntry,
    sets::{
        SetSnapshot, is_v4_generated_name, parse_for_set, report_parse_stats, validate_list_file,
    },
};

pub type ControlReply = oneshot::Sender<Result<(), String>>;

pub enum ControlMessage {
    Reload {
        logical_name: String,
        reply: Option<ControlReply>,
    },
    Add {
        set_name: String,
        entry: IpEntry,
        reply: Option<ControlReply>,
    },
    Delete {
        set_name: String,
        entry: IpEntry,
        reply: Option<ControlReply>,
    },
}

pub struct ControlState {
    backend: Arc<dyn Backend>,
    config: RootOptions,
    rendered: RenderedRuleset,
    snapshots: BTreeMap<String, SetSnapshot>,
}

impl ControlState {
    pub fn new(
        backend: Arc<dyn Backend>,
        config: RootOptions,
        rendered: RenderedRuleset,
        snapshots: BTreeMap<String, SetSnapshot>,
    ) -> Self {
        Self {
            backend,
            config,
            rendered,
            snapshots,
        }
    }

    pub(crate) fn reload_set(&mut self, logical_name: &str) -> Result<(), String> {
        let options = self
            .config
            .sets
            .get(logical_name)
            .ok_or_else(|| format!("set {logical_name} is not declared"))?;
        let path = options
            .file
            .as_ref()
            .ok_or_else(|| format!("set {logical_name} is not file-backed"))?;

        validate_list_file(path).map_err(|error| format!("set {logical_name}: {error}"))?;
        let content = match fs::read_to_string(path) {
            Ok(content) => content,
            Err(error) if error.kind() == ErrorKind::NotFound => {
                return Err(format!(
                    "set {logical_name}: file {} disappeared; keeping last-known-good",
                    path.display()
                ));
            }
            Err(error) => {
                return Err(format!(
                    "set {logical_name}: cannot read {}: {error}",
                    path.display()
                ));
            }
        };

        let parsed = parse_for_set(logical_name, options, &content, &self.config)?;
        report_parse_stats(logical_name, &parsed);

        let previous = self
            .snapshots
            .get(logical_name)
            .cloned()
            .unwrap_or_default();
        previous.validate_candidate(&parsed, &self.config.validation)?;

        let generated_names = options.generated_names(logical_name);
        let updates: Vec<(&str, &[IpEntry])> = generated_names
            .iter()
            .map(|name| {
                let is_v4 = is_v4_generated_name(options.version, name);
                (name.as_str(), parsed.entries_for_family(is_v4))
            })
            .collect();

        if let Err(error) = self.backend.load_sets(&self.rendered, &updates) {
            let rollback: Vec<(&str, &[IpEntry])> = generated_names
                .iter()
                .map(|name| {
                    let is_v4 = is_v4_generated_name(options.version, name);
                    (name.as_str(), previous.entries_for_family(is_v4))
                })
                .collect();
            if let Err(rollback_error) = self.backend.load_sets(&self.rendered, &rollback) {
                eprintln!(
                    "ERROR hostfw: set {logical_name}: failed to restore last-known-good: {rollback_error}"
                );
            }
            return Err(format!("set {logical_name}: reload failed: {error}"));
        }

        self.snapshots
            .insert(logical_name.to_owned(), SetSnapshot::from_parsed(&parsed));
        Ok(())
    }

    pub(crate) fn add_element(&self, set_name: &str, entry: IpEntry) -> Result<(), String> {
        self.check_set_name(set_name)?;
        self.backend.add_element(&self.rendered, set_name, entry)
    }

    pub(crate) fn delete_element(&self, set_name: &str, entry: IpEntry) -> Result<(), String> {
        self.check_set_name(set_name)?;
        self.backend.delete_element(&self.rendered, set_name, entry)
    }

    fn check_set_name(&self, set_name: &str) -> Result<(), String> {
        if self.rendered.set_names.contains(set_name) {
            Ok(())
        } else {
            Err(format!("set {set_name} is not declared"))
        }
    }
}

pub async fn run(mut rx: mpsc::Receiver<ControlMessage>, mut state: ControlState) {
    while let Some(message) = rx.recv().await {
        let (result, reply) = match message {
            ControlMessage::Reload {
                logical_name,
                reply,
            } => (state.reload_set(&logical_name), reply),
            ControlMessage::Add {
                set_name,
                entry,
                reply,
            } => (state.add_element(&set_name, entry), reply),
            ControlMessage::Delete {
                set_name,
                entry,
                reply,
            } => (state.delete_element(&set_name, entry), reply),
        };

        if let Err(error) = &result {
            eprintln!("ERROR hostfw: control operation failed: {error}");
        }
        if let Some(reply) = reply
            && reply.send(result).is_err()
        {
            eprintln!("WARN hostfw: control operation reply receiver was dropped");
        }
    }
}
