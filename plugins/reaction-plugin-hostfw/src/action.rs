use reaction_plugin::Exec;
use remoc::rch::mpsc as action_mpsc;
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
};

use crate::{
    config::{ActionOp, ActionOptions, RootOptions},
    control::ControlMessage,
    list::parse_action_entry,
    sets::is_v4_generated_name,
};

pub struct ActionRuntime {
    label: String,
    options: ActionOptions,
    patterns: Vec<String>,
    config: RootOptions,
    rx: action_mpsc::Receiver<Exec>,
}

impl ActionRuntime {
    pub(crate) fn new(
        label: String,
        options: ActionOptions,
        patterns: Vec<String>,
        config: RootOptions,
        rx: action_mpsc::Receiver<Exec>,
    ) -> Self {
        Self {
            label,
            options,
            patterns,
            config,
            rx,
        }
    }

    pub(crate) fn serve(
        mut self,
        control_tx: mpsc::Sender<ControlMessage>,
        mut stop: watch::Receiver<bool>,
    ) -> JoinHandle<()> {
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = stop.changed() => break,
                    event = self.rx.recv() => match event {
                        Ok(Some(exec)) => {
                            if let Err(error) = handle_exec(
                                &self.label,
                                &self.options,
                                &self.patterns,
                                &self.config,
                                exec,
                                &control_tx,
                            )
                            .await
                            {
                                eprintln!("ERROR hostfw: action {}: {error}", self.label);
                            }
                        }
                        Ok(None) => break,
                        Err(error) => {
                            eprintln!("ERROR hostfw: action {}: {error}", self.label);
                            break;
                        }
                    },
                }
            }
        })
    }
}

pub(crate) async fn handle_exec(
    label: &str,
    options: &ActionOptions,
    patterns: &[String],
    config: &RootOptions,
    exec: Exec,
    control_tx: &mpsc::Sender<ControlMessage>,
) -> Result<(), String> {
    match options.op {
        ActionOp::Add | ActionOp::Delete => {
            let index = pattern_index(options.pattern.as_ref(), patterns, label)?;
            let value = exec
                .match_
                .get(index)
                .ok_or_else(|| format!("{label}: match value {index} is missing"))?;
            let entry = parse_action_entry(value)
                .ok_or_else(|| format!("{label}: invalid address {value:?}"))?;
            let set_options = config
                .sets
                .get(&options.set)
                .ok_or_else(|| format!("{label}: set {} is not declared", options.set))?;
            if !entry.is_single() && !set_options.has_interval() {
                return Err(format!(
                    "{label}: CIDR entries require the interval flag on set {}",
                    options.set
                ));
            }
            let generated = set_options.generated_names(&options.set);
            let is_v4 = entry.is_v4();
            let set_name = generated
                .iter()
                .find(|name| is_v4_generated_name(set_options.version, name) == is_v4)
                .ok_or_else(|| {
                    format!(
                        "{label}: set {} does not support this address family",
                        options.set
                    )
                })?;

            let (reply, reply_rx) = oneshot::channel();
            let message = if options.op == ActionOp::Add {
                ControlMessage::Add {
                    set_name: set_name.clone(),
                    entry,
                    reply: Some(reply),
                }
            } else {
                ControlMessage::Delete {
                    set_name: set_name.clone(),
                    entry,
                    reply: Some(reply),
                }
            };
            control_tx
                .send(message)
                .await
                .map_err(|_| format!("{label}: control task is closed"))?;
            await_reply(reply_rx, label).await
        }
        ActionOp::Reload => {
            let logical_name = match &options.set_from {
                Some(pattern) => {
                    let index = pattern_index(pattern, patterns, label)?;
                    let value = exec
                        .match_
                        .get(index)
                        .ok_or_else(|| format!("{label}: match value {index} is missing"))?;
                    if !config
                        .sets
                        .get(value)
                        .is_some_and(|options| options.file.is_some())
                    {
                        return Err(format!("{label}: {value:?} is not a file-backed set"));
                    }
                    value.clone()
                }
                None => options.set.clone(),
            };

            let (reply, reply_rx) = oneshot::channel();
            control_tx
                .send(ControlMessage::Reload {
                    logical_name,
                    reply: Some(reply),
                })
                .await
                .map_err(|_| format!("{label}: control task is closed"))?;
            await_reply(reply_rx, label).await
        }
    }
}

fn pattern_index(pattern: &str, patterns: &[String], label: &str) -> Result<usize, String> {
    patterns
        .iter()
        .position(|name| name == pattern)
        .ok_or_else(|| format!("{label}: pattern {pattern} is not available in the filter"))
}

async fn await_reply(
    reply: oneshot::Receiver<Result<(), String>>,
    label: &str,
) -> Result<(), String> {
    reply
        .await
        .map_err(|_| format!("{label}: control task dropped the reply"))?
}
