mod action;
mod backend;
mod config;
mod control;
mod list;
mod plugin;
mod sets;
mod watcher;

#[cfg(test)]
mod tests;

use plugin::HostFw;

#[tokio::main]
async fn main() {
    reaction_plugin::main_loop(HostFw::default()).await;
}
