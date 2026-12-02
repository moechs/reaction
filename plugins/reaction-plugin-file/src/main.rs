#![warn(clippy::panic, clippy::todo, clippy::unimplemented, unsafe_code)]
#![allow(clippy::upper_case_acronyms, clippy::mutable_key_type)]
#![cfg_attr(test, allow(clippy::unwrap_used))]

mod backend;
mod clock;
mod config;
mod follower;
mod lines;
mod log;
mod plugin;
mod template;

#[cfg(test)]
mod tests;

#[tokio::main]
async fn main() {
    reaction_plugin::main_loop(plugin::Plugin::default()).await;
}
