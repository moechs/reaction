mod polling;

pub use polling::PollingWatcher;

#[cfg(test)]
pub(crate) use polling::{glob_base_dir, wait_wakeup};
