//! Runtime backends. Each one implements [`crate::core::runtime::Runtime`]
//! and is gated behind a Cargo feature of the same name.

use std::{future::Future, time::Duration};

use reaction_plugin::{Value, time::deser_duration};
use serde::Deserialize;

use crate::core::runtime::Runtime;

#[cfg(feature = "docker")]
pub mod docker;
#[cfg(feature = "docker")]
pub mod docker_compat;
#[cfg(feature = "podman")]
pub mod podman;

/// Identifies a compiled backend and the reaction stream type it serves.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum BackendKind {
    #[cfg(feature = "docker")]
    Docker,
    #[cfg(feature = "podman")]
    Podman,
}

impl BackendKind {
    /// Backends available in this build, used to build the manifest.
    pub const ALL: &'static [Self] = &[
        #[cfg(feature = "docker")]
        Self::Docker,
        #[cfg(feature = "podman")]
        Self::Podman,
    ];

    pub fn from_stream_type(stream_type: &str) -> Option<Self> {
        match stream_type {
            #[cfg(feature = "docker")]
            "docker" => Some(Self::Docker),
            #[cfg(feature = "podman")]
            "podman" => Some(Self::Podman),
            _ => None,
        }
    }

    pub fn stream_type(self) -> &'static str {
        match self {
            #[cfg(feature = "docker")]
            Self::Docker => "docker",
            #[cfg(feature = "podman")]
            Self::Podman => "podman",
            #[allow(unreachable_patterns)]
            _ => "",
        }
    }

    /// Backend-specific template variables exposed to `StreamOptions`.
    pub fn extra_keys(self) -> &'static [&'static str] {
        match self {
            #[cfg(feature = "docker")]
            Self::Docker => docker::DockerBackend::EXTRA_KEYS,
            #[cfg(feature = "podman")]
            Self::Podman => podman::PodmanBackend::EXTRA_KEYS,
            #[allow(unreachable_patterns)]
            _ => &[],
        }
    }

    /// Validate the options of this backend.
    pub fn validate(self, options: &PluginOptions) -> Result<(), String> {
        match self {
            #[cfg(feature = "docker")]
            Self::Docker => docker::DockerBackend::validate(&options.docker),
            #[cfg(feature = "podman")]
            Self::Podman => podman::PodmanBackend::validate(&options.podman),
            #[allow(unreachable_patterns)]
            _ => Ok(()),
        }
    }
}

/// Static description of a backend. Implementations are markers: adding a
/// backend means adding a module, a `BackendKind` match arm and a feature.
pub trait Backend {
    const EXTRA_KEYS: &'static [&'static str];
    type Runtime: Runtime;
    type Options: Clone + Default;

    fn options(all: &PluginOptions) -> &Self::Options;
    fn validate(options: &Self::Options) -> Result<(), String>;
    fn connect<'a>(
        options: &'a Self::Options,
    ) -> impl Future<Output = Result<Self::Runtime, String>> + Send + 'a;
}

fn default_reconnect_delay() -> Duration {
    Duration::from_secs(5)
}

/// `plugins.<name>.options`
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PluginOptions {
    /// Delay before retrying a failed runtime connection, event stream or log stream.
    #[serde(
        default = "default_reconnect_delay",
        deserialize_with = "deser_duration"
    )]
    pub reconnect_delay: Duration,
    /// When false (default), an unreachable runtime aborts reaction startup.
    #[serde(default)]
    pub wait_for_runtime: bool,
    #[cfg(feature = "docker")]
    #[serde(default)]
    pub docker: docker_compat::DockerOptions,
    #[cfg(feature = "podman")]
    #[serde(default)]
    pub podman: podman::PodmanOptions,
}

impl Default for PluginOptions {
    fn default() -> Self {
        Self {
            reconnect_delay: default_reconnect_delay(),
            wait_for_runtime: false,
            #[cfg(feature = "docker")]
            docker: Default::default(),
            #[cfg(feature = "podman")]
            podman: Default::default(),
        }
    }
}

impl PluginOptions {
    pub fn parse(options: Vec<Value>) -> Result<Self, String> {
        let merged = options
            .into_iter()
            .try_fold(Value::Null, |acc, value| acc.merge(value))?;
        let options: Self = match merged {
            Value::Null => Self::default(),
            merged => serde_json::from_value(merged.into())
                .map_err(|err| format!("invalid plugin options: {err}"))?,
        };
        if options.reconnect_delay.is_zero() {
            return Err("reconnect_delay must be greater than 0".into());
        }
        for kind in BackendKind::ALL {
            kind.validate(&options)?;
        }
        Ok(options)
    }
}
