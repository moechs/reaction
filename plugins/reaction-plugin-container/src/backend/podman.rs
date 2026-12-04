//! Podman backend (stream type `podman`).
//!
//! Podman does not provide a separate API for this plugin: it speaks the
//! Docker-compatible Engine API through `podman system service`. This backend
//! resolves the Podman socket and reuses the Docker-compatible runtime with
//! [`ApiFlavor::Podman`] so event names are normalized.

use std::path::Path;

use serde::Deserialize;

use super::{
    Backend, PluginOptions, docker_compat,
    docker_compat::{ApiFlavor, DockerCompatRuntime, validate_host},
};

/// `plugins.<name>.options.podman`
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PodmanOptions {
    /// Docker-compatible API address. Defaults to `PODMAN_HOST`, then
    /// `$XDG_RUNTIME_DIR/podman/podman.sock`, then `/run/podman/podman.sock`.
    #[serde(default)]
    pub host: Option<String>,
}

impl PodmanOptions {
    pub fn validate(&self) -> Result<(), String> {
        validate_host(self.host.as_deref(), "podman.host")
    }
}

/// Marker for the Podman backend.
pub struct PodmanBackend;

impl Backend for PodmanBackend {
    const EXTRA_KEYS: &'static [&'static str] = &[];
    type Runtime = DockerCompatRuntime;
    type Options = PodmanOptions;

    fn options(all: &PluginOptions) -> &Self::Options {
        &all.podman
    }

    fn validate(options: &Self::Options) -> Result<(), String> {
        options.validate()
    }

    async fn connect(options: &Self::Options) -> Result<Self::Runtime, String> {
        let host = resolve_host(options)?;
        docker_compat::connect(Some(host), ApiFlavor::Podman).await
    }
}

fn env_var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

/// Ordered default socket candidates. Kept pure so tests can inject the
/// environment. Explicit `podman.host` and `PODMAN_HOST` are not fallbacks.
pub(crate) fn socket_candidates(env: &dyn Fn(&str) -> Option<String>) -> Vec<String> {
    let mut candidates = Vec::new();
    if let Some(dir) = env("XDG_RUNTIME_DIR") {
        candidates.push(format!("unix://{dir}/podman/podman.sock"));
    }
    candidates.push("unix:///run/podman/podman.sock".to_string());
    candidates
}

fn resolve_host(options: &PodmanOptions) -> Result<String, String> {
    resolve_host_with(options, &env_var)
}

fn resolve_host_with(
    options: &PodmanOptions,
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<String, String> {
    if let Some(host) = &options.host {
        validate_host(Some(host), "podman.host")?;
        return Ok(host.clone());
    }
    if let Some(host) = env("PODMAN_HOST") {
        validate_host(Some(&host), "PODMAN_HOST")?;
        return Ok(host);
    }
    for candidate in socket_candidates(env) {
        if let Some(path) = candidate.strip_prefix("unix://")
            && Path::new(path).exists()
        {
            return Ok(candidate);
        }
    }
    Err("podman: no socket found; set podman.host or PODMAN_HOST \
         (tried $XDG_RUNTIME_DIR/podman/podman.sock and /run/podman/podman.sock)"
        .into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn socket_candidates_follow_xdg_then_rootful() {
        let candidates = socket_candidates(&|name| match name {
            "XDG_RUNTIME_DIR" => Some("/run/user/7".into()),
            _ => None,
        });
        assert_eq!(
            candidates,
            vec![
                "unix:///run/user/7/podman/podman.sock".to_string(),
                "unix:///run/podman/podman.sock".to_string(),
            ]
        );
    }

    #[test]
    fn resolve_host_prefers_explicit_options_and_validates_environment() {
        let env = |name: &str| match name {
            "PODMAN_HOST" => Some("unix:///run/user/1000/podman/podman.sock".into()),
            "XDG_RUNTIME_DIR" => Some("/run/user/1000".into()),
            _ => None,
        };
        let explicit = PodmanOptions {
            host: Some("http://127.0.0.1:2375".into()),
        };
        assert_eq!(
            resolve_host_with(&explicit, &env).unwrap(),
            "http://127.0.0.1:2375"
        );
        assert_eq!(
            resolve_host_with(&PodmanOptions::default(), &env).unwrap(),
            "unix:///run/user/1000/podman/podman.sock"
        );

        let invalid = |name: &str| match name {
            "PODMAN_HOST" => Some("ssh://host".into()),
            _ => None,
        };
        assert!(resolve_host_with(&PodmanOptions::default(), &invalid).is_err());
    }

    #[test]
    fn resolve_host_falls_back_to_existing_xdg_socket() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("podman").join("podman.sock");
        std::fs::create_dir(socket.parent().unwrap()).unwrap();
        std::fs::write(&socket, "").unwrap();
        let env = |name: &str| match name {
            "XDG_RUNTIME_DIR" => Some(dir.path().display().to_string()),
            _ => None,
        };
        assert_eq!(
            resolve_host_with(&PodmanOptions::default(), &env).unwrap(),
            format!("unix://{}", socket.display())
        );
    }

    #[test]
    fn host_validation_accepts_local_and_plain_http_schemes() {
        for host in [
            "unix:///run/user/1000/podman/podman.sock",
            "tcp://127.0.0.1:2375",
            "http://127.0.0.1:2375",
        ] {
            assert!(
                PodmanOptions {
                    host: Some(host.into())
                }
                .validate()
                .is_ok()
            );
        }
        for host in ["ssh://host", "https://host"] {
            assert!(
                PodmanOptions {
                    host: Some(host.into())
                }
                .validate()
                .is_err()
            );
        }
    }
}
