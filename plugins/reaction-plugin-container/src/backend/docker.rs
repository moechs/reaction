//! Docker Engine API backend (stream type `docker`).

use super::{
    Backend, PluginOptions, docker_compat,
    docker_compat::{ApiFlavor, DockerCompatRuntime, DockerOptions},
};

/// Marker for the Docker Engine API backend.
pub struct DockerBackend;

impl Backend for DockerBackend {
    const EXTRA_KEYS: &'static [&'static str] = &[];
    type Runtime = DockerCompatRuntime;
    type Options = DockerOptions;

    fn options(all: &PluginOptions) -> &Self::Options {
        &all.docker
    }

    fn validate(options: &Self::Options) -> Result<(), String> {
        options.validate()
    }

    async fn connect(options: &Self::Options) -> Result<Self::Runtime, String> {
        docker_compat::connect(options.host.clone(), ApiFlavor::Docker).await
    }
}
