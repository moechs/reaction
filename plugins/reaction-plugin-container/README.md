# reaction-plugin-container

Container log input plugin for reaction. It follows running containers through the Docker Engine API or Podman's Docker-compatible API, reads stdout and stderr, and emits reaction lines to streams. It is a pure input plugin; filtering and actions stay in reaction core.

## Contract with reaction core

- `manifest()` advertises stream types `docker` and `podman`, and no action types.
- `load_config()` validates options and creates one `remoc::rch::mpsc::channel` per stream. It does not connect to a container runtime.
- `start()` connects every used backend unless `wait_for_runtime` is enabled. A connection or ping error aborts reaction startup by default; when waiting is enabled, each backend retries independently.
- `close()` asks the shutdown controller to stop and waits for all tasks.
- Each stream returns `StreamImpl { standalone: true }`. Senders stay alive until `close`, including when no container matches.
- Emitted lines are `(String, Duration since UNIX_EPOCH)`.
- stdin/stdout are reserved for remoc. Runtime logs go to stderr with `DEBUG `, `INFO `, `WARN ` or `ERROR ` prefixes.

## Configuration

```yaml
plugins:
  container:
    path: /usr/bin/reaction-plugin-container
    systemd: false
    options:
      reconnect_delay: 5s
      wait_for_runtime: false
      docker:
        host: unix:///var/run/docker.sock

streams:
  containers:
    type: docker
    options:
      match:
        names: [web, api]
        labels: [app=shop, tier]
      exclude:
        labels: [reaction.ignore]
      sources: [stdout, stderr]
      since: now
      timestamp: receive
      prefix: '{name}[{short_id}] {source}: '
```

Plugin options:

| Key | Default | Description |
| --- | --- | --- |
| `reconnect_delay` | `5s` | Delay before retrying a failed runtime connection, event stream or log stream; must be greater than zero. |
| `wait_for_runtime` | `false` | When `false`, an unreachable backend aborts startup. When `true`, each backend retries in the background. |
| `docker.host` | `$DOCKER_HOST`, then `unix:///var/run/docker.sock` | Optional Docker Engine API address. Only `unix://`, `tcp://` and `http://` are accepted. |
| `podman.host` | `PODMAN_HOST`, then `$XDG_RUNTIME_DIR/podman/podman.sock`, then `/run/podman/podman.sock` | Optional Podman-compatible API address. Same accepted schemes as `docker.host`. |

Stream options:

| Key | Default | Description |
| --- | --- | --- |
| `match` | required | Container selector; must contain at least one name or label. |
| `exclude` | empty | Optional selector; matching containers are never followed. |
| `sources` | `[stdout, stderr]` | Non-empty subset of `stdout` and `stderr`. |
| `since` | `now` | `now` or a duration such as `10m` to include older lines. |
| `timestamp` | `receive` | `receive` or `runtime`. |
| `prefix` | `""` | Template rendered from container metadata. |
| `max_line_bytes` | `65536` | Maximum log-content length before the remainder is discarded, `1..=1048576`. |

Unknown fields are rejected. Stream names cannot contain `.`; this is a core constraint.

## Podman

Podman is an explicit stream type that uses its Docker-compatible API:

```yaml
plugins:
  container:
    path: /usr/bin/reaction-plugin-container
    systemd: false
    options:
      wait_for_runtime: true
      podman:
        host: unix:///run/user/1000/podman/podman.sock

streams:
  containers:
    type: podman
    options:
      match:
        names: [nginx]
      exclude:
        labels: [reaction.self]
```

- Enable the socket with `systemctl --user enable --now podman.socket` for rootless Podman, or `sudo systemctl enable --now podman.socket` for rootful Podman. Rootless sockets live under `$XDG_RUNTIME_DIR/podman/podman.sock`; rootful sockets use `/run/podman/podman.sock`. The `podman-docker` compatibility symlink points only at the rootful store.
- Configuration values are not shell-expanded, so write the resolved absolute socket path. `podman.host` falls back to `PODMAN_HOST` (used as-is, with the same scheme validation), then the first existing XDG/rootful socket, and fails with a clear error if none exists.
- Podman's Docker-compatible API emits `die` and `remove` where Docker emits `die` and `destroy`. The plugin also accepts `died` as a defensive alias and maps all forms to the same supervisor events.
- The plugin detects its own container from `/proc/self/mountinfo` for both Docker and Podman mount layouts. Still exclude the reaction container with a label when it could match a selector.
- Podman's API service grants full access as the user running it. Keep it on a protected Unix socket; this plugin does not support TLS or SSH transport. When accessing the socket from a container, mount it and, on SELinux systems, use `--security-opt label=disable`.

## Container selection

- Names match exactly; any listed name can match.
- Labels use `key=value` for an exact value or bare `key` to require the key to exist. All listed labels must match.
- The `names` and `labels` dimensions are ORed: matching either dimension is enough.
- `exclude` uses the same rules and wins over `match`. An empty selector matches nothing.

## Prefixes and line handling

Prefix variables: `{id}`, `{short_id}` (first 12 characters), `{name}`, `{image}`, `{source}`, and `{label:KEY}`. Missing labels render as an empty string. Use `{{` and `}}` for literal braces. Unknown variables and malformed templates are rejected at config load time. Metadata values are sanitized to remove control characters and ANSI escape sequences; the rendered prefix is capped at 4096 bytes.

- Logs are read with `follow=1&timestamps=1`. The runtime's per-chunk RFC 3339 timestamps are stripped from the line text.
- Both multiplexed non-TTY output and raw TTY output are decoded.
- Lines keep the timestamp of the chunk in which they started. Trailing `\r`, invalid UTF-8 and ANSI escape sequences are removed from the line text.
- Lines longer than `max_line_bytes` are truncated; the rest of the line is discarded until the next newline.
- `timestamp: receive` uses plugin receive time and stays monotonic when several containers feed one stream. `timestamp: runtime` uses the runtime timestamp when available, falling back to receive time.
- Stream sends are awaited with shutdown and cancellation awareness. A send error stops that container's follower and is logged to stderr.

## Runtime behavior

- Discovery starts with a container snapshot, then follows runtime events for `start`, `die`, `destroy` and `rename`. Podman's `remove` is accepted as the equivalent of `destroy`, and `died` as a defensive alias of `die`. Snapshot reconciliation removes followers for containers that disappeared while events were unavailable.
- Event and log-stream failures are logged and retried after `reconnect_delay`. Retry sleeps stop immediately on shutdown.
- The plugin detects its own container through `/proc/self/mountinfo` for both Docker and Podman mount layouts and never follows itself.
- Cursors are in-memory only. A reopened log stream drops replayed lines older than the cursor and deduplicates lines at the cursor timestamp with a 64-entry hash window. Once a newer line arrives, replay ends and live lines pass even if Docker timestamps later go backwards. Cursor state is not restored after a plugin restart.
- `since` is measured from the runtime connection time, not from container discovery time. With `wait_for_runtime: true`, that is the time the backend became reachable.

## Deployment

- The plugin path must be absolute. In containers, set `systemd: false` because `run0` is unavailable.
- The plugin reads logs through the runtime API only; it does not need direct access to container storage under `/var/lib/docker` or `/var/lib/containers`.
- Docker socket access is root-equivalent and `:ro` does not restrict the API. Prefer a read-only socket proxy allowing only `/containers/json`, `/events`, `/containers/{id}/logs` and `/containers/{id}/json`. See [`docker-compose.example.yml`](../../docker-compose.example.yml).

## Testing

Plugin tests use an in-process mock Engine API on a temporary Unix socket and do not require a Docker or Podman daemon.

```shell
cargo test --locked -p reaction-plugin-container
cargo test --locked --workspace
cargo build --locked --release --workspace
docker build --check -f Dockerfile.release .
```

Coverage includes configuration validation, selectors, prefixes, line assembly, cursors, discovery, reconnects, Podman event names and socket paths, self-container detection, timestamp handling, `wait_for_runtime` and shutdown.

## Module layout

```text
plugins/reaction-plugin-container/
├── Cargo.toml
└── src/
    ├── main.rs          # main_loop(Plugin::default())
    ├── plugin.rs        # PluginInfo implementation and stream sinks
    ├── log.rs           # stderr logging macros
    ├── tests.rs         # plugin tests and mock Docker Engine API
    ├── backend/
    │   ├── mod.rs          # backend registry and plugin options
    │   ├── docker_compat.rs # shared Docker-compatible Engine API client
    │   ├── docker.rs       # Docker backend
    │   └── podman.rs       # Podman backend and socket resolution
    └── core/
        ├── mod.rs
        ├── config.rs    # plugin/stream options
        ├── cursor.rs    # replay and deduplication
        ├── lines.rs     # line assembly and normalization
        ├── meta.rs      # container metadata
        ├── runtime.rs   # backend traits
        ├── selector.rs  # container selection
        ├── supervisor.rs # followers, retries and shutdown
        └── template.rs  # safe prefix rendering
```

The binary is wired into `Cargo.toml`, `Dockerfile.release` and `release.py`. Repository-wide contracts are in [`AGENTS.md`](../../AGENTS.md); plugin-specific behavior stays in this file.
