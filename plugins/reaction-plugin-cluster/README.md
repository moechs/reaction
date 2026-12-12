# reaction-plugin-cluster

Cluster propagation plugin for reaction. It shares match events between reaction nodes: a `cluster_send` action renders a line from filter patterns and sends it to every configured peer, while a `cluster` stream feeds lines received from peers back into reaction filters. Filtering and actions remain in reaction core.

This plugin is inherited from upstream reaction and is kept in this fork's workspace.

## Plugin contract

`manifest()` advertises stream type `cluster` and action type `cluster_send`. At `load_config()`, the plugin validates options, loads or generates the per-stream secret key, prints the node's public key, and creates one `remoc::rch::mpsc` channel per stream and action; it does not bind sockets. `start()` opens treedb in the plugin working directory, binds the iroh endpoints and spawns the connection tasks. Database or bind errors abort reaction startup. `close()` asks the shutdown controller to stop and waits for tasks registered with it, currently the database task; connection, action and endpoint tasks observe the shutdown signal but are not awaited individually.

Each stream is standalone (`StreamImpl { standalone: true }`) and its senders stay alive until `close`. Emitted lines are `(String, Duration since UNIX_EPOCH)` and carry the time supplied by the originating action. stdin/stdout are reserved for remoc; runtime logs go to stderr with `DEBUG `, `INFO `, `WARN ` or `ERROR ` prefixes. Top-level plugin options are not supported; leave them unset or empty.

## Behavior

Each node has one iroh secret key per cluster stream; see [Keys and bootstrap](#keys-and-bootstrap). A stream's `nodes` list may include every cluster node, including this node: entries matching the local public key are ignored, so all nodes can share the same configuration. Peers are identified by base64url-encoded 32-byte public keys; `addresses` are optional direct `SocketAddr` hints. Relays are disabled, so peers normally need to be directly reachable on `listen_port` (UDP).

Transport is QUIC with ALPN `reaction_cluster_1` and wire protocol version `1`. Each line is framed as `u64 seconds + u32 nanoseconds + u32 length + UTF-8 bytes`; the maximum line size is 64 KiB. One connection manager runs per peer. Outbound connections retry with jittered exponential backoff (start 500 ms, factor 1.5, capped at 1 h; 0–20% jitter). Inbound connections are accepted only from public keys listed in the stream configuration. Only the node with the lower public key dials immediately; the other waits for the incoming connection and dials after a 10 s fallback delay, so simultaneous startup does not create two connections. If both sides still connect at once, the larger connection id wins.

An action sends its rendered line to every peer and, when `self: true`, also to the local node's own cluster stream. While a peer is unreachable, messages are queued in treedb (`message_queue_<local_id>_<remote_id>`) and sent oldest first after reconnection. Queued messages older than `message_timeout` are dropped. The queue is keyed by the message timestamp, so two messages with exactly the same timestamp for the same peer overwrite one another.

Keep the `cluster` stream's filters distinct from the filters that trigger `cluster_send`. If a cluster stream can match its own received lines and send them back to the same cluster, messages will loop.

## Configuration

```yaml
patterns:
  ip:
    type: ip

plugins:
  cluster:
    path: /usr/bin/reaction-plugin-cluster

streams:
  ssh:
    cmd: ['journalctl', '-n0', '-fu', 'sshd.service']
    filters:
      failedlogin:
        regex: ['Failed password for .* from <ip>']
        retry: 3
        retryperiod: 6h
        actions:
          to_peers:
            type: cluster_send
            options:
              send: 'ban <ip>'
              to: cluster_events
              self: true

  cluster_events:
    type: cluster
    options:
      listen_port: 4160
      nodes:
        - public_key: Jt_76g1JLvw8M_pyPUckajVe3eGI_viShgZ1UzgufXA=
          addresses: [192.0.2.10:4160]
      message_timeout: 30m
    filters:
      ban:
        regex: ['^ban <ip>$']
        actions:
          local_ban:
            cmd: ['echo', 'ban <ip>']  # replace with the local ban action
```

This minimal example is environment-neutral. In containers, add `systemd: false` to the plugin entry and apply the deployment settings in [`docs/DEPLOYMENT_EXAMPLE.md`](../../docs/DEPLOYMENT_EXAMPLE.md).

### Stream options

| Key | Default | Description |
| --- | --- | --- |
| `listen_port` | required | UDP port used for the iroh endpoint; each cluster stream needs its own port. |
| `bind_ipv4` | `0.0.0.0` | IPv4 bind address. Set to `null` to disable IPv4. |
| `bind_ipv6` | `::` | IPv6 bind address. Set to `null` to disable IPv6. |
| `nodes` | required | List of cluster nodes; empty only for the first load that generates the secret key. |
| `message_timeout` | required | Drop queued messages once they are older than this duration, e.g. `30m`. |

### Node options

| Key | Default | Description |
| --- | --- | --- |
| `public_key` | required | Base64url public key of a cluster node, with or without padding. |
| `addresses` | `[]` | Optional direct `SocketAddr` hints; must be IP addresses with a port, not DNS names. |

### Action options

| Key | Default | Description |
| --- | --- | --- |
| `send` | required | Line template, e.g. `ban <ip>`. `<name>` placeholders are replaced by the filter's pattern values; missing values render as empty. |
| `to` | required | Name of a `cluster` stream declared in the same configuration. An unknown name fails config loading. |
| `self` | `false` | Also send the rendered line to the local node's own `cluster` stream named by `to`. |

At least one of `bind_ipv4` and `bind_ipv6` must be enabled. Stream names cannot contain `.` (core constraint) or `/` and `\` (used in the secret key filename). Duplicate remote peer public keys and reused `listen_port` values are rejected; a peer without `addresses` logs a WARN because direct connectivity may fail. A list containing only this node's public key is rejected because no remote peer remains.

## Keys and bootstrap

Each node has an iroh secret key stored as `secret_key_<stream_name>.txt` in the plugin working directory, which is `$state_directory/plugin_data/cluster/`. New files are created with mode `0600`. During `load_config()`, the plugin prints `INFO public key of this node for cluster <stream>: <key>`; include that public key in the shared `nodes` list. Self-filtering matches only a public key derived from the local secret key file, so never replace that file with a key generated elsewhere.

1. On each node, add a `cluster` stream with `nodes: []` and start reaction once. An empty list is accepted only while `secret_key_<stream_name>.txt` does not exist. The plugin creates the file and prints the node's public key.
2. Stop reaction. Build one `nodes` list from all printed public keys and reachable addresses, then deploy the same list to every node. Entries matching a node's own public key are ignored; other entries become remote peers.
3. Start all nodes. Preserve the secret key files across restarts; replacing one changes that node's identity and requires updating the shared list.

If keys are generated outside reaction, install each generated secret key in the corresponding node's plugin working directory before using the shared `nodes` list. A key generated on first startup will not match a public key generated elsewhere, so that node's own entry would be treated as a peer.

## Integration with `hostfw`

A receiving `cluster` stream can run any action. To ban locally with `hostfw` and propagate the same event, put both actions in the detecting filter and give peers a `cluster` stream whose filter runs `hostfw`.

Keep `self: false` when the detecting node already bans locally. With `self: true`, the detecting node also receives the rendered line, so remove its direct `ban` action unless a duplicate submission is intended. reaction schedules every applicable action of a matched filter, and plugin actions do not wait for completion.

For a Docker Compose deployment combining `container`, `hostfw` and `cluster`, see [`docs/DEPLOYMENT_EXAMPLE.md`](../../docs/DEPLOYMENT_EXAMPLE.md). See [`reaction-plugin-hostfw`'s README](../reaction-plugin-hostfw/README.md) for hostfw set, rule and deployment requirements.

## Deployment

- The plugin path must be absolute and the binary must be root-owned and not writable by group or others. In containers set `systemd: false` because `run0` is unavailable.
- `listen_port` must be reachable over UDP. With host networking this is usually direct; otherwise map the UDP port on each host.
- The state directory must be writable: treedb writes the per-peer message queues there and the plugin writes the secret key file there.
- This fork includes `reaction-plugin-cluster` in the published container image and release packages. It can also be built from source:

```shell
cargo build --locked --release -p reaction-plugin-cluster
```

## Known limitations

- Received peer addresses are not persisted. If a peer reconnects from an address not present in its configured `addresses`, the address must be updated in the configuration.
- Incoming connection validation is handled inline; slow or invalid handshake attempts are not rate-limited.
- The `n_nodes_simultaneous_startup` test is ignored because it binds a fixed block of 15 ports (2055–2186) that can collide with local services. Two-node simultaneous startup is covered by an active test.
- There is no delivery acknowledgement or receiver-side deduplication. Offline peers receive queued messages only until `message_timeout` expires.

## Testing

Plugin tests use temporary directories and localhost QUIC; they do not require external services.

```shell
cargo test --locked -p reaction-plugin-cluster
cargo test --locked --workspace
```

Coverage includes configuration validation, key handling, self-send, timestamp handling and a two-node end-to-end exchange. `tests/test-conf/test-cluster.jsonnet` is loaded by `reaction test-config` in `tests/conf_load.rs`.

Repository-wide contracts are in [`AGENTS.md`](../../AGENTS.md) and [`docs/RUNTIME_CONTRACT.md`](../../docs/RUNTIME_CONTRACT.md); plugin-specific behavior stays in this file.
